//! Endpoint conformance tests (SPEC §16).

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use futures::future::BoxFuture;
use quinn_proto::crypto::rustls::QuicClientConfig;
use tokio::sync::mpsc;

use crate::{
    endpoint::watch_interfaces,
    sim::{DatagramId, LinkModel, NetEvent, SeededInputs, SimNet, Source},
    Acceptor, Admit, Conn, ConnectError, ConnectionError, IncomingInfo, NodeAddr, NodeSecretKey,
    QuicBindConfig, QuicConfig, QuicEndpoint, SocketBuffers, SocketStats, VarInt,
};

const ALPN: &[u8] = b"p2p-v2/3";
const TEST_TIMEOUT: Duration = Duration::from_secs(20);

struct TestAcceptor {
    decide: Box<dyn Fn(&IncomingInfo) -> Admit + Send + Sync>,
    alpns: Vec<Vec<u8>>,
    seen: Arc<Mutex<Vec<IncomingInfo>>>,
    banned: Arc<Mutex<HashSet<IpAddr>>>,
    handled: mpsc::UnboundedSender<Conn>,
    /// Counts `cancel_admission` and unhanded `finish_admission` calls.
    returned: Arc<Returned>,
}

/// The admissions an acceptor got back without a connection.
#[derive(Default)]
struct Returned {
    cancelled: AtomicUsize,
    finished: AtomicUsize,
}

impl Acceptor for TestAcceptor {
    fn admit(&self, incoming: &IncomingInfo) -> Admit {
        self.seen.lock().unwrap().push(*incoming);
        (self.decide)(incoming)
    }

    fn cancel_admission(&self, _: &IncomingInfo) {
        self.returned.cancelled.fetch_add(1, Ordering::Relaxed);
    }

    fn finish_admission(&self, handed_off: bool) {
        if !handed_off {
            self.returned.finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn alpns(&self) -> Vec<Vec<u8>> {
        self.alpns.clone()
    }

    fn handle(&self, conn: Conn) -> BoxFuture<'static, ()> {
        let handled = self.handled.clone();
        Box::pin(async move {
            // Echo every stream until the connection closes. `conn` stays
            // alive here, so finished streams still deliver their data.
            let _ = handled.send(conn.clone());
            while let Ok((mut send, mut recv)) = conn.accept_bi().await {
                tokio::spawn(async move {
                    let data = recv.read_to_end(64 * 1024 * 1024).await.unwrap_or_default();
                    let _ = send.write_all(&data).await;
                    let _ = send.finish();
                });
            }
        })
    }

    fn is_banned(&self, ip: IpAddr) -> bool {
        self.banned.lock().unwrap().contains(&ip)
    }
}

struct Server {
    endpoint: QuicEndpoint,
    seen: Arc<Mutex<Vec<IncomingInfo>>>,
    #[cfg(target_os = "linux")]
    banned: Arc<Mutex<HashSet<IpAddr>>>,
    handled: mpsc::UnboundedReceiver<Conn>,
    returned: Arc<Returned>,
}

impl Server {
    fn addr(&self) -> NodeAddr {
        NodeAddr::with_addrs(self.endpoint.local_id(), self.endpoint.local_addrs())
    }
}

fn loopback() -> QuicBindConfig {
    QuicBindConfig {
        addrs: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, 0))],
        max_bidi_streams: 64,
        max_connections: 1024,
        dial_reserve: 0,
        max_inbound_connections: None,
        max_closing_connections: 1024,
    }
}

fn wildcard() -> QuicBindConfig {
    QuicBindConfig {
        addrs: vec![SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))],
        max_bidi_streams: 64,
        max_connections: 1024,
        dial_reserve: 0,
        max_inbound_connections: None,
        max_closing_connections: 1024,
    }
}

fn test_config() -> QuicConfig {
    QuicConfig {
        // Keep CI hosts with small rmem_max quiet.
        recv_buffer_bytes: 256 * 1024,
        send_buffer_bytes: 256 * 1024,
        handshake_timeout_secs: Some(3),
        ..QuicConfig::default()
    }
}

fn server_with(
    config: &QuicConfig,
    bind: &QuicBindConfig,
    alpns: &[&[u8]],
    decide: impl Fn(&IncomingInfo) -> Admit + Send + Sync + 'static,
) -> Server {
    let endpoint = QuicEndpoint::bind(NodeSecretKey::generate(), bind, config).unwrap();
    serve_test_acceptor(endpoint, alpns, decide)
}

/// Serves a [`TestAcceptor`] on `endpoint`.
fn serve_test_acceptor(
    endpoint: QuicEndpoint,
    alpns: &[&[u8]],
    decide: impl Fn(&IncomingInfo) -> Admit + Send + Sync + 'static,
) -> Server {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let banned = Arc::new(Mutex::new(HashSet::new()));
    let (handled_tx, handled) = mpsc::unbounded_channel();
    let returned = Arc::new(Returned::default());
    endpoint
        .serve(TestAcceptor {
            decide: Box::new(decide),
            alpns: alpns.iter().map(|alpn| alpn.to_vec()).collect(),
            seen: seen.clone(),
            banned: banned.clone(),
            handled: handled_tx,
            returned: returned.clone(),
        })
        .unwrap();
    Server {
        endpoint,
        seen,
        #[cfg(target_os = "linux")]
        banned,
        handled,
        returned,
    }
}

fn server() -> Server {
    server_with(&test_config(), &loopback(), &[ALPN], |_| Admit::Accept)
}

fn client() -> QuicEndpoint {
    QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &test_config()).unwrap()
}

/// A handshake that never finishes: a client's whole first flight, the
/// hello in two Initial datagrams, sent from a socket nobody reads. The
/// server's replies, including any Retry, go nowhere. This is what a spoofed
/// source looks like to the server.
struct StalledHandshake {
    _socket: std::net::UdpSocket,
}

fn stalled_handshake(server: &Server) -> StalledHandshake {
    stalled_handshake_to(&server.endpoint)
}

/// Starts a [`StalledHandshake`] from 127.0.0.1 to `server`'s first address.
fn stalled_handshake_to(server: &QuicEndpoint) -> StalledHandshake {
    let target = server.local_addrs()[0];
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut endpoint = quinn_proto::Endpoint::new(
        Arc::new(quinn_proto::EndpointConfig::default()),
        None,
        false,
        None,
    );
    let tls = crate::tls::TlsConfig::new(&NodeSecretKey::generate())
        .client_config(server.local_id(), &[ALPN])
        .unwrap();
    let now = std::time::Instant::now();
    let (_, mut conn) = endpoint
        .connect(
            now,
            quinn_proto::ClientConfig::new(Arc::new(tls)),
            target,
            crate::tls::UNSENT_SERVER_NAME,
        )
        .unwrap();
    let mut sent = 0;
    loop {
        let mut buf = Vec::new();
        let Some(transmit) = conn.poll_transmit(now, 1, &mut buf) else {
            break;
        };
        socket.send_to(&buf[..transmit.size], target).unwrap();
        sent += 1;
    }
    assert_eq!(sent, 2, "the hybrid hello spans two Initial datagrams");
    StalledHandshake { _socket: socket }
}

async fn wait_for_attempts(server: &Server, count: usize) {
    while server.seen.lock().unwrap().len() < count {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_until_bindable(addr: SocketAddr) {
    while std::net::UdpSocket::bind(addr).is_err() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn echo(conn: &Conn, payload: &[u8]) -> Vec<u8> {
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    send.write_all(payload).await.unwrap();
    send.finish().unwrap();
    recv.read_to_end(payload.len() + 1).await.unwrap()
}

#[tokio::test]
async fn dial_authenticates_both_sides_and_echoes() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(conn.remote_id(), server.endpoint.local_id());
        assert_eq!(conn.remote_key_list().node_id(), conn.remote_id());
        assert_eq!(conn.alpn(), ALPN);
        assert_eq!(conn.admitted_ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert!(conn.source_validated(), "this node dialed the address");

        // Larger than the stream receive window, so flow control has to
        // extend credit as the reader consumes.
        let payload: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        assert_eq!(echo(&conn, &payload).await, payload);

        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(inbound.remote_id(), client.local_id());
        assert_eq!(inbound.remote_key_list().node_id(), inbound.remote_id());
        assert!(!inbound.source_validated(), "no Retry validated the source");
        let seen = server.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].remote.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
        assert!(!seen[0].validated);
        assert_eq!(seen[0].pending_total, 0);
    })
    .await
    .unwrap();
}

/// The counters one thread wrote, by name and labels.
#[derive(Clone, Default)]
struct Counters(Arc<Mutex<BTreeMap<String, u64>>>);

impl Counters {
    /// Every series of counter `name`, keyed `name{label="value",...}`.
    fn series(&self, name: &str) -> BTreeMap<String, u64> {
        let prefix = format!("{name}{{");
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(key, value)| (key.clone(), *value))
            .collect()
    }
}

/// One counter series in [`Counters`].
struct CounterSeries {
    key: String,
    values: Arc<Mutex<BTreeMap<String, u64>>>,
}

impl metrics::CounterFn for CounterSeries {
    fn increment(&self, value: u64) {
        *self
            .values
            .lock()
            .unwrap()
            .entry(self.key.clone())
            .or_default() += value;
    }

    fn absolute(&self, value: u64) {
        self.values.lock().unwrap().insert(self.key.clone(), value);
    }
}

impl metrics::Recorder for Counters {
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
        let labels: Vec<String> = key
            .labels()
            .map(|label| format!("{}=\"{}\"", label.key(), label.value()))
            .collect();
        metrics::Counter::from_arc(Arc::new(CounterSeries {
            key: format!("{}{{{}}}", key.name(), labels.join(",")),
            values: self.0.clone(),
        }))
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// Asserts that one side of a handshake counted exactly one hybrid key
/// exchange and one composite signature, and no other group or scheme.
fn assert_counted_one_post_quantum_handshake(side: &str, counters: &Counters) {
    assert_eq!(
        counters.series("zakura.quic.tls.key_exchange"),
        BTreeMap::from([(
            r#"zakura.quic.tls.key_exchange{group="X25519MLKEM1024"}"#.to_string(),
            1
        )]),
        "{side} key exchanges"
    );
    assert_verified_signatures(side, counters, 1);
}

/// Checks the total for the composite scheme and that no other scheme was counted.
fn assert_verified_signatures(side: &str, counters: &Counters, expected: u64) {
    assert_eq!(
        counters.series("zakura.quic.tls.signature_verified"),
        BTreeMap::from([(
            r#"zakura.quic.tls.signature_verified{scheme="ed25519_mldsa65"}"#.to_string(),
            expected
        )]),
        "{side} verified signatures"
    );
}

/// OBS-1, TLS-4, TLS-9: each side of a handshake counts its hybrid key
/// exchange and the peer's composite signature it verified. The listener
/// runs on its own thread and runtime, so each side's thread-local recorder
/// sees only that side.
#[tokio::test]
async fn each_side_counts_its_key_exchange_group_and_verified_signature_scheme() {
    let dialer = Counters::default();
    let _recording = metrics::set_default_local_recorder(&dialer);
    let listener = Counters::default();
    let (addr_tx, addr_rx) = tokio::sync::oneshot::channel();
    let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let listener_thread = std::thread::spawn({
        let listener = listener.clone();
        move || {
            let _recording = metrics::set_default_local_recorder(&listener);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut server = server();
                addr_tx.send(server.addr()).unwrap();
                let inbound = tokio::time::timeout(TEST_TIMEOUT, server.handled.recv())
                    .await
                    .unwrap()
                    .unwrap();
                accepted_tx.send(()).unwrap();
                // Keep the connection until the dialer has read its counters.
                let _ = tokio::time::timeout(TEST_TIMEOUT, done_rx).await;
                drop(inbound);
            });
        }
    });

    tokio::time::timeout(TEST_TIMEOUT, async {
        let client = client();
        let conn = client
            .connect(addr_rx.await.unwrap(), &[ALPN])
            .await
            .unwrap();
        accepted_rx.await.unwrap();
        assert_counted_one_post_quantum_handshake("dialer", &dialer);
        assert_counted_one_post_quantum_handshake("listener", &listener);
        drop(conn);
    })
    .await
    .unwrap();
    let _ = done_tx.send(());
    listener_thread.join().unwrap();
}

/// Both ends of a connection read the same shared ID, and a second
/// connection between the same endpoints reads another.
#[tokio::test]
async fn both_ends_of_a_connection_share_its_id() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let first = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let first_inbound = server.handled.recv().await.unwrap();
        let second = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let second_inbound = server.handled.recv().await.unwrap();
        assert_eq!(first.shared_id(), first_inbound.shared_id());
        assert_eq!(second.shared_id(), second_inbound.shared_id());
        assert_ne!(first.shared_id(), second.shared_id());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn many_concurrent_streams_keep_their_data_apart() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let echoes = (0..32u8).map(|i| {
            let conn = conn.clone();
            async move {
                let payload = vec![i; 64 * 1024 + usize::from(i)];
                assert_eq!(echo(&conn, &payload).await, payload);
            }
        });
        futures::future::join_all(echoes).await;
    })
    .await
    .unwrap();
}

/// API-5: a cancelled read loses nothing. The next call waits for the reply
/// of the cancelled one first.
#[tokio::test]
async fn cancelled_reads_lose_no_data() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"hello").await.unwrap();
        // The echo replies only after the stream finishes, so this read
        // waits and is cancelled.
        let mut buf = [0u8; 16];
        assert!(
            tokio::time::timeout(Duration::from_millis(100), recv.read(&mut buf))
                .await
                .is_err()
        );
        send.finish().unwrap();
        assert_eq!(recv.read_to_end(16).await.unwrap(), b"hello");
    })
    .await
    .unwrap();
}

/// API-5 and DRV-5: a write cancelled while flow control blocks it keeps
/// its place. The next write waits for it, so the peer receives both, in
/// order. The transfer is larger than both the stream and the connection
/// receive windows, so it completes only through window updates (DRV-6).
#[tokio::test]
async fn cancelled_writes_keep_their_order() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair_with(&small_windows(), 8).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        // 1 MiB against a 64 KiB stream window: the peer isn't reading yet,
        // so this write blocks and the timeout cancels it.
        // Truncation gives a repeating pattern, so a reorder changes bytes.
        let first: Vec<u8> = (0..1 << 20).map(|i: u32| i as u8).collect();
        assert!(
            tokio::time::timeout(Duration::from_millis(200), send.write_all(&first))
                .await
                .is_err(),
            "the write must block on flow control"
        );
        // The tail write waits for the cancelled one, which needs the peer
        // to read, so the peer reads on its own task.
        let (_peer_send, mut recv) = inbound.accept_bi().await.unwrap();
        let reader = tokio::spawn(async move { recv.read_to_end(2 << 20).await.unwrap() });
        send.write_all(b"tail").await.unwrap();
        send.finish().unwrap();
        let echoed = reader.await.unwrap();
        assert_eq!(echoed.len(), first.len() + 4);
        assert!(
            echoed[..first.len()] == first[..],
            "first write reordered or lost"
        );
        assert_eq!(&echoed[first.len()..], b"tail");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stream_errors_carry_the_peer_code() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        drop(inbound);
        // Reset our send side and stop our receive side.
        send.reset(VarInt::from_u32(7)).unwrap();
        assert!(send.write_all(b"y").await.is_err());
        recv.stop(VarInt::from_u32(9)).unwrap();
        assert!(recv.read(&mut [0u8; 4]).await.is_err());
    })
    .await
    .unwrap();
}

/// DRV-9: a stream the peer stops before this node accepts it still reports
/// the peer's code to the later writer.
#[tokio::test]
async fn stop_before_accept_keeps_the_peer_code() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        let (mut send, mut recv) = inbound.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        recv.stop(VarInt::from_u32(9)).unwrap();
        // Let STOP_SENDING reach the client before it accepts the stream.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (mut accepted, _accepted_recv) = conn.accept_bi().await.unwrap();
        assert_eq!(
            write_until_error(&mut accepted).await,
            crate::WriteError::Stopped(VarInt::from_u32(9))
        );
    })
    .await
    .unwrap();
}

// SOCK-12: an interface change reaches every connection once, and a
// connection keeps working after it forgets its pinned local address.
#[tokio::test]
async fn interface_change_notifies_connections_and_keeps_them() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client =
            QuicEndpoint::bind(NodeSecretKey::generate(), &wildcard(), &test_config()).unwrap();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(echo(&conn, b"before").await, b"before");

        let ips = Arc::new(Mutex::new(vec![IpAddr::from([192, 0, 2, 1])]));
        let list_ips = {
            let ips = ips.clone();
            move || ips.lock().unwrap().clone()
        };
        let watcher = tokio::spawn(watch_interfaces(
            zakura_rt::sync::downgrade(client.shared()),
            list_ips,
            Duration::from_millis(20),
        ));

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(client.network_changes(), 0, "no change, no notice");
        let retired = |conn: &Conn| {
            let conn = conn.clone();
            async move {
                conn.stats()
                    .await
                    .unwrap()
                    .connection
                    .frame_tx
                    .retire_connection_id
            }
        };
        assert_eq!(retired(&conn).await, 0);

        ips.lock().unwrap().push(IpAddr::from([198, 51, 100, 1]));
        while client.network_changes() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // quinn-proto answers `local_address_changed` by moving to a fresh
        // remote connection ID, so a retired ID shows the connection got the
        // notice.
        while retired(&conn).await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(echo(&conn, b"after").await, b"after");
        assert_eq!(client.network_changes(), 1);

        client.shutdown().await;
        watcher.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn self_dial_is_refused_before_any_packet() {
    let client = client();
    let own = NodeAddr::with_addrs(client.local_id(), client.local_addrs());
    assert!(matches!(
        client.connect(own, &[ALPN]).await,
        Err(ConnectError::SelfDial)
    ));
}

/// DIAL-1, TLS-7: a node that added a key to its credential also answers to
/// the ID it had before, so a dial to that ID is a self-dial too. A stale
/// record or config entry naming this node can't make it connect to itself.
#[tokio::test]
async fn a_dial_to_this_nodes_earlier_id_is_a_self_dial() {
    let secret = NodeSecretKey::generate();
    let earlier = secret.public();
    let own = [crate::ED25519_KEY_TAG, crate::ML_DSA_65_KEY_TAG]
        .map(|tag| (tag, secret.credential().key(tag).unwrap().to_vec()));
    let added = (0x0102, vec![0x5a; 64]);
    let credential = crate::NodeCredential::from_entries(own.into_iter().chain([added])).unwrap();
    let secret = secret.with_credential(credential).unwrap();
    let endpoint = QuicEndpoint::bind(secret, &loopback(), &test_config()).unwrap();
    assert_ne!(endpoint.local_id(), earlier);

    for id in [earlier, endpoint.local_id()] {
        let own = NodeAddr::with_addrs(id, endpoint.local_addrs());
        assert!(matches!(
            endpoint.connect(own, &[ALPN]).await,
            Err(ConnectError::SelfDial)
        ));
    }
}

#[tokio::test]
async fn dial_without_a_matching_family_fails_fast() {
    let server = server();
    let client = client();
    let v6_only = NodeAddr::with_addrs(server.endpoint.local_id(), ["[::1]:8234".parse().unwrap()]);
    assert!(matches!(
        client.connect(v6_only, &[ALPN]).await,
        Err(ConnectError::NoUsableAddress)
    ));
}

/// A dial's attempt count drops families with no socket and folds an
/// IPv4-mapped address into its IPv4 form, as the dial itself does.
#[tokio::test]
async fn dial_attempts_count_only_addresses_the_dial_would_try() {
    let client = client();
    let peer = NodeAddr::with_addrs(
        NodeSecretKey::generate().public(),
        [
            "127.0.0.1:8233".parse().unwrap(),
            "[::ffff:127.0.0.1]:8233".parse().unwrap(),
            "127.0.0.1:8234".parse().unwrap(),
            "[::1]:8233".parse().unwrap(),
            "[::1]:8234".parse().unwrap(),
        ],
    );
    assert_eq!(client.dial_attempt_count(&peer), 2);

    // A dial can't claim more slots than the whole table holds.
    let two_slots = QuicEndpoint::bind(
        NodeSecretKey::generate(),
        &QuicBindConfig {
            max_connections: 2,
            ..loopback()
        },
        &test_config(),
    )
    .unwrap();
    let wide = NodeAddr::with_addrs(
        peer.id,
        (8233..8236).map(|port| SocketAddr::from((Ipv4Addr::LOCALHOST, port))),
    );
    assert_eq!(two_slots.dial_attempt_count(&wide), 2);
}

#[tokio::test]
async fn a_quic_connection_authenticates_the_full_extended_credential() {
    // Append an opaque key to the listener's normal credential. The wire
    // entry has tag 0x0102, a little-endian length, and the full public key.
    let secret = NodeSecretKey::generate();
    let original_id = secret.public();
    let mut bytes = secret.credential().encode();
    bytes[0] += 1;
    bytes.extend_from_slice(&0x0102u16.to_le_bytes());
    bytes.extend_from_slice(&1312u16.to_le_bytes());
    bytes.extend_from_slice(&[0x5a; 1312]);
    let credential = crate::NodeCredential::decode(&bytes).unwrap();
    let listener_keys = credential.key_list().clone();
    // The ID of the listener's Ed25519 key and the added key alone.
    let unsigned_id = crate::NodeCredential::from_entries([
        (
            crate::ED25519_KEY_TAG,
            secret.public_key().as_bytes().to_vec(),
        ),
        (0x0102, vec![0x5a; 1312]),
    ])
    .unwrap()
    .node_id();
    let secret = secret.with_credential(credential).unwrap();

    tokio::time::timeout(TEST_TIMEOUT, async {
        let endpoint = QuicEndpoint::bind(secret, &loopback(), &test_config()).unwrap();
        let mut server = serve_test_acceptor(endpoint, &[ALPN], |_| Admit::Accept);
        let client = client();

        // TLS-7: the ID the listener had before it added the key still
        // reaches it, and the connection reports the ID it has now.
        let earlier = NodeAddr::with_addrs(original_id, server.endpoint.local_addrs());
        let moved = client.connect(earlier, &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(moved.dialed_id(), Some(original_id));
        assert_eq!(moved.remote_id(), listener_keys.node_id());
        assert_eq!(moved.remote_key_list(), &listener_keys);
        // The one earlier ID the listener's signing keys prove. The ID of
        // its Ed25519 key and the added key alone is not one of them.
        assert_eq!(moved.remote_earlier_ids(), [original_id]);
        assert_eq!(inbound.dialed_id(), None);
        assert_eq!(inbound.remote_earlier_ids(), []);
        assert_eq!(echo(&moved, b"hello").await, b"hello");

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(conn.dialed_id(), Some(listener_keys.node_id()));
        assert_eq!(conn.remote_key_list(), &listener_keys);
        assert_eq!(conn.remote_id(), listener_keys.node_id());
        assert_eq!(conn.remote_earlier_ids(), [original_id]);
        assert_eq!(inbound.remote_id(), client.local_id());
        assert_eq!(echo(&conn, b"hello").await, b"hello");

        // An ID that names the added key but not the ML-DSA-65 key the
        // listener signs with is not proven by the handshake.
        let unsigned = NodeAddr::with_addrs(unsigned_id, server.endpoint.local_addrs());
        assert!(matches!(
            client.connect(unsigned, &[ALPN]).await,
            Err(ConnectError::WrongIdentity)
        ));
    })
    .await
    .unwrap();
}

/// The key list entries a credential gives after its two signing keys when
/// it is the largest a node can authenticate with: 27 retired keys as
/// fingerprints, two keys of the greatest length and one of 2,224 bytes.
/// With the signing keys that is 32 entries (ID-8) in exactly
/// [`crate::MAX_CREDENTIAL_BYTES`] (ID-12).
fn largest_credential_additions() -> Vec<(u16, crate::CredentialKey)> {
    use crate::CredentialKey::{Fingerprint, Full};
    let retired = (4u8..31).map(|tag| (u16::from(tag), Fingerprint([tag; 32])));
    let longest = [31u8, 32].map(|tag| {
        let key = vec![tag; crate::MAX_CREDENTIAL_KEY_BYTES];
        (u16::from(tag), Full(key))
    });
    retired
        .chain(longest)
        .chain([(33, Full(vec![33; 2_224]))])
        .collect()
}

/// `secret` presenting its two signing keys and then `additions`.
fn with_additions(
    secret: NodeSecretKey,
    additions: impl IntoIterator<Item = (u16, crate::CredentialKey)>,
) -> NodeSecretKey {
    let own = [crate::ED25519_KEY_TAG, crate::ML_DSA_65_KEY_TAG].map(|tag| {
        let key = secret.credential().key(tag).unwrap().to_vec();
        (tag, crate::CredentialKey::Full(key))
    });
    let credential = crate::NodeCredential::from_entries(own.into_iter().chain(additions)).unwrap();
    secret.with_credential(credential).unwrap()
}

/// A new node presenting the largest credential it can authenticate with:
/// the most entries in the most bytes (ID-8, ID-12).
pub(crate) fn largest_credential_key() -> NodeSecretKey {
    let secret = with_additions(NodeSecretKey::generate(), largest_credential_additions());
    assert_eq!(
        secret.key_list().encoded_len(),
        crate::MAX_NODE_KEY_LIST_BYTES
    );
    assert_eq!(
        secret.credential().encode().len(),
        crate::MAX_CREDENTIAL_BYTES
    );
    secret
}

/// ID-12: the largest credential completes a handshake in both directions.
#[tokio::test]
async fn the_largest_credential_completes_a_handshake() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let endpoint =
            QuicEndpoint::bind(largest_credential_key(), &loopback(), &test_config()).unwrap();
        let mut server = serve_test_acceptor(endpoint, &[ALPN], |_| Admit::Accept);
        let client =
            QuicEndpoint::bind(largest_credential_key(), &loopback(), &test_config()).unwrap();

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(conn.remote_id(), server.addr().id);
        assert_eq!(inbound.remote_id(), client.local_id());
        assert_eq!(echo(&conn, b"hello").await, b"hello");
    })
    .await
    .unwrap();
}

/// TLS-7 through whole QUIC handshakes with a 32-entry credential: the node
/// answers a dial to each ID it has had since its two signing keys, which
/// are the prefixes of its key list from those two entries on, and to no
/// other list of its entries.
#[tokio::test]
async fn a_node_with_32_keys_answers_to_each_earlier_id_and_no_other_list() {
    let original = NodeSecretKey::generate();
    let additions = largest_credential_additions();
    // The ID the node had after each key it added.
    let earlier_ids: Vec<_> = (0..additions.len())
        .map(|added| with_additions(original.clone(), additions[..added].to_vec()).public())
        .collect();
    assert_eq!(earlier_ids[0], original.public());
    // Lists of the node's entries that keep both signing keys and are not
    // prefixes: one skips the first key the node added, one keeps only the
    // last. The rule before spec version 0.34 accepted both.
    let skipping = with_additions(original.clone(), additions[1..].to_vec()).public();
    let last_only = with_additions(original.clone(), additions[29..].to_vec()).public();
    // A prefix that leaves a signing key out: the Ed25519 key alone.
    let ed25519_only = crate::NodeCredential::single(original.public_key()).node_id();
    let secret = with_additions(original, additions);
    assert_eq!(
        secret.key_list().encoded_len(),
        crate::MAX_NODE_KEY_LIST_BYTES
    );
    let current = secret.public();

    tokio::time::timeout(3 * TEST_TIMEOUT, async {
        let endpoint = QuicEndpoint::bind(secret, &loopback(), &test_config()).unwrap();
        let mut server = serve_test_acceptor(endpoint, &[ALPN], |_| Admit::Accept);
        let client = client();
        let addrs = server.endpoint.local_addrs();

        for dialed in earlier_ids.into_iter().chain([current]) {
            let addr = NodeAddr::with_addrs(dialed, addrs.clone());
            let conn = client.connect(addr, &[ALPN]).await.unwrap();
            server.handled.recv().await.unwrap();
            assert_eq!(conn.dialed_id(), Some(dialed));
            assert_eq!(conn.remote_id(), current);
            conn.close(VarInt::from_u32(0), b"done");
        }
        for refused in [skipping, last_only, ed25519_only] {
            let addr = NodeAddr::with_addrs(refused, addrs.clone());
            assert!(matches!(
                client.connect(addr, &[ALPN]).await,
                Err(ConnectError::WrongIdentity)
            ));
        }
    })
    .await
    .unwrap();
}

/// TLS-7, API-4: a connection reports the earlier IDs its peer proves in
/// both directions. The largest credential proves the most: the ID of each
/// prefix of its key list from its two signing keys on, short of the whole,
/// shortest first. An accepted connection reports them for the dialer as a
/// dial reports them for the listener, and a dial to any of them reaches
/// the node.
#[tokio::test]
async fn a_connection_reports_the_earlier_ids_its_peer_proves() {
    // A node with the largest credential, and the IDs its handshake proves
    // and doesn't.
    let largest = || {
        let original = NodeSecretKey::generate();
        let additions = largest_credential_additions();
        let earlier: Vec<_> = (0..additions.len())
            .map(|added| with_additions(original.clone(), additions[..added].to_vec()).public())
            .collect();
        assert_eq!(earlier.len(), crate::MAX_EARLIER_NODE_IDS);
        // Lists of the node's entries the handshake can't prove: one that
        // leaves out the ML-DSA-65 key, and one that skips the first key the
        // node added.
        let ed25519 = original.credential().key(crate::ED25519_KEY_TAG).unwrap();
        let without_ml_dsa = crate::NodeCredential::from_entries(
            [(
                crate::ED25519_KEY_TAG,
                crate::CredentialKey::Full(ed25519.to_vec()),
            )]
            .into_iter()
            .chain(additions.iter().cloned()),
        )
        .unwrap()
        .node_id();
        let skipping = with_additions(original.clone(), additions[1..].to_vec()).public();
        let secret = with_additions(original, additions);
        (secret, earlier, [without_ml_dsa, skipping])
    };

    tokio::time::timeout(3 * TEST_TIMEOUT, async {
        let (listener_key, listener_earlier, listener_unproven) = largest();
        let (dialer_key, dialer_earlier, dialer_unproven) = largest();
        let endpoint = QuicEndpoint::bind(listener_key, &loopback(), &test_config()).unwrap();
        let mut server = serve_test_acceptor(endpoint, &[ALPN], |_| Admit::Accept);
        let client = QuicEndpoint::bind(dialer_key, &loopback(), &test_config()).unwrap();

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(conn.remote_earlier_ids(), listener_earlier);
        assert_eq!(inbound.remote_earlier_ids(), dialer_earlier);
        assert!(!conn.remote_earlier_ids().contains(&conn.remote_id()));
        for (connection, unproven) in [(&conn, listener_unproven), (&inbound, dialer_unproven)] {
            for id in unproven {
                assert!(!connection.remote_earlier_ids().contains(&id));
            }
        }

        // What a connection reports is what a dial accepts.
        for earlier in &listener_earlier {
            let addr = NodeAddr::with_addrs(*earlier, server.endpoint.local_addrs());
            let moved = client.connect(addr, &[ALPN]).await.unwrap();
            server.handled.recv().await.unwrap();
            assert_eq!(moved.dialed_id(), Some(*earlier));
            assert_eq!(moved.remote_id(), server.addr().id);
            assert!(moved.remote_earlier_ids().contains(earlier));
        }
        for unproven in listener_unproven {
            let addr = NodeAddr::with_addrs(unproven, server.endpoint.local_addrs());
            assert!(matches!(
                client.connect(addr, &[ALPN]).await,
                Err(ConnectError::WrongIdentity)
            ));
        }

        // A node with only its two signing keys has no earlier ID.
        let plain = self::client();
        let conn = plain.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(conn.remote_earlier_ids(), listener_earlier);
        assert_eq!(inbound.remote_earlier_ids(), []);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wrong_identity_is_refused() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let impostor = NodeAddr::with_addrs(
            NodeSecretKey::generate().public(),
            server.endpoint.local_addrs(),
        );
        assert!(matches!(
            client.connect(impostor, &[ALPN]).await,
            Err(ConnectError::WrongIdentity)
        ));
    })
    .await
    .unwrap();
}

/// A hello that fits one datagram, here from a dialer with ring's classical
/// groups only, as a release before the hybrid group sends it. It shares no
/// group with the listener (TLS-9), so the server rejects the first packet
/// and the acceptor gets its admission back through `cancel_admission`
/// alone: a spoofed source pays no charge.
#[tokio::test]
async fn a_classical_one_datagram_hello_is_refused_and_cancelled() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let rpk = crate::tls::resolver::ResolveRawPublicKeyCert::new(
            &NodeSecretKey::generate(),
            crate::tls::production_provider().secure_random,
        );
        let mut crypto = raw_client_builder_with(&server, rustls::crypto::ring::default_provider())
            .with_client_cert_resolver(Arc::new(rpk));
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        assert!(dial_raw(&server, crypto).await.is_err());
        // Past the 3 s handshake deadline: an unpadded hello leaves no
        // stray attempt behind to fail late.
        tokio::time::sleep(Duration::from_millis(3500)).await;
        assert_eq!(server.seen.lock().unwrap().len(), 1);
        assert_eq!(server.returned.cancelled.load(Ordering::Relaxed), 1);
        assert_eq!(server.returned.finished.load(Ordering::Relaxed), 0);
    })
    .await
    .unwrap();
}

/// A production dialer's hello carries the hybrid key share and spans two
/// datagrams, so the server has accepted the attempt before it can read the
/// hello. The mismatch then fails the handshake, and the acceptor gets its
/// admission back once, through `finish_admission` (ADM-3, ADM-7).
#[tokio::test]
async fn an_alpn_mismatch_in_a_two_datagram_hello_fails_the_handshake() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        assert!(matches!(
            client.connect(server.addr(), &[b"p2p-v2/2"]).await,
            Err(ConnectError::AlpnMismatch)
        ));
        // The pending slot is returned when the connection has closed.
        while server.returned.finished.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.seen.lock().unwrap().len(), 1);
        assert_eq!(server.returned.finished.load(Ordering::Relaxed), 1);
        assert_eq!(server.returned.cancelled.load(Ordering::Relaxed), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn server_prefers_its_own_alpn_order() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server_with(&test_config(), &loopback(), &[b"b", b"a"], |_| {
            Admit::Accept
        });
        let client = client();
        // The client prefers `a`; the server's order wins.
        let conn = client.connect(server.addr(), &[b"a", b"b"]).await.unwrap();
        assert_eq!(conn.alpn(), b"b");
    })
    .await
    .unwrap();
}

/// A node that offers a newer and an older protocol version reaches a peer
/// that knows only the older one, in one handshake.
#[tokio::test]
async fn offering_several_alpns_reaches_an_older_peer() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let conn = client
            .connect(server.addr(), &[b"p2p-v2/4", ALPN])
            .await
            .unwrap();
        assert_eq!(conn.alpn(), ALPN);
        assert!(matches!(
            client.connect(server.addr(), &[]).await,
            Err(ConnectError::AlpnMismatch)
        ));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn refused_attempt_creates_no_connection() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server_with(&test_config(), &loopback(), &[ALPN], |_| Admit::Refuse);
        let client = client();
        assert!(matches!(
            client.connect(server.addr(), &[ALPN]).await,
            Err(ConnectError::Refused)
        ));
        // SEC-3: the acceptor never saw a connection.
        assert!(server.handled.try_recv().is_err());
        // The hello spans two datagrams and the dialer pads it with a third.
        // The endpoint decides each one it doesn't accept on its own (ADM-1),
        // so the dial is refused three times.
        wait_for_attempts(&server, 3).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(server.seen.lock().unwrap().len(), 3);
        assert!(server.handled.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ignored_attempt_times_out_on_the_dialer() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server_with(&test_config(), &loopback(), &[ALPN], |_| Admit::Ignore);
        let client = client();
        assert!(matches!(
            client.connect(server.addr(), &[ALPN]).await,
            Err(ConnectError::HandshakeTimeout)
        ));
        assert!(server.handled.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn retry_threshold_validates_before_accepting() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let config = QuicConfig {
            retry_threshold: Some(0),
            ..test_config()
        };
        let mut server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let client = client();
        client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert!(inbound.source_validated(), "the Retry token validated it");
        // The hello spans two datagrams and the dialer pads it with a third.
        // Each unvalidated one gets its own Retry (ADM-1). The dialer answers
        // the first and discards the rest, as RFC 9000 section 17.2.5.2
        // requires. Its retried hello carries the token, so it needs no
        // padding datagram.
        let seen = server.seen.lock().unwrap().clone();
        assert_eq!(
            seen.iter().map(|info| info.validated).collect::<Vec<_>>(),
            [false, false, false, true],
            "one Retry per datagram of the first flight, then the validated attempt"
        );
    })
    .await
    .unwrap();
}

/// V12 F-305590: without Retry, spoofed Initials held every pending slot until
/// the idle timeout, and an acceptor that refuses at its budget then refused
/// every honest peer. The default threshold sends unvalidated sources a Retry
/// once 8 handshakes are pending, so spoofed sources hold at most 8 slots.
#[tokio::test]
async fn spoofed_handshakes_cannot_fill_the_pending_budget() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server_with(&test_config(), &loopback(), &[ALPN], |info| {
            if info.pending_total >= 32 {
                Admit::Refuse
            } else {
                Admit::Accept
            }
        });
        let stalled: Vec<_> = (0..40).map(|_| stalled_handshake(&server)).collect();
        wait_for_attempts(&server, 40).await;
        let most_pending = server
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|info| info.pending_total)
            .max();
        assert_eq!(most_pending, Some(8));

        let client = client();
        client.connect(server.addr(), &[ALPN]).await.unwrap();
        server.handled.recv().await.unwrap();
        assert!(server.seen.lock().unwrap().last().unwrap().validated);
        drop(stalled);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_handshake_releases_its_pending_slot() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server_with(&test_config(), &loopback(), &[ALPN], |_| Admit::Accept);
        let stalled = stalled_handshake(&server);
        wait_for_attempts(&server, 1).await;
        drop(stalled);

        // ADM-6/ADM-7: the 3 s deadline frees the slot. A later attempt sees none pending.
        tokio::time::sleep(Duration::from_secs(4)).await;
        let client = client();
        client.connect(server.addr(), &[ALPN]).await.unwrap();
        let seen = server.seen.lock().unwrap().clone();
        assert_eq!(seen.last().unwrap().pending_total, 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn happy_eyeballs_skips_a_black_hole() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let config = QuicConfig {
            dial_stagger_ms: 100,
            ..test_config()
        };
        let server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let client = QuicEndpoint::bind(NodeSecretKey::generate(), &wildcard(), &config).unwrap();
        // 192.0.2.1 (TEST-NET-1) never answers; the loopback address does.
        let mut direct = vec![
            "192.0.2.1:8234".parse().unwrap(),
            "[::ffff:192.0.2.1]:8234".parse().unwrap(),
        ];
        direct.extend(server.endpoint.local_addrs());
        let conn = client
            .connect(
                NodeAddr::with_addrs(server.endpoint.local_id(), direct),
                &[ALPN],
            )
            .await
            .unwrap();
        // DIAL-6: the winning attempt's address is admitted.
        assert_eq!(conn.admitted_ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    })
    .await
    .unwrap();
}

/// A UDP relay that rebinds its server-facing socket on demand, the way a NAT
/// does. The server then sees the client migrate to the relay's new address.
#[cfg(target_os = "linux")]
struct Rebinder {
    addr: SocketAddr,
    rebind: tokio::sync::watch::Sender<SocketAddr>,
    task: tokio::task::JoinHandle<()>,
}

#[cfg(target_os = "linux")]
impl Drop for Rebinder {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts a relay whose server-facing address can change during migration tests.
#[cfg(target_os = "linux")]
async fn rebinder(server: SocketAddr) -> Rebinder {
    let front = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = front.local_addr().unwrap();
    let (rebind, mut source) = tokio::sync::watch::channel(SocketAddr::from(([127, 0, 0, 1], 0)));
    let task = tokio::spawn(async move {
        let first = *source.borrow_and_update();
        let mut back = tokio::net::UdpSocket::bind(first).await.unwrap();
        let mut client = None;
        let (mut up, mut down) = (vec![0; 65_536], vec![0; 65_536]);
        loop {
            tokio::select! {
                Ok(()) = source.changed() => {
                    let next = *source.borrow_and_update();
                    back = tokio::net::UdpSocket::bind(next).await.unwrap();
                }
                Ok((len, from)) = front.recv_from(&mut up) => {
                    client = Some(from);
                    let _ = back.send_to(&up[..len], server).await;
                }
                Ok((len, _)) = back.recv_from(&mut down) => {
                    if let Some(client) = client {
                        let _ = front.send_to(&down[..len], client).await;
                    }
                }
            }
        }
    });
    Rebinder { addr, rebind, task }
}

/// PATH-3: a connection that migrates to a banned IP closes. Linux routes all
/// of 127.0.0.0/8 to loopback, so the relay can move to 127.0.0.2.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_to_a_banned_ip_closes_the_connection() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut server = server();
        let relay = rebinder(server.endpoint.local_addrs()[0]).await;
        let client = client();
        let conn = client
            .connect(
                NodeAddr::with_addrs(server.endpoint.local_id(), [relay.addr]),
                &[ALPN],
            )
            .await
            .unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(echo(&conn, b"before").await, b"before");

        let banned_ip = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
        server.banned.lock().unwrap().insert(banned_ip);
        relay
            .rebind
            .send_replace(SocketAddr::from((banned_ip, 0)));
        // Traffic from the new address makes the server migrate, and the
        // server checks the new IP as soon as it handles that traffic.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let started = std::time::Instant::now();
        if let Ok((mut send, _recv)) = conn.open_bi().await {
            let _ = send.write_all(b"after").await;
        }
        inbound.closed().await;
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the close waited for the 10 s sample"
        );
        let reason = conn.closed().await;
        assert!(
            matches!(&reason, ConnectionError::ApplicationClosed(close) if &close.reason[..] == b"banned path"),
            "{reason:?}"
        );
    })
    .await
    .unwrap();
}

/// PATH-3: a ban that lands after the peer moved still closes the
/// connection, at the next 10 s sample.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn ban_after_migration_closes_at_the_next_sample() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut server = server();
        let relay = rebinder(server.endpoint.local_addrs()[0]).await;
        let client = client();
        let conn = client
            .connect(
                NodeAddr::with_addrs(server.endpoint.local_id(), [relay.addr]),
                &[ALPN],
            )
            .await
            .unwrap();
        let inbound = server.handled.recv().await.unwrap();
        let moved_ip = IpAddr::V4(Ipv4Addr::new(127, 0, 0, 4));
        relay.rebind.send_replace(SocketAddr::from((moved_ip, 0)));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(echo(&conn, b"after").await, b"after");
        // The snapshot follows the path within LOAD_INTERVAL, even with the
        // connection idle.
        while inbound.load().remote.ip() != moved_ip {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        server.banned.lock().unwrap().insert(moved_ip);
        inbound.closed().await;
        let reason = conn.closed().await;
        assert!(
            matches!(&reason, ConnectionError::ApplicationClosed(close) if &close.reason[..] == b"banned path"),
            "{reason:?}"
        );
    })
    .await
    .unwrap();
}

/// PATH-3 control: migrating to an IP that isn't banned keeps the connection.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn migration_to_an_allowed_ip_keeps_the_connection() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let relay = rebinder(server.endpoint.local_addrs()[0]).await;
        let client = client();
        let conn = client
            .connect(
                NodeAddr::with_addrs(server.endpoint.local_id(), [relay.addr]),
                &[ALPN],
            )
            .await
            .unwrap();
        let inbound = server.handled.recv().await.unwrap();
        relay
            .rebind
            .send_replace(SocketAddr::from(([127, 0, 0, 3], 0)));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(echo(&conn, b"after").await, b"after");
        assert!(inbound.close_reason().is_none());
        // The admitted address doesn't follow the migration (PATH-4).
        assert_eq!(inbound.admitted_ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_closes_connections_within_the_bound() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let _inbound = server.handled.recv().await.unwrap();
        let started = std::time::Instant::now();
        server.endpoint.shutdown().await;
        assert!(started.elapsed() < Duration::from_secs(4));
        let reason = conn.closed().await;
        assert!(
            matches!(&reason, ConnectionError::ApplicationClosed(close) if close.error_code == VarInt::from_u32(0)),
            "{reason:?}"
        );
        // A shut-down endpoint dials nothing.
        assert!(server
            .endpoint
            .connect(NodeAddr::with_addrs(client.local_id(), client.local_addrs()), &[ALPN])
            .await
            .is_err());
    })
    .await
    .unwrap();
}

/// V12 F-305596: API-7 step 4. `shutdown` releases the sockets even while
/// other handles to the endpoint live.
#[tokio::test]
async fn shutdown_releases_the_socket_while_handles_live() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let port = server.endpoint.local_addrs()[0];
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        let handle = server.endpoint.clone();

        server.endpoint.shutdown().await;
        conn.closed().await;
        // The inbound `Conn` still lives; the socket must not wait for it.
        wait_until_bindable(port).await;
        drop(inbound);
        assert!(handle
            .connect(
                NodeAddr::with_addrs(client.local_id(), client.local_addrs()),
                &[ALPN]
            )
            .await
            .is_err());
    })
    .await
    .unwrap();
}

/// V12 F-305588: a handshake task used to hold a strong endpoint handle, so a
/// peer that stalled its handshake kept a dropped endpoint and its port alive.
#[tokio::test]
async fn a_stalled_handshake_does_not_keep_a_dropped_endpoint_alive() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        // A deadline longer than the test, so only the fix can free the port.
        let config = QuicConfig {
            handshake_timeout_secs: Some(60),
            ..test_config()
        };
        let server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let port = server.endpoint.local_addrs()[0];
        let _stalled = stalled_handshake(&server);
        wait_for_attempts(&server, 1).await;

        drop(server);
        wait_until_bindable(port).await;
    })
    .await
    .unwrap();
}

/// An embedder that drops its node without calling `shutdown` must still get
/// its port back.
#[tokio::test]
async fn dropping_the_last_handle_closes_connections_and_frees_the_port() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let port = server.endpoint.local_addrs()[0];
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();

        drop(server);
        conn.closed().await;
        drop(inbound);
        wait_until_bindable(port).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn buffers_are_read_back() {
    let client = client();
    let stats = client.socket_stats();
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].buffers.recv_requested, 256 * 1024);
    assert!(stats[0].buffers.recv_effective > 0);
    assert!(stats[0].buffers.send_effective > 0);
}

#[tokio::test]
async fn dropping_the_last_conn_closes_the_connection() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        drop(conn);
        let reason = inbound.closed().await;
        assert!(
            matches!(reason, ConnectionError::ApplicationClosed(_)),
            "{reason:?}"
        );
    })
    .await
    .unwrap();
}

/// OBS-12: the instrumented controller and the driver report what they see.
#[tokio::test]
async fn stats_report_congestion_and_driver_counters() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let payload = vec![3u8; 2 * 1024 * 1024];
        assert_eq!(echo(&conn, &payload).await, payload);
        let stats = conn.stats().await.expect("the connection is open");
        assert!(stats.congestion.window > 0);
        assert!(stats.congestion.acked_bytes >= payload.len() as u64);
        assert!(stats.driver.transmits > 0);
        assert!(stats.driver.datagrams_received > 0);
        assert!(stats.connection.udp_tx.bytes >= payload.len() as u64);
        assert_eq!(stats.driver.queued_send_bytes, 0);
    })
    .await
    .unwrap();
}

/// Dials `server` with a hand-built rustls client config (SEC-2). Returns
/// `Ok` only when the connection survives 2 s after the handshake.
async fn dial_raw(server: &Server, crypto: rustls::ClientConfig) -> Result<(), ConnectError> {
    let client = client();
    let quic = QuicClientConfig::try_from(crypto).unwrap();
    let (conn, _) = client
        .dial_with_crypto(quic, server.endpoint.local_addrs()[0])
        .await?;
    // A server that accepted the handshake may still reject the client's
    // certificate right after; give it a moment to close.
    let mut closed = conn.shared.closed.subscribe();
    let survived = tokio::time::timeout(Duration::from_secs(2), closed.wait_for(Option::is_some))
        .await
        .is_err();
    if survived {
        Ok(())
    } else {
        Err(ConnectError::Transport(conn.shared.close_reason()))
    }
}

/// A hand-built client on the production provider, which verifies `server`.
fn raw_client_builder(
    server: &Server,
) -> rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert> {
    raw_client_builder_with(server, crate::tls::production_provider())
}

/// A hand-built client on `provider`, which verifies `server`.
fn raw_client_builder_with(
    server: &Server,
    provider: rustls::crypto::CryptoProvider,
) -> rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert> {
    rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(crate::tls::verifier::PROTOCOL_VERSIONS)
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(
            crate::tls::verifier::ServerCertificateVerifier::new(server.endpoint.local_id()),
        ))
}

#[tokio::test]
async fn client_without_a_key_is_refused() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let mut crypto = raw_client_builder(&server).with_no_client_auth();
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        assert!(dial_raw(&server, crypto).await.is_err());
        assert!(server.handled.try_recv().is_err());
    })
    .await
    .unwrap();
}

/// Presents the Ed25519 key without negotiating RFC 7250 raw public keys.
#[derive(Debug)]
struct NotRawPublicKey(Arc<rustls::sign::CertifiedKey>);

impl rustls::client::ResolvesClientCert for NotRawPublicKey {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }

    fn only_raw_public_keys(&self) -> bool {
        false
    }

    fn has_certs(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn client_with_an_x509_style_certificate_is_refused() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        // Borrow the RPK resolver's key, but present it as an X.509 chain.
        let rpk = crate::tls::resolver::ResolveRawPublicKeyCert::new(
            &NodeSecretKey::generate(),
            crate::tls::production_provider().secure_random,
        );
        let key = rustls::client::ResolvesClientCert::resolve(&rpk, &[], &[]).unwrap();
        let mut crypto =
            raw_client_builder(&server).with_client_cert_resolver(Arc::new(NotRawPublicKey(key)));
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        assert!(dial_raw(&server, crypto).await.is_err());
        assert!(server.handled.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[test]
fn profile_is_tls13_only() {
    // TLS-1: QUIC needs TLS 1.3, and the profile offers nothing else.
    assert_eq!(crate::tls::verifier::PROTOCOL_VERSIONS.len(), 1);
    assert_eq!(
        crate::tls::verifier::PROTOCOL_VERSIONS[0].version,
        rustls::ProtocolVersion::TLSv1_3
    );
}

#[tokio::test]
async fn raw_client_with_the_profile_is_accepted() {
    // Control for the refusal tests: the same raw dial with the node's
    // credential succeeds.
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let rpk = crate::tls::resolver::ResolveRawPublicKeyCert::new(
            &NodeSecretKey::generate(),
            crate::tls::production_provider().secure_random,
        );
        let mut crypto = raw_client_builder(&server).with_client_cert_resolver(Arc::new(rpk));
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        dial_raw(&server, crypto).await.unwrap();
        server.handled.recv().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn socket_counters_track_received_datagrams() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(echo(&conn, &[5u8; 64 * 1024]).await, vec![5u8; 64 * 1024]);
        // The endpoint task flushes its counters every 10 s.
        loop {
            let stats = server.endpoint.socket_stats();
            if stats[0].datagrams_received > 0 {
                assert!(stats[0].recv_calls > 0);
                assert!(stats[0].datagrams_received >= stats[0].recv_calls);
                assert_eq!(stats[0].queue_drops, 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
}

#[test]
fn oversized_datagrams_are_dropped_before_any_copy() {
    // One GRO batch of two 1,472-byte datagrams, then a lone 65,000-byte one.
    let batch = vec![7u8; 1472 * 2];
    let kept: Vec<_> = crate::driver::endpoint::split_segments(&batch, 1472, 1472).collect();
    assert!(kept.iter().all(Option::is_some));
    let jumbo = vec![7u8; 65_000];
    let dropped: Vec<_> = crate::driver::endpoint::split_segments(&jumbo, 65_000, 1472).collect();
    assert_eq!(dropped.len(), 1);
    assert!(
        dropped[0].is_none(),
        "a datagram above the advertised limit is dropped"
    );
}

/// SPEC §6a: the endpoint drops a datagram above its advertised
/// `max_udp_payload_size` before quinn-proto routes it.
#[tokio::test]
async fn the_endpoint_counts_oversized_datagrams_as_dropped() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        // Exceed the endpoint limit without exceeding the platform's UDP send limit.
        let max_payload = test_config().endpoint_config().get_max_udp_payload_size();
        let oversized_len = usize::try_from(max_payload).unwrap() + 1;
        sender
            .send_to(&vec![0x40; oversized_len], server.endpoint.local_addrs()[0])
            .unwrap();
        while server.endpoint.socket_stats()[0].oversize_drops == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.endpoint.socket_stats()[0].oversize_drops, 1);
    })
    .await
    .unwrap();
}

#[test]
fn gro_segments_do_not_share_an_allocation() {
    let batch = vec![7u8; 1200 * 3 + 500];
    let mut segments: Vec<bytes::Bytes> =
        crate::driver::endpoint::split_segments(&batch, 1200, 1472)
            .map(|segment| segment.unwrap().freeze())
            .collect();
    assert_eq!(
        segments.iter().map(bytes::Bytes::len).collect::<Vec<_>>(),
        [1200, 1200, 1200, 500]
    );
    // quinn-proto buffers stream data as a slice of its datagram. Keeping one
    // slice must not keep the other datagrams' memory alive.
    // The other datagrams stay alive, as other connections' buffered chunks
    // would.
    let kept = segments.remove(0).slice(10..20);
    assert!(
        kept.is_unique(),
        "a datagram shares its allocation with others"
    );
    drop(segments);
}

/// Hands each connection over without accepting any stream, so a test drives
/// `accept_bi` itself.
struct HoldAcceptor {
    handled: mpsc::UnboundedSender<Conn>,
}

impl Acceptor for HoldAcceptor {
    fn admit(&self, _incoming: &IncomingInfo) -> Admit {
        Admit::Accept
    }

    fn alpns(&self) -> Vec<Vec<u8>> {
        vec![ALPN.to_vec()]
    }

    fn handle(&self, conn: Conn) -> BoxFuture<'static, ()> {
        let handled = self.handled.clone();
        Box::pin(async move {
            let _ = handled.send(conn.clone());
            conn.closed().await;
        })
    }
}

/// A connected pair whose server allows `max_bidi_streams` client streams and
/// accepts none on its own.
async fn held_pair(max_bidi_streams: u32) -> (QuicEndpoint, QuicEndpoint, Conn, Conn) {
    held_pair_with(&test_config(), max_bidi_streams).await
}

/// [`held_pair`] with `config` on both endpoints.
async fn held_pair_with(
    config: &QuicConfig,
    max_bidi_streams: u32,
) -> (QuicEndpoint, QuicEndpoint, Conn, Conn) {
    let bind = QuicBindConfig {
        max_bidi_streams,
        ..loopback()
    };
    let server = QuicEndpoint::bind(NodeSecretKey::generate(), &bind, config).unwrap();
    let (handled, mut inbound) = mpsc::unbounded_channel();
    server.serve(HoldAcceptor { handled }).unwrap();
    let client = QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), config).unwrap();
    let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());
    let conn = client.connect(addr, &[ALPN]).await.unwrap();
    let inbound = inbound.recv().await.unwrap();
    (server, client, conn, inbound)
}

/// API-5: an `accept_bi` dropped after the stream arrived (a losing
/// `select!` arm) hands the stream to the next call instead of losing it and
/// its stream credit.
#[tokio::test]
async fn cancelled_accept_hands_the_stream_to_the_next_call() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(2).await;
        for round in 0..3u8 {
            let mut accept = Box::pin(inbound.accept_bi());
            assert!(futures::poll!(&mut accept).is_pending());
            let (mut send, _recv) = conn.open_bi().await.unwrap();
            send.write_all(&[round]).await.unwrap();
            send.finish().unwrap();
            // Let the reply reach the dropped call's channel.
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(accept);
            let (_send, mut recv) =
                tokio::time::timeout(Duration::from_secs(2), inbound.accept_bi())
                    .await
                    .expect("the stream reaches the next accept")
                    .unwrap();
            // Reading to the end frees the stream, so with two streams
            // allowed a third round only runs if the credit came back.
            assert_eq!(recv.read_to_end(8).await.unwrap(), [round]);
        }
    })
    .await
    .unwrap();
}

/// RFC 9000 §3.5: a sender answers STOP_SENDING with RESET_STREAM, even when
/// it later finishes or drops the stream. Without the reset the receiver never
/// frees the stream and the sender runs out of stream credit.
#[tokio::test]
async fn a_stopped_stream_returns_its_credit() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(2).await;
        for round in 0..4u8 {
            let (mut send, recv) = tokio::time::timeout(Duration::from_secs(2), conn.open_bi())
                .await
                .expect("stream credit came back")
                .unwrap();
            send.write_all(&[round]).await.unwrap();
            // The server drops both halves: STOP_SENDING plus a FIN.
            drop(inbound.accept_bi().await.unwrap());
            // Wait until the stop arrives, then finish as an unaware sender
            // would.
            while send.write_all(&[round]).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let _ = send.finish();
            drop(recv);
        }
    })
    .await
    .unwrap();
}

/// API-10: a credit hold keeps a sender stuck on DATA_BLOCKED after the
/// receiver read the bytes, and dropping the hold lets it finish.
#[tokio::test]
async fn releasing_a_credit_hold_unblocks_the_sender() {
    const WINDOW: usize = 256 * 1024;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let config = QuicConfig {
            // usize fits in u32 for this constant.
            receive_window_bytes: Some(WINDOW as u32),
            // A larger stream window, so the connection window blocks.
            stream_receive_window_bytes: 4 * WINDOW as u32,
            ..test_config()
        };
        let (_server, _client, conn, inbound) = held_pair_with(&config, 1).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        let writer = tokio::spawn(async move {
            send.write_all(&[3; 2 * WINDOW]).await.unwrap();
            send.finish().unwrap();
        });
        let (_send, mut recv) = inbound.accept_bi().await.unwrap();
        let mut frame = vec![0; WINDOW];
        // usize fits in u64 on supported targets.
        let hold = recv.hold_credit(WINDOW as u64);
        recv.read_exact(&mut frame).await.unwrap();
        while inbound
            .stats()
            .await
            .unwrap()
            .connection
            .frame_rx
            .data_blocked
            == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut rest = vec![0; WINDOW];
        assert!(
            tokio::time::timeout(Duration::from_millis(300), recv.read_exact(&mut rest[..1]))
                .await
                .is_err(),
            "the hold keeps the read bytes' credit from the sender"
        );
        drop(hold);
        // The cancelled read kept its reply, so no byte is lost.
        recv.read_exact(&mut rest).await.unwrap();
        assert!(recv.read_chunk(1).await.unwrap().is_none());
        writer.await.unwrap();
    })
    .await
    .unwrap();
}

/// API-9: raising the stream limit at runtime lets a blocked opener through,
/// and the load snapshot reports the new limit.
#[tokio::test]
async fn set_limits_raises_the_stream_limit() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(1).await;
        let (mut first, _first_recv) = conn.open_bi().await.unwrap();
        first.write_all(b"1").await.unwrap();
        let mut second = Box::pin(conn.open_bi());
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut second)
                .await
                .is_err(),
            "the peer allows one stream"
        );
        inbound
            .set_limits(crate::ConnLimits::default().with_max_bidi_streams(2))
            .unwrap();
        let (mut second, _second_recv) = tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .expect("the raised limit admits a second stream")
            .unwrap();
        second.write_all(b"2").await.unwrap();
        while inbound.load().max_bidi_streams != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// API-9: the load snapshot counts delivered stream bytes and the peer's
/// open streams without a round trip to the connection task, and carries
/// the smoothed round-trip time an `RttReader` reads.
#[tokio::test]
async fn load_reports_delivered_bytes_and_open_streams() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(8).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(&[5; 100_000]).await.unwrap();
        send.finish().unwrap();
        let (_send, mut recv) = inbound.accept_bi().await.unwrap();
        assert_eq!(recv.read_to_end(200_000).await.unwrap().len(), 100_000);
        loop {
            let load = inbound.load();
            if load.delivered_bytes == 100_000 && load.remote_open_streams == 1 {
                assert!(load.udp_rx.datagrams > 0);
                assert!(load.frame_rx.stream > 0);
                assert_eq!(load.queue_drops, 0);
                assert_eq!(load.queued_datagram_bytes, 0);
                let rtt = inbound.rtt_reader().rtt().expect("the connection is open");
                assert!(!rtt.is_zero());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// API-9: the load snapshot exposes outbound frame counts (`DATA_BLOCKED` and
/// `STREAM_DATA_BLOCKED`), acknowledged bytes, and bytes in flight.
#[tokio::test]
async fn load_reports_frame_tx_acked_bytes_and_in_flight() {
    const WINDOW: usize = 64 * 1024;
    tokio::time::timeout(TEST_TIMEOUT, async {
        // 1. Stream-level flow control: stream window smaller than connection
        // window causes the sender to emit `STREAM_DATA_BLOCKED`, while
        // delivered bytes advance `acked_bytes` and settle `bytes_in_flight`.
        let stream_limited = QuicConfig {
            // `WINDOW` is 64 KiB, well within `u32`.
            stream_receive_window_bytes: WINDOW as u32,
            receive_window_bytes: Some((4 * WINDOW) as u32),
            ..test_config()
        };
        let (_server, _client, conn, inbound) = held_pair_with(&stream_limited, 2).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        let writer = tokio::spawn(async move {
            send.write_all(&[7; 3 * WINDOW]).await.unwrap();
            send.finish().unwrap();
        });
        let (_send, mut recv) = inbound.accept_bi().await.unwrap();
        // Wait for the sender to fill the peer's stream window and emit
        // STREAM_DATA_BLOCKED without reading on the receiver.
        loop {
            let load = conn.load();
            if load.frame_tx.stream_data_blocked > 0 && load.acked_bytes > 0 {
                assert_eq!(load.frame_tx.data_blocked, 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let acked_before = conn.load().acked_bytes;
        // Drain the stream; `acked_bytes` advances past what the sender pushed
        // and `bytes_in_flight` returns to zero once everything is ACKed.
        let received = recv.read_to_end(4 * WINDOW).await.unwrap();
        assert_eq!(received.len(), 3 * WINDOW);
        writer.await.unwrap();
        loop {
            let load = conn.load();
            if load.acked_bytes > acked_before && load.bytes_in_flight == 0 {
                assert!(load.frame_tx.stream > 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // 2. Connection-level flow control: connection window smaller than
        // stream window causes the sender to emit `DATA_BLOCKED`.
        let conn_limited = QuicConfig {
            // `WINDOW` is 64 KiB, well within `u32`.
            receive_window_bytes: Some(WINDOW as u32),
            stream_receive_window_bytes: (4 * WINDOW) as u32,
            ..test_config()
        };
        let (_server2, _client2, conn2, inbound2) = held_pair_with(&conn_limited, 2).await;
        let (mut send2, _recv2) = conn2.open_bi().await.unwrap();
        let writer2 = tokio::spawn(async move {
            send2.write_all(&[9; 3 * WINDOW]).await.unwrap();
            send2.finish().unwrap();
        });
        let (_send2, mut recv2) = inbound2.accept_bi().await.unwrap();
        loop {
            let load = conn2.load();
            if load.frame_tx.data_blocked > 0 && load.send_blocked_streams > 0 {
                assert!(load.acked_bytes > 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let received2 = recv2.read_to_end(4 * WINDOW).await.unwrap();
        assert_eq!(received2.len(), 3 * WINDOW);
        writer2.await.unwrap();
        // Verify `ConnLoad::bytes_in_flight` matches `ConnStats::congestion.bytes_in_flight`.
        let stats = conn2.stats().await.unwrap();
        loop {
            let load = conn2.load();
            if load.bytes_in_flight == stats.congestion.bytes_in_flight
                && load.acked_bytes >= stats.congestion.acked_bytes
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn set_priority_needs_an_open_stream() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, _inbound) = held_pair(8).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        assert_eq!(send.priority(), 0);
        send.set_priority(5).unwrap();
        assert_eq!(send.priority(), 5);
        send.write_all(b"x").await.unwrap();
        send.finish().unwrap();
        assert!(send.set_priority(1).is_err());
        assert_eq!(send.priority(), 5, "a refused change keeps the priority");
    })
    .await
    .unwrap();
}

/// OBS-3: the final sample of a connection this node closed names why, not
/// just "closed".
#[tokio::test]
async fn final_sample_names_the_local_close_cause() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (server, _client, conn, inbound) = held_pair(8).await;
        let (samples, mut sampled) = mpsc::unbounded_channel();
        server.set_conn_observer(Arc::new(move |sample: &crate::ConnSample| {
            let _ = samples.send(sample.clone());
        }));
        let inbound_id = inbound.stable_id();
        inbound.close(VarInt::from_u32(3), b"too slow");
        let sample = loop {
            let sample = sampled.recv().await.unwrap();
            if sample.close_reason.is_some() {
                break sample;
            }
        };
        let reason = sample.close_reason.unwrap();
        assert!(
            reason.contains("code 3") && reason.contains("too slow"),
            "{reason}"
        );
        // The sample joins to the handle that owns the connection.
        assert_eq!(sample.stable_id, inbound_id);
        assert!(!sample.outbound, "the server accepted this connection");
        drop(conn);
    })
    .await
    .unwrap();
}

/// The smallest windows `QuicConfig` accepts, so a few writes reach flow control.
fn small_windows() -> QuicConfig {
    QuicConfig {
        stream_receive_window_bytes: 64 * 1024,
        receive_window_bytes: Some(128 * 1024),
        send_window_bytes: 64 * 1024,
        ..test_config()
    }
}

/// DRV-5: a read cancelled after its request left keeps the reply, even when
/// the reply already carries data.
#[tokio::test]
async fn cancelled_read_keeps_a_reply_that_carries_data() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(64).await;
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let (mut peer_send, _peer_recv) = inbound.accept_bi().await.unwrap();
        peer_send.write_all(b"hello").await.unwrap();
        peer_send.finish().unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut buf = [0u8; 16];
        // One poll sends the request; dropping the future cancels the wait.
        assert!(futures::FutureExt::now_or_never(recv.read(&mut buf)).is_none());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(recv.read_to_end(16).await.unwrap(), b"hello");
    })
    .await
    .unwrap();
}

/// DRV-4 and OBS-12: a write waits once more than 64 KiB is queued, and the
/// driver reports the queued bytes and the time spent blocked.
#[tokio::test]
async fn write_ahead_is_bounded_and_reported() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, _inbound) = held_pair_with(&small_windows(), 64).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(500),
                send.write_all(&vec![0; 1 << 20])
            )
            .await
            .is_err(),
            "1 MiB can't pass a 64 KiB window plus 64 KiB of write-ahead"
        );
        let stats = conn.stats().await.unwrap();
        assert!(stats.driver.queued_send_bytes >= 512 * 1024, "{stats:?}");
        assert!(stats.driver.send_blocked > Duration::ZERO, "{stats:?}");
    })
    .await
    .unwrap();
}

/// DRV-4: each stream sets its own write-ahead, up to 256 KiB. A write the
/// peer's window can't take waits at the default and returns at once on a
/// stream that raised it.
#[tokio::test]
async fn write_ahead_is_set_per_stream() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, _inbound) = held_pair_with(&small_windows(), 64).await;
        let part = vec![0; 100 * 1024];
        let (mut default, _recv) = conn.open_bi().await.unwrap();
        assert_eq!(default.write_ahead(), crate::WRITE_AHEAD_BYTES);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), default.write_all(&part))
                .await
                .is_err(),
            "100 KiB past a 64 KiB window waits at the default write-ahead"
        );
        let (mut raised, _recv) = conn.open_bi().await.unwrap();
        raised.set_write_ahead(usize::MAX);
        assert_eq!(raised.write_ahead(), crate::MAX_WRITE_AHEAD_BYTES);
        tokio::time::timeout(Duration::from_millis(200), raised.write_all(&part))
            .await
            .expect("a raised write-ahead holds 100 KiB without waiting")
            .unwrap();
    })
    .await
    .unwrap();
}

/// DRV-4: an earlier write's failure surfaces on the next write, even if the
/// call that waited for it was cancelled.
#[tokio::test]
async fn earlier_write_error_surfaces_after_a_cancelled_wait() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair_with(&small_windows(), 64).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let (_peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        assert!(tokio::time::timeout(
            Duration::from_millis(300),
            send.write_all(&vec![0; 1 << 20])
        )
        .await
        .is_err());
        peer_recv.stop(VarInt::from_u32(9)).unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            send.write_all(b"y").await,
            Err(crate::WriteError::Stopped(VarInt::from_u32(9)))
        );
    })
    .await
    .unwrap();
}

/// A write blocked on flow control fails with the peer's code when the peer
/// stops the stream; it doesn't wait forever.
#[tokio::test]
async fn blocked_write_fails_when_the_peer_stops() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair_with(&small_windows(), 64).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let (_peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        let writer = tokio::spawn(async move { send.write_all(&vec![0; 1 << 20]).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        peer_recv.stop(VarInt::from_u32(9)).unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), writer)
                .await
                .expect("a stopped stream fails its blocked write")
                .unwrap(),
            Err(crate::WriteError::Stopped(VarInt::from_u32(9)))
        );
    })
    .await
    .unwrap();
}

/// API-5, DRV-9: `stopped` resolves with the peer's code while the writer
/// writes nothing, a stop before accept resolves it at once, a dropped
/// handle's waiter stays pending, and a closed connection resolves every
/// waiter with the close reason.
#[tokio::test]
async fn stopped_resolves_on_the_peer_stop_and_on_close() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(64).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let (_peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        let mut stopped = Box::pin(send.stopped());
        assert!(futures::poll!(&mut stopped).is_pending());
        peer_recv.stop(VarInt::from_u32(9)).unwrap();
        assert_eq!(stopped.await, Ok(VarInt::from_u32(9)));

        // The peer stops a stream this node hasn't accepted yet.
        let (mut peer_send, mut peer_recv) = inbound.open_bi().await.unwrap();
        peer_send.write_all(b"x").await.unwrap();
        peer_recv.stop(VarInt::from_u32(11)).unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        let (accepted, _accepted_recv) = conn.accept_bi().await.unwrap();
        assert_eq!(accepted.stopped().await, Ok(VarInt::from_u32(11)));

        // A dropped handle's waiter resolves only at the close.
        let (dropped, _dropped_recv) = conn.open_bi().await.unwrap();
        let mut orphaned = Box::pin(dropped.stopped());
        drop(dropped);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(futures::poll!(&mut orphaned).is_pending());

        let (live, _live_recv) = conn.open_bi().await.unwrap();
        let stopped = live.stopped();
        conn.close(VarInt::from_u32(0), b"done");
        assert_eq!(stopped.await, Err(crate::ConnectionError::LocallyClosed));
        assert_eq!(orphaned.await, Err(crate::ConnectionError::LocallyClosed));
    })
    .await
    .unwrap();
}

/// `finish` after writes that wait on flow control finishes after them.
#[tokio::test]
async fn finish_waits_for_writes_queued_behind_flow_control() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair_with(&small_windows(), 64).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(&vec![1; 64 * 1024]).await.unwrap();
        send.write_all(b"tail").await.unwrap();
        send.finish().unwrap();
        let (_peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        let data = tokio::time::timeout(Duration::from_secs(5), peer_recv.read_to_end(1 << 20))
            .await
            .expect("the stream finishes")
            .unwrap();
        assert_eq!(data.len(), 64 * 1024 + 4);
        assert!(data.ends_with(b"tail"));
    })
    .await
    .unwrap();
}

/// Dropping a `SendStream` finishes it; dropping a `RecvStream` stops it.
#[tokio::test]
async fn dropped_stream_halves_finish_and_stop() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(64).await;
        let (mut send, recv) = conn.open_bi().await.unwrap();
        send.write_all(b"bye").await.unwrap();
        drop(send);
        drop(recv);
        let (mut peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        let data = tokio::time::timeout(Duration::from_secs(5), peer_recv.read_to_end(16))
            .await
            .expect("dropping the send half finishes the stream")
            .unwrap();
        assert_eq!(data, b"bye");
        let stopped =
            tokio::time::timeout(Duration::from_secs(5), write_until_error(&mut peer_send))
                .await
                .expect("dropping the receive half stops the stream");
        assert_eq!(stopped, crate::WriteError::Stopped(VarInt::from_u32(0)));
    })
    .await
    .unwrap();
}

/// `reset` and `stop` reach the peer with their codes.
#[tokio::test]
async fn reset_and_stop_carry_their_codes_to_the_peer() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(64).await;
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        let (mut peer_send, mut peer_recv) = inbound.accept_bi().await.unwrap();
        send.reset(VarInt::from_u32(7)).unwrap();
        assert_eq!(
            peer_recv.read_to_end(16).await,
            Err(crate::ReadToEndError::Read(crate::ReadError::Reset(
                VarInt::from_u32(7)
            )))
        );
        recv.stop(VarInt::from_u32(9)).unwrap();
        let stopped = write_until_error(&mut peer_send).await;
        assert_eq!(stopped, crate::WriteError::Stopped(VarInt::from_u32(9)));
    })
    .await
    .unwrap();
}

/// ADM-3 rule 3, deterministic: one stalled handshake from 127.0.0.1 fills
/// `max_pending_per_ip = 1`, so the next attempt from that IP is refused.
#[tokio::test]
async fn max_pending_per_ip_refuses_the_second_handshake() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let config = QuicConfig {
            max_pending_per_ip: Some(1),
            ..test_config()
        };
        let server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let _stalled = stalled_handshake(&server);
        wait_for_attempts(&server, 1).await;
        let client = client();
        assert!(matches!(
            client.connect(server.addr(), &[ALPN]).await,
            Err(ConnectError::Refused)
        ));
        assert_eq!(server.seen.lock().unwrap()[1].pending_from_ip, 1);
    })
    .await
    .unwrap();
}

/// ADM-11: once every connection drained, shutdown doesn't wait out the
/// 3 s drain bound.
#[tokio::test]
async fn drained_connections_leave_the_table() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        conn.close(VarInt::from_u32(0), b"done");
        inbound.closed().await;
        drop(inbound);
        // Draining lasts three PTOs. A loaded host measures a long RTT, so
        // the test waits for the slot to free instead of a fixed time.
        while server.endpoint.connection_count() + server.endpoint.closing_connection_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let started = std::time::Instant::now();
        server.endpoint.shutdown().await;
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "{:?}",
            started.elapsed()
        );
    })
    .await
    .unwrap();
}

/// DIAL-3: a later attempt starts only after the stagger, so a fast first
/// address keeps the second from seeing any packet.
#[tokio::test]
async fn staggered_dial_skips_later_addresses_after_a_fast_win() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let config = QuicConfig {
            dial_stagger_ms: 1_000,
            ..test_config()
        };
        let server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let decoy = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        decoy.set_nonblocking(true).unwrap();
        let client = QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &config).unwrap();
        let mut direct = server.endpoint.local_addrs();
        direct.push(decoy.local_addr().unwrap());
        client
            .connect(
                NodeAddr::with_addrs(server.endpoint.local_id(), direct),
                &[ALPN],
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            decoy.recv_from(&mut [0u8; 2048]).is_err(),
            "no Initial reached the decoy"
        );
    })
    .await
    .unwrap();
}

/// OBS-12: the driver's counters agree with quinn-proto's UDP stats.
#[tokio::test]
async fn driver_send_counters_match_quinn_proto() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let payload = vec![3u8; 2 * 1024 * 1024];
        assert_eq!(echo(&conn, &payload).await, payload);
        let stats = conn.stats().await.unwrap();
        assert_eq!(
            stats.driver.transmits, stats.connection.udp_tx.ios,
            "{stats:?}"
        );
        assert_eq!(
            stats.driver.datagrams_sent, stats.connection.udp_tx.datagrams,
            "{stats:?}"
        );
    })
    .await
    .unwrap();
}

/// How an [`Impostor`] signs a handshake message.
type ImpostorSign = Arc<dyn Fn(&[u8]) -> Vec<u8> + Send + Sync>;

/// A key that presents a victim's credential and signs under the composite
/// scheme however its `sign` says.
#[derive(Clone)]
struct Impostor(ImpostorSign);

impl std::fmt::Debug for Impostor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Impostor")
    }
}

impl rustls::sign::SigningKey for Impostor {
    fn choose_scheme(
        &self,
        offered: &[rustls::SignatureScheme],
    ) -> Option<Box<dyn rustls::sign::Signer>> {
        offered
            .contains(&crate::composite::COMPOSITE_SCHEME)
            .then(|| Box::new(self.clone()) as Box<dyn rustls::sign::Signer>)
    }

    fn algorithm(&self) -> rustls::SignatureAlgorithm {
        rustls::SignatureAlgorithm::Unknown(0x65)
    }
}

impl rustls::sign::Signer for Impostor {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>, rustls::Error> {
        Ok((self.0)(message))
    }

    fn scheme(&self) -> rustls::SignatureScheme {
        crate::composite::COMPOSITE_SCHEME
    }
}

#[derive(Debug)]
struct ImpostorResolver(Arc<rustls::sign::CertifiedKey>);

impl rustls::client::ResolvesClientCert for ImpostorResolver {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[rustls::SignatureScheme],
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(self.0.clone())
    }

    fn only_raw_public_keys(&self) -> bool {
        true
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Dials `server` presenting `victim`'s credential and signing with `sign`.
async fn dial_as(
    server: &Server,
    victim: &NodeSecretKey,
    sign: impl Fn(&[u8]) -> Vec<u8> + Send + Sync + 'static,
) -> Result<(), ConnectError> {
    let cert = rustls_pki_types::CertificateDer::from(victim.credential().to_spki().to_vec());
    let key = Arc::new(rustls::sign::CertifiedKey::new(
        vec![cert],
        Arc::new(Impostor(Arc::new(sign))),
    ));
    let mut crypto =
        raw_client_builder(server).with_client_cert_resolver(Arc::new(ImpostorResolver(key)));
    crypto.alpn_protocols = vec![ALPN.to_vec()];
    dial_raw(server, crypto).await
}

/// Checks that the dial fails and the listener finishes admission without a handoff.
async fn assert_dial_refused(
    server: &mut Server,
    victim: &NodeSecretKey,
    sign: impl Fn(&[u8]) -> Vec<u8> + Send + Sync + 'static,
) {
    let finished = server.returned.finished.load(Ordering::Relaxed);
    assert!(dial_as(server, victim, sign).await.is_err());
    while server.returned.finished.load(Ordering::Relaxed) == finished {
        tokio::task::yield_now().await;
    }
    assert!(matches!(
        server.handled.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

/// TLS-4, TLS-8, SEC-2: a client that presents another node's credential
/// without both of its secrets is refused, so `remote_id()` can't name the
/// victim. Each half of the composite is checked on its own: a signature
/// with either half from another key, or one byte short, fails. The control
/// dial, signed with the victim's own keys, shows the refusals come from
/// the signature.
#[tokio::test]
async fn client_presenting_a_key_it_cannot_sign_for_is_refused() {
    let counters = Counters::default();
    let _recording = metrics::set_default_local_recorder(&counters);
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let victim = Arc::new(NodeSecretKey::generate());
        let other = Arc::new(NodeSecretKey::generate());
        const ED25519: usize = 64;

        let o = other.clone();
        let foreign_both = move |m: &[u8]| o.sign_composite(m, [1; 32]).unwrap();
        let (v2, o2) = (victim.clone(), other.clone());
        let foreign_ml_dsa = move |m: &[u8]| {
            let mut signature = v2.sign(m).to_vec();
            signature.extend_from_slice(&o2.sign_composite(m, [1; 32]).unwrap()[ED25519..]);
            signature
        };
        let (v3, o3) = (victim.clone(), other.clone());
        let foreign_ed25519 = move |m: &[u8]| {
            let mut signature = o3.sign(m).to_vec();
            signature.extend_from_slice(&v3.sign_composite(m, [1; 32]).unwrap()[ED25519..]);
            signature
        };
        let v4 = victim.clone();
        let truncated = move |m: &[u8]| {
            let mut signature = v4.sign_composite(m, [1; 32]).unwrap();
            signature.pop();
            signature
        };

        assert_dial_refused(&mut server, &victim, foreign_both).await;
        assert_dial_refused(&mut server, &victim, foreign_ml_dsa).await;
        assert_dial_refused(&mut server, &victim, foreign_ed25519).await;
        assert_dial_refused(&mut server, &victim, truncated).await;

        // Both endpoints run on this thread. On each refused dial, only the
        // client verified its peer's signature.
        assert_verified_signatures("after four refused dials", &counters, 4);

        let v5 = victim.clone();
        dial_as(&server, &victim, move |m| {
            v5.sign_composite(m, [1; 32]).unwrap()
        })
        .await
        .unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(inbound.remote_id(), victim.public());
        // On the successful dial both endpoints verified their peer.
        assert_verified_signatures("after the successful dial", &counters, 6);
    })
    .await
    .unwrap();
}

/// Writes 1 KiB chunks until a write fails, and returns that error.
///
/// Gives up after 16 MiB, so a driver that never blocks or fails a write
/// fails the test instead of growing without bound.
async fn write_until_error(send: &mut crate::SendStream) -> crate::WriteError {
    for _ in 0..16 * 1024 {
        if let Err(error) = send.write_all(&[0; 1024]).await {
            return error;
        }
    }
    panic!("16 MiB of writes never failed");
}

/// SOCK-6, G7: a send that hits `WouldBlock` is kept and sent later, so the
/// sender loses no packet. The hook only touches the client's socket.
#[tokio::test]
async fn hooktest_would_block_sends_are_kept() {
    use std::sync::atomic::Ordering;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        crate::socket::test_hooks::SEND_WOULD_BLOCK.store(200, Ordering::Relaxed);
        crate::socket::test_hooks::SEND_WOULD_BLOCK_PORT
            .store(client.local_addrs()[0].port(), Ordering::Relaxed);
        let payload = vec![7u8; 1 << 20];
        assert_eq!(echo(&conn, &payload).await, payload);
        assert_eq!(
            crate::socket::test_hooks::SEND_WOULD_BLOCK.load(Ordering::Relaxed),
            0
        );
        // The driver counts a transmit once the socket takes it, and
        // quinn-proto counts it when it builds it. A dropped blocked transmit
        // would leave the driver behind for good. (Packet loss can't show
        // this: loopback drops packets on a loaded host.)
        let caught_up = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let stats = conn.stats().await.unwrap();
                if stats.driver.transmits == stats.connection.udp_tx.ios {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(caught_up.is_ok(), "{:?}", conn.stats().await.unwrap());
        drop(inbound);
    })
    .await
    .unwrap();
}

/// SOCK-9: the first fatal receive error rebinds the socket on the same port
/// and connections keep working; a second within 60 s stops the endpoint.
#[tokio::test]
async fn hooktest_socket_failure_rebinds_once_then_stops() {
    use std::sync::atomic::Ordering;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut server = server();
        let port = server.endpoint.local_addrs()[0].port();
        let client = client();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let _inbound = server.handled.recv().await.unwrap();
        crate::socket::test_hooks::RECV_FAIL_PORT.store(port, Ordering::Relaxed);
        assert_eq!(echo(&conn, b"one").await, b"one");
        while server.endpoint.socket_stats()[0].rebinds == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.endpoint.local_addrs()[0].port(), port);
        assert_eq!(echo(&conn, b"two").await, b"two");

        crate::socket::test_hooks::RECV_FAIL_PORT.store(port, Ordering::Relaxed);
        // Traffic makes the server read and hit the second failure.
        if let Ok((mut send, _recv)) = conn.open_bi().await {
            let _ = send.write_all(b"three").await;
            let _ = send.finish();
        }
        let reason = tokio::time::timeout(Duration::from_secs(10), conn.closed())
            .await
            .expect("a second failure within 60 s stops the endpoint");
        assert!(
            matches!(&reason, ConnectionError::ApplicationClosed(close) if close.error_code == VarInt::from_u32(0)),
            "{reason:?}"
        );
        assert_eq!(server.endpoint.socket_stats()[0].rebinds, 1);
    })
    .await
    .unwrap();
}

/// Records the endpoint's pending-handshake count when `handle` runs.
struct PendingProbe {
    pending: crate::endpoint::PendingTable,
    seen: mpsc::UnboundedSender<usize>,
}

impl Acceptor for PendingProbe {
    fn admit(&self, _incoming: &IncomingInfo) -> Admit {
        Admit::Accept
    }

    fn alpns(&self) -> Vec<Vec<u8>> {
        vec![ALPN.to_vec()]
    }

    fn handle(&self, conn: Conn) -> BoxFuture<'static, ()> {
        let _ = self.seen.send(self.pending.total());
        Box::pin(async move {
            conn.closed().await;
        })
    }
}

/// ADM-7: `handle` runs while the attempt still counts as pending, so an
/// acceptor can take over the accounting with no window in which the IP
/// counts nowhere.
#[tokio::test]
async fn handle_runs_before_the_pending_count_drops() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server =
            QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &test_config()).unwrap();
        let (seen, mut pending_at_handle) = mpsc::unbounded_channel();
        server
            .serve(PendingProbe {
                pending: server.shared().pending.clone(),
                seen,
            })
            .unwrap();
        let client = client();
        let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());
        let _conn = client.connect(addr, &[ALPN]).await.unwrap();
        assert_eq!(pending_at_handle.recv().await, Some(1));
    })
    .await
    .unwrap();
}

/// Counts every pending handshake under `group`, and records what `admit`
/// sees and, when `handle` runs, the pending count under the group, under the
/// raw source IP and in total.
struct GroupProbe {
    pending: crate::endpoint::PendingTable,
    group: IpAddr,
    admitted: Arc<Mutex<Vec<IncomingInfo>>>,
    handled: mpsc::UnboundedSender<(usize, usize, usize)>,
}

impl Acceptor for GroupProbe {
    fn admit(&self, incoming: &IncomingInfo) -> Admit {
        self.admitted.lock().unwrap().push(*incoming);
        Admit::Accept
    }

    fn alpns(&self) -> Vec<Vec<u8>> {
        vec![ALPN.to_vec()]
    }

    fn handle(&self, conn: Conn) -> BoxFuture<'static, ()> {
        let source = conn.admitted_ip();
        let _ = self.handled.send((
            self.pending.for_ip(self.group),
            self.pending.for_ip(source),
            self.pending.total(),
        ));
        Box::pin(async move {
            conn.closed().await;
        })
    }

    fn pending_group(&self, _ip: IpAddr) -> IpAddr {
        self.group
    }
}

/// ADM-7: the endpoint counts an attempt's pending handshake under the group
/// `Acceptor::pending_group` returns, and reports that group's count to the
/// next attempt's `admit` as `pending_from_ip`. Using the raw source IP for
/// either the count or the lookup would report zero.
#[tokio::test]
async fn pending_handshakes_count_under_the_acceptor_group() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server =
            QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &test_config()).unwrap();
        let group = IpAddr::from([192, 0, 2, 1]);
        let admitted = Arc::new(Mutex::new(Vec::new()));
        let (handled, mut counts_at_handle) = mpsc::unbounded_channel();
        server
            .serve(GroupProbe {
                pending: server.shared().pending.clone(),
                group,
                admitted: admitted.clone(),
                handled,
            })
            .unwrap();
        let _stalled = stalled_handshake_to(&server);
        while admitted.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let client = client();
        let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());
        let _conn = client.connect(addr, &[ALPN]).await.unwrap();
        let seen = admitted.lock().unwrap().clone();
        assert_eq!(seen[0].pending_from_ip, 0);
        assert_eq!(seen[1].pending_from_ip, 1);
        assert_eq!(counts_at_handle.recv().await, Some((2, 0, 2)));
    })
    .await
    .unwrap();
}

// The three stream-lifecycle regressions from the PR 1354 audit
// (art/inbox/iroh-deps/quinn-re-write), with a one-stream limit so a lost
// stream shows up as a stall.

/// DRV-10: an `open_bi` cancelled after its reply was sent hands the stream
/// to the next call.
#[tokio::test]
async fn cancel_after_open_reply_preserves_stream_capacity() {
    let (_server, _client, outbound, _inbound) = held_pair(1).await;
    let mut opening = Box::pin(outbound.open_bi());
    assert!(futures::poll!(&mut opening).is_pending());
    // Stats follows OpenBi in the command queue, so its reply was sent.
    outbound.stats().await.unwrap();
    drop(opening);
    tokio::time::timeout(Duration::from_secs(2), outbound.open_bi())
        .await
        .expect("cancelling an undelivered stream must preserve its capacity")
        .unwrap();
}

/// DRV-10: an `accept_bi` cancelled after its reply was sent hands the
/// stream, with its data, to the next call.
#[tokio::test]
async fn cancel_after_accept_reply_preserves_incoming_stream() {
    let (_server, _client, outbound, inbound) = held_pair(1).await;
    let mut accepting = Box::pin(inbound.accept_bi());
    assert!(futures::poll!(&mut accepting).is_pending());
    let (mut send, _recv) = outbound.open_bi().await.unwrap();
    send.write_all(b"x").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while inbound.stats().await.unwrap().connection.frame_rx.stream == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The driver handles stream events before it answers the next Stats.
    inbound.stats().await.unwrap();
    drop(accepting);
    let (_send, mut recv) = tokio::time::timeout(Duration::from_secs(2), inbound.accept_bi())
        .await
        .expect("cancelling an undelivered accept must preserve the stream")
        .unwrap();
    let data = tokio::time::timeout(Duration::from_secs(2), recv.read_chunk(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(data.as_deref(), Some(&b"x"[..]));
}

/// DRV-9: dropping a sender after the peer stopped it sends RESET_STREAM.
#[tokio::test]
async fn stopped_send_resets_when_dropped() {
    let (_server, _client, outbound, inbound) = held_pair(1).await;
    let (mut send, _recv) = outbound.open_bi().await.unwrap();
    send.write_all(b"x").await.unwrap();
    let (_reply, mut received) = inbound.accept_bi().await.unwrap();
    received.stop(VarInt::from_u32(7)).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while outbound
            .stats()
            .await
            .unwrap()
            .connection
            .frame_rx
            .stop_sending
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(send);
    outbound.stats().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while inbound
            .stats()
            .await
            .unwrap()
            .connection
            .frame_rx
            .reset_stream
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping a stopped sender must send RESET_STREAM");
}

/// DRV-4: a read takes at most what it asked for out of quinn-proto, so a
/// header read leaves the body under the peer's flow control.
#[tokio::test]
async fn a_header_read_takes_only_the_header_from_quinn() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(8).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(&[5; 100_000]).await.unwrap();
        send.finish().unwrap();
        let (_send, mut recv) = inbound.accept_bi().await.unwrap();
        // Wait until the whole body sits in quinn-proto.
        while inbound.stats().await.unwrap().connection.udp_rx.bytes < 100_000 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut header = [0; 8];
        recv.read_exact(&mut header).await.unwrap();
        tokio::time::sleep(crate::LOAD_INTERVAL * 4).await;
        let delivered = inbound.load().delivered_bytes;
        // usize fits in u64 on supported targets.
        assert!(
            (8..=crate::stream::READ_AHEAD_BYTES as u64).contains(&delivered),
            "{delivered}"
        );
        assert!(recv.read_chunk(usize::MAX).await.unwrap().is_some());
    })
    .await
    .unwrap();
}

/// DRV-6: a 64 KiB run of small frames, such as BPv1 `Have`s or a part's
/// tail, comes from one request. The first frame's read takes the whole run
/// out of quinn-proto, and the frames behind it need nothing more.
#[tokio::test]
async fn a_run_of_small_frames_costs_one_read_request() {
    const FRAME: usize = 64;
    const RUN: usize = 64 * 1024;
    tokio::time::timeout(TEST_TIMEOUT, async {
        let (_server, _client, conn, inbound) = held_pair(8).await;
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        send.write_all(&[9; 2 * RUN]).await.unwrap();
        let (_send, mut recv) = inbound.accept_bi().await.unwrap();
        // usize fits in u64 on supported targets.
        while inbound.stats().await.unwrap().connection.udp_rx.bytes < 2 * RUN as u64 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut frame = [0; FRAME];
        recv.read_exact(&mut frame).await.unwrap();
        tokio::time::sleep(crate::LOAD_INTERVAL * 4).await;
        // usize fits in u64 on supported targets.
        assert_eq!(inbound.load().delivered_bytes, RUN as u64);
        for _ in 1..RUN / FRAME {
            recv.read_exact(&mut frame).await.unwrap();
        }
        tokio::time::sleep(crate::LOAD_INTERVAL * 4).await;
        assert_eq!(inbound.load().delivered_bytes, RUN as u64);
    })
    .await
    .unwrap();
}

/// Takes the first stream's data and then rejects the connection, the way
/// Zakura closes a peer that fails its control handshake.
struct ChurnAcceptor;

impl Acceptor for ChurnAcceptor {
    fn admit(&self, _incoming: &IncomingInfo) -> Admit {
        Admit::Accept
    }

    fn alpns(&self) -> Vec<Vec<u8>> {
        vec![ALPN.to_vec()]
    }

    fn handle(&self, conn: Conn) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let _ = tokio::time::timeout(Duration::from_millis(50), conn.accept_bi()).await;
            conn.close(VarInt::from_u32(0), b"control handshake");
        })
    }
}

/// ADM-12, ADM-13: peers that fill a stream, get rejected and reconnect at
/// once never make the endpoint hold more live connections than its inbound
/// cap or more closed ones than its closing allowance, and every slot comes
/// back once they stop.
#[tokio::test]
async fn churned_connections_stay_within_both_allowances() {
    const CAP: usize = 6;
    const RESERVE: usize = 2;
    const CLOSING: usize = 3;
    let (peak_live, peak_closing) = churn(QuicBindConfig {
        max_connections: CAP,
        dial_reserve: RESERVE,
        max_closing_connections: CLOSING,
        ..loopback()
    })
    .await;
    // Inbound attempts stop short of the dial reserve.
    assert!((1..=CAP - RESERVE).contains(&peak_live), "{peak_live}");
    assert!(peak_closing <= CLOSING);
}

/// ADM-12: an acceptor that closes each connection right after its TLS
/// handshake, as Zakura does for a bad control hello, frees its own
/// accounting while the connection is still live. The inbound cap keeps
/// counting those connections until they close, so the churn stays within it
/// even with room left below the dial reserve.
#[tokio::test]
async fn churned_connections_stay_within_the_inbound_cap() {
    const INBOUND: usize = 3;
    let (peak_live, _) = churn(QuicBindConfig {
        max_connections: 12,
        dial_reserve: 1,
        max_inbound_connections: Some(INBOUND),
        max_closing_connections: 24,
        ..loopback()
    })
    .await;
    assert!((1..=INBOUND).contains(&peak_live), "{peak_live}");
}

/// Runs twelve peers that each connect eight times to a [`ChurnAcceptor`]
/// bound with `bind`, waits until every slot frees, and returns the most live
/// and closing connections the server held.
async fn churn(bind: QuicBindConfig) -> (usize, usize) {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = QuicEndpoint::bind(NodeSecretKey::generate(), &bind, &test_config()).unwrap();
        server.serve(ChurnAcceptor).unwrap();
        let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());

        let stop = Arc::new(AtomicBool::new(false));
        let peaks = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
        let sampler = {
            let (server, stop, peaks) = (server.clone(), stop.clone(), peaks.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    peaks
                        .0
                        .fetch_max(server.connection_count(), Ordering::Relaxed);
                    peaks
                        .1
                        .fetch_max(server.closing_connection_count(), Ordering::Relaxed);
                    tokio::task::yield_now().await;
                }
            })
        };

        let mut churners = Vec::new();
        for _ in 0..12 {
            let addr = addr.clone();
            churners.push(tokio::spawn(async move {
                let client = client();
                for _ in 0..8 {
                    if let Ok(conn) = client.connect(addr.clone(), &[ALPN]).await {
                        if let Ok((mut send, _recv)) = conn.open_bi().await {
                            let _ = send.write_all(&[7; 256 * 1024]).await;
                        }
                        conn.closed().await;
                    }
                }
            }));
        }
        for churner in churners {
            churner.await.unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        sampler.await.unwrap();

        // A later Initial can be admitted after the start of its hello was
        // refused. That slot waits for its handshake deadline before draining.
        let drain_timeout = test_config().handshake_timeout().unwrap() + Duration::from_secs(5);
        tokio::time::timeout(drain_timeout, async {
            while server.connection_count() + server.closing_connection_count() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("every slot frees once its connection drains");
        (
            peaks.0.load(Ordering::Relaxed),
            peaks.1.load(Ordering::Relaxed),
        )
    })
    .await
    .unwrap()
}

/// ADM-12: inbound connections can't take the dial reserve, and a dial at the
/// cap fails locally.
#[tokio::test]
async fn the_dial_reserve_keeps_dials_open_while_inbound_is_full() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let bind = QuicBindConfig {
            max_connections: 2,
            dial_reserve: 1,
            ..loopback()
        };
        let mut node = server_with(&test_config(), &bind, &[ALPN], |_| Admit::Accept);
        let first = client();
        let _held = first.connect(node.addr(), &[ALPN]).await.unwrap();
        node.handled.recv().await.unwrap();
        assert_eq!(node.endpoint.connection_count(), 1);

        let second = client();
        assert!(matches!(
            second.connect(node.addr(), &[ALPN]).await,
            Err(ConnectError::Refused)
        ));

        let peer = server();
        assert!(node.endpoint.has_dial_capacity());
        let _dialed = node.endpoint.connect(peer.addr(), &[ALPN]).await.unwrap();
        assert_eq!(node.endpoint.connection_count(), 2);
        assert!(!node.endpoint.has_dial_capacity());
        assert!(matches!(
            node.endpoint.connect(peer.addr(), &[ALPN]).await,
            Err(ConnectError::ConnectionLimit)
        ));
    })
    .await
    .unwrap();
}

/// ADM-12: a dial claims a slot for every address before its first attempt,
/// so with room for fewer right now it fails before the peer sees anything. A
/// cap hit partway would mix a local limit with the peer's real results.
#[tokio::test]
async fn a_dial_without_a_slot_for_every_address_contacts_no_one() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let other = server();
        let server = server();
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = NodeAddr::with_addrs(
            server.endpoint.local_id(),
            vec![
                server.endpoint.local_addrs()[0],
                silent.local_addr().unwrap(),
            ],
        );

        // Two slots, one held by a connection to another peer.
        let two_slots = QuicBindConfig {
            max_connections: 2,
            ..loopback()
        };
        let client =
            QuicEndpoint::bind(NodeSecretKey::generate(), &two_slots, &test_config()).unwrap();
        let held = client.connect(other.addr(), &[ALPN]).await.unwrap();
        assert!(matches!(
            client.connect(addr.clone(), &[ALPN]).await,
            Err(ConnectError::ConnectionLimit)
        ));
        assert_eq!(client.connection_count(), 1);
        // The first address would have answered at once; give it time to show.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(server.seen.lock().unwrap().is_empty());

        // Once the slot frees, the same dial connects.
        drop(held);
        while client.connection_count() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        client.connect(addr, &[ALPN]).await.unwrap();
    })
    .await
    .unwrap();
}

/// ADM-12: an endpoint with no connection slot could neither dial nor
/// accept, so `bind` refuses it.
#[tokio::test]
async fn bind_refuses_a_zero_connection_cap() {
    let bind = QuicBindConfig {
        max_connections: 0,
        ..loopback()
    };
    assert!(matches!(
        QuicEndpoint::bind(NodeSecretKey::generate(), &bind, &test_config()),
        Err(crate::BindError::NoConnectionSlots)
    ));
}

/// ADM-12: a dial tries at most as many addresses as the table can ever
/// hold, so a record with more addresses than slots still dials instead of
/// failing with `ConnectionLimit` forever.
#[tokio::test]
async fn a_dial_tries_no_more_addresses_than_the_table_holds() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let server = server();
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = NodeAddr::with_addrs(
            server.endpoint.local_id(),
            vec![
                server.endpoint.local_addrs()[0],
                silent.local_addr().unwrap(),
            ],
        );
        let one_slot = QuicBindConfig {
            max_connections: 1,
            ..loopback()
        };
        let client =
            QuicEndpoint::bind(NodeSecretKey::generate(), &one_slot, &test_config()).unwrap();
        client.connect(addr, &[ALPN]).await.unwrap();
    })
    .await
    .unwrap();
}

/// A UDP relay that delays every datagram by `delay` in each direction.
struct DelayRelay {
    addr: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for DelayRelay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Starts a relay to `server` that adds `delay` each way.
async fn delay_relay(server: SocketAddr, delay: Duration) -> DelayRelay {
    let front = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let back = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let addr = front.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut client = None;
        let (mut up, mut down) = (vec![0; 65_536], vec![0; 65_536]);
        loop {
            let (data, to, socket) = tokio::select! {
                Ok((len, from)) = front.recv_from(&mut up) => {
                    client = Some(from);
                    (up[..len].to_vec(), server, back.clone())
                }
                Ok((len, _)) = back.recv_from(&mut down) => {
                    let Some(client) = client else { continue };
                    (down[..len].to_vec(), client, front.clone())
                }
            };
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = socket.send_to(&data, to).await;
            });
        }
    });
    DelayRelay { addr, task }
}

/// Connects to `server` through a relay that makes three PTOs last longer
/// than `bound`, so a closed connection visibly stays in its table, and
/// returns the server's side of the connection.
async fn slow_closing_conn(
    server: &mut Server,
    client: &QuicEndpoint,
    bound: Duration,
) -> (DelayRelay, Conn, Conn) {
    let relay = delay_relay(server.endpoint.local_addrs()[0], Duration::from_millis(750)).await;
    let via_relay = NodeAddr::with_addrs(server.endpoint.local_id(), vec![relay.addr]);
    let conn = client.connect(via_relay, &[ALPN]).await.unwrap();
    let inbound = server.handled.recv().await.unwrap();
    let rtt = inbound.stats().await.unwrap().connection.path.rtt;
    assert!(rtt * 3 > bound, "{rtt:?}");
    (relay, conn, inbound)
}

/// ADM-13: a closed connection still draining moves to the closing allowance,
/// so a new inbound peer gets the live slot it held.
#[tokio::test]
async fn a_draining_connection_does_not_block_inbound() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let bind = QuicBindConfig {
            max_connections: 1,
            max_closing_connections: 4,
            ..loopback()
        };
        let mut server = server_with(&test_config(), &bind, &[ALPN], |_| Admit::Accept);
        let slow = client();
        let (_relay, _conn, inbound) =
            slow_closing_conn(&mut server, &slow, Duration::from_secs(4)).await;
        assert_eq!(server.endpoint.connection_count(), 1);

        inbound.close(VarInt::from_u32(0), b"done");
        while server.endpoint.closing_connection_count() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(server.endpoint.connection_count(), 0);

        let fresh = client();
        fresh.connect(server.addr(), &[ALPN]).await.unwrap();
        // The first connection is still draining.
        assert_eq!(server.endpoint.closing_connection_count(), 1);
    })
    .await
    .unwrap();
}

/// ADM-13: when the closing allowance is full, a connection that closes drops
/// its state at once instead of draining.
#[tokio::test]
async fn a_full_closing_allowance_drops_state_at_once() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let bind = QuicBindConfig {
            max_closing_connections: 0,
            ..loopback()
        };
        let mut server = server_with(&test_config(), &bind, &[ALPN], |_| Admit::Accept);
        let slow = client();
        let bound = Duration::from_secs(1);
        let (_relay, _conn, inbound) = slow_closing_conn(&mut server, &slow, bound).await;

        inbound.close(VarInt::from_u32(0), b"done");
        tokio::time::timeout(bound, async {
            while server.endpoint.connection_count() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the connection skips its drain");
        assert_eq!(server.endpoint.closing_connection_count(), 0);
    })
    .await
    .unwrap();
}

/// Silent multi-address discovery attempts leave a live slot for an inbound
/// peer, while maintained dials can still use the transport's dial reserve.
#[tokio::test]
async fn discovery_dials_leave_room_for_an_inbound_peer() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        let bind = QuicBindConfig {
            max_connections: 6,
            dial_reserve: 2,
            ..loopback()
        };
        let mut config = test_config();
        config.handshake_timeout_secs = Some(10);
        let mut node = server_with(&config, &bind, &[ALPN], |_| Admit::Accept);
        let peer = server();
        let _maintained = node.endpoint.connect(peer.addr(), &[ALPN]).await.unwrap();

        let silent: Vec<_> = (0..2)
            .map(|_| std::net::UdpSocket::bind("127.0.0.1:0").unwrap())
            .collect();
        let target = NodeAddr::with_addrs(
            NodeSecretKey::generate().public(),
            silent.iter().map(|socket| socket.local_addr().unwrap()),
        );
        let quic = node.endpoint.clone();
        let discovery = tokio::spawn(async move { quic.connect_discovery(target, &[ALPN]).await });
        while node.endpoint.connection_count() < 3 {
            tokio::task::yield_now().await;
        }
        assert!(!node.endpoint.has_discovery_capacity());
        assert!(node.endpoint.has_dial_capacity());
        assert!(matches!(
            node.endpoint.connect_discovery(peer.addr(), &[ALPN]).await,
            Err(ConnectError::ConnectionLimit)
        ));
        assert_eq!(node.endpoint.connection_count(), 3);

        let inbound = client();
        let _accepted = inbound.connect(node.addr(), &[ALPN]).await.unwrap();
        node.handled.recv().await.unwrap();
        assert_eq!(node.endpoint.connection_count(), 4);

        let _reserved = node.endpoint.connect(peer.addr(), &[ALPN]).await.unwrap();
        assert_eq!(node.endpoint.connection_count(), 5);
        discovery.abort();
        let _ = discovery.await;
    })
    .await
    .unwrap();
}

/// Discovery caps its address list to its own ceiling, and a ceiling with no
/// room returns a local limit without contacting the peer or panicking.
#[tokio::test]
async fn discovery_handles_small_connection_limits() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        for (cap, reserve, can_discover) in [(1, 0, false), (2, 1, false), (3, 1, true)] {
            let bind = QuicBindConfig {
                max_connections: cap,
                dial_reserve: reserve,
                ..loopback()
            };
            let node =
                QuicEndpoint::bind(NodeSecretKey::generate(), &bind, &test_config()).unwrap();
            let peer = server();
            let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            let target = NodeAddr::with_addrs(
                peer.endpoint.local_id(),
                vec![peer.endpoint.local_addrs()[0], silent.local_addr().unwrap()],
            );
            assert_eq!(node.has_discovery_capacity(), can_discover);
            let result = node.connect_discovery(target, &[ALPN]).await;
            if can_discover {
                let held = result.unwrap();
                assert_eq!(node.connection_count(), 1);
                assert!(!node.has_discovery_capacity());
                drop(held);
            } else {
                assert!(matches!(result, Err(ConnectError::ConnectionLimit)));
                assert_eq!(node.connection_count(), 0);
                assert!(peer.seen.lock().unwrap().is_empty());
                // A discovery ceiling of zero doesn't disable maintained dials.
                node.connect(peer.addr(), &[ALPN]).await.unwrap();
            }
        }
    })
    .await
    .unwrap();
}

/// Cancelling discovery returns unused reservations and drains started
/// attempts, both before and after the staggered second attempt starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_discovery_dials_restore_every_slot() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        for started in [1, 2] {
            let bind = QuicBindConfig {
                max_connections: 5,
                dial_reserve: 1,
                max_closing_connections: 5,
                ..loopback()
            };
            let config = QuicConfig {
                dial_stagger_ms: if started == 1 { 5000 } else { 25 },
                handshake_timeout_secs: Some(10),
                ..test_config()
            };
            let node = QuicEndpoint::bind(NodeSecretKey::generate(), &bind, &config).unwrap();
            let peer = server();
            let retained = node.connect(peer.addr(), &[ALPN]).await.unwrap();
            let first = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let second = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let target = NodeAddr::with_addrs(
                NodeSecretKey::generate().public(),
                [first.local_addr().unwrap(), second.local_addr().unwrap()],
            );
            let quic = node.clone();
            let dial = tokio::spawn(async move { quic.connect_discovery(target, &[ALPN]).await });
            let mut packet = [0; 65_536];
            first.recv_from(&mut packet).await.unwrap();
            if started == 2 {
                second.recv_from(&mut packet).await.unwrap();
            }
            // Both addresses reserve slots before either sends an Initial.
            assert_eq!(node.connection_count(), 3);
            assert!(!node.has_discovery_capacity());
            dial.abort();
            assert!(dial.await.unwrap_err().is_cancelled());

            tokio::time::timeout(Duration::from_secs(5), async {
                while node.connection_count() != 1 || node.closing_connection_count() != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("cancelled attempts release every slot while the retained peer stays live");
            assert!(node.has_discovery_capacity());
            assert!(retained.stats().await.is_some());
            if started == 1 {
                assert!(matches!(
                    second.try_recv_from(&mut packet),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
                ));
            }

            // This dial needs both refunded slots, even though its first
            // address answers before the second address needs to finish.
            let replacement = NodeAddr::with_addrs(
                peer.endpoint.local_id(),
                [peer.endpoint.local_addrs()[0], second.local_addr().unwrap()],
            );
            let _connected = node.connect_discovery(replacement, &[ALPN]).await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// An endpoint with a new key on one simulated socket at `addr`.
fn sim_endpoint(net: &SimNet, addr: SocketAddr) -> QuicEndpoint {
    sim_endpoint_keyed(net, addr, NodeSecretKey::generate())
}

/// An endpoint with the key `secret` on one simulated socket at `addr`.
fn sim_endpoint_keyed(net: &SimNet, addr: SocketAddr, secret: NodeSecretKey) -> QuicEndpoint {
    let bind = QuicBindConfig {
        addrs: vec![addr],
        ..loopback()
    };
    QuicEndpoint::bind_with(
        secret,
        &bind,
        &test_config(),
        net.clone(),
        crate::EndpointInputs::default(),
    )
    .unwrap()
}

/// A simulated network whose links take 1 to 5 ms and may reorder.
fn sim_net() -> SimNet {
    SimNet::new(LinkModel {
        min_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
        reorder: true,
        loss_budget: 0,
    })
}

/// Delivers every eligible datagram once per simulated millisecond. Links
/// from [`sim_net`] take at least 1 ms, so each datagram arrives inside its
/// window, and the assertion checks that time never passed a deadline.
async fn pump(net: SimNet) {
    loop {
        while let Some(id) = net.deliverable().first().copied() {
            net.deliver(id).unwrap();
        }
        assert!(net.can_advance(), "a datagram passed its deadline");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The dialer's hello carries the hybrid key share, 1,600 bytes, so it spans
/// two full Initial datagrams where a hello with ring's groups needed one
/// (TLS-9), and the dialer pads its first flight with a third (ADM-1). All
/// three leave before any reply. The server accepts the first, the others
/// join that connection, and the handshake completes.
#[tokio::test(start_paused = true)]
async fn the_hybrid_hello_leaves_as_three_initial_datagrams() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let mut server =
            serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));
        let target = server.addr();
        let dial = tokio::spawn(async move {
            let result = client.connect(target, &[ALPN]).await;
            (client, result)
        });

        // Nothing is delivered yet, so the client has sent its first flight
        // and nothing else.
        for _ in 0..10_000 {
            tokio::task::yield_now().await;
        }
        assert_eq!(sent_lengths(&net, sim_addr(2)), [1200, 1200, 1200]);

        let pump = tokio::spawn(pump(net.clone()));
        let (_client, result) = dial.await.unwrap();
        result.unwrap();
        server.handled.recv().await.unwrap();
        assert_eq!(server.seen.lock().unwrap().len(), 1);
        pump.abort();
    })
    .await
    .unwrap();
}

/// TLS-4, TLS-9, ADM-1: the listener's whole first flight, about 7.9 KB with
/// its ML-KEM-1024 ciphertext, ML-DSA-65 credential and composite signature,
/// is larger than three times the 2,400-byte hello, QUIC's allowance before
/// the dialer's address is validated. The dialer's padding datagram raises
/// the allowance to three times 3,600 bytes, the flight fits, and the dialer
/// completes its handshake on it alone, in one round trip.
#[tokio::test(start_paused = true)]
async fn the_listeners_first_flight_fits_the_padded_allowance() {
    check_listener_first_flight(false).await;
}

/// Until the padding arrives, only the first 2,400 bytes can fund a reply.
#[tokio::test(start_paused = true)]
async fn the_listener_stays_within_the_byte_limit_until_padding_arrives() {
    check_listener_first_flight(true).await;
}

async fn check_listener_first_flight(delay_padding: bool) {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let _server =
            serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));
        let target = _server.addr();
        let dial = tokio::spawn(async move {
            let result = client.connect(target, &[ALPN]).await;
            (client, result)
        });
        let settle = || async {
            for _ in 0..10_000 {
                tokio::task::yield_now().await;
            }
        };
        let deliver_from = |src: SocketAddr| {
            for id in net.deliverable() {
                if id.link.src == src {
                    net.deliver(id).unwrap();
                }
            }
        };
        let sent = |src: SocketAddr| -> usize { sent_lengths(&net, src).iter().sum() };

        settle().await;
        let first_flight = sent(sim_addr(2));
        assert_eq!(
            first_flight, 3_600,
            "the hello's two datagrams and the padding datagram"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
        if delay_padding {
            let mut hello = net.deliverable();
            hello.sort_by_key(|id| id.seq);
            let [first, second, padding] = hello.as_slice() else {
                panic!("expected the dialer's two hello datagrams and its padding");
            };
            net.deliver(*first).unwrap();
            net.deliver(*second).unwrap();
            settle().await;
            let reply = sent(sim_addr(1));
            assert!(reply > 0, "the listener can start replying to the hello");
            assert!(
                reply <= 3 * 2_400,
                "sent {reply} bytes before padding arrived"
            );
            net.deliver(*padding).unwrap();
        } else {
            deliver_from(sim_addr(2));
        }
        settle().await;

        let flight = sent(sim_addr(1));
        assert!(
            flight > 3 * 2_400,
            "the {flight}-byte flight needs the padding datagram"
        );
        assert!(
            flight <= 3 * first_flight,
            "the listener sent {flight} bytes before validation"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
        deliver_from(sim_addr(1));
        settle().await;
        assert!(
            dial.is_finished(),
            "the dialer completed on the listener's first flight of {flight} bytes"
        );
        let (_client, result) = dial.await.unwrap();
        result.unwrap();
    })
    .await
    .unwrap();
}

/// ID-12, DIAL-8: a listener with the largest credential has a first flight
/// of about 16 KB, beyond the padded allowance of 10,800 bytes. The dial
/// takes a second round trip and completes. It doesn't fail.
#[tokio::test(start_paused = true)]
async fn the_largest_credential_takes_a_second_round_trip() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let listener = sim_endpoint_keyed(&net, sim_addr(1), largest_credential_key());
        let _server = serve_test_acceptor(listener, &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));
        let target = _server.addr();
        let dial = tokio::spawn(async move {
            let result = client.connect(target, &[ALPN]).await;
            (client, result)
        });
        // Waits out the longest link delay, then delivers what `src` sent.
        let deliver_from = |src: SocketAddr| {
            let net = net.clone();
            async move {
                for _ in 0..10_000 {
                    tokio::task::yield_now().await;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                for id in net.deliverable() {
                    if id.link.src == src {
                        net.deliver(id).unwrap();
                    }
                }
                for _ in 0..10_000 {
                    tokio::task::yield_now().await;
                }
            }
        };

        deliver_from(sim_addr(2)).await;
        let flight: usize = sent_lengths(&net, sim_addr(1)).iter().sum();
        assert!(
            flight <= 3 * 3_600,
            "the listener sent {flight} bytes before validation"
        );
        deliver_from(sim_addr(1)).await;
        assert!(
            !dial.is_finished(),
            "the allowance can't carry the largest credential in one flight"
        );
        deliver_from(sim_addr(2)).await;
        deliver_from(sim_addr(1)).await;
        assert!(
            dial.is_finished(),
            "the dial completes on the second flight"
        );
        let (_client, result) = dial.await.unwrap();
        assert_eq!(result.unwrap().remote_id(), _server.addr().id);
    })
    .await
    .unwrap();
}

/// The order [`pump_bursts`] delivers the datagrams of one burst in.
#[derive(Clone, Copy)]
enum BurstOrder {
    /// As they were sent.
    Sent,
    /// The datagram sent last first.
    Reversed,
}

/// Delivers what is eligible once per simulated millisecond, in `order`.
/// `drops` is asked about each datagram, with its length, and the ones it
/// claims are lost.
async fn pump_bursts(
    net: SimNet,
    order: BurstOrder,
    mut drops: impl FnMut(DatagramId, usize) -> bool,
) {
    let mut seen = 0;
    let mut lengths = HashMap::new();
    loop {
        for event in net.events_since(seen) {
            seen += 1;
            if let NetEvent::Sent { id, len, .. } = event {
                lengths.insert(id, len);
            }
        }
        let mut eligible = net.deliverable();
        eligible.sort_by_key(|id| id.seq);
        if matches!(order, BurstOrder::Reversed) {
            eligible.reverse();
        }
        for id in eligible {
            if drops(id, lengths[&id]) {
                net.drop_datagram(id).unwrap();
            } else {
                net.deliver(id).unwrap();
            }
        }
        assert!(net.can_advance(), "a datagram passed its deadline");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A simulated network whose links take 5 ms, so the datagrams of one burst
/// become eligible together and [`pump_bursts`] can reorder them, and may
/// lose `loss_budget` datagrams each.
fn bursty_net(loss_budget: u64) -> SimNet {
    SimNet::new(LinkModel {
        min_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(5),
        reorder: true,
        loss_budget,
    })
}

/// ID-12: two nodes with the largest credential complete a handshake when
/// every burst of datagrams arrives in reverse. The flight that carries the
/// credential, about 14 KB, fits the 16 KiB of handshake data `quinn-proto`
/// buffers, so no arrival order makes a peer refuse it.
#[tokio::test(start_paused = true)]
async fn the_largest_credential_completes_a_handshake_delivered_in_reverse() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = bursty_net(0);
        let listener = sim_endpoint_keyed(&net, sim_addr(1), largest_credential_key());
        let mut server = serve_test_acceptor(listener, &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint_keyed(&net, sim_addr(2), largest_credential_key());
        let pump = tokio::spawn(pump_bursts(net.clone(), BurstOrder::Reversed, |_, _| false));

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(conn.remote_id(), server.addr().id);
        assert_eq!(inbound.remote_id(), client.local_id());
        assert_eq!(echo(&conn, b"hello").await, b"hello");
        pump.abort();
    })
    .await
    .unwrap();
}

/// Dials a listener with the key `listener` and transport `config` on a
/// network that loses the first full datagram the listener sends, which
/// carries the start of its ServerHello, and delivers the others in the order
/// sent. Returns the dial's result, how long it took, how many bytes the
/// listener sent, and the connections each endpoint still counts.
async fn dial_losing_the_server_hello(
    listener: NodeSecretKey,
    config: &QuicConfig,
) -> (Result<(), ConnectError>, Duration, usize, [usize; 2]) {
    let net = bursty_net(1);
    let listener_bind = QuicBindConfig {
        addrs: vec![sim_addr(1)],
        ..loopback()
    };
    let listener = QuicEndpoint::bind_with(
        listener,
        &listener_bind,
        config,
        net.clone(),
        crate::EndpointInputs::default(),
    )
    .unwrap();
    let server = serve_test_acceptor(listener, &[ALPN], |_| Admit::Accept);
    let client_bind = QuicBindConfig {
        addrs: vec![sim_addr(2)],
        ..loopback()
    };
    let client = QuicEndpoint::bind_with(
        NodeSecretKey::generate(),
        &client_bind,
        config,
        net.clone(),
        crate::EndpointInputs::default(),
    )
    .unwrap();
    let mut lost = false;
    let drops = move |id: DatagramId, len| {
        let first_full = !lost && id.link.src == sim_addr(1) && len == 1200;
        lost |= first_full;
        first_full
    };
    let pump = tokio::spawn(pump_bursts(net.clone(), BurstOrder::Sent, drops));

    let started = tokio::time::Instant::now();
    let result = client.connect(server.addr(), &[ALPN]).await;
    let elapsed = started.elapsed();
    let sent = sent_lengths(&net, sim_addr(1)).iter().sum();
    let result = result.map(|conn| conn.close(VarInt::from_u32(0), b"done"));
    // Leaves time for both ends to release a failed or closed connection.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let counts = [
        server.endpoint.connection_count(),
        client.connection_count(),
    ];
    pump.abort();
    (result, elapsed, sent, counts)
}

/// ID-12, CTRL-4, COMPAT-13: losing the datagram with the start of a
/// listener's ServerHello forces the listener to resend it before the dialer
/// can read the rest of the flight. At the default 512 KiB initial congestion
/// window (CTRL-4), both this release's credential and the largest credential
/// keep enough window after loss to resend the lost Initial datagram and
/// complete. With `initial_window_bytes: None` (`quinn-proto`'s ~12 KiB
/// default), the loss shrinks the largest credential's window below the
/// unacked flight, so the dial fails cleanly at the handshake deadline
/// (ADM-6), with bounded bytes sent and both ends releasing the connection.
#[tokio::test(start_paused = true)]
async fn a_lost_server_hello_recovers_at_default_iw_and_bounds_small_iw() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let default_config = test_config();
        let (result, elapsed, _, counts) =
            dial_losing_the_server_hello(NodeSecretKey::generate(), &default_config).await;
        assert!(result.is_ok(), "{result:?}");
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert_eq!(counts, [0, 0]);

        let (result, elapsed, _, counts) =
            dial_losing_the_server_hello(largest_credential_key(), &default_config).await;
        assert!(result.is_ok(), "{result:?}");
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert_eq!(counts, [0, 0]);

        let small_iw = QuicConfig {
            initial_window_bytes: None,
            ..default_config
        };
        let deadline = small_iw.handshake_timeout().unwrap();
        let (result, elapsed, sent, counts) =
            dial_losing_the_server_hello(largest_credential_key(), &small_iw).await;
        assert!(
            matches!(result, Err(ConnectError::HandshakeTimeout)),
            "{result:?}"
        );
        assert_eq!(elapsed, deadline);
        assert!(sent < 64 * 1024, "the listener sent {sent} bytes");
        assert_eq!(counts, [0, 0]);
    })
    .await
    .unwrap();
}

/// DIAL-8: a hello whose first datagram meets a full send buffer is still
/// padded. The driver parks that datagram before quinn-proto builds the
/// second, waits for the socket, and only then adds the padding datagram,
/// so the dial still completes in one round trip.
#[tokio::test(start_paused = true)]
async fn a_hello_that_meets_a_full_send_buffer_is_still_padded() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let server =
            serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));
        assert!(net.fail_next_send(sim_addr(2), std::io::ErrorKind::WouldBlock));
        let target = server.addr();
        let dial = tokio::spawn(async move {
            let result = client.connect(target, &[ALPN]).await;
            (client, result)
        });
        let settle = || async {
            for _ in 0..10_000 {
                tokio::task::yield_now().await;
            }
        };
        let deliver_from = |src: SocketAddr| {
            for id in net.deliverable() {
                if id.link.src == src {
                    net.deliver(id).unwrap();
                }
            }
        };

        settle().await;
        assert_eq!(sent_lengths(&net, sim_addr(2)), [1200, 1200, 1200]);
        tokio::time::sleep(Duration::from_millis(5)).await;
        deliver_from(sim_addr(2));
        settle().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        deliver_from(sim_addr(1));
        settle().await;
        assert!(
            dial.is_finished(),
            "the dialer completed on the listener's first flight"
        );
        let (_client, result) = dial.await.unwrap();
        result.unwrap();
    })
    .await
    .unwrap();
}

/// A listener from before the hybrid group, with ring's groups only, shares
/// no group with a production dialer (TLS-9), so the dial fails.
#[tokio::test(start_paused = true)]
async fn a_production_dialer_is_refused_by_a_listener_without_the_hybrid_group() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let bind = QuicBindConfig {
            addrs: vec![sim_addr(1)],
            ..loopback()
        };
        let rings_groups = rustls::crypto::ring::default_provider().kx_groups;
        let listener = QuicEndpoint::bind_with(
            NodeSecretKey::generate(),
            &bind,
            &test_config(),
            net.clone(),
            crate::EndpointInputs::default().kx_groups(rings_groups),
        )
        .unwrap();
        let mut server = serve_test_acceptor(listener, &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));

        assert!(client.connect(server.addr(), &[ALPN]).await.is_err());
        assert!(server.handled.try_recv().is_err());
        // The hello it refused was the hybrid one, in two datagrams.
        assert_eq!(sent_lengths(&net, sim_addr(2))[..2], [1200, 1200]);
        pump.abort();
    })
    .await
    .unwrap();
}

/// A refused dial is answered once per datagram of its first flight: the
/// endpoint keeps no record of the attempt it refused, so the hello's second
/// datagram and the padding datagram are new attempts, each with its own
/// refusal (ADM-1).
#[tokio::test(start_paused = true)]
async fn a_refused_hello_is_answered_once_per_datagram() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let mut server =
            serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], |_| Admit::Refuse);
        let client = sim_endpoint(&net, sim_addr(2));

        assert!(matches!(
            client.connect(server.addr(), &[ALPN]).await,
            Err(ConnectError::Refused)
        ));
        // Long enough for the later datagrams and their answers to arrive.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(server.seen.lock().unwrap().len(), 3);
        assert_eq!(sent_lengths(&net, sim_addr(1)).len(), 3);
        assert!(server.handled.try_recv().is_err());
        assert_eq!(server.returned.cancelled.load(Ordering::Relaxed), 0);
        assert_eq!(server.returned.finished.load(Ordering::Relaxed), 0);
        pump.abort();
    })
    .await
    .unwrap();
}

/// The outcome changes between a hello's two datagrams: the first is
/// refused and the second accepted. The second alone starts TLS, so the
/// attempt isn't cancelled. It holds its pending slot until the handshake
/// deadline and then fails, keeping its admission charge (ADM-1, ADM-7).
#[tokio::test(start_paused = true)]
async fn a_hello_accepted_at_its_second_datagram_stalls_until_the_deadline() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let decided = AtomicUsize::new(0);
        let mut server = serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], move |_| {
            if decided.fetch_add(1, Ordering::Relaxed) == 0 {
                Admit::Refuse
            } else {
                Admit::Accept
            }
        });
        let client = sim_endpoint(&net, sim_addr(2));

        let dialed = tokio::time::Instant::now();
        assert!(matches!(
            client.connect(server.addr(), &[ALPN]).await,
            Err(ConnectError::Refused)
        ));
        // Half the 3 s handshake deadline: the stranded attempt still holds
        // its slot.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(server.seen.lock().unwrap().len(), 2);
        assert_eq!(server.returned.finished.load(Ordering::Relaxed), 0);

        while server.returned.finished.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(dialed.elapsed() >= Duration::from_secs(3));
        assert_eq!(server.returned.finished.load(Ordering::Relaxed), 1);
        assert_eq!(server.returned.cancelled.load(Ordering::Relaxed), 0);
        assert!(server.handled.try_recv().is_err());
        pump.abort();
    })
    .await
    .unwrap();
}

/// The lengths of the datagrams `src` has sent on `net`, in order.
fn sent_lengths(net: &SimNet, src: SocketAddr) -> Vec<usize> {
    net.events()
        .into_iter()
        .filter_map(|event| match event {
            NetEvent::Sent { id, len, .. } if id.link.src == src => Some(len),
            _ => None,
        })
        .collect()
}

/// Bounds a simulation test in virtual time. It leaves room for the 91 s the
/// rebind test sleeps on purpose, and a hang still fails within seconds of
/// wall time, because paused time jumps ahead while the test waits.
const SIM_TEST_TIMEOUT: Duration = Duration::from_secs(120);

/// `10.0.0.n:4000`.
fn sim_addr(n: u8) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::new(10, 0, 0, n), 4000))
}

/// Tasks alive on the current runtime.
fn alive_tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

/// M2.6: the real driver handshakes and echoes over `SimNet`. Simulated
/// sockets hold no OS handle, and binding one starts only its endpoint task:
/// no kernel drop poller and no interface watcher. A production bind does
/// start them.
#[tokio::test(start_paused = true)]
async fn the_driver_runs_over_simnet_without_os_sockets_or_pollers() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let before = alive_tasks();
        let server_endpoint = sim_endpoint(&net, sim_addr(1));
        assert_eq!(alive_tasks(), before + 1, "only the endpoint task");
        let mut server = serve_test_acceptor(server_endpoint, &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(conn.remote_id(), server.endpoint.local_id());
        assert_eq!(echo(&conn, b"over the sim").await, b"over the sim");
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(inbound.remote_id(), client.local_id());
        assert_eq!(inbound.admitted_ip(), sim_addr(2).ip());

        let stats = &server.endpoint.socket_stats()[0];
        assert_eq!(stats.buffers, SocketBuffers::default());
        assert!(!stats.gso);
        drop((conn, inbound));
        client.shutdown().await;
        server.endpoint.shutdown().await;
        pump.abort();

        let events = net.events();
        assert!(events
            .iter()
            .any(|event| matches!(event, NetEvent::Delivered { .. })));
        assert!(!events
            .iter()
            .any(|event| matches!(event, NetEvent::Dropped { .. })));
        assert!(events.contains(&NetEvent::Unbound {
            addr: sim_addr(1),
            unread: 0
        }));

        // A production wildcard bind adds the interface watcher, and on
        // Linux the kernel drop poller, beside its endpoint task.
        let before = alive_tasks();
        let _os =
            QuicEndpoint::bind(NodeSecretKey::generate(), &wildcard(), &test_config()).unwrap();
        assert!(alive_tasks() >= before + 2);
    })
    .await
    .expect("the simulation finishes within its virtual-time bound");
}

/// Injects a fatal receive error into `addr` and waits until the endpoint
/// has rebound or stopped.
async fn fail_and_wait(net: &SimNet, endpoint: &QuicEndpoint, addr: SocketAddr) -> SocketStats {
    let rebinds = endpoint.socket_stats()[0].rebinds;
    assert!(net.fail_next_recv(addr, std::io::ErrorKind::Other));
    loop {
        tokio::time::sleep(Duration::from_millis(1)).await;
        let stats = endpoint.socket_stats()[0];
        if stats.rebinds > rebinds || stats.stopped {
            return stats;
        }
    }
}

/// M2.5: a SOCK-9 rebind comes from the injected factory and measures its
/// 60 s window in virtual time. Under `std::time::Instant` the 61 s case
/// would see almost no elapsed time and stop the socket.
#[tokio::test(start_paused = true)]
async fn simnet_rebinds_use_the_factory_and_virtual_time() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let mut server =
            serve_test_acceptor(sim_endpoint(&net, sim_addr(1)), &[ALPN], |_| Admit::Accept);
        let client = sim_endpoint(&net, sim_addr(2));
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        let _inbound = server.handled.recv().await.unwrap();

        let stats = fail_and_wait(&net, &server.endpoint, sim_addr(1)).await;
        assert_eq!((stats.rebinds, stats.stopped), (1, false));
        let rebind = [
            NetEvent::Unbound {
                addr: sim_addr(1),
                unread: 0,
            },
            NetEvent::Bound { addr: sim_addr(1) },
        ];
        assert!(net.events().windows(2).any(|pair| pair == rebind));
        // The connection lives through the rebind.
        assert_eq!(echo(&conn, b"after the rebind").await, b"after the rebind");

        tokio::time::sleep(Duration::from_secs(61)).await;
        let stats = fail_and_wait(&net, &server.endpoint, sim_addr(1)).await;
        assert_eq!((stats.rebinds, stats.stopped), (2, false));

        tokio::time::sleep(Duration::from_secs(30)).await;
        let stats = fail_and_wait(&net, &server.endpoint, sim_addr(1)).await;
        assert_eq!((stats.rebinds, stats.stopped), (2, true));

        pump.abort();
    })
    .await
    .expect("the simulation finishes within its virtual-time bound");
}

/// Counts the calls into one injected input.
#[derive(Debug, Default)]
struct Calls(AtomicUsize);

impl Calls {
    /// Records one call.
    fn hit(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// The calls so far.
    fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

/// ring's HMAC reset key, counting signatures.
struct SpyResetKey(ring::hmac::Key, Arc<Calls>);

impl crate::HmacKey for SpyResetKey {
    fn sign(&self, data: &[u8], signature_out: &mut [u8]) {
        self.1.hit();
        self.0.sign(data, signature_out);
    }

    fn signature_len(&self) -> usize {
        self.0.signature_len()
    }

    fn verify(
        &self,
        data: &[u8],
        signature: &[u8],
    ) -> Result<(), quinn_proto::crypto::CryptoError> {
        self.0.verify(data, signature)
    }
}

/// ring's HKDF token key, counting the AEAD keys it derives.
struct SpyTokenKey(ring::hkdf::Prk, Arc<Calls>);

impl crate::HandshakeTokenKey for SpyTokenKey {
    fn aead_from_hkdf(&self, random_bytes: &[u8]) -> Box<dyn quinn_proto::crypto::AeadKey> {
        self.1.hit();
        self.0.aead_from_hkdf(random_bytes)
    }
}

/// quinn-proto's hashed CID generator, counting the IDs it makes.
struct SpyCids(quinn_proto::HashedConnectionIdGenerator, Arc<Calls>);

impl crate::ConnectionIdGenerator for SpyCids {
    fn generate_cid(&mut self) -> crate::ConnectionId {
        self.1.hit();
        self.0.generate_cid()
    }

    fn validate(&self, cid: &crate::ConnectionId) -> Result<(), quinn_proto::InvalidCid> {
        self.0.validate(cid)
    }

    fn cid_len(&self) -> usize {
        self.0.cid_len()
    }

    fn cid_lifetime(&self) -> Option<Duration> {
        self.0.cid_lifetime()
    }
}

/// ring's TLS random source, counting fills. `&'static`, as rustls needs.
#[derive(Debug)]
struct SpyRandom(Calls);

impl crate::SecureRandom for SpyRandom {
    fn fill(&self, buf: &mut [u8]) -> Result<(), rustls::crypto::GetRandomFailed> {
        self.0.hit();
        rustls::crypto::ring::default_provider()
            .secure_random
            .fill(buf)
    }
}

/// ring's X25519 group, counting key exchanges. `&'static`, as rustls needs.
#[derive(Debug)]
struct SpyKx(Calls);

impl crate::SupportedKxGroup for SpyKx {
    fn start(&self) -> Result<Box<dyn rustls::crypto::ActiveKeyExchange>, rustls::Error> {
        self.0.hit();
        rustls::crypto::ring::kx_group::X25519.start()
    }

    fn name(&self) -> rustls::NamedGroup {
        rustls::crypto::ring::kx_group::X25519.name()
    }
}

static SPY_RANDOM: SpyRandom = SpyRandom(Calls(AtomicUsize::new(0)));
static SPY_KX: SpyKx = SpyKx(Calls(AtomicUsize::new(0)));

/// Spies on every input `bind_with` takes, so a test can check each one is
/// used.
#[derive(Default)]
struct Spies {
    reset_key: Arc<Calls>,
    cid_factory: Arc<Calls>,
    cids: Arc<Calls>,
    initial_cid: Arc<Calls>,
    token_key: Arc<Calls>,
}

impl Spies {
    /// Inputs that route every source through a spy. Each spy delegates to
    /// the production source, so the handshake itself is unchanged.
    fn inputs(&self) -> crate::EndpointInputs {
        let rng = ring::rand::SystemRandom::new();
        let reset_key = ring::hmac::Key::generate(ring::hmac::HMAC_SHA256, &rng).unwrap();
        let token_key = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, &[]).extract(&[7; 64]);
        let (cid_factory, cids) = (self.cid_factory.clone(), self.cids.clone());
        let initial_cid = self.initial_cid.clone();
        crate::EndpointInputs::default()
            .rng_seed([3; 32])
            .reset_key(Arc::new(SpyResetKey(reset_key, self.reset_key.clone())))
            .cid_generator(Arc::new(move || {
                cid_factory.hit();
                Box::new(SpyCids(
                    quinn_proto::HashedConnectionIdGenerator::from_key(7),
                    cids.clone(),
                ))
            }))
            .initial_dst_cid(Arc::new(move || {
                let n = initial_cid.0.fetch_add(1, Ordering::Relaxed) as u8;
                crate::ConnectionId::new(&[n; 16])
            }))
            .token_key(Arc::new(SpyTokenKey(token_key, self.token_key.clone())))
            .tls_random(&SPY_RANDOM)
            .kx_groups(vec![&SPY_KX])
    }
}

/// An endpoint on one simulated socket at `addr`, with `inputs`.
fn sim_endpoint_with(
    net: &SimNet,
    addr: SocketAddr,
    inputs: crate::EndpointInputs,
) -> Result<QuicEndpoint, crate::BindError> {
    let bind = QuicBindConfig {
        addrs: vec![addr],
        ..loopback()
    };
    QuicEndpoint::bind_with(
        NodeSecretKey::generate(),
        &bind,
        &test_config(),
        net.clone(),
        inputs,
    )
}

/// M3.3, API-2: a Retry handshake and a stream exchange between two
/// `bind_with` endpoints use every injected input, and the seed reaches each
/// socket's endpoint config.
#[tokio::test(start_paused = true)]
async fn bind_with_uses_every_injected_input() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let server_spies = Spies::default();
        let client_spies = Spies::default();
        let server_endpoint = sim_endpoint_with(&net, sim_addr(1), server_spies.inputs()).unwrap();
        let mut server = serve_test_acceptor(server_endpoint, &[ALPN], |incoming| {
            if incoming.validated {
                Admit::Accept
            } else {
                Admit::Retry
            }
        });
        let client = sim_endpoint_with(&net, sim_addr(2), client_spies.inputs()).unwrap();

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(echo(&conn, b"injected").await, b"injected");
        let _inbound = server.handled.recv().await.unwrap();
        assert!(server
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|seen| !seen.validated));

        for endpoint in [&client, &server.endpoint] {
            let config = format!("{:?}", endpoint.shared().endpoint_config());
            assert!(config.contains("rng_seed: Some("), "{config}");
        }
        for (side, spies) in [("server", &server_spies), ("client", &client_spies)] {
            assert_eq!(
                spies.cid_factory.get(),
                1,
                "{side}: one generator per socket"
            );
            assert!(spies.cids.get() > 0, "{side}: connection IDs");
            assert!(spies.reset_key.get() > 0, "{side}: reset tokens");
        }
        assert!(
            client_spies.initial_cid.get() > 0,
            "initial destination CID"
        );
        assert_eq!(server_spies.initial_cid.get(), 0, "the server never dials");
        assert!(
            server_spies.token_key.get() > 0,
            "Retry token sealed and opened"
        );
        assert!(SPY_RANDOM.0.get() > 0, "TLS random");
        // One key share per side.
        assert!(SPY_KX.0.get() >= 2, "TLS key exchange");

        drop(conn);
        client.shutdown().await;
        server.endpoint.shutdown().await;
        pump.abort();
    })
    .await
    .expect("the simulation finishes within its virtual-time bound");
}

/// `SeededInputs` carry a Retry handshake and a stream exchange over
/// `SimNet`, the node keys come from the seed, and the handshake draws from
/// every source.
#[tokio::test(start_paused = true)]
async fn seeded_inputs_handshake_over_simnet() {
    const SEED: [u8; 32] = [5; 32];
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = sim_net();
        let pump = tokio::spawn(pump(net.clone()));
        let bind = |node: u32, addr: SocketAddr, inputs: &SeededInputs| {
            let bind = QuicBindConfig {
                addrs: vec![addr],
                ..loopback()
            };
            QuicEndpoint::bind_with(
                SeededInputs::node_key(SEED, node),
                &bind,
                &test_config(),
                net.clone(),
                inputs.endpoint_inputs(),
            )
            .unwrap()
        };
        let server_inputs = SeededInputs::new(SEED, 0);
        let client_inputs = SeededInputs::new(SEED, 1);
        let mut server =
            serve_test_acceptor(bind(0, sim_addr(1), &server_inputs), &[ALPN], |incoming| {
                if incoming.validated {
                    Admit::Accept
                } else {
                    Admit::Retry
                }
            });
        let client = bind(1, sim_addr(2), &client_inputs);

        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        assert_eq!(conn.remote_id(), SeededInputs::node_key(SEED, 0).public());
        assert_eq!(echo(&conn, b"seeded").await, b"seeded");
        let inbound = server.handled.recv().await.unwrap();
        assert_eq!(
            inbound.remote_id(),
            SeededInputs::node_key(SEED, 1).public()
        );
        assert!(server
            .seen
            .lock()
            .unwrap()
            .iter()
            .any(|seen| !seen.validated));

        for (side, inputs) in [("server", &server_inputs), ("client", &client_inputs)] {
            for (source, draws) in inputs.record().draws {
                if side == "server" && source == Source::InitialDstCid {
                    assert_eq!(draws, 0, "the server never dials");
                } else {
                    assert!(draws > 0, "{side}: {source:?}");
                }
            }
        }

        drop((conn, inbound));
        client.shutdown().await;
        server.endpoint.shutdown().await;
        pump.abort();
    })
    .await
    .expect("the simulation finishes within its virtual-time bound");
}

/// TLS-9: key-exchange groups that can't carry TLS 1.3 fail at bind, before
/// any dial.
#[tokio::test(start_paused = true)]
async fn unusable_kx_groups_fail_at_bind() {
    let net = sim_net();
    let inputs = crate::EndpointInputs::default().kx_groups(Vec::new());
    assert!(matches!(
        sim_endpoint_with(&net, sim_addr(1), inputs),
        Err(crate::BindError::Tls(_))
    ));
}

/// M3.6: `bind` injects nothing. Each socket's endpoint config is the
/// production one, with no seed, and the TLS provider is the production
/// one: rustls' ring provider with the hybrid group first.
#[tokio::test]
async fn bind_keeps_the_production_inputs() {
    let endpoint =
        QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &test_config()).unwrap();
    let shared = endpoint.shared();
    assert_eq!(
        format!("{:?}", shared.inputs),
        "EndpointInputs { rng_seed: false, reset_key: false, cid_generator: false, \
         initial_dst_cid: false, token_key: false, tls_random: false, kx_groups: None }"
    );
    let socket_config = format!("{:?}", shared.endpoint_config());
    assert_eq!(
        socket_config,
        format!("{:?}", shared.config.endpoint_config())
    );
    assert!(socket_config.contains("rng_seed: None"), "{socket_config}");
    assert!(shared.tls.uses_production_provider());
    endpoint.shutdown().await;
}

/// Binds on `SimNet` but reports a wildcard local address, as an injected
/// factory that forwards the requested address might.
struct WildcardFactory(SimNet);

impl crate::SocketFactory for WildcardFactory {
    type Socket = <SimNet as crate::SocketFactory>::Socket;

    /// Binds `addr` on the network and reports `0.0.0.0` with its port.
    fn bind(&self, addr: SocketAddr) -> std::io::Result<crate::BoundSocket<Self::Socket>> {
        let mut bound = <SimNet as crate::SocketFactory>::bind(&self.0, addr)?;
        bound.local_addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, addr.port()));
        Ok(bound)
    }
}

/// Binds one socket at `sim_addr(1)` through a [`WildcardFactory`].
fn bind_wildcard(net: &SimNet) -> Result<QuicEndpoint, crate::BindError> {
    let bind = QuicBindConfig {
        addrs: vec![sim_addr(1)],
        ..loopback()
    };
    QuicEndpoint::bind_with(
        NodeSecretKey::generate(),
        &bind,
        &test_config(),
        WildcardFactory(net.clone()),
        crate::EndpointInputs::default(),
    )
}

/// SOCK-12: outside a simulated run, an injected socket with a wildcard
/// local address binds as before and gets the interface watcher.
#[tokio::test(start_paused = true)]
async fn a_wildcard_injected_socket_binds_outside_a_simulated_run() {
    let before = alive_tasks();
    let endpoint = bind_wildcard(&sim_net()).unwrap();
    assert_eq!(
        alive_tasks(),
        before + 2,
        "the endpoint task and the watcher"
    );
    endpoint.shutdown().await;
}

/// SOCK-12: inside a simulated run, a wildcard socket would start the
/// interface watcher on the host's interfaces, so `bind_with` refuses it
/// and releases the socket it bound.
#[cfg(zakura_sim)]
#[test]
fn a_simulated_run_refuses_a_wildcard_socket() {
    let net = sim_net();
    let run = zakura_scheduler::Scheduler::new(
        zakura_scheduler::SchedulerConfig::default(),
        zakura_scheduler::SimInstant::ZERO,
    );
    let error = bind_wildcard(&net).unwrap_err();
    drop(run);
    let crate::BindError::Socket { addr, source } = error else {
        panic!("expected a socket error, got {error:?}");
    };
    assert_eq!(addr, sim_addr(1));
    assert_eq!(source.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(
        net.events().last(),
        Some(&NetEvent::Unbound {
            addr: sim_addr(1),
            unread: 0
        })
    );
}

/// Pumps `net` while enforcing a per-link token bucket of `bytes_per_sec` on
/// delivered datagrams. Every datagram waits at least `min_delay` in `net`,
/// and delivery pace on each directed link is bounded by `bytes_per_sec`.
async fn pump_shaped(net: SimNet, bytes_per_sec: u64) {
    let mut tokens_by_link: std::collections::HashMap<crate::sim::Link, f64> =
        std::collections::HashMap::new();
    let max_burst: f64 = 4_800.0;
    let tick = Duration::from_millis(1);
    let refill_per_tick = bytes_per_sec as f64 / 1_000.0;
    loop {
        for tokens in tokens_by_link.values_mut() {
            *tokens = (*tokens + refill_per_tick).min(max_burst);
        }
        for id in net.deliverable() {
            let tokens = tokens_by_link.entry(id.link).or_insert(max_burst);
            let cost = 1_200.0;
            if *tokens < cost {
                continue;
            }
            if net.deliver(id).is_ok() {
                *tokens -= cost;
            }
        }
        tokio::time::sleep(tick).await;
    }
}

/// Measures `ConnLoad`'s `min_rtt`, `rate_out` and `rate_in` over a `SimNet`
/// link with fixed propagation delay and rate shaping.
async fn measure_shaped_link(
    one_way_delay: Duration,
    bytes_per_sec: u64,
    payload_bytes: usize,
) -> (crate::ConnLoad, crate::ConnLoad) {
    let net = SimNet::new(LinkModel {
        min_delay: one_way_delay,
        max_delay: one_way_delay + Duration::from_secs(10),
        reorder: false,
        loss_budget: 0,
    });
    let pumper = tokio::spawn(pump_shaped(net.clone(), bytes_per_sec));

    let server_addr = sim_addr(21);
    let client_addr = sim_addr(22);
    let server_ep = sim_endpoint(&net, server_addr);
    let client_ep = sim_endpoint(&net, client_addr);

    let mut server = serve_test_acceptor(server_ep, &[ALPN], |_| Admit::Accept);

    let server_node = NodeAddr::with_addrs(server.endpoint.local_id(), vec![server_addr]);
    let client_conn = client_ep.connect(server_node, &[ALPN]).await.unwrap();
    let server_conn = server.handled.recv().await.unwrap();

    // Send a bulk payload from client to server and receive the echo so both
    // sides observe sustained outbound and inbound stream traffic.
    let payload = vec![0xABu8; payload_bytes];
    assert_eq!(echo(&client_conn, &payload).await, payload);

    // Let the 50 ms load publisher publish the idle snapshot with finalized
    // receive-rate windows.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let client_load = client_conn.load();
    let server_load = server_conn.load();

    drop(client_conn);
    drop(server_conn);
    pumper.abort();
    client_ep.shutdown().await;
    server.endpoint.shutdown().await;
    (client_load, server_load)
}

#[tokio::test(start_paused = true)]
async fn path_estimates_track_shaped_link_rtt_and_rates() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        // Each transfer exceeds the 512 KiB default initial congestion window
        // (CTRL-4) so the sender becomes congestion-limited and `rate_out`
        // samples steady-state link capacity rather than remaining app-limited.
        let (slow_client, slow_server) =
            measure_shaped_link(Duration::from_millis(15), 300_000, 1024 * 1024).await;
        let (fast_client, fast_server) =
            measure_shaped_link(Duration::from_millis(15), 2_400_000, 2 * 1024 * 1024).await;

        // Minimum RTT tracks the 30 ms round-trip propagation delay.
        for load in [&slow_client, &slow_server, &fast_client, &fast_server] {
            let min_rtt = load.min_rtt.expect("min_rtt observed after transfer");
            assert!(
                min_rtt >= Duration::from_millis(25) && min_rtt <= Duration::from_millis(80),
                "unexpected min_rtt: {min_rtt:?}"
            );
        }

        // Both rate_out and rate_in are populated and distinguish slow vs fast links.
        let slow_out = slow_client.rate_out.expect("slow rate_out measured");
        let fast_out = fast_client.rate_out.expect("fast rate_out measured");
        let slow_in = slow_server.rate_in.expect("slow rate_in measured");
        let fast_in = fast_server.rate_in.expect("fast rate_in measured");

        assert!(
            fast_out > slow_out * 3,
            "fast rate_out ({fast_out}) should significantly exceed slow rate_out ({slow_out})"
        );
        assert!(
            fast_in > slow_in * 3,
            "fast rate_in ({fast_in}) should significantly exceed slow rate_in ({slow_in})"
        );
    })
    .await
    .expect("shaped-link path estimate test finished within timeout");
}

/// API-9: `ConnLoad::bytes_in_flight` reflects non-zero in-flight bytes during
/// an active shaped transfer and returns to zero once all packets are ACKed.
#[tokio::test(start_paused = true)]
async fn load_reports_nonzero_bytes_in_flight_mid_transfer() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = SimNet::new(LinkModel {
            min_delay: Duration::from_millis(25),
            max_delay: Duration::from_secs(10),
            reorder: false,
            loss_budget: 0,
        });
        let pumper = tokio::spawn(pump_shaped(net.clone(), 400_000));

        let server_addr = sim_addr(23);
        let client_addr = sim_addr(24);
        let server_ep = sim_endpoint(&net, server_addr);
        let client_ep = sim_endpoint(&net, client_addr);
        let mut server = serve_test_acceptor(server_ep, &[ALPN], |_| Admit::Accept);

        let server_node = NodeAddr::with_addrs(server.endpoint.local_id(), vec![server_addr]);
        let client_conn = client_ep.connect(server_node, &[ALPN]).await.unwrap();
        let server_conn = server.handled.recv().await.unwrap();

        let payload = vec![0xCDu8; 1024 * 1024];
        let transfer = tokio::spawn({
            let client_conn = client_conn.clone();
            let payload = payload.clone();
            async move { echo(&client_conn, &payload).await }
        });

        let mut saw_in_flight = false;
        let mut loads = client_conn.subscribe_load();
        while !transfer.is_finished() {
            if loads.borrow_and_update().bytes_in_flight > 0 {
                saw_in_flight = true;
                break;
            }
            if tokio::time::timeout(Duration::from_millis(100), loads.changed())
                .await
                .is_err()
            {
                break;
            }
        }
        let received = transfer.await.unwrap();
        assert_eq!(received.len(), payload.len());
        assert!(
            saw_in_flight,
            "ConnLoad::bytes_in_flight must become non-zero during an active shaped transfer"
        );

        tokio::time::sleep(Duration::from_millis(250)).await;
        let final_load = client_conn.load();
        assert_eq!(final_load.bytes_in_flight, 0);
        assert!(
            final_load.acked_bytes
                >= u64::try_from(payload.len()).expect("1 MiB payload fits in u64")
        );

        drop(client_conn);
        drop(server_conn);
        pumper.abort();
        client_ep.shutdown().await;
        server.endpoint.shutdown().await;
    })
    .await
    .expect("in-flight load test finished within timeout");
}

/// API-9: `ConnLoad::bytes_in_flight` reflects live unacknowledged bytes even
/// when an idle connection transitions directly into a blackhole (zero ACKs
/// received after the burst).
#[tokio::test(start_paused = true)]
async fn load_reports_live_bytes_in_flight_on_blackhole_with_zero_acks() {
    tokio::time::timeout(SIM_TEST_TIMEOUT, async {
        let net = SimNet::new(LinkModel {
            min_delay: Duration::from_millis(5),
            max_delay: Duration::from_secs(10),
            reorder: false,
            loss_budget: 0,
        });
        let pumper = tokio::spawn(pump_shaped(net.clone(), 4_000_000));

        let server_addr = sim_addr(25);
        let client_addr = sim_addr(26);
        let server_ep = sim_endpoint(&net, server_addr);
        let client_ep = sim_endpoint(&net, client_addr);
        let mut server = serve_test_acceptor(server_ep, &[ALPN], |_| Admit::Accept);

        let server_node = NodeAddr::with_addrs(server.endpoint.local_id(), vec![server_addr]);
        let client_conn = client_ep.connect(server_node, &[ALPN]).await.unwrap();
        let server_conn = server.handled.recv().await.unwrap();

        // Wait until the handshake is completely settled and bytes_in_flight == 0.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let baseline = client_conn.load();
        assert_eq!(baseline.bytes_in_flight, 0);

        // Blackhole the network: stop delivering all datagrams so zero ACKs arrive.
        pumper.abort();

        let (mut send, _recv) = client_conn.open_bi().await.unwrap();
        let payload = vec![0xEFu8; 64 * 1024];
        send.write_all(&payload).await.unwrap();

        // Wait for a `ConnLoad` publish (> LOAD_INTERVAL) without any ACKs arriving.
        tokio::time::sleep(crate::LOAD_INTERVAL * 4).await;
        let blackholed = client_conn.load();
        assert_eq!(
            blackholed.acked_bytes, baseline.acked_bytes,
            "blackhole must deliver zero ACKs after stopping the link"
        );
        assert!(
            blackholed.bytes_in_flight > 0,
            "ConnLoad::bytes_in_flight must be non-zero for unACKed packets on a blackhole"
        );

        drop(send);
        drop(client_conn);
        drop(server_conn);
        client_ep.shutdown().await;
        server.endpoint.shutdown().await;
    })
    .await
    .expect("blackhole live bytes_in_flight test finished within timeout");
}

/// API-9: `SendStream::is_send_window_starved()` becomes `true` when a
/// higher-priority sibling consumes the connection's freed send window ahead
/// of a lower-priority stream, and stays `false` when a stream is blocked on
/// its own peer `MAX_STREAM_DATA` window while a sibling transfers fast.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn send_stream_reports_send_window_starvation_distinct_from_max_stream_data() {
    tokio::time::timeout(TEST_TIMEOUT, async {
        // Part 1: low-priority stream starved on `send_window` by a high-priority sibling.
        let big_peer = QuicConfig {
            receive_window_bytes: Some(4 * 1024 * 1024),
            stream_receive_window_bytes: 2 * 1024 * 1024,
            send_window_bytes: 64 * 1024,
            ..test_config()
        };
        let (tx1, mut handled1) = mpsc::unbounded_channel();
        let server_ep = QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &big_peer).unwrap();
        server_ep.serve(HoldAcceptor { handled: tx1 }).unwrap();
        let server_addr = NodeAddr::with_addrs(server_ep.local_id(), server_ep.local_addrs());
        let client_ep =
            QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &big_peer).unwrap();
        let client_conn = client_ep.connect(server_addr, &[ALPN]).await.unwrap();
        let server_conn = handled1.recv().await.unwrap();

        let (mut high_send, _high_recv) = client_conn.open_bi().await.unwrap();
        high_send.set_priority(10).unwrap();
        high_send.set_write_ahead(crate::MAX_WRITE_AHEAD_BYTES);
        let (mut low_send, _low_recv) = client_conn.open_bi().await.unwrap();
        low_send.set_priority(-10).unwrap();

        // Prime both streams so the server accepts both and drains them.
        high_send.write_all(b"H").await.unwrap();
        low_send.write_all(b"L").await.unwrap();
        let mut drains = Vec::new();
        for _ in 0..2 {
            let (_s, mut r) = server_conn.accept_bi().await.unwrap();
            drains.push(tokio::spawn(async move {
                while let Ok(Some(_)) = r.read_chunk(64 * 1024).await {}
            }));
        }

        // High-priority stream saturates the 64 KiB `send_window` continuously.
        let stop_high = Arc::new(AtomicBool::new(false));
        let high_task = tokio::spawn({
            let stop_high = Arc::clone(&stop_high);
            async move {
                let chunk = bytes::Bytes::from(vec![0xAAu8; 60 * 1024]);
                while !stop_high.load(Ordering::Relaxed) {
                    if high_send.write_chunk(chunk.clone()).await.is_err() {
                        break;
                    }
                }
            }
        });

        // Drive low-priority writes until the high-priority sibling starves it on `send_window`.
        let mut saw_starved = false;
        let low_chunk = bytes::Bytes::from(vec![0xBBu8; 64 * 1024]);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        while tokio::time::Instant::now() < deadline {
            let step =
                tokio::time::timeout(Duration::from_millis(50), low_send.write_chunk(low_chunk.clone()))
                    .await;
            if low_send.is_send_window_starved() {
                saw_starved = true;
                break;
            }
            if let Ok(Err(_)) = step {
                break;
            }
        }
        stop_high.store(true, Ordering::Relaxed);
        let _ = high_task.await;
        for drain in drains {
            drain.abort();
        }
        assert!(
            saw_starved,
            "lower-priority stream blocked behind a saturating high-priority sibling must report is_send_window_starved() == true"
        );
        drop(low_send);
        drop(client_conn);
        drop(server_conn);
        client_ep.shutdown().await;
        server_ep.shutdown().await;

        // Part 2: stream blocked on its own `MAX_STREAM_DATA` while a fast sibling
        // transfers continuously must keep `is_send_window_starved() == false`.
        let stream_limited = QuicConfig {
            receive_window_bytes: Some(2 * 1024 * 1024),
            stream_receive_window_bytes: 64 * 1024,
            send_window_bytes: 1024 * 1024,
            ..test_config()
        };
        let (tx2, mut handled2) = mpsc::unbounded_channel();
        let server_ep2 =
            QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &stream_limited).unwrap();
        server_ep2.serve(HoldAcceptor { handled: tx2 }).unwrap();
        let server_addr2 = NodeAddr::with_addrs(server_ep2.local_id(), server_ep2.local_addrs());
        let client_ep2 =
            QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &stream_limited).unwrap();
        let client_conn2 = client_ep2.connect(server_addr2, &[ALPN]).await.unwrap();
        let server_conn2 = handled2.recv().await.unwrap();

        let (mut fast_send, _fast_recv) = client_conn2.open_bi().await.unwrap();
        fast_send.set_priority(10).unwrap();
        let (mut stalled_send, _stalled_recv) = client_conn2.open_bi().await.unwrap();
        stalled_send.set_priority(-10).unwrap();

        fast_send.write_all(b"F").await.unwrap();
        stalled_send.write_all(b"S").await.unwrap();
        let (_s1, mut r1) = server_conn2.accept_bi().await.unwrap();
        let (_s2, mut r2) = server_conn2.accept_bi().await.unwrap();
        let mut tag1 = [0u8; 1];
        r1.read_exact(&mut tag1).await.unwrap();
        let mut tag2 = [0u8; 1];
        r2.read_exact(&mut tag2).await.unwrap();
        // Drain only the fast stream; hold the stalled stream unread so it hits MAX_STREAM_DATA.
        let (mut fast_peer_recv, _stalled_peer_recv) = if tag1 == *b"F" { (r1, r2) } else { (r2, r1) };
        let fast_drain = tokio::spawn(async move {
            while let Ok(Some(_)) = fast_peer_recv.read_chunk(64 * 1024).await {}
        });

        let stop_fast = Arc::new(AtomicBool::new(false));
        let fast_task = tokio::spawn({
            let stop_fast = Arc::clone(&stop_fast);
            async move {
                let chunk = bytes::Bytes::from(vec![0x11u8; 32 * 1024]);
                while !stop_fast.load(Ordering::Relaxed) {
                    if fast_send.write_chunk(chunk.clone()).await.is_err() {
                        break;
                    }
                }
            }
        });

        // Fill the stalled stream past its 64 KiB stream window + 64 KiB write-ahead so it blocks.
        let blocked = tokio::time::timeout(
            Duration::from_millis(250),
            stalled_send.write_all(&vec![0x22u8; 256 * 1024]),
        )
        .await;
        assert!(blocked.is_err(), "stalled stream must block on peer MAX_STREAM_DATA");
        assert!(
            !stalled_send.is_send_window_starved(),
            "stream blocked on its own MAX_STREAM_DATA must keep is_send_window_starved() == false"
        );

        stop_fast.store(true, Ordering::Relaxed);
        let _ = fast_task.await;
        fast_drain.abort();
        drop(stalled_send);
        drop(client_conn2);
        drop(server_conn2);
        client_ep2.shutdown().await;
        server_ep2.shutdown().await;
    })
    .await
    .expect("send-window starvation distinction test finished within timeout");
}

//! Real QUIC tests for stream write budgets and connection-wide ACK progress.

use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

use super::*;
use crate::zakura::{
    memory::{Consumer, MemoryPlan, MemoryPool},
    transport::{FrameWriteClaim, OrderedStreamFailure, RequestResponseService},
    CloseOutcome, NeutralCause, Peer, Service, ServiceRegistry, SessionOpening, SessionPolicy,
    Stream, StreamQueueDepths, StreamWritePolicy, TransportEvent, TransportObserver,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(15);
const SHORT_WRITE_TIMEOUT: Duration = Duration::from_millis(250);

const REQ_KIND: u16 = 930;
const REQ_CAP: u64 = 1 << 40;
const PERSIST_KIND: u16 = 931;
const PERSIST_CAP: u64 = 1 << 41;
const ISOLATED_KIND: u16 = 932;
const ISOLATED_CAP: u64 = 1 << 42;
const SIBLING_KIND: u16 = 933;
const SIBLING_CAP: u64 = 1 << 43;
const HIGH_PRIO_KIND: u16 = 934;
const HIGH_PRIO_CAP: u64 = 1 << 44;
const LOW_PRIO_KIND: u16 = 935;
const LOW_PRIO_CAP: u64 = 1 << 45;
const CLAIM_KIND: u16 = 936;
const CLAIM_CAP: u64 = 1 << 46;

/// Records `CloseDecided` outcomes observed on the production handler.
#[derive(Debug, Default)]
struct CloseRecorder {
    outcomes: Mutex<Vec<Option<CloseOutcome>>>,
}

impl TransportObserver for CloseRecorder {
    fn observe(&self, event: TransportEvent) {
        if let TransportEvent::CloseDecided { cause, .. } = event {
            self.outcomes
                .lock()
                .expect("test recorder mutex is never poisoned")
                .push(cause);
        }
    }
}

impl CloseRecorder {
    fn outcomes(&self) -> Vec<Option<CloseOutcome>> {
        self.outcomes
            .lock()
            .expect("test recorder mutex is never poisoned")
            .clone()
    }
}

/// Request/response service answering every request with `frames` frames of
/// `payload_len` bytes each.
#[derive(Debug)]
struct BulkRequestService {
    streams: [Stream; 1],
    frames: usize,
    payload_len: usize,
}

impl BulkRequestService {
    fn new(write_policy: StreamWritePolicy, frames: usize, payload_len: usize) -> Self {
        Self {
            streams: [Stream {
                kind: REQ_KIND,
                version: 1,
                frame_cap: 16 * 1024,
                capability: REQ_CAP,
                write_policy,
                ..Stream::REQUEST_RESPONSE
            }],
            frames,
            payload_len,
        }
    }
}

impl Service for BulkRequestService {
    fn name(&self) -> &'static str {
        "bulk-request-test"
    }

    fn streams(&self) -> &[Stream] {
        &self.streams
    }

    fn as_request_response(&self) -> Option<&dyn RequestResponseService> {
        Some(self)
    }

    fn add_peer(&self, _peer: Peer) {}
    fn remove_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {}
}

impl RequestResponseService for BulkRequestService {
    fn request_frame<'a>(
        &'a self,
        _peer_id: ZakuraPeerId,
        _stream_kind: u16,
        _request_id: u64,
        _max_frame_bytes: u32,
        _max_message_bytes: u32,
        _frame: Frame,
    ) -> BoxRunFuture<'a, Result<Vec<Frame>, SinkReject>> {
        let frames = (0..self.frames)
            .map(|_| Frame {
                message_type: 2,
                flags: 0,
                payload: vec![0xAB; self.payload_len],
            })
            .collect();
        Box::pin(async move { Ok(frames) })
    }
}

/// Pure-serving persistent service that blasts `frames` frames of `payload_len`
/// bytes on every admitted session and records how many sessions ended with
/// `OrderedStreamFailure::WriteTimeout`.
#[derive(Debug)]
struct ServingPersistentService {
    name: &'static str,
    streams: [Stream; 1],
    frames: usize,
    payload_len: usize,
    /// Whether `send` loops continuously until cancelled instead of stopping
    /// after `frames`.
    continuous: bool,
    write_timeouts: Arc<AtomicUsize>,
    sessions_started: Arc<AtomicUsize>,
}

impl ServingPersistentService {
    fn new(
        name: &'static str,
        kind: u16,
        capability: u64,
        write_policy: StreamWritePolicy,
        priority: i32,
        frames: usize,
        payload_len: usize,
    ) -> Self {
        Self::with_options(
            name,
            kind,
            capability,
            write_policy,
            priority,
            zakura_quic::WRITE_AHEAD_BYTES,
            frames,
            payload_len,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn with_options(
        name: &'static str,
        kind: u16,
        capability: u64,
        write_policy: StreamWritePolicy,
        priority: i32,
        write_ahead_bytes: usize,
        frames: usize,
        payload_len: usize,
        continuous: bool,
    ) -> Self {
        Self {
            name,
            streams: [Stream {
                kind,
                version: 1,
                frame_cap: 64 * 1024,
                capability,
                write_policy,
                priority,
                write_ahead_bytes,
                queue_depths: Some(StreamQueueDepths {
                    inbound: 4,
                    outbound: 16,
                }),
                ..Stream::PERSISTENT
            }],
            frames,
            payload_len,
            continuous,
            write_timeouts: Arc::new(AtomicUsize::new(0)),
            sessions_started: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Service for ServingPersistentService {
    fn name(&self) -> &'static str {
        self.name
    }

    fn streams(&self) -> &[Stream] {
        &self.streams
    }

    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::InitiatorOnly,
            reopen: true,
        }
    }

    fn add_peer(&self, mut peer: Peer) {
        let kind = self.streams[0].kind;
        let Some((mut recv, send)) = peer.take_stream(kind) else {
            return;
        };
        let cancel = peer.service_cancel_token();
        let frames = self.frames;
        let payload_len = self.payload_len;
        let write_timeouts = self.write_timeouts.clone();
        self.sessions_started.fetch_add(1, Ordering::SeqCst);
        let failure_cause = recv.failure_cause();
        // Drain inbound frames so peer keepalives refresh `freshness_tx`.
        let drain_cancel = cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = drain_cancel.cancelled() => break,
                    item = recv.recv() => {
                        if item.is_none() {
                            break;
                        }
                    }
                }
            }
            if failure_cause.as_ref().and_then(|c| c.get())
                == Some(OrderedStreamFailure::WriteTimeout)
            {
                write_timeouts.fetch_add(1, Ordering::SeqCst);
            }
        });
        let continuous = self.continuous;
        tokio::spawn(async move {
            let mut i = 0_usize;
            while continuous || i < frames {
                let fill = u8::try_from(i % 251).expect("remainder mod 251 fits in u8");
                let frame = Frame {
                    message_type: 1,
                    flags: 0,
                    payload: vec![fill; payload_len],
                };
                i = i.wrapping_add(1);
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    res = send.send(frame) => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            }
        });
    }

    fn remove_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {}
}

/// Simple echo persistent service used as a healthy sibling stream.
#[derive(Debug)]
struct EchoSiblingService {
    streams: [Stream; 1],
}

impl EchoSiblingService {
    fn new() -> Self {
        Self {
            streams: [Stream {
                kind: SIBLING_KIND,
                version: 1,
                frame_cap: 16 * 1024,
                capability: SIBLING_CAP,
                write_policy: StreamWritePolicy::Timeout(Duration::from_secs(5)),
                ..Stream::PERSISTENT
            }],
        }
    }
}

impl Service for EchoSiblingService {
    fn name(&self) -> &'static str {
        "echo-sibling-test"
    }

    fn streams(&self) -> &[Stream] {
        &self.streams
    }

    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::InitiatorOnly,
            reopen: true,
        }
    }

    fn add_peer(&self, mut peer: Peer) {
        let Some((mut recv, send)) = peer.take_stream(SIBLING_KIND) else {
            return;
        };
        let cancel = peer.service_cancel_token();
        tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    frame = recv.recv() => match frame {
                        Some(frame) => frame,
                        None => break,
                    }
                };
                if send.send(frame).await.is_err() {
                    break;
                }
            }
        });
    }

    fn remove_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {}
}

/// Mirrors `block_sync`, `header_sync`, and `discovery` request claims whose
/// `Drop` cancels the session's `stream_token` if the frame write fails or
/// times out before `written()` is called (C2 regression fixture).
#[derive(Debug)]
struct CancellingWriteClaim {
    cancel: CancellationToken,
    written: AtomicBool,
}

impl CancellingWriteClaim {
    fn new(cancel: CancellationToken) -> Self {
        Self {
            cancel,
            written: AtomicBool::new(false),
        }
    }
}

impl FrameWriteClaim for CancellingWriteClaim {
    fn try_start(&self) -> bool {
        !self.cancel.is_cancelled()
    }

    fn written(&self) {
        self.written.store(true, Ordering::SeqCst);
    }
}

impl Drop for CancellingWriteClaim {
    fn drop(&mut self) {
        if !self.written.load(Ordering::SeqCst) {
            self.cancel.cancel();
        }
    }
}

/// Persistent service that sends every frame via `reserve_guarded().send_request`
/// with a [`CancellingWriteClaim`] whose `Drop` cancels `stream_token` on write
/// failure, matching `block_sync` / `header_sync` / `discovery`.
#[derive(Debug)]
struct ClaimedPersistentService {
    streams: [Stream; 1],
    frames: usize,
    payload_len: usize,
    write_timeouts: Arc<AtomicUsize>,
}

impl ClaimedPersistentService {
    fn new(write_policy: StreamWritePolicy, frames: usize, payload_len: usize) -> Self {
        Self {
            streams: [Stream {
                kind: CLAIM_KIND,
                version: 1,
                frame_cap: 64 * 1024,
                capability: CLAIM_CAP,
                write_policy,
                queue_depths: Some(StreamQueueDepths {
                    inbound: 4,
                    outbound: 16,
                }),
                ..Stream::PERSISTENT
            }],
            frames,
            payload_len,
            write_timeouts: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl Service for ClaimedPersistentService {
    fn name(&self) -> &'static str {
        "claimed-persistent-test"
    }

    fn streams(&self) -> &[Stream] {
        &self.streams
    }

    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::InitiatorOnly,
            reopen: true,
        }
    }

    fn add_peer(&self, mut peer: Peer) {
        let Some((mut recv, send)) = peer.take_stream(CLAIM_KIND) else {
            return;
        };
        let cancel = peer.service_cancel_token();
        let failure_cause = recv.failure_cause();
        let write_timeouts = self.write_timeouts.clone();
        let frames = self.frames;
        let payload_len = self.payload_len;

        let drain_cancel = cancel.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = drain_cancel.cancelled() => break,
                    item = recv.recv() => {
                        if item.is_none() {
                            break;
                        }
                    }
                }
            }
            if failure_cause.as_ref().and_then(|c| c.get())
                == Some(OrderedStreamFailure::WriteTimeout)
            {
                write_timeouts.fetch_add(1, Ordering::SeqCst);
            }
        });

        tokio::spawn(async move {
            for i in 0..frames {
                let slot = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    slot = send.reserve_guarded() => match slot {
                        Ok(slot) => slot,
                        Err(_) => break,
                    }
                };
                let fill = u8::try_from(i % 251).expect("remainder mod 251 fits in u8");
                let frame = Frame {
                    message_type: 1,
                    flags: 0,
                    payload: vec![fill; payload_len],
                };
                let claim = Arc::new(CancellingWriteClaim::new(cancel.clone()));
                if !slot.send_request(frame, claim) {
                    break;
                }
            }
        });
    }

    fn remove_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {}
}

struct ServerHarness {
    server_quic: QuicEndpoint,
    client_quic: QuicEndpoint,
    handler: ZakuraProtocolHandler,
    observer: Arc<CloseRecorder>,
    connection: Connection,
    pool: Option<MemoryPool>,
}

impl ServerHarness {
    async fn start(
        seed: u64,
        services: Vec<Arc<dyn Service>>,
        mut server_limits: ZakuraLocalLimits,
        client_quic_cfg: QuicConfig,
        with_pool: bool,
    ) -> Result<Self, BoxError> {
        let registry = Arc::new(ServiceRegistry::new(services)?);
        let caps = registry.supported_capabilities();
        let mut hs = ZakuraHandshakeConfig::for_network(&Network::Mainnet);
        hs.supported_capabilities = caps;
        let observer = Arc::new(CloseRecorder::default());
        let supervisor = ZakuraSupervisorHandle::new(16);

        let (pool, plan) = if with_pool {
            let mut config = Config {
                network: Network::Mainnet,
                ..Config::default()
            };
            config.zakura.quic = server_limits.quic.clone();
            config.zakura.quic.send_window_bytes = server_limits.admitted_send_window_bytes;
            let plan = MemoryPlan::size(64 << 30, &config, &Network::Mainnet)?;
            let pool = plan.build_pool();
            (Some(pool), Some(plan))
        } else {
            (None, None)
        };

        // Ensure server's stream/connection windows are large enough for the
        // test streams.
        server_limits.quic.stream_receive_window_bytes =
            server_limits.quic.stream_receive_window_bytes.max(1 << 20);
        let server_quic = LocalEndpointFactory::with_limits(&server_limits)
            .endpoint(seed)
            .await?;
        let mut handler = ZakuraProtocolHandler::new_with_registry(
            supervisor,
            Network::Mainnet,
            hs,
            server_limits.clone(),
            registry,
        )
        .with_local_node_id(server_quic.local_id())
        .with_transport_observer(observer.clone());
        if let (Some(plan), Some(pool)) = (plan, pool.clone()) {
            handler = handler.with_memory_pool(plan, pool);
        }
        server_quic.serve(handler.clone())?;

        let client_quic = LocalEndpointFactory::new()
            .quic_config(client_quic_cfg)
            .endpoint(seed + 1)
            .await?;
        let server_addr = LocalEndpointFactory::node_addr(&server_quic).await;
        let connection = timeout(
            TEST_TIMEOUT,
            client_quic.connect(server_addr, &[P2P_V2_ALPN]),
        )
        .await??;

        let local_peer = ZakuraPeerId::new(client_quic.local_id().as_bytes().to_vec())?;
        let _negotiated = timeout(
            TEST_TIMEOUT,
            run_native_initiator_handshake_without_trace(
                &connection,
                &server_limits,
                &hs,
                &local_peer,
            ),
        )
        .await??;

        // Wait until the server registers the peer and enters `serve_connection`.
        let peer_id = local_peer;
        await_until("peer registered on server", TEST_TIMEOUT, || {
            handler
                .supervisor
                .inner
                .try_lock()
                .is_ok_and(|state| state.active_by_peer.contains_key(&peer_id))
        })
        .await?;

        Ok(Self {
            server_quic,
            client_quic,
            handler,
            observer,
            connection,
            pool,
        })
    }

    async fn open_request(&self, request_id: u64) -> Result<(SendStream, RecvStream), BoxError> {
        let (mut send, recv) = timeout(TEST_TIMEOUT, self.connection.open_bi()).await??;
        let prelude = StreamPrelude {
            magic: STREAM_PRELUDE_MAGIC,
            stream_kind: REQ_KIND,
            stream_version: 1,
            request_id: Some(request_id),
            max_frame_bytes: 16 * 1024,
        };
        send.write_all(&prelude.encode()?).await?;
        let req = Frame {
            message_type: 1,
            flags: 0,
            payload: vec![1; 16],
        };
        send.write_all(&req.encode(16 * 1024)?).await?;
        let _ = send.finish();
        Ok((send, recv))
    }

    async fn open_persistent(&self, kind: u16) -> Result<(SendStream, RecvStream), BoxError> {
        let (mut send, recv) = timeout(TEST_TIMEOUT, self.connection.open_bi()).await??;
        let prelude = StreamPrelude {
            magic: STREAM_PRELUDE_MAGIC,
            stream_kind: kind,
            stream_version: 1,
            request_id: None,
            max_frame_bytes: 64 * 1024,
        };
        send.write_all(&prelude.encode()?).await?;
        Ok((send, recv))
    }

    async fn shutdown(self) {
        self.connection.close(0u32.into(), b"test done");
        let _ = timeout(TEST_TIMEOUT, self.client_quic.shutdown()).await;
        let _ = timeout(TEST_TIMEOUT, self.server_quic.shutdown()).await;
    }
}

fn small_peer_quic_config(stream_window: u32, conn_window: u32) -> QuicConfig {
    QuicConfig {
        stream_receive_window_bytes: stream_window,
        receive_window_bytes: Some(conn_window),
        ..QuicConfig::default()
    }
}

fn assert_output_stall_close(
    observer: &CloseRecorder,
    client_close: &zakura_quic::ConnectionError,
) {
    assert_eq!(
        observer.outcomes().first().copied().flatten(),
        Some(CloseOutcome::OUTPUT_STALL),
        "expected CloseOutcome::OUTPUT_STALL, got {:?}",
        observer.outcomes()
    );
    assert!(!CloseOutcome::OUTPUT_STALL.is_fault());
    assert!(matches!(
        CloseOutcome::OUTPUT_STALL,
        CloseOutcome::Neutral {
            cause: NeutralCause::StallPolicy,
            detail: "output_stall"
        }
    ));
    match client_close {
        zakura_quic::ConnectionError::ApplicationClosed(close) => {
            assert_eq!(close.error_code, VarInt::from_u32(ZAKURA_CLOSE_NEUTRAL));
            assert_eq!(close.reason.as_ref(), b"output stall");
        }
        other => panic!("expected ApplicationClosed(0, b\"output stall\"), got {other:?}"),
    }
}

/// The stream resets and releases its output even if each frame meets its deadline.
#[tokio::test]
async fn request_response_trickle_reader_releases_output() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let service = Arc::new(BulkRequestService::new(
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        400,
        1_000,
    ));
    let harness = ServerHarness::start(
        96_100,
        vec![service],
        limits,
        small_peer_quic_config(64 * 1024, 128 * 1024),
        false,
    )
    .await?;

    // Request 1: trickle-read 8 KiB every 180 ms (~45 KB/s — below the 100 KB/s
    // floor, yet strictly faster than the 250 ms per-frame timeout!). Using
    // `read_chunk` avoids `RecvStream::read`'s 64 KiB read-ahead so every read
    // grants one 8 KiB `MAX_STREAM_DATA` update (1/8 of the 64 KiB window).
    // Under the old per-frame timeout, all 400 frames (~403 KB) would trickle
    // for ~9 s; `WriteBudget` depletes ~98 ms per burst and resets in < 2 s.
    let started = Instant::now();
    let (_send1, mut recv1) = harness.open_request(1).await?;
    let mut reset_seen = false;
    while started.elapsed() < Duration::from_secs(5) {
        match timeout(Duration::from_secs(2), recv1.read_chunk(8 * 1024)).await? {
            Ok(Some(_)) => tokio::time::sleep(Duration::from_millis(180)).await,
            Ok(None) => break,
            Err(_) => {
                reset_seen = true;
                break;
            }
        }
    }
    assert!(
        reset_seen,
        "trickle reader must hit WriteBudget and receive a stream reset (elapsed {:?})",
        started.elapsed()
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "trickle reader held response for {:?}, expected well under 3 s",
        started.elapsed()
    );

    await_until(
        "output gate returns to 0 after the timeout",
        TEST_TIMEOUT,
        || harness.handler.resources.usage().output_bytes() == 0,
    )
    .await?;
    assert!(
        harness.observer.outcomes().is_empty(),
        "one timeout must not close the connection"
    );

    harness.shutdown().await;
    Ok(())
}

/// Repeated timeouts release the output grant and permit for each response.
#[tokio::test]
async fn repeated_response_timeouts_reset_only_the_stream() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let service = Arc::new(BulkRequestService::new(
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        200,
        1_000,
    ));
    let harness = ServerHarness::start(
        96_110,
        vec![service],
        limits,
        small_peer_quic_config(64 * 1024, 128 * 1024),
        false,
    )
    .await?;

    for id in 1..=3 {
        let (_send, mut recv) = harness.open_request(id).await?;
        await_until("server charges response output", TEST_TIMEOUT, || {
            harness.handler.resources.usage().output_bytes() > 0
        })
        .await?;
        await_until("timeout frees output and permit", TEST_TIMEOUT, || {
            harness.handler.resources.usage().output_bytes() == 0
                && harness.handler.resources.usage().owners.total() == 0
        })
        .await?;
        assert!(matches!(
            recv.read_to_end(usize::MAX).await,
            Err(zakura_quic::ReadToEndError::Read(
                zakura_quic::ReadError::Reset(code)
            )) if code == VarInt::from_u32(ZAKURA_CLOSE_NEUTRAL)
        ));
        assert!(harness.connection.close_reason().is_none());
    }

    harness.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn persistent_timeouts_release_output_and_keep_connection_open() -> Result<(), BoxError> {
    let _guard = zakura_test::init();

    for (idx, trickle) in [false, true].into_iter().enumerate() {
        let limits = ZakuraLocalLimits::from_config(&Config::default());
        let service = Arc::new(ServingPersistentService::new(
            "serving-persistent-test",
            PERSIST_KIND,
            PERSIST_CAP,
            StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
            0,
            300,
            1_000,
        ));
        let seed =
            96_120_u64 + u64::try_from(idx).expect("two-element bool slice index fits in u64") * 10;
        let harness = ServerHarness::start(
            seed,
            vec![service.clone()],
            limits,
            small_peer_quic_config(64 * 1024, 128 * 1024),
            false,
        )
        .await?;

        for round in 1..=2 {
            let (_send, mut recv) = harness.open_persistent(PERSIST_KIND).await?;
            if trickle {
                let deadline = Instant::now() + Duration::from_secs(5);
                while Instant::now() < deadline {
                    match timeout(Duration::from_secs(2), recv.read_chunk(8 * 1024)).await? {
                        Ok(Some(_)) => tokio::time::sleep(Duration::from_millis(180)).await,
                        Ok(None) | Err(_) => break,
                    }
                }
            }
            await_until("session times out and frees output", TEST_TIMEOUT, || {
                service.write_timeouts.load(Ordering::SeqCst) >= round
                    && harness.handler.resources.usage().output_bytes() == 0
            })
            .await?;
            assert!(harness.connection.close_reason().is_none());
        }

        harness.shutdown().await;
    }
    Ok(())
}

#[tokio::test]
async fn conformant_single_regulation_pause_stays_open() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let service = Arc::new(BulkRequestService::new(
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        200,
        1_000,
    ));
    let harness = ServerHarness::start(
        96_150,
        vec![service],
        limits,
        small_peer_quic_config(64 * 1024, 128 * 1024),
        false,
    )
    .await?;

    let (_s1a, mut r1a) = harness.open_request(1).await?;
    let (_s1b, mut r1b) = harness.open_request(2).await?;
    await_until(
        "both concurrent requests admitted and holding output",
        TEST_TIMEOUT,
        || {
            harness.handler.resources.usage().owners.installed >= 2
                && harness.handler.resources.usage().output_bytes() > 0
        },
    )
    .await?;
    await_until(
        "both concurrent requests time out and release output",
        TEST_TIMEOUT,
        || {
            harness.handler.resources.usage().output_bytes() == 0
                && harness.handler.resources.usage().owners.total() == 0
        },
    )
    .await?;
    assert!(r1a.read_to_end(usize::MAX).await.is_err());
    assert!(r1b.read_to_end(usize::MAX).await.is_err());
    assert!(
        harness.observer.outcomes().is_empty(),
        "concurrent timeouts must leave the connection open"
    );

    // Peer resumes normal reading: Request 3 succeeds in full.
    let (_s3, mut r3) = harness.open_request(3).await?;
    let answer = timeout(TEST_TIMEOUT, r3.read_to_end(usize::MAX)).await??;
    assert_eq!(answer.len(), 200 * (FRAME_HEADER_BYTES + 1_000));
    assert!(harness.observer.outcomes().is_empty());

    harness.shutdown().await;
    Ok(())
}

/// Repeated low-priority write timeouts must leave the connection open when
/// a higher-priority stream consumes the local send window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_priority_starvation_does_not_close_connection() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let mut limits = ZakuraLocalLimits::from_config(&Config::default());
    // Tight local send window (64 KiB) so the high-priority stream (with
    // 256 KiB write-ahead) continuously saturates our own `send_window` without
    // ever exhausting peer `MAX_DATA` or `MAX_STREAM_DATA`.
    limits.admitted_send_window_bytes = MIN_QUIC_WINDOW_BYTES;

    let high = Arc::new(ServingPersistentService::with_options(
        "high-prio-test",
        HIGH_PRIO_KIND,
        HIGH_PRIO_CAP,
        StreamWritePolicy::UntilCancelled,
        30,
        zakura_quic::MAX_WRITE_AHEAD_BYTES,
        0,
        60 * 1024,
        true,
    ));
    let low = Arc::new(ServingPersistentService::with_options(
        "low-prio-test",
        LOW_PRIO_KIND,
        LOW_PRIO_CAP,
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        0,
        zakura_quic::WRITE_AHEAD_BYTES,
        0,
        60 * 1024,
        true,
    ));
    // Keep an unrelated stream blocked on peer flow control throughout the test.
    let isolated = Arc::new(ServingPersistentService::new(
        "isolated-max-stream-data-test",
        ISOLATED_KIND,
        ISOLATED_CAP,
        StreamWritePolicy::UntilCancelled,
        -10,
        500,
        16 * 1024,
    ));
    // Give the drained streams room for several 256 KiB write-ahead batches.
    // A 128 KiB stream window can stall the high-priority writer on peer
    // credit and let the low-priority writer drain the local send window.
    let peer_cfg = small_peer_quic_config(1024 * 1024, 16 * 1024 * 1024);
    let harness = ServerHarness::start(
        96_160,
        vec![high.clone(), low.clone(), isolated],
        limits,
        peer_cfg,
        false,
    )
    .await?;

    // Wait for the unread stream to exhaust its credit before high-priority
    // traffic can prevent it from filling its window.
    let blocked = harness.connection.load().frame_rx.stream_data_blocked;
    let _unread_isolated = harness.open_persistent(ISOLATED_KIND).await?;
    await_until(
        "isolated stream reaches MAX_STREAM_DATA",
        TEST_TIMEOUT,
        || harness.connection.load().frame_rx.stream_data_blocked > blocked,
    )
    .await?;
    let (_hi_send, mut hi_recv) = harness.open_persistent(HIGH_PRIO_KIND).await?;
    // Continuously drain HIGH_PRIO at full speed so the peer actively ACKs
    // megabytes/sec while HIGH_PRIO keeps the 64 KiB send_window saturated.
    let hi_bytes = Arc::new(AtomicUsize::new(0));
    let hi_bytes_reader = hi_bytes.clone();
    let drainer = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        while let Ok(Some(n)) = hi_recv.read(&mut buf).await {
            hi_bytes_reader.fetch_add(n, Ordering::Relaxed);
        }
    });

    // Wait until HIGH_PRIO is actively streaming.
    await_until("HIGH_PRIO streaming", TEST_TIMEOUT, || {
        hi_bytes.load(Ordering::Relaxed) >= 512 * 1024
    })
    .await?;

    // Keep the high-priority stream moving through three low-priority timeouts.
    let mut low_streams = Vec::new();
    for round in 1..=3 {
        let (ls, mut lr) = harness.open_persistent(LOW_PRIO_KIND).await?;
        let reader = tokio::spawn(async move {
            let mut buf = vec![0u8; 64 * 1024];
            while let Ok(Some(_)) = lr.read(&mut buf).await {}
        });
        low_streams.push((ls, reader));
        await_until(
            "LOW_PRIO starves behind HIGH_PRIO and hits WriteTimeout",
            TEST_TIMEOUT,
            || low.write_timeouts.load(Ordering::SeqCst) >= round,
        )
        .await?;
    }
    assert!(
        low.write_timeouts.load(Ordering::SeqCst) >= 3,
        "expected >= 3 low-priority write timeouts under local priority starvation"
    );

    // Even after repeated LOW_PRIO write timeouts alongside an unread
    // MAX_STREAM_DATA sibling, the connection MUST stay open and HIGH_PRIO
    // keeps flowing.
    let bytes_before = hi_bytes.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        hi_bytes.load(Ordering::Relaxed) > bytes_before,
        "HIGH_PRIO must keep delivering while peer actively ACKs"
    );
    assert!(
        harness.connection.close_reason().is_none(),
        "local priority starvation must never close the connection: {:?}",
        harness.observer.outcomes()
    );
    assert!(harness.observer.outcomes().is_empty());

    drainer.abort();
    for (_ls, reader) in low_streams {
        reader.abort();
    }
    drop(_unread_isolated);
    harness.shutdown().await;
    Ok(())
}

/// Record the failure before dropping the frame claim cancels the session.
#[tokio::test]
async fn cancelling_write_claim_preserves_session_timeout() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let service = Arc::new(ClaimedPersistentService::new(
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        300,
        1_000,
    ));
    let harness = ServerHarness::start(
        96_168,
        vec![service.clone()],
        limits,
        small_peer_quic_config(64 * 1024, 128 * 1024),
        false,
    )
    .await?;

    for round in 1..=2 {
        let _stream = harness.open_persistent(CLAIM_KIND).await?;
        await_until("claimed session records timeout", TEST_TIMEOUT, || {
            service.write_timeouts.load(Ordering::SeqCst) >= round
                && harness.handler.resources.usage().output_bytes() == 0
        })
        .await?;
        assert!(harness.connection.close_reason().is_none());
    }

    harness.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn repeated_session_timeouts_keep_sibling_alive() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let isolated = Arc::new(ServingPersistentService::new(
        "isolated-relay-test",
        ISOLATED_KIND,
        ISOLATED_CAP,
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        0,
        300,
        1_000,
    ));
    let sibling = Arc::new(EchoSiblingService::new());
    // Stream window (64 KiB) << connection window (4 MiB) so stalling the
    // isolated stream hits `MAX_STREAM_DATA` only, not connection `MAX_DATA`.
    let harness = ServerHarness::start(
        96_170,
        vec![isolated.clone(), sibling],
        limits,
        small_peer_quic_config(64 * 1024, 4 * 1024 * 1024),
        false,
    )
    .await?;

    let (mut sib_send, mut sib_recv) = harness.open_persistent(SIBLING_KIND).await?;
    let mut stalled_streams = Vec::new();

    for round in 1..=3 {
        let stream = harness.open_persistent(ISOLATED_KIND).await?;
        stalled_streams.push(stream);
        await_until("isolated session hits WriteTimeout", TEST_TIMEOUT, || {
            isolated.write_timeouts.load(Ordering::SeqCst) >= round
        })
        .await?;
    }

    // Connection and sibling stream MUST still be healthy!
    assert!(
        harness.observer.outcomes().is_empty(),
        "isolated service write timeouts must not close the shared connection"
    );
    assert!(harness.connection.close_reason().is_none());

    let ping = Frame {
        message_type: 1,
        flags: 0,
        payload: b"sibling-alive".to_vec(),
    };
    sib_send.write_all(&ping.encode(16 * 1024)?).await?;
    let echoed = timeout(
        TEST_TIMEOUT,
        read_frame(
            &mut sib_recv,
            16 * 1024,
            FrameFilter::new(None, InboundReader::Persistent),
            Duration::from_secs(2),
            Some(Duration::from_secs(2)),
        ),
    )
    .await??;
    assert_eq!(echoed, ping);

    drop(stalled_streams);
    harness.shutdown().await;
    Ok(())
}

/// Simulate 61 s without ACKs after the peer exhausts its connection window.
/// The handler must release the output grant and memory leases even though
/// the stream itself has no write deadline.
#[tokio::test]
async fn queued_output_without_acks_closes_and_releases_memory_pool_leases() -> Result<(), BoxError>
{
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());

    let service = Arc::new(ServingPersistentService::new(
        "until-cancelled-serving",
        PERSIST_KIND,
        PERSIST_CAP,
        StreamWritePolicy::UntilCancelled,
        0,
        500,
        1_000,
    ));
    // Connection window (64 KiB) < stream window (256 KiB) so the server
    // exhausts connection-level `MAX_DATA` and emits `DATA_BLOCKED`.
    let harness = ServerHarness::start(
        96_180,
        vec![service],
        limits,
        small_peer_quic_config(256 * 1024, 64 * 1024),
        true,
    )
    .await?;

    let pool = harness
        .pool
        .clone()
        .expect("harness started with a MemoryPool");
    assert!(
        pool.snapshot().consumers[Consumer::Sessions.index()].leased > 0,
        "admitted connection holds a Sessions lease in MemoryPool"
    );

    let _stream = harness.open_persistent(PERSIST_KIND).await?;
    await_until("server fills the connection window", TEST_TIMEOUT, || {
        harness.connection.load().frame_rx.data_blocked > 0
    })
    .await?;
    // Allow the final ACK to reach the load snapshot. Advance in one step
    // so the peer cannot acknowledge any intervening keepalives.
    tokio::time::sleep(3 * zakura_quic::LOAD_INTERVAL).await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    let closed = timeout(Duration::from_secs(6), harness.connection.closed()).await?;

    await_until(
        "watchdog teardown releases FrameGate and MemoryPool leases",
        TEST_TIMEOUT,
        || {
            let snap = pool.snapshot();
            harness.handler.resources.usage().output_bytes() == 0
                && harness.handler.resources.usage().owners.total() == 0
                && snap.consumers[Consumer::Sessions.index()].leased == 0
                && snap.consumers[Consumer::Serving.index()].leased == 0
                && !harness.observer.outcomes().is_empty()
        },
    )
    .await?;
    assert_output_stall_close(&harness.observer, &closed);

    harness.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn legitimate_stop_sending_never_counts_as_output_stall() -> Result<(), BoxError> {
    let _guard = zakura_test::init();
    let limits = ZakuraLocalLimits::from_config(&Config::default());
    let service = Arc::new(BulkRequestService::new(
        StreamWritePolicy::Timeout(SHORT_WRITE_TIMEOUT),
        200,
        1_000,
    ));
    let harness = ServerHarness::start(
        96_190,
        vec![service],
        limits,
        small_peer_quic_config(64 * 1024, 128 * 1024),
        false,
    )
    .await?;

    for req_id in 1..=4_u64 {
        let (_send, mut recv) = harness.open_request(req_id).await?;
        await_until("server starts writing response", TEST_TIMEOUT, || {
            harness.handler.resources.usage().output_bytes() > 0
        })
        .await?;
        recv.stop(VarInt::from_u32(0))?;
        await_until("stopped response frees output gate", TEST_TIMEOUT, || {
            harness.handler.resources.usage().output_bytes() == 0
        })
        .await?;
    }

    assert!(
        harness.observer.outcomes().is_empty(),
        "legitimate STOP_SENDING must never record an output stall"
    );

    // Request 5 completes normally in full.
    let (_s5, mut r5) = harness.open_request(5).await?;
    let answer = timeout(TEST_TIMEOUT, r5.read_to_end(usize::MAX)).await??;
    assert_eq!(answer.len(), 200 * (FRAME_HEADER_BYTES + 1_000));
    assert!(harness.observer.outcomes().is_empty());

    harness.shutdown().await;
    Ok(())
}

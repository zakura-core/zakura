//! Authenticated connections (API-4), their statistics (OBS-4, OBS-12) and
//! the per-connection sample (OBS-3).

use std::{
    fmt,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use quinn_proto::{ConnectionError, ConnectionStats, StreamId, VarInt};
use zakura_rt::{
    sync::{oneshot, Mutex, PoisonError},
    time::Instant,
};

use crate::{
    composite::COMPOSITE_KEY_TAGS,
    credential::NodeCredential,
    driver::{ConnCmd, ConnRef, ConnShared},
    key::{NodeId, NodeKey},
    key_list::NodeKeyList,
    stream::{RecvStream, SendStream},
};

/// How often the connection task samples stats and re-checks the remote
/// address (PATH-3, OBS-3).
pub(crate) const SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

/// Decides whether a migrated address must close the connection (PATH-3).
pub type BanCheck = Arc<dyn Fn(IpAddr) -> bool + Send + Sync>;

/// One per-connection sample, for the `quic_conn` trace table (OBS-3).
#[derive(Clone, Debug)]
pub struct ConnSample {
    /// The connection's process-unique ID, as [`Conn::stable_id`] returns.
    pub stable_id: usize,
    /// Whether this node dialed the connection.
    pub outbound: bool,
    /// The TLS-proven remote node ID.
    pub remote_id: NodeId,
    /// The admitted IP (PATH-4).
    pub admitted_ip: IpAddr,
    /// Smoothed RTT.
    pub rtt: Duration,
    /// Congestion window in bytes.
    pub cwnd: u64,
    /// Packets lost.
    pub lost_packets: u64,
    /// Congestion events.
    pub congestion_events: u64,
    /// UDP payload bytes sent.
    pub bytes_sent: u64,
    /// UDP payload bytes received.
    pub bytes_received: u64,
    /// Current path MTU.
    pub current_mtu: u16,
    /// Bytes in flight after the last ACK batch (OBS-12).
    pub bytes_in_flight: u64,
    /// Time streams waited on flow control or the send window (OBS-12).
    pub send_blocked: Duration,
    /// The close reason, set only on the final sample.
    pub close_reason: Option<String>,
}

/// Receives per-connection samples every 10 s and on close (OBS-3).
pub type ConnObserver = Arc<dyn Fn(&ConnSample) + Send + Sync>;

/// Connection statistics (OBS-4, OBS-12).
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ConnStats {
    /// quinn-proto's counters: UDP, frames (including `DATA_BLOCKED` and
    /// `STREAM_DATA_BLOCKED`) and the path (RTT, congestion window, losses,
    /// MTU and black holes).
    pub connection: ConnectionStats,
    /// What the instrumented congestion controller saw.
    pub congestion: CongestionStats,
    /// Counters the driver keeps.
    pub driver: DriverStats,
}

/// Congestion controller state (OBS-12).
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct CongestionStats {
    /// Congestion window in bytes.
    pub window: u64,
    /// Slow-start threshold in bytes, if the controller has one.
    pub ssthresh: Option<u64>,
    /// Pacing rate in bits per second, if the controller sets one.
    pub pacing_rate_bps: Option<u64>,
    /// Bytes in flight after the last ACK batch.
    pub bytes_in_flight: u64,
    /// Whether the connection was application-limited before the last ACKs.
    pub app_limited: bool,
    /// Bytes acknowledged.
    pub acked_bytes: u64,
}

/// Counters the driver keeps beside quinn-proto's (OBS-12).
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct DriverStats {
    /// Bytes Zakura handed over that quinn-proto hasn't accepted yet.
    pub queued_send_bytes: u64,
    /// Time writes waited on stream or connection flow control or the send
    /// window, summed over streams.
    pub send_blocked: Duration,
    /// Send system calls.
    pub transmits: u64,
    /// Datagrams sent; above `transmits` when GSO batches them.
    pub datagrams_sent: u64,
    /// Datagrams the endpoint routed to this connection.
    pub datagrams_received: u64,
    /// Datagrams the endpoint dropped because this connection's queue was
    /// full (SPEC §6a).
    pub queue_drops: u64,
    /// Sends that failed with an error other than `WouldBlock`.
    pub send_errors: u64,
}

/// Runtime limits for one connection (API-9).
///
/// Each `None` keeps the current value. The connection task applies the
/// limits in order with the connection's other commands and announces raised
/// limits to the peer at once. A lowered limit takes effect as the peer uses
/// up the credit it already holds; quinn-proto never revokes granted credit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct ConnLimits {
    /// Connection-level receive window: stream bytes the peer may send beyond
    /// what this node has read.
    pub receive_window: Option<u64>,
    /// Connection-level send window: unacknowledged stream bytes this node
    /// keeps in flight and buffered. With `unsent_low_watermark_bytes` set,
    /// it caps the gated window (CTRL-42).
    pub send_window: Option<u64>,
    /// Bidirectional streams the peer may have open at once.
    pub max_bidi_streams: Option<u32>,
}

impl ConnLimits {
    /// Sets how many bidirectional streams the peer may have open.
    pub fn with_max_bidi_streams(mut self, streams: u32) -> Self {
        self.max_bidi_streams = Some(streams);
        self
    }

    /// Sets the connection-level receive window, before credit holds
    /// (API-10).
    pub fn with_receive_window(mut self, bytes: u64) -> Self {
        self.receive_window = Some(bytes);
        self
    }

    /// Sets the connection-level send window.
    pub fn with_send_window(mut self, bytes: u64) -> Self {
        self.send_window = Some(bytes);
        self
    }
}

/// A connection's buffer and traffic state, published by its connection task
/// (API-9).
///
/// [`Conn::load`] reads the latest snapshot without a round trip to the task,
/// so a peer routine can check it on every tick. The task publishes at most
/// every [`LOAD_INTERVAL`] while the connection is active, and once more when
/// it goes idle, so a snapshot lags by at most that interval. Counters only
/// grow.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct ConnLoad {
    /// The peer's current address. It differs from [`Conn::admitted_addr`]
    /// after the peer migrates (PATH-3).
    pub remote: SocketAddr,
    /// Stream bytes handed to this node's readers.
    pub delivered_bytes: u64,
    /// Stream bytes this node's writers queued that quinn-proto hasn't
    /// accepted yet.
    pub queued_send_bytes: u64,
    /// Streams whose writes wait on flow control or the send window.
    pub send_blocked_streams: u64,
    /// Datagram bytes routed to this connection and not yet processed.
    pub queued_datagram_bytes: u64,
    /// Datagrams dropped because this connection's queue was full.
    pub queue_drops: u64,
    /// Bidirectional streams the peer has open, including ones not yet
    /// accepted.
    pub remote_open_streams: u64,
    /// The current limits (see [`ConnLimits`]).
    pub receive_window: u64,
    /// The current connection-level send window.
    pub send_window: u64,
    /// The current limit on the peer's open bidirectional streams.
    pub max_bidi_streams: u64,
    /// UDP datagrams and bytes received.
    pub udp_rx: quinn_proto::UdpStats,
    /// Frames received, by type (for example ACK, PING, STREAM,
    /// `DATA_BLOCKED`, `STREAM_DATA_BLOCKED`, `RESET_STREAM`).
    pub frame_rx: quinn_proto::FrameStats,
    /// Frames sent, by type (including `DATA_BLOCKED` and
    /// `STREAM_DATA_BLOCKED`).
    pub frame_tx: quinn_proto::FrameStats,
    /// Bytes acknowledged since the connection started (OBS-12).
    pub acked_bytes: u64,
    /// Current unacknowledged bytes in flight, updated on every packet send,
    /// ACK batch, and loss event (API-9).
    pub bytes_in_flight: u64,
    /// Sends that failed with an error other than `WouldBlock`.
    pub send_errors: u64,
    /// Packets sent since the connection opened. `quinn-proto` keeps
    /// counting across path migrations, so this covers every path.
    pub path_sent_packets: u64,
    /// Packets declared lost since the connection opened, across path
    /// migrations as [`Self::path_sent_packets`] is.
    pub path_lost_packets: u64,
    /// Minimum RTT observed on the current path, if any ACK has arrived.
    pub min_rtt: Option<Duration>,
    /// Windowed-max stream receive rate in bytes/sec from this peer, if measured.
    pub rate_in: Option<u64>,
    /// Windowed-max outbound delivery rate in bytes/sec to this peer, if measured.
    pub rate_out: Option<u64>,
    /// Current congestion window in bytes (`quinn_proto::PathStats::cwnd`).
    pub cwnd: u64,
    /// Stream bytes accepted into quinn-proto's send buffer.
    pub accepted_send_bytes: u64,
    /// The sequence number of the last [`Conn::set_limits`] call the
    /// connection task applied, or 0 before the first.
    pub limits_applied: u64,
    /// Receive credit the peer may still use beyond the current receive
    /// window less live holds (API-10). quinn-proto never revokes granted
    /// credit, so lowering the window leaves the granted excess with the
    /// peer until reads repay it. The task counts its own reads and the
    /// readable bytes it discards when it stops a stream. quinn-proto also
    /// repays the excess with bytes it discards itself (a peer's reset, or
    /// data arriving for a stopped stream) and doesn't report them, so this
    /// value can stay above the true excess until later reads repay it.
    pub receive_credit_excess: u64,
    /// Smoothed round-trip time, which [`RttReader`] reads.
    pub(crate) rtt: Duration,
}

/// The longest a [`ConnLoad`] snapshot lags while the connection is active.
pub const LOAD_INTERVAL: Duration = Duration::from_millis(50);

impl ConnLoad {
    pub(crate) fn new(remote: SocketAddr) -> Self {
        Self {
            remote,
            delivered_bytes: 0,
            queued_send_bytes: 0,
            send_blocked_streams: 0,
            queued_datagram_bytes: 0,
            queue_drops: 0,
            remote_open_streams: 0,
            receive_window: 0,
            send_window: 0,
            max_bidi_streams: 0,
            udp_rx: quinn_proto::UdpStats::default(),
            frame_rx: quinn_proto::FrameStats::default(),
            frame_tx: quinn_proto::FrameStats::default(),
            acked_bytes: 0,
            bytes_in_flight: 0,
            send_errors: 0,
            path_sent_packets: 0,
            path_lost_packets: 0,
            min_rtt: None,
            rate_in: None,
            rate_out: None,
            cwnd: 0,
            accepted_send_bytes: 0,
            limits_applied: 0,
            receive_credit_excess: 0,
            rtt: Duration::ZERO,
        }
    }

    /// A load that reports only a path estimate, for other crates' tests.
    #[cfg(any(test, zakura_sim, feature = "test-support"))]
    pub fn with_path(min_rtt: Duration, rate_in: u64, rate_out: u64) -> Self {
        Self {
            min_rtt: Some(min_rtt),
            rate_in: Some(rate_in),
            rate_out: Some(rate_out),
            ..Self::new(SocketAddr::from(([127, 0, 0, 1], 0)))
        }
    }
}

/// Reads one connection's smoothed round-trip time from its latest
/// [`ConnLoad`] without keeping the connection open, so a service can hold
/// it for as long as its session runs.
#[derive(Clone, Debug)]
pub struct RttReader(zakura_rt::sync::Weak<ConnShared>);

impl RttReader {
    /// The smoothed round-trip time in the connection's latest snapshot,
    /// which lags by at most [`LOAD_INTERVAL`] while the connection is
    /// active. `None` once the connection is gone.
    pub fn rtt(&self) -> Option<Duration> {
        let shared = self.0.upgrade()?;
        let rtt = shared.load.borrow().rtt;
        Some(rtt)
    }
}

/// The endpoint's observer and ban check, read by connection tasks.
#[derive(Default)]
pub(crate) struct Hooks {
    observer: Mutex<Option<ConnObserver>>,
    ban: Mutex<Option<BanCheck>>,
}

impl Hooks {
    pub(crate) fn observer(&self) -> Option<ConnObserver> {
        self.observer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_observer(&self, observer: ConnObserver) {
        *self.observer.lock().unwrap_or_else(PoisonError::into_inner) = Some(observer);
    }

    pub(crate) fn set_ban(&self, ban: BanCheck) {
        *self.ban.lock().unwrap_or_else(PoisonError::into_inner) = Some(ban);
    }

    pub(crate) fn is_banned(&self, ip: IpAddr) -> bool {
        let ban = self
            .ban
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        ban.is_some_and(|banned| banned(ip))
    }
}

/// An authenticated QUIC connection.
///
/// Cloning shares the connection. When the last clone and the last stream
/// drop, the connection closes with application code 0 (API-4).
#[derive(Clone)]
pub struct Conn {
    inner: ConnRef,
    /// The credential the peer proved in TLS. The verifier accepted it only
    /// with an Ed25519 key (TLS-4).
    remote: Arc<NodeCredential>,
    /// The node ID this endpoint dialed. `None` on an accepted connection.
    dialed_id: Option<NodeId>,
    admitted_addr: SocketAddr,
    admitted_at: Instant,
    source_validated: bool,
    alpn: Arc<[u8]>,
}

impl fmt::Debug for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Conn")
            .field("remote_id", &self.remote_id())
            .field("dialed_id", &self.dialed_id)
            .field("admitted_addr", &self.admitted_addr)
            .field("admitted_at", &self.admitted_at)
            .field("source_validated", &self.source_validated)
            .field("alpn", &String::from_utf8_lossy(&self.alpn))
            .finish()
    }
}

impl Conn {
    pub(crate) fn new(
        inner: ConnRef,
        remote: Arc<NodeCredential>,
        dialed_id: Option<NodeId>,
        admitted_addr: SocketAddr,
        admitted_at: Instant,
        source_validated: bool,
        alpn: Vec<u8>,
    ) -> Self {
        Self {
            inner,
            remote,
            dialed_id,
            admitted_addr,
            admitted_at,
            source_validated,
            alpn: alpn.into(),
        }
    }

    /// The peer's node ID, derived from the credential it proved in the TLS
    /// handshake (TLS-8).
    ///
    /// On a dial this can differ from [`Self::dialed_id`]: the peer has
    /// added keys since the dialer learned its ID, and this is its ID now.
    pub fn remote_id(&self) -> NodeId {
        self.remote.node_id()
    }

    /// The node ID this endpoint dialed to open the connection, which the
    /// peer proved it also answers to (TLS-7). `None` on a connection this
    /// endpoint accepted.
    pub fn dialed_id(&self) -> Option<NodeId> {
        self.dialed_id
    }

    /// The earlier node IDs this handshake proves for the peer (TLS-7):
    /// each ID, other than [`Self::remote_id`], that names a prefix of the
    /// peer's key list which includes the keys the handshake was signed
    /// with, held in full. At most [`crate::MAX_EARLIER_NODE_IDS`], shortest
    /// list first.
    ///
    /// Every ID the peer had before it added keys is among them, as long as
    /// it still signs with the keys that ID names. A peer adds keys only at
    /// the end of its list (ID-8), so these are exactly those IDs, and only
    /// the holder of the signing keys can prove any of them. The peer is the
    /// node each of these IDs names, on a connection it opened as much as on
    /// one it accepted. On a dial, the dialed ID is [`Self::remote_id`] or
    /// one of these. An ID that the peer's key list only hashes to proves
    /// nothing: it is listed only when the peer signed with the keys it
    /// names.
    pub fn remote_earlier_ids(&self) -> Vec<NodeId> {
        let current = self.remote_id();
        self.remote
            .proven_ids(&COMPOSITE_KEY_TAGS)
            .filter(|id| *id != current)
            .collect()
    }

    /// The key list the peer proved in the TLS handshake: the list its node
    /// ID is the hash of (TLS-8).
    pub fn remote_key_list(&self) -> &NodeKeyList {
        self.remote.key_list()
    }

    /// The Ed25519 key the peer proved in the TLS handshake (TLS-8).
    pub fn remote_key(&self) -> NodeKey {
        self.remote
            .ed25519()
            .expect("the TLS verifiers accept only a credential with an Ed25519 key")
    }

    /// The IP admitted at accept or dial time. It never changes (PATH-4).
    pub fn admitted_ip(&self) -> IpAddr {
        self.admitted_addr.ip()
    }

    /// The socket address admitted at accept or dial time.
    pub fn admitted_addr(&self) -> SocketAddr {
        self.admitted_addr
    }

    /// When the endpoint admitted the attempt: its `Accept` for an inbound
    /// connection, and the start of the winning attempt for an outbound one.
    /// An acceptor measures a whole-handshake deadline from here.
    pub fn admitted_at(&self) -> Instant {
        self.admitted_at
    }

    /// Whether the source address was validated before TLS started: by a
    /// Retry token for an inbound connection ([`IncomingInfo::validated`]),
    /// and always for an outbound one, whose address this node dialed.
    ///
    /// [`IncomingInfo::validated`]: crate::IncomingInfo::validated
    pub fn source_validated(&self) -> bool {
        self.source_validated
    }

    /// The negotiated ALPN.
    pub fn alpn(&self) -> &[u8] {
        &self.alpn
    }

    /// Opens a bidirectional stream.
    ///
    /// Waits while the peer's stream limit is reached. The peer learns of the
    /// stream when the first byte arrives.
    ///
    /// Cancel safe: a stream opened for a dropped call goes to the next call.
    pub async fn open_bi(&self) -> Result<(SendStream, RecvStream), ConnectionError> {
        let id = self
            .request(false, |reply| ConnCmd::OpenBi { reply })
            .await?;
        Ok(self.streams(id))
    }

    /// Accepts the peer's next bidirectional stream.
    ///
    /// Cancel safe: a stream accepted for a dropped call goes to the next call.
    pub async fn accept_bi(&self) -> Result<(SendStream, RecvStream), ConnectionError> {
        let id = self
            .request(true, |reply| ConnCmd::AcceptBi { reply })
            .await?;
        Ok(self.streams(id))
    }

    /// Closes the connection with an application error code and reason.
    pub fn close(&self, code: VarInt, reason: &[u8]) {
        self.inner.shared.set_closed(ConnectionError::LocallyClosed);
        let _ = self.inner.send(ConnCmd::Close {
            code,
            reason: Bytes::copy_from_slice(reason),
        });
    }

    /// Resolves when the connection closes, with the reason.
    pub async fn closed(&self) -> ConnectionError {
        let mut closed = self.inner.shared.closed.subscribe();
        let reason = closed
            .wait_for(Option::is_some)
            .await
            .map(|reason| reason.clone());
        match reason {
            Ok(reason) => reason.unwrap_or(ConnectionError::LocallyClosed),
            Err(_) => self.inner.shared.close_reason(),
        }
    }

    /// The close reason, if the connection has closed.
    pub fn close_reason(&self) -> Option<ConnectionError> {
        self.inner.shared.closed.borrow().clone()
    }

    /// The latest buffer and traffic snapshot (API-9). Reads shared state;
    /// never waits on the connection task.
    pub fn load(&self) -> ConnLoad {
        *self.inner.shared.load.borrow()
    }

    /// Returns a cloneable watch receiver for [`ConnLoad`] snapshots
    /// (`min_rtt`, `rate_in`, `rate_out`, updated every [`LOAD_INTERVAL`])
    /// without keeping the connection open.
    pub fn subscribe_load(&self) -> zakura_rt::sync::watch::Receiver<ConnLoad> {
        self.inner.shared.load.subscribe()
    }

    /// A reader of this connection's smoothed round-trip time that does not
    /// hold the connection open.
    pub fn rtt_reader(&self) -> RttReader {
        RttReader(zakura_rt::sync::downgrade(&self.inner.shared))
    }

    /// A probe that reads [`Self::load`]'s snapshot without holding the
    /// connection open, for the simulator's transport taps.
    #[cfg(zakura_sim)]
    pub fn load_probe(&self) -> crate::LoadProbe {
        crate::LoadProbe::of(&self.inner.shared)
    }

    /// Observes the release of this connection's admission slot after shutdown drain.
    #[cfg(zakura_sim)]
    pub fn slot_probe(&self) -> crate::SlotProbe {
        self.inner
            .shared
            .slot_release
            .get()
            .expect("the endpoint installs the slot probe before spawning the connection")
            .clone()
    }

    /// Changes this connection's runtime limits (API-9). Returns the call's
    /// sequence number, which [`ConnLoad::limits_applied`] reaches once the
    /// connection task applied the limits, or the close reason if the
    /// connection has closed.
    pub fn set_limits(&self, limits: ConnLimits) -> Result<u64, ConnectionError> {
        self.inner.send_limits(limits)
    }

    /// Connection statistics (OBS-4), or `None` once the connection task has
    /// ended.
    pub async fn stats(&self) -> Option<ConnStats> {
        let (reply, stats) = oneshot::channel();
        self.inner.cmds.send(ConnCmd::Stats { reply }).ok()?;
        stats.await.ok()
    }

    /// A process-unique ID for this connection.
    pub fn stable_id(&self) -> usize {
        self.inner.shared.stable_id
    }

    /// An ID both ends of this connection derive from its TLS handshake, so
    /// a test or the simulator can join what each end saw of it. Another
    /// handshake gives another ID.
    #[cfg(any(test, zakura_sim, feature = "test-support"))]
    pub fn shared_id(&self) -> [u8; 16] {
        *self
            .inner
            .shared
            .shared_id
            .get()
            .expect("a Conn exists only once its handshake completed, which sets the ID")
    }

    async fn request(
        &self,
        accepted: bool,
        cmd: impl FnOnce(oneshot::Sender<Result<StreamId, ConnectionError>>) -> ConnCmd,
    ) -> Result<StreamId, ConnectionError> {
        let (reply, result) = oneshot::channel();
        self.inner.send(cmd(reply))?;
        let mut request = StreamRequest {
            conn: &self.inner,
            accepted,
            reply: Some(result),
        };
        let reply = request
            .reply
            .as_mut()
            .expect("the reply is taken only below or on drop");
        let result = reply.await;
        request.reply = None;
        result.unwrap_or_else(|_| Err(self.inner.shared.close_reason()))
    }

    fn streams(&self, id: StreamId) -> (SendStream, RecvStream) {
        (
            SendStream::new(self.inner.clone(), id),
            RecvStream::new(self.inner.clone(), id),
        )
    }
}

/// An open or accept request in flight. If the caller drops it after the
/// connection task replied, it hands the stream back instead of losing it,
/// which would also lose the stream's credit for good.
struct StreamRequest<'a> {
    conn: &'a ConnRef,
    accepted: bool,
    reply: Option<oneshot::Receiver<Result<StreamId, ConnectionError>>>,
}

impl Drop for StreamRequest<'_> {
    fn drop(&mut self) {
        let Some(mut reply) = self.reply.take() else {
            return;
        };
        // After close, the task can't send; a reply is either here or never.
        reply.close();
        if let Ok(Ok(id)) = reply.try_recv() {
            let _ = self.conn.send(ConnCmd::Unclaimed {
                id,
                accepted: self.accepted,
            });
        }
    }
}

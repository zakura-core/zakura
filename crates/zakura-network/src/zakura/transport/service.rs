//! Zakura protocol service trait surface.

use std::{fmt, future::Future, net::IpAddr, pin::Pin, time::Duration};

use thiserror::Error;
use zakura_quic::ConnLoad;
use zakura_rt::{
    collections::HashMap,
    sync::{watch, CancellationToken},
    time::Instant,
};

use super::{CloseCause, CloseRow, FramedRecv, FramedSend, MessageRule};
use crate::{
    zakura::{ServicePeerDirection, ZakuraConnId, ZakuraPeerId},
    BoxError,
};

use super::Frame;

/// Boxed future returned by object-safe stream handlers.
pub type BoxRunFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport mode for a service-declared stream.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum StreamMode {
    /// A long-lived ordered stream between connected peers.
    Persistent,
    /// A short-lived request/response stream opened per request.
    RequestResponse,
}

/// Which endpoint may proactively open a service session.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SessionOpening {
    /// Only the endpoint that initiated the authenticated connection opens the stream.
    InitiatorOnly,
    /// Either endpoint may open the stream; simultaneous opens use the transport tiebreak.
    EitherSide,
}

/// One step of a service's session lifecycle on a connection.
///
/// A service session has three identities. An attempt counts this endpoint's
/// local opens of the service. A wire ID names the members of one inbound
/// multi-stream offer. A generation is the local ID of one admitted session.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SessionStep {
    /// This endpoint started opening the service.
    AttemptStarted {
        /// The attempt.
        attempt: u64,
    },
    /// A local open failed before the session started.
    AttemptFailed {
        /// The attempt.
        attempt: u64,
    },
    /// A member of an inbound offer finished setup.
    MemberArrived {
        /// The offer's wire ID, zero for a single-stream session.
        wire_id: u64,
        /// The member's stream kind.
        member: u16,
    },
    /// An incomplete inbound offer expired and released its members.
    OfferExpired {
        /// The offer's wire ID.
        wire_id: u64,
    },
    /// A generation started all its workers.
    GenerationInstalled {
        /// The generation.
        generation: u64,
        /// The attempt that opened it, or `None` for a peer-opened session.
        attempt: Option<u64>,
    },
    /// This endpoint refused a complete inbound generation and is retiring it.
    GenerationParked {
        /// The generation.
        generation: u64,
    },
    /// Every worker of a generation finished.
    GenerationExited {
        /// The generation.
        generation: u64,
        /// Whether this endpoint opened it.
        opened_locally: bool,
        /// Whether the state still recorded it. A false value means a stale exit.
        current: bool,
    },
}

impl SessionStep {
    /// The trace row's event name.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::AttemptStarted { .. } => "session.attempt_started",
            Self::AttemptFailed { .. } => "session.attempt_failed",
            Self::MemberArrived { .. } => "session.member_arrived",
            Self::OfferExpired { .. } => "session.offer_expired",
            Self::GenerationInstalled { .. } => "session.generation_installed",
            Self::GenerationParked { .. } => "session.generation_parked",
            Self::GenerationExited { .. } => "session.generation_exited",
        }
    }

    /// The trace row's identity: the attempt, wire ID, or generation.
    pub(crate) fn identity(self) -> u64 {
        match self {
            Self::AttemptStarted { attempt } | Self::AttemptFailed { attempt } => attempt,
            Self::MemberArrived { wire_id, .. } | Self::OfferExpired { wire_id } => wire_id,
            Self::GenerationInstalled { generation, .. }
            | Self::GenerationParked { generation }
            | Self::GenerationExited { generation, .. } => generation,
        }
    }
}

/// Static transport policy for one persistent service session.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionPolicy {
    /// Which endpoint may proactively open the stream.
    pub opening: SessionOpening,
    /// Whether a locally ended session may be re-admitted on the same connection.
    pub reopen: bool,
}

impl Default for SessionPolicy {
    fn default() -> Self {
        Self {
            opening: SessionOpening::InitiatorOnly,
            reopen: false,
        }
    }
}

/// A service's current decision for an absent service session.
pub enum SessionDemand {
    /// Open and admit the complete session now.
    OpenNow,
    /// Re-check demand at this instant.
    RetryAt(Instant),
    /// Re-check after the supplied reactor-owned state-change future completes.
    WaitForChange(BoxRunFuture<'static, ()>),
    /// Do not re-admit this service on the current connection.
    Retire,
}

impl fmt::Debug for SessionDemand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OpenNow => formatter.write_str("OpenNow"),
            Self::RetryAt(at) => formatter.debug_tuple("RetryAt").field(at).finish(),
            Self::WaitForChange(_) => formatter.write_str("WaitForChange"),
            Self::Retire => formatter.write_str("Retire"),
        }
    }
}

/// A service-declared Zakura stream: its identity and every local rule the
/// transport applies to it.
///
/// A service declares each stream once, as a constant. Fields that keep their
/// defaults come from [`Stream::PERSISTENT`] or [`Stream::REQUEST_RESPONSE`]:
///
/// ```
/// # use zakura_network::zakura::{Stream, StreamQueueDepths};
/// const EVENTS: Stream = Stream {
///     kind: 64,
///     version: 1,
///     frame_cap: 1024 * 1024,
///     capability: 1 << 16,
///     queue_depths: Some(StreamQueueDepths { inbound: 8, outbound: 8 }),
///     ..Stream::PERSISTENT
/// };
/// ```
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Stream {
    /// Unique stream kind carried in `StreamPrelude.stream_kind`.
    pub kind: u16,
    /// Version of this stream kind.
    pub version: u16,
    /// Maximum application frame bytes for this stream.
    pub frame_cap: u32,
    /// Capability bit both peers must negotiate before this stream is wired.
    pub capability: u64,
    /// Stream lifetime and opening semantics.
    pub mode: StreamMode,
    /// The messages this stream carries, or `None` for any message.
    ///
    /// The reader checks each frame's type, flags, and payload length against
    /// this table before it reads the payload. Without a table, the reader
    /// admits any type and any flags up to `frame_cap`. Check a layout's tables
    /// with [`Stream::validate_layout`].
    pub messages: Option<&'static [MessageRule]>,
    /// Application queue limits, or `None` for the transport's defaults.
    ///
    /// The transport also applies its connection-wide inbound queue allowance.
    pub queue_depths: Option<StreamQueueDepths>,
    /// Write deadline for a persistent stream.
    ///
    /// A stream that allows indefinite writes relies on its service's bounded
    /// progress policy. Cancelling the session always interrupts a pending write.
    pub write_policy: StreamWritePolicy,
    /// The stream's local send priority on its QUIC connection.
    ///
    /// The transport sends a higher priority's queued data first and shares
    /// the congestion window round-robin among streams of equal priority.
    /// Each side sets its own priority, so it is never on the wire. Block
    /// propagation runs above 0, and bulk transfer stays at 0.
    pub priority: i32,
    /// Bytes of this stream's frames that may wait at the QUIC connection
    /// when a frame write returns, at most
    /// [`zakura_quic::MAX_WRITE_AHEAD_BYTES`].
    ///
    /// A frame write that returns counts as written, so a peer that stops
    /// reading takes up to this much more of the stream's output before a
    /// write waits. Streams whose output budgets, stall checks or write
    /// deadlines rely on completed writes keep the default.
    pub write_ahead_bytes: usize,
}

impl Stream {
    /// Defaults for a persistent stream. Every declaration sets `kind`,
    /// `version`, `frame_cap`, and `capability`.
    pub const PERSISTENT: Self = Self {
        kind: 0,
        version: 0,
        frame_cap: 0,
        capability: 0,
        mode: StreamMode::Persistent,
        messages: None,
        queue_depths: None,
        write_policy: StreamWritePolicy::Timeout(Duration::from_secs(10)),
        priority: 0,
        write_ahead_bytes: zakura_quic::WRITE_AHEAD_BYTES,
    };

    /// Defaults for a request/response stream.
    pub const REQUEST_RESPONSE: Self = Self {
        mode: StreamMode::RequestResponse,
        ..Self::PERSISTENT
    };
}

/// Per-stream application queue limits.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct StreamQueueDepths {
    /// Frames the reader may queue for the service.
    pub inbound: usize,
    /// Frames the service may queue for the writer.
    pub outbound: usize,
}

/// A persistent stream's write deadline within its service session.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum StreamWritePolicy {
    /// Retire the session if a complete frame cannot be written within this time.
    Timeout(Duration),
    /// Let the service's progress policy or session cancellation end the wait.
    UntilCancelled,
}

/// A service slot held from session setup through the last transport and
/// application sender owner. The service can release its setup allowance once
/// all members are ready, while retaining its session allowance through teardown.
pub trait SessionResources: fmt::Debug + Send + Sync {
    /// All required streams have completed setup. Called once per session.
    fn admitted(&self);
}

/// The service has no capacity for another establishing or retiring session.
#[derive(Debug, Error)]
#[error("service session capacity is full")]
pub struct SessionFull;

/// Transport state for one persistent stream within a service session.
#[derive(Debug)]
pub(crate) struct ServiceStream {
    pub(crate) session_id: u64,
    pub(crate) version: u16,
    pub(crate) recv: FramedRecv,
    pub(crate) send: FramedSend,
    pub(crate) cancel_token: CancellationToken,
    /// Where the stream's session came from, if its builder said.
    #[cfg(any(test, zakura_sim))]
    pub(crate) origin: Option<SessionOrigin>,
}

impl ServiceStream {
    pub(crate) fn new(
        session_id: u64,
        version: u16,
        recv: FramedRecv,
        send: FramedSend,
        cancel_token: CancellationToken,
    ) -> Self {
        Self {
            session_id,
            version,
            recv,
            send,
            cancel_token,
            #[cfg(any(test, zakura_sim))]
            origin: None,
        }
    }
}

/// Reads the first outcome recorded for a connection's close.
#[cfg(any(test, zakura_sim))]
#[derive(Clone, Debug)]
pub struct CloseCauseReader(CloseCause);

#[cfg(any(test, zakura_sim))]
impl CloseCauseReader {
    /// The first recorded outcome, or `None` while no path recorded one.
    pub fn get(&self) -> Option<super::CloseOutcome> {
        self.0.get()
    }
}

/// Where a service session came from: its connection, QUIC stream and
/// service generation. It travels with the session apart from the session ID
/// the service is handed, so a simulator check can compare the two.
#[cfg(any(test, zakura_sim))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionOrigin {
    /// The connection that carries the session.
    pub connection: ZakuraConnId,
    /// The session's QUIC stream ID, or `None` on an in-memory link.
    pub quic_stream: Option<u64>,
    /// The service generation the transport installed for it.
    pub generation: u64,
}

/// Per-peer transport state handed to a service when a peer connects.
#[derive(Debug)]
pub struct Peer {
    /// Authenticated Zakura peer identity.
    pub id: ZakuraPeerId,
    /// Supervisor registration generation that owns this service session.
    pub conn_id: ZakuraConnId,
    /// Remote IP address when the transport knows it.
    pub remote_ip: Option<IpAddr>,
    /// Capabilities accepted by both peers.
    pub negotiated: u64,
    /// Direction of the underlying authenticated connection.
    pub direction: ServicePeerDirection,
    streams: HashMap<u16, ServiceStream>,
    cancel_token: CancellationToken,
    service_cancel_token: CancellationToken,
    close_cause: CloseCause,
    load: Option<watch::Receiver<ConnLoad>>,
    /// Reads the connection's smoothed round-trip time, when the transport
    /// has a QUIC connection to read it from.
    rtt: Option<zakura_quic::RttReader>,
    /// Per-connection dynamic receive-credit and send-window controller when
    /// the endpoint runs with a [`crate::zakura::memory::MemoryPool`].
    credit: Option<crate::zakura::memory::ConnectionCredit>,
}

impl Peer {
    /// Build a peer from already-opened transport streams.
    pub fn new(
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        streams: HashMap<u16, (FramedRecv, FramedSend)>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self::new_with_conn_id_and_direction(
            0,
            id,
            remote_ip,
            negotiated,
            ServicePeerDirection::Inbound,
            streams,
            cancel_token,
        )
    }

    /// Build a peer from already-opened transport streams and a known direction.
    pub fn new_with_direction(
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        direction: ServicePeerDirection,
        streams: HashMap<u16, (FramedRecv, FramedSend)>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self::new_with_conn_id_and_direction(
            0,
            id,
            remote_ip,
            negotiated,
            direction,
            streams,
            cancel_token,
        )
    }

    /// Build a peer that carries one persistent stream of kind `stream_kind`
    /// at `version`, in service session `session_id`, as the transport hands
    /// it to a service after admitting that session.
    ///
    /// [`Peer::new`] and [`Peer::new_with_direction`] leave every stream at
    /// version 0, which a service that checks its stream version refuses.
    /// This is the in-memory way to open a versioned session, such as a
    /// simulator linking two nodes with [`framed_channel`](super::framed_channel)s.
    ///
    /// The peer has no remote IP and a fresh close cause. Its stream's
    /// cancellation token is a child of `cancel_token`, so cancelling
    /// `cancel_token` closes the connection and the session with it.
    ///
    /// A session that replaces another needs a `conn_id` greater than the
    /// current connection's for that peer, since [`ZakuraConnId`]s only
    /// increase and header sync refuses a session from an older connection.
    /// It also needs a new token and a `session_id` never used before for
    /// the same peer. Header sync matches a session's teardown by peer and
    /// session ID alone, so a reused ID would let the replaced session's
    /// late teardown remove its replacement.
    #[allow(clippy::too_many_arguments)]
    pub fn new_versioned(
        conn_id: ZakuraConnId,
        id: ZakuraPeerId,
        negotiated: u64,
        direction: ServicePeerDirection,
        stream_kind: u16,
        version: u16,
        session_id: u64,
        (recv, send): (FramedRecv, FramedSend),
        cancel_token: CancellationToken,
    ) -> Self {
        let stream =
            ServiceStream::new(session_id, version, recv, send, cancel_token.child_token());
        Self::new_with_service_streams(
            conn_id,
            id,
            None,
            negotiated,
            direction,
            HashMap::from([(stream_kind, stream)]),
            cancel_token,
            CloseCause::new(),
        )
    }

    /// Connect all streams in one simulated session with a common version.
    #[cfg(zakura_sim)]
    pub fn simulated_session(
        conn: ZakuraConnId,
        id: ZakuraPeerId,
        negotiated: u64,
        direction: ServicePeerDirection,
        version: u16,
        streams: impl IntoIterator<Item = (u16, (FramedRecv, FramedSend))>,
        cancel: CancellationToken,
    ) -> Self {
        let streams = streams
            .into_iter()
            .map(|(kind, (recv, send))| {
                (
                    kind,
                    ServiceStream::new(conn, version, recv, send, cancel.child_token()),
                )
            })
            .collect();
        Self::new_with_service_streams(
            conn,
            id,
            None,
            negotiated,
            direction,
            streams,
            cancel,
            CloseCause::new(),
        )
    }

    /// Build a peer from transport streams, connection id, and direction.
    pub(crate) fn new_with_conn_id_and_direction(
        conn_id: ZakuraConnId,
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        direction: ServicePeerDirection,
        streams: HashMap<u16, (FramedRecv, FramedSend)>,
        cancel_token: CancellationToken,
    ) -> Self {
        Self::new_with_conn_id_and_direction_and_close_cause(
            conn_id,
            id,
            remote_ip,
            negotiated,
            direction,
            streams,
            cancel_token,
            CloseCause::new(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_conn_id_and_direction_and_close_cause(
        conn_id: ZakuraConnId,
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        direction: ServicePeerDirection,
        streams: HashMap<u16, (FramedRecv, FramedSend)>,
        cancel_token: CancellationToken,
        close_cause: CloseCause,
    ) -> Self {
        let streams = streams
            .into_iter()
            .map(|(kind, (recv, send))| {
                (
                    kind,
                    ServiceStream::new(0, 0, recv, send, cancel_token.child_token()),
                )
            })
            .collect::<HashMap<_, _>>();
        Self::new_with_service_streams(
            conn_id,
            id,
            remote_ip,
            negotiated,
            direction,
            streams,
            cancel_token,
            close_cause,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_service_streams(
        conn_id: ZakuraConnId,
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        direction: ServicePeerDirection,
        streams: HashMap<u16, ServiceStream>,
        cancel_token: CancellationToken,
        close_cause: CloseCause,
    ) -> Self {
        let service_cancel_token = streams
            .values()
            .next()
            .map(|stream| stream.cancel_token.clone())
            .unwrap_or_else(|| cancel_token.child_token());
        Self::new_with_service_cancel_token(
            conn_id,
            id,
            remote_ip,
            negotiated,
            direction,
            streams,
            cancel_token,
            service_cancel_token,
            close_cause,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_with_service_cancel_token(
        conn_id: ZakuraConnId,
        id: ZakuraPeerId,
        remote_ip: Option<IpAddr>,
        negotiated: u64,
        direction: ServicePeerDirection,
        streams: HashMap<u16, ServiceStream>,
        cancel_token: CancellationToken,
        service_cancel_token: CancellationToken,
        close_cause: CloseCause,
    ) -> Self {
        Self {
            id,
            conn_id,
            remote_ip,
            negotiated,
            direction,
            streams,
            cancel_token,
            service_cancel_token,
            close_cause,
            load: None,
            rtt: None,
            credit: None,
        }
    }

    /// This peer, reporting its connection's path load through `load`.
    pub fn with_load(mut self, load: watch::Receiver<ConnLoad>) -> Self {
        self.load = Some(load);
        self
    }

    /// The connection's path load, when the transport reports one.
    pub fn load(&self) -> Option<&watch::Receiver<ConnLoad>> {
        self.load.as_ref()
    }

    /// This peer, reading its connection's round-trip time from `rtt`.
    pub(crate) fn with_rtt_reader(mut self, rtt: Option<zakura_quic::RttReader>) -> Self {
        self.rtt = rtt;
        self
    }

    /// The reader of this peer's connection round-trip time, if the
    /// transport gave one.
    pub(crate) fn rtt_reader(&self) -> Option<zakura_quic::RttReader> {
        self.rtt.clone()
    }

    /// Attach the per-connection credit controller used by leased reactors.
    pub(crate) fn with_connection_credit(
        mut self,
        credit: Option<crate::zakura::memory::ConnectionCredit>,
    ) -> Self {
        self.credit = credit;
        self
    }

    /// Per-connection credit controller, when the transport runs with a
    /// [`crate::zakura::memory::MemoryPool`].
    pub(crate) fn connection_credit(&self) -> Option<crate::zakura::memory::ConnectionCredit> {
        self.credit.clone()
    }

    /// This peer, with every stream it carries reporting `origin` as where
    /// its session came from. An in-memory peer from [`Peer::new_versioned`]
    /// carries one stream, so its one session takes `origin`.
    #[cfg(any(test, zakura_sim))]
    pub fn with_origin(mut self, origin: SessionOrigin) -> Self {
        for stream in self.streams.values_mut() {
            stream.origin = Some(origin);
        }
        self
    }

    /// Where the session of this peer's `kind` stream came from, if its
    /// builder said.
    #[cfg(any(test, zakura_sim))]
    pub fn origin(&self, kind: u16) -> Option<SessionOrigin> {
        self.streams.get(&kind).and_then(|stream| stream.origin)
    }

    /// Take ownership of a stream's receive and send handles for `kind`.
    pub fn take_stream(&mut self, kind: u16) -> Option<(FramedRecv, FramedSend)> {
        self.streams
            .remove(&kind)
            .map(|stream| (stream.recv, stream.send))
    }

    /// Take ownership of a stream's receive and send handles and its owning session identity.
    pub fn take_stream_with_session_id(
        &mut self,
        kind: u16,
    ) -> Option<(u64, FramedRecv, FramedSend)> {
        self.streams
            .remove(&kind)
            .map(|stream| (stream.session_id, stream.recv, stream.send))
    }

    /// Take ownership of a stream's receive and send handles, its version, and session identity.
    pub fn take_versioned_stream_with_session_id(
        &mut self,
        kind: u16,
    ) -> Option<(u64, u16, FramedRecv, FramedSend)> {
        self.streams
            .remove(&kind)
            .map(|stream| (stream.session_id, stream.version, stream.recv, stream.send))
    }

    /// Return the cancellation token for this peer's service tasks.
    ///
    /// The token is the transport supervisor's per-peer disconnect token, so it
    /// fires when this peer disconnects or the local node shuts down.
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel_token.clone()
    }

    /// Return the cancellation token for this service's local session work.
    ///
    /// Cancelling this token parks only the local service session. The parent
    /// peer token still fires on connection shutdown.
    pub fn service_cancel_token(&self) -> CancellationToken {
        self.service_cancel_token.clone()
    }

    /// Return the shared first-cause connection close recorder.
    pub(crate) fn close_cause(&self) -> CloseCause {
        self.close_cause.clone()
    }

    /// Makes `reader` the reader of this peer's stream: a frame it refuses
    /// records its close cause on this connection and closes it.
    #[cfg(any(test, zakura_sim))]
    pub fn read_through(&self, reader: &super::StreamReader) {
        reader.bind(self.close_cause.clone(), self.cancel_token.clone());
    }

    /// Return a reader for the cause of this peer's connection close.
    ///
    /// A service takes the peer by value, so the simulator keeps this reader
    /// from before [`Service::add_peer`] to see why the connection closed.
    #[cfg(any(test, zakura_sim))]
    pub fn close_cause_reader(&self) -> CloseCauseReader {
        CloseCauseReader(self.close_cause.clone())
    }

    /// Split this peer into fields so the registry can fan streams out by owner.
    pub(crate) fn into_parts(
        self,
    ) -> (
        ZakuraPeerId,
        ZakuraConnId,
        Option<IpAddr>,
        u64,
        ServicePeerDirection,
        HashMap<u16, ServiceStream>,
        CancellationToken,
        CloseCause,
    ) {
        (
            self.id,
            self.conn_id,
            self.remote_ip,
            self.negotiated,
            self.direction,
            self.streams,
            self.cancel_token,
            self.close_cause,
        )
    }
}

/// A Zakura protocol service.
pub trait Service: fmt::Debug + Send + Sync + 'static {
    /// Stable service name for logs and diagnostics.
    fn name(&self) -> &'static str;

    /// Stream types this service owns.
    ///
    /// Persistent streams with the same capability form one complete session
    /// layout. The transport admits every member together and retires the
    /// session when any member ends. Request/response streams open per request
    /// and do not participate in session setup.
    ///
    /// Alternative layouts use distinct capabilities and the same lowest stream
    /// kind. That stream's version ranks complete layouts during negotiation.
    /// Advance its version whenever the session layout changes.
    fn streams(&self) -> &[Stream];

    /// Reserve service capacity before starting a persistent session. The returned
    /// owner lives through incomplete setup and all workers' eventual teardown.
    fn reserve_session(
        &self,
        _direction: ServicePeerDirection,
    ) -> Result<Option<std::sync::Arc<dyn SessionResources>>, SessionFull> {
        Ok(None)
    }

    /// Return the opening and re-admission policy for the whole service session.
    ///
    /// The default preserves the legacy one-shot initiator-opens behavior.
    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy::default()
    }

    /// Return this service's current demand for an absent service session.
    ///
    /// Services that opt into [`SessionPolicy::reopen`] should override
    /// this method so local cooldowns, capacity, and usefulness remain
    /// reactor-owned. [`SessionDemand::WaitForChange`] avoids periodic
    /// transport polling while the service is full or has no useful work.
    fn session_demand(
        &self,
        _conn_id: ZakuraConnId,
        peer: &ZakuraPeerId,
        negotiated: u64,
        direction: ServicePeerDirection,
    ) -> SessionDemand {
        if self.wants_peer(peer, negotiated, direction) {
            SessionDemand::OpenNow
        } else {
            SessionDemand::Retire
        }
    }

    /// Recheck demand for a complete session that already owns its setup reservation.
    ///
    /// Services with session reservations must retain cooldown and usefulness
    /// checks here without requiring capacity for a second reservation. The
    /// default preserves ordinary demand checks for services without reservations.
    fn reserved_session_demand(
        &self,
        conn_id: ZakuraConnId,
        peer: &ZakuraPeerId,
        negotiated: u64,
        direction: ServicePeerDirection,
    ) -> SessionDemand {
        self.session_demand(conn_id, peer, negotiated, direction)
    }

    /// Return whether this service currently wants a new session for `peer`.
    ///
    /// This is a cheap, advisory demand check used by the transport before
    /// opening an ordered stream. Implementations intentionally keep this to
    /// local room/interest state; remote first-party summary preference is
    /// applied upstream before dialing or escalation selection.
    ///
    /// The service remains authoritative at [`Service::add_peer`], where it can
    /// still reject or locally park a session if its state changed concurrently.
    fn wants_peer(
        &self,
        _peer: &ZakuraPeerId,
        _negotiated: u64,
        _direction: ServicePeerDirection,
    ) -> bool {
        true
    }

    /// Return whether this service has actually admitted `peer` and still owns its connection.
    ///
    /// Discovery uses this after its initial exchange so a merely negotiated capability cannot
    /// keep a connection alive when the owning service rejected or parked its stream.
    fn owns_connection_for_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) -> bool {
        false
    }

    /// Add a connected peer and spawn any per-stream work owned by this service.
    fn add_peer(&self, peer: Peer);

    /// Remove a disconnected peer.
    fn remove_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId);

    /// Deliver one request-response frame to this service.
    fn deliver_frame(
        &self,
        _peer_id: ZakuraPeerId,
        _stream_kind: u16,
        _frame: Frame,
    ) -> Result<(), SinkReject> {
        Err(SinkReject::protocol(
            CloseRow::CONN_CLOSE_24,
            "service does not accept inbound frames",
        ))
    }

    /// Return this service's request/response handler, if it has one.
    fn as_request_response(&self) -> Option<&dyn RequestResponseService> {
        None
    }
}

/// A Zakura service that accepts one-shot request/response streams.
pub trait RequestResponseService: Service {
    /// Deliver one request-response request frame to this service.
    ///
    /// `max_frame_bytes` bounds each encoded outbound frame; `max_message_bytes`
    /// is the peer's negotiated full-message cap. Responders must size outbound
    /// frame payloads against the smaller of the two so the peer never receives
    /// a frame larger than its accepted message cap.
    ///
    /// The future must return every [`SinkReject::Protocol`] before its first
    /// `Pending`. The request worker drops a call whose requester stopped the
    /// response stream, and it sees the stop only after the call is pending,
    /// so a later protocol rejection would go unreported.
    fn request_frame<'a>(
        &'a self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        request_id: u64,
        max_frame_bytes: u32,
        max_message_bytes: u32,
        frame: Frame,
    ) -> BoxRunFuture<'a, Result<Vec<Frame>, SinkReject>>;

    /// Runs the protocol checks `request_frame` runs on `frame`, without its
    /// work, and returns the same [`SinkReject::Protocol`] for a frame that
    /// breaks the protocol.
    ///
    /// The request worker calls this when the requester stops the response
    /// stream before `request_frame` is polled, so a stop never hides a
    /// protocol fault. It must not start backend work or allocate a response.
    /// A service whose `request_frame` can return `SinkReject::Protocol` must
    /// override it with the same checks. The default accepts every frame.
    fn check_request(&self, _stream_kind: u16, _frame: &Frame) -> Result<(), SinkReject> {
        Ok(())
    }
}

/// A per-stream reader owned by a service.
///
/// This trait deliberately uses an explicit boxed future instead of native
/// `async fn` or the `async-trait` crate: stream handlers are intended to be
/// object-dispatched, and the explicit signature keeps that object safety without
/// adding another dependency.
pub trait Sink: Send + 'static {
    /// Run the reader until the stream closes or is rejected.
    fn run(self: Box<Self>, recv: FramedRecv) -> BoxRunFuture<'static, Result<(), SinkReject>>;
}

/// A per-stream writer owned by a service.
///
/// P2 services can either run this task shape directly or keep a concrete
/// typed send handle built from the [`FramedSend`] handed to [`Service::add_peer`].
///
/// See [`Sink`] for why this uses an explicit boxed future.
pub trait Source: Send + 'static {
    /// Run the writer until the stream closes.
    fn run(self: Box<Self>, send: FramedSend) -> BoxRunFuture<'static, ()>;
}

/// Reason a service sink rejected a decoded frame stream.
#[derive(Debug, Error)]
pub enum SinkReject {
    /// The peer broke the close-spec row, so the connection should close.
    #[error("inbound sink rejected protocol-invalid frame ({0}): {1}")]
    Protocol(CloseRow, #[source] BoxError),

    /// Local sink state prevented delivery; the peer is not at fault.
    #[error("inbound sink could not accept frame locally: {0}")]
    Local(#[source] BoxError),
}

impl SinkReject {
    /// Build a fatal peer-protocol rejection for breaking `row`.
    pub fn protocol(row: CloseRow, error: impl Into<BoxError>) -> Self {
        Self::Protocol(row, error.into())
    }

    /// Build a non-fatal local-delivery rejection.
    pub fn local(error: impl Into<BoxError>) -> Self {
        Self::Local(error.into())
    }
}

//! The connection task: the peer routine that owns one QUIC connection.

use std::{
    collections::VecDeque,
    mem,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use quinn_proto::{
    ConnectionError, ConnectionEvent, ConnectionHandle, Dir, EndpointEvent, Event, StreamEvent,
    StreamId, Transmit, TransportError, TransportErrorCode, VarInt,
};
use zakura_rt::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, oneshot, watch,
    },
};

use super::{ConnCmd, ConnShared, Handshake, ReadReply, READ_BATCH_BYTES};
use crate::{
    congestion::{CongestionProbe, RateMax},
    conn::{
        CongestionStats, ConnLimits, ConnLoad, ConnSample, ConnStats, DriverStats, Hooks,
        LOAD_INTERVAL, SAMPLE_INTERVAL,
    },
    endpoint::ConnectionSlot,
    error::{ReadError, WriteError},
    key::NodeId,
    socket::{PartialSend, SocketCell, SocketHandle, UdpIo},
    stream::READ_AHEAD_BYTES,
    sys::canonical_ip,
    tls,
};

/// Transmits per wakeup before the task yields to its inputs. Matches the
/// `quinn` crate's budget.
const MAX_TRANSMITS_PER_WAKEUP: usize = 20;
/// Inputs of one kind handled per wakeup before the task drives output.
const MAX_INPUTS_PER_WAKEUP: usize = 64;
/// The shortest gap between two warnings about failed sends.
const SEND_WARNING_INTERVAL: Duration = Duration::from_secs(60);
/// The longest a small receive-window grow waits for others to join it
/// (API-10).
const CREDIT_FLUSH_DELAY: Duration = Duration::from_millis(10);
/// The largest receive-window floor ([`ConnTask::receive_window_floor`]):
/// the stream read-ahead (DRV-6), which API-10 already lets one stream
/// over-grant.
// usize fits in u64 on supported targets.
const MAX_RECEIVE_WINDOW_FLOOR_BYTES: u64 = READ_AHEAD_BYTES as u64;

/// The driver's clock: `zakura-rt`'s monotonic clock, which is tokio's in
/// production, so paused-time tests drive quinn-proto, and virtual inside a
/// simulated run.
pub(crate) fn now() -> Instant {
    zakura_rt::time::Instant::now().into_std()
}

/// Everything a connection task starts with.
pub(crate) struct ConnTaskParams<S> {
    pub(crate) handle: ConnectionHandle,
    pub(crate) conn: quinn_proto::Connection,
    pub(crate) shared: Arc<ConnShared>,
    pub(crate) cmds: mpsc::UnboundedReceiver<ConnCmd>,
    /// Routed datagrams with their sizes, which count against the endpoint's
    /// per-connection byte budget until handled.
    pub(crate) datagrams: mpsc::UnboundedReceiver<(ConnectionEvent, usize, SocketAddr)>,
    pub(super) send_allowance: Option<HandshakeAllowance>,
    pub(crate) control: mpsc::UnboundedReceiver<ConnectionEvent>,
    pub(crate) to_endpoint: mpsc::UnboundedSender<(ConnectionHandle, EndpointEvent)>,
    pub(crate) socket: Arc<SocketCell<S>>,
    pub(crate) closing: watch::Receiver<bool>,
    pub(crate) network: watch::Receiver<u64>,
    pub(crate) probe: Arc<CongestionProbe>,
    pub(crate) hooks: Arc<Hooks>,
    pub(crate) admitted: SocketAddr,
    pub(crate) handshake: oneshot::Sender<Result<Handshake, ConnectionError>>,
    /// The limits the transport config starts the connection with.
    pub(crate) limits: CurrentLimits,
    pub(crate) slot: Arc<ConnectionSlot>,
    /// The most datagrams any connection of the endpoint handed the socket
    /// in one transmit pass.
    pub(crate) max_burst_datagrams: Arc<AtomicU64>,
}

/// Bytes the listener may send to the original peer before validating its address.
pub(super) struct HandshakeAllowance {
    remaining: usize,
    validated: Arc<AtomicBool>,
}

impl HandshakeAllowance {
    pub(super) fn new(initial_bytes: usize, validated: Arc<AtomicBool>) -> Self {
        Self {
            remaining: initial_bytes.saturating_mul(3),
            validated,
        }
    }

    fn received(&mut self, bytes: usize) {
        self.remaining = self.remaining.saturating_add(bytes.saturating_mul(3));
    }
}

/// The connection's limits as last set (API-9).
#[derive(Clone, Copy, Debug)]
pub(crate) struct CurrentLimits {
    /// The receive window before held credit (API-10).
    pub(crate) receive_window: u64,
    /// The most stream data quinn-proto may hold, sent or not (CTRL-7).
    pub(crate) send_window: u64,
    /// With a value, quinn-proto holds at most this much stream data beyond
    /// the congestion window, within `send_window` (CTRL-42).
    pub(crate) unsent_low_watermark: Option<u64>,
    pub(crate) max_bidi_streams: u64,
}

/// How a receive stream ended, kept until its reader asks.
#[derive(Clone, Copy, Debug)]
enum RecvEnd {
    Finished,
    Reset(VarInt),
}

/// A write the connection hasn't fully handed to quinn-proto yet.
struct PendingWrite {
    data: Bytes,
    reply: Option<oneshot::Sender<Result<(), WriteError>>>,
}

/// Consecutive `Writable` wakes where an earlier sibling exhausted the send
/// window and re-blocked this stream before reporting `is_send_window_starved`.
///
/// Requiring two consecutive wakes prevents a single coincidental batch where
/// this stream actually hit its own `MAX_STREAM_DATA` (after which `quinn-proto`
/// will not re-queue it in `connection_blocked`) from latching `true`.
const SEND_WINDOW_STARVED_WAKES: u8 = 2;

struct SendState {
    writes: VecDeque<PendingWrite>,
    finish_after: bool,
    blocked_since: Option<Instant>,
    /// Shared per-stream flag exposed by [`SendStream::is_send_window_starved`].
    starved_on_send_window: Arc<AtomicBool>,
    /// Consecutive `Writable` wakes where an earlier sibling both wrote and
    /// blocked (`wrote && blocked`), leaving this stream blocked without writing.
    /// Shadowed locally so healthy traffic performs zero redundant atomic stores.
    starved_wakes: u8,
}

impl SendState {
    fn new(starved_on_send_window: Arc<AtomicBool>) -> Self {
        Self {
            writes: VecDeque::new(),
            finish_after: false,
            blocked_since: None,
            starved_on_send_window,
            starved_wakes: 0,
        }
    }

    fn set_starved_wakes(&mut self, wakes: u8) {
        let was_starved = self.starved_wakes >= SEND_WINDOW_STARVED_WAKES;
        let is_starved = wakes >= SEND_WINDOW_STARVED_WAKES;
        self.starved_wakes = wakes;
        if was_starved != is_starved {
            self.starved_on_send_window
                .store(is_starved, Ordering::Relaxed);
        }
    }
}

/// The windowed-max inbound stream rate from one peer (06 §8), sampled at
/// each load publish.
///
/// A sample is the smaller of two byte counts since the previous publish:
/// stream bytes handed to readers, and UDP bytes the task handled. Reads alone
/// overstate the link when a reader drains a backlog in a burst. Datagrams
/// alone count padding and retransmissions. Neither raises the smaller count
/// above what the link delivered as stream data.
struct RateIn {
    /// When the previous sample was taken, with both counters then.
    last: Option<(Instant, u64, u64)>,
    max: RateMax,
}

impl RateIn {
    fn new(now: Instant) -> Self {
        Self {
            last: None,
            max: RateMax::new(now),
        }
    }

    /// Takes a sample from the read and UDP byte totals at `now`, and returns
    /// the windowed max.
    fn sample(&mut self, now: Instant, read: u64, udp: u64) -> Option<u64> {
        if let Some((at, last_read, last_udp)) = self.last {
            let bytes = read
                .saturating_sub(last_read)
                .min(udp.saturating_sub(last_udp));
            let nanos = now.saturating_duration_since(at).as_nanos();
            if bytes > 0 && nanos > 0 {
                let bps = u128::from(bytes).saturating_mul(1_000_000_000) / nanos;
                self.max
                    .observe(now, u64::try_from(bps).unwrap_or(u64::MAX));
            }
        }
        self.last = Some((now, read, udp));
        self.max.get(now)
    }
}

/// Counters the driver keeps beside quinn-proto's (OBS-12).
#[derive(Clone, Copy, Debug, Default)]
struct Counters {
    transmits: u64,
    datagrams_sent: u64,
    datagrams_received: u64,
    send_blocked: Duration,
    delivered_bytes: u64,
    accepted_send_bytes: u64,
    send_errors: u64,
}

/// Counters already exported as metric increments.
#[derive(Clone, Copy, Debug, Default)]
struct Exported {
    lost_packets: u64,
    congestion_events: u64,
    bytes_sent: u64,
    bytes_received: u64,
    transmits: u64,
    datagrams_sent: u64,
}

struct ConnTask<S: UdpIo> {
    handle: ConnectionHandle,
    conn: quinn_proto::Connection,
    shared: Arc<ConnShared>,
    to_endpoint: mpsc::UnboundedSender<(ConnectionHandle, EndpointEvent)>,
    socket: Arc<SocketCell<S>>,
    socket_generation: watch::Receiver<u64>,
    cached_socket: Option<Arc<SocketHandle<S>>>,
    probe: Arc<CongestionProbe>,
    hooks: Arc<Hooks>,
    admitted: SocketAddr,
    handshake: Option<oneshot::Sender<Result<Handshake, ConnectionError>>>,

    remote_id: Option<NodeId>,
    error: Option<ConnectionError>,
    /// Why this node closed the connection, for the final sample (OBS-3).
    local_close: Option<String>,
    drained_sent: bool,
    /// The peer's IP as of the last path check (PATH-3).
    path_ip: IpAddr,
    limits: CurrentLimits,
    /// The receive window last applied to `quinn_proto::Connection`, and the
    /// unpaid shrink debt `quinn-proto` accumulated from shrinks below it.
    /// The window trails the target while a small grow waits for
    /// `credit_flush_at` (API-10).
    ///
    /// `quinn-proto 0.11`'s `set_receive_window` adds `new - old` directly to
    /// `local_max_data` without first offsetting `receive_window_shrink_debt`,
    /// so tracking both lets `apply_receive_window` avoid double-granting
    /// `MAX_DATA` when a window grows while prior shrink debt is still unpaid.
    ///
    /// quinn-proto keeps its debt private, so the task counts the payments
    /// it sees: its reads, and the in-order bytes it discards when it stops
    /// a stream. quinn-proto also pays with bytes it discards on its own (a
    /// stop's out-of-order bytes, data for a stopped stream, a peer's
    /// RESET_STREAM), so the mirror is an upper bound. A mirror above the
    /// real debt withholds credit until later reads correct it, and
    /// `apply_receive_window` keeps a floor under the window so those reads
    /// come.
    quinn_receive_window: u64,
    quinn_shrink_debt: u64,
    /// The sequence number of the last `SetLimits` command applied
    /// ([`ConnLoad::limits_applied`]).
    limits_applied: u64,
    /// Every credit hold this task applied, and every release it took
    /// (API-10). The window leaves out their difference. Separate totals keep
    /// a release that arrives before its hold from being lost.
    credit_held: u64,
    credit_released: u64,
    /// When a waiting grow goes to quinn-proto even if it stays small.
    credit_flush_at: Option<Instant>,
    /// The send window quinn-proto last got (CTRL-7, CTRL-42).
    applied_send_window: u64,
    /// Streams quinn-proto reported writable and that wait to be served in
    /// priority order. Kept between calls to reuse its allocation.
    writable: Vec<StreamId>,
    /// When the load snapshot was last published, and whether it is stale.
    load_published: Option<Instant>,
    load_stale: bool,
    last_send_warning: Option<Instant>,

    openers: VecDeque<oneshot::Sender<Result<StreamId, ConnectionError>>>,
    opened_spare: VecDeque<StreamId>,
    acceptors: VecDeque<oneshot::Sender<Result<StreamId, ConnectionError>>>,
    accepted_spare: VecDeque<StreamId>,
    sends: HashMap<StreamId, SendState>,
    /// The peer's STOP_SENDING code for each stream this node reset in
    /// answer, or will reset once it is accepted, until the handle finishes,
    /// resets or drops it. A later write gets `Stopped(code)` instead of the
    /// reset stream's `ClosedStream`. The task writes each code here and to
    /// `ConnShared`'s slot at once, so writes and accepts read it here
    /// without a lock.
    stopped: HashMap<StreamId, VarInt>,
    /// Streams whose send handles can still issue writes.
    writable_handles: HashSet<StreamId>,
    /// How many remote bidirectional streams quinn-proto has handed out. A
    /// remote stream with a higher index is still waiting to be accepted.
    accepted_bidi: u64,
    /// Each stream's waiting read and the most bytes it asked for.
    reads: HashMap<StreamId, (oneshot::Sender<ReadReply>, usize)>,
    recv_ends: HashMap<StreamId, RecvEnd>,
    /// Streams whose receive half may still buffer unread data in
    /// quinn-proto, and whose send half may still hold unacknowledged data.
    /// Closing releases exactly these (ADM-13), so the work is bounded by the
    /// open streams, not by every stream the connection ever had.
    recv_payload: HashSet<StreamId>,
    send_payload: HashSet<StreamId>,
    /// This connection's ADM-12 slot, which moves to the closing allowance
    /// at close (ADM-13).
    slot: Arc<ConnectionSlot>,

    send_buf: Vec<u8>,
    blocked: Option<(Transmit, Vec<u8>)>,
    send_allowance: Option<HandshakeAllowance>,
    more_to_send: bool,
    /// A dialer's hello whose padding (DIAL-8) is still undecided.
    hello_pad_pending: bool,
    counters: Counters,
    exported: Exported,
    rate_in: RateIn,
    max_burst_datagrams: Arc<AtomicU64>,
}

/// Runs one connection until quinn-proto drains it.
pub(crate) async fn run<S: UdpIo>(params: ConnTaskParams<S>) {
    let ConnTaskParams {
        handle,
        conn,
        shared,
        mut cmds,
        mut datagrams,
        send_allowance,
        mut control,
        to_endpoint,
        socket,
        mut closing,
        mut network,
        probe,
        hooks,
        admitted,
        handshake,
        limits,
        slot,
        max_burst_datagrams,
    } = params;
    let socket_generation = socket.subscribe();
    let cached_socket = socket.get();
    let credit = shared.clone();
    let mut task = ConnTask {
        handle,
        conn,
        shared,
        to_endpoint,
        socket,
        socket_generation,
        cached_socket,
        probe,
        hooks,
        admitted,
        handshake: Some(handshake),
        remote_id: None,
        error: None,
        local_close: None,
        drained_sent: false,
        path_ip: canonical_ip(admitted.ip()),
        quinn_receive_window: limits.receive_window,
        quinn_shrink_debt: 0,
        limits_applied: 0,
        limits,
        credit_held: 0,
        credit_released: 0,
        credit_flush_at: None,
        applied_send_window: limits.send_window,
        writable: Vec::new(),
        load_published: None,
        load_stale: false,
        last_send_warning: None,
        openers: VecDeque::new(),
        opened_spare: VecDeque::new(),
        acceptors: VecDeque::new(),
        accepted_spare: VecDeque::new(),
        sends: HashMap::new(),
        stopped: HashMap::new(),
        writable_handles: HashSet::new(),
        accepted_bidi: 0,
        reads: HashMap::new(),
        recv_ends: HashMap::new(),
        recv_payload: HashSet::new(),
        send_payload: HashSet::new(),
        slot,
        send_buf: Vec::new(),
        blocked: None,
        send_allowance,
        more_to_send: false,
        hello_pad_pending: false,
        counters: Counters::default(),
        exported: Exported::default(),
        rate_in: RateIn::new(now()),
        max_burst_datagrams,
    };

    let mut cmds_open = true;
    let mut timer = Box::pin(zakura_rt::time::sleep(Duration::ZERO));
    let mut timer_deadline: Option<Instant> = None;
    let mut sampler = zakura_rt::time::interval(SAMPLE_INTERVAL);
    sampler.set_missed_tick_behavior(zakura_rt::time::MissedTickBehavior::Delay);
    sampler.tick().await;
    let mut publish = Box::pin(zakura_rt::time::sleep(Duration::ZERO));
    let mut publish_deadline: Option<Instant> = None;
    let mut closing_seen = false;
    let mut closing_deadline = None;
    if *closing.borrow() {
        task.close(
            VarInt::from_u32(0),
            Bytes::from_static(b"endpoint shutdown"),
        );
    } else {
        task.hello_pad_pending = task.conn.side().is_client();
    }

    loop {
        if closing_deadline.is_some_and(|deadline| now() >= deadline) {
            break;
        }
        task.drive();
        if task.conn.is_drained() {
            break;
        }
        if !closing_seen && task.conn.is_closed() {
            closing_seen = true;
            // quinn-proto drains for three probe timeouts, which the peer's
            // RTT sets. Cap the drain at SHUTDOWN_DRAIN so a slow or delaying
            // peer can't hold a closing slot longer (ADM-13). A late packet
            // after the cap at worst draws a stateless reset.
            closing_deadline = Some(now() + super::endpoint::SHUTDOWN_DRAIN);
            if !task.enter_closing(&mut datagrams) {
                // ADM-13: the closing allowance is full, so drop the state
                // now. Dropping the task reports the connection drained.
                metrics::counter!("zakura.quic.connections.closing_full").increment(1);
                break;
            }
        }
        match task.publish_load() {
            Some(deadline) if publish_deadline != Some(deadline) => {
                publish
                    .as_mut()
                    .reset(zakura_rt::time::Instant::from_std(deadline));
                publish_deadline = Some(deadline);
            }
            Some(_) => {}
            None => publish_deadline = None,
        }
        match task.wakeup_deadline(closing_deadline) {
            Some(deadline) if timer_deadline != Some(deadline) => {
                timer
                    .as_mut()
                    .reset(zakura_rt::time::Instant::from_std(deadline));
                timer_deadline = Some(deadline);
            }
            Some(_) => {}
            None => timer_deadline = None,
        }
        let blocked_io = task
            .blocked
            .as_ref()
            .filter(|(tx, _)| task.may_send(tx.size))
            .is_some()
            .then(|| {
                task.refresh_socket();
                task.cached_socket.clone()
            })
            .flatten();
        let more_to_send = task.more_to_send;

        // Local inputs come before the datagram queue: they are bounded (one
        // read in flight and a bounded write-ahead per stream) and wait on
        // network progress themselves, while a peer can keep the queue full.
        // Datagrams first would let a flood starve close, limits, shutdown
        // and the PATH-3 check.
        zakura_rt::select! {
            biased;
            event = control.recv() => match event {
                Some(event) => task.conn.handle_event(event),
                None => {
                    task.endpoint_gone();
                    break;
                }
            },
            cmd = cmds.recv(), if cmds_open => match cmd {
                Some(cmd) => {
                    task.handle_cmd(cmd);
                    for _ in 1..MAX_INPUTS_PER_WAKEUP {
                        let Ok(cmd) = cmds.try_recv() else { break };
                        task.handle_cmd(cmd);
                    }
                }
                // API-4: the last handle dropped.
                None => {
                    cmds_open = false;
                    let reason: &'static [u8] = if task.remote_id.is_some() {
                        b"all handles dropped"
                    } else {
                        b"handshake abandoned"
                    };
                    task.close(VarInt::from_u32(0), Bytes::from_static(reason));
                }
            },
            Ok(()) = closing.changed() => {
                if *closing.borrow() {
                    task.close(VarInt::from_u32(0), Bytes::from_static(b"endpoint shutdown"));
                }
            }
            () = &mut timer, if timer_deadline.is_some() => {
                timer_deadline = None;
                task.conn.handle_timeout(now());
            }
            Ok(()) = network.changed() => {
                // SOCK-12: forget the local address so the kernel picks one.
                task.conn.local_address_changed();
            }
            Ok(()) = task.socket_generation.changed() => {
                task.cached_socket = task.socket.get();
            }
            // The next drive adds the released credit back, at once or by
            // `credit_flush_at` (API-10).
            () = credit.credit_released() => {}
            _ = sampler.tick() => task.sample(),
            () = &mut publish, if publish_deadline.is_some() => publish_deadline = None,
            event = datagrams.recv() => match event {
                Some(event) => {
                    task.on_datagram(event);
                    for _ in 1..MAX_INPUTS_PER_WAKEUP {
                        let Ok(event) = datagrams.try_recv() else { break };
                        task.on_datagram(event);
                    }
                }
                None => {
                    task.endpoint_gone();
                    break;
                }
            },
            _ = async { blocked_io.as_ref()?.writable().await.ok() }, if blocked_io.is_some() => {}
            // Yield between transmit batches, so a busy connection can't hold
            // the worker thread.
            () = zakura_rt::task::yield_now(), if more_to_send => {}
        }
    }
    task.drain_datagrams(&mut datagrams).await;
}

impl<S: UdpIo> ConnTask<S> {
    async fn drain_datagrams(
        &self,
        datagrams: &mut mpsc::UnboundedReceiver<(ConnectionEvent, usize, SocketAddr)>,
    ) {
        // Close first so concurrent endpoint sends fail and refund their own charge.
        datagrams.close();
        while let Some((_, bytes, _)) = datagrams.recv().await {
            self.refund_datagram(bytes);
        }
    }

    fn refund_datagram(&self, bytes: usize) {
        self.shared
            .queued_datagram_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
        self.shared
            .socket_queued_bytes
            .fetch_sub(bytes, Ordering::Relaxed);
    }

    fn on_datagram(&mut self, (event, bytes, remote): (ConnectionEvent, usize, SocketAddr)) {
        self.refund_datagram(bytes);
        if let Some(allowance) = &mut self.send_allowance {
            // Neither credit nor proof of return reachability transfers between addresses.
            if remote != self.conn.remote_address() {
                return;
            }
            allowance.received(bytes);
        }
        self.conn.handle_event(event);
        if self
            .send_allowance
            .as_ref()
            .is_some_and(|allowance| allowance.validated.load(Ordering::Relaxed))
        {
            self.send_allowance = None;
        }
        self.counters.datagrams_received += 1;
    }

    /// Publishes the load snapshot if it is stale and the last one is at
    /// least [`LOAD_INTERVAL`] old. Returns when to publish otherwise.
    fn publish_load(&mut self) -> Option<Instant> {
        if !self.load_stale {
            return None;
        }
        let now = now();
        if let Some(due) = self
            .load_published
            .map(|at| at + LOAD_INTERVAL)
            .filter(|due| *due > now)
        {
            return Some(due);
        }
        self.load_published = Some(now);
        self.load_stale = false;
        let load = self.load();
        self.shared.load.send_replace(load);
        None
    }

    fn load(&mut self) -> ConnLoad {
        let stats = self.conn.stats();
        let mut load = ConnLoad::new(self.conn.remote_address());
        load.delivered_bytes = self.counters.delivered_bytes;
        // usize always fits in u64 on supported targets.
        load.queued_send_bytes = self.queued_send_bytes() as u64;
        load.send_blocked_streams = self
            .sends
            .values()
            .filter(|state| state.blocked_since.is_some())
            .count() as u64;
        load.queued_datagram_bytes =
            self.shared.queued_datagram_bytes.load(Ordering::Relaxed) as u64;
        load.queue_drops = self.shared.queue_drops.load(Ordering::Relaxed);
        load.remote_open_streams = self.conn.streams().remote_open_streams(Dir::Bi);
        load.receive_window = self.limits.receive_window;
        load.send_window = self.limits.send_window;
        load.max_bidi_streams = self.limits.max_bidi_streams;
        load.udp_rx = stats.udp_rx;
        load.frame_rx = stats.frame_rx;
        load.frame_tx = stats.frame_tx;
        load.acked_bytes = self.probe.acked_bytes();
        load.bytes_in_flight = self.probe.live_in_flight();
        load.send_errors = self.counters.send_errors;
        load.path_sent_packets = stats.path.sent_packets;
        load.path_lost_packets = stats.path.lost_packets;
        load.min_rtt = self.probe.min_rtt();
        load.rate_in = self
            .rate_in
            .sample(now(), load.delivered_bytes, load.udp_rx.bytes);
        load.rate_out = self.probe.rate_out();
        load.cwnd = stats.path.cwnd;
        load.accepted_send_bytes = self.counters.accepted_send_bytes;
        load.limits_applied = self.limits_applied;
        load.receive_credit_excess = self.receive_credit_excess();
        load.rtt = stats.path.rtt;
        load
    }

    fn queued_send_bytes(&self) -> usize {
        self.sends
            .values()
            .flat_map(|state| state.writes.iter())
            .map(|write| write.data.len())
            .sum()
    }

    /// PATH-3: closes the connection if the peer's current IP is banned.
    /// Runs when the IP changes and, while it differs from the admitted IP,
    /// on every sample, so a ban that lands after the move still applies.
    fn check_path(&mut self, recheck: bool) {
        if self.remote_id.is_none() || self.error.is_some() {
            return;
        }
        let ip = canonical_ip(self.conn.remote_address().ip());
        let changed = ip != self.path_ip;
        self.path_ip = ip;
        let moved = ip != canonical_ip(self.admitted.ip());
        if !(changed || (recheck && moved)) {
            return;
        }
        if changed {
            tracing::debug!(target: "zakura_quic", %ip, admitted = %self.admitted, "peer migrated");
            self.rate_in = RateIn::new(now());
        }
        if self.hooks.is_banned(ip) {
            metrics::counter!("zakura.quic.paths.closed_banned").increment(1);
            tracing::debug!(target: "zakura_quic", %ip, "closing a connection that migrated to a banned IP");
            self.close(VarInt::from_u32(0), Bytes::from_static(b"banned path"));
        }
    }

    /// Follows the dialer's hello with one more Initial datagram (DIAL-8),
    /// once quinn-proto has built the whole hello.
    ///
    /// Before it validates the dialer's address, a listener may send only
    /// three times what it received (RFC 9000 §8.1). The hello is two
    /// 1,200-byte datagrams, which allows 7,200 bytes, and the listener's
    /// first flight, with its ML-KEM-1024 ciphertext, ML-DSA-65 key and
    /// composite signature (TLS-4, TLS-9), is about 7.9 KB. A third datagram
    /// raises the allowance to 10,800 bytes, so the listener sends its whole
    /// flight at once and the dial completes in one round trip instead of
    /// two. quinn-proto puts the PING in the Initial space and pads every
    /// datagram that carries a dialer's Initial packet to 1,200 bytes.
    ///
    /// The PING waits until a send pass ends with quinn-proto out of data.
    /// A pass that parks a transmit on `WouldBlock` stops polling, and
    /// without GSO the rest of the hello is then still unbuilt, so a PING
    /// queued then would ride in the hello's last datagram. The hello's size
    /// is what quinn-proto built, not what the socket took, so a datagram
    /// still parked or lost to a send error counts too.
    ///
    /// A hello that fits one datagram, which only a dialer without the
    /// hybrid group sends, gets no padding. A listener refuses such a hello
    /// at its first packet and keeps no state for it, so a padding datagram
    /// would arrive as an attempt of its own, with no hello, and hold a
    /// pending handshake until the deadline. Nor does a hello that drew a
    /// reply first: a retried hello is validated and needs none.
    fn pad_hello(&mut self) {
        if !self.hello_pad_pending || self.blocked.is_some() || self.more_to_send {
            return;
        }
        self.hello_pad_pending = false;
        let stats = self.conn.stats();
        if stats.udp_tx.datagrams >= 2 && stats.udp_rx.datagrams == 0 {
            self.conn.ping();
            self.transmit();
        }
    }

    /// Moves every pending output: app events, datagrams and endpoint events.
    fn drive(&mut self) {
        self.update_credit(0);
        if self
            .conn
            .poll_timeout()
            .is_some_and(|deadline| deadline <= now())
        {
            // A timer can fire late under load; handle it on the clock.
            self.conn.handle_timeout(now());
        }
        // quinn-proto emits no event when the peer migrates: compare. This
        // runs before transmit, so a close it causes goes out now.
        self.check_path(false);
        // Before the events, so writers the ACKs unblocked see the new room.
        self.apply_send_window();
        self.process_events();
        self.transmit();
        self.pad_hello();
        self.process_events();
        while let Some(event) = self.conn.poll_endpoint_events() {
            self.drained_sent |= event.is_drained();
            let _ = self.to_endpoint.send((self.handle, event));
        }
        self.load_stale = true;
    }

    fn refresh_socket(&mut self) {
        if self.socket_generation.has_changed().unwrap_or(true) {
            let _ = self.socket_generation.borrow_and_update();
            self.cached_socket = self.socket.get();
        }
    }

    fn transmit(&mut self) {
        self.more_to_send = false;
        self.refresh_socket();
        let Some(io) = self.cached_socket.take() else {
            // A rebind is in progress (SOCK-9): drop what quinn-proto
            // produces; it counts as loss and gets retransmitted.
            self.blocked = None;
            while self.poll_transmit_tracked(1).is_some() {
                self.send_buf.clear();
            }
            return;
        };
        self.transmit_with(&io);
        // Drop immediately if a SOCK-9 rebind started while we were sending.
        if !self.socket_generation.has_changed().unwrap_or(true) {
            self.cached_socket = Some(io);
        }
    }

    /// Sends what quinn-proto has, and records the pass's datagrams in the
    /// endpoint's `max_burst_datagrams`.
    fn transmit_with(&mut self, io: &S) {
        let before = self.counters.datagrams_sent;
        self.transmit_pass(io);
        let burst = self.counters.datagrams_sent - before;
        if burst > 0 {
            self.max_burst_datagrams.fetch_max(burst, Ordering::Relaxed);
        }
    }

    fn transmit_pass(&mut self, io: &S) {
        if self
            .blocked
            .as_ref()
            .is_some_and(|(tx, _)| !self.may_send(tx.size))
        {
            return;
        }
        if let Some((transmit, contents)) = self.blocked.take() {
            match io.try_send(&transmit, &contents[..transmit.size]) {
                Ok(()) => self.count_sent(&transmit),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    self.park_unsent(transmit, contents, &error);
                    return;
                }
                Err(error) => self.send_failed(&error),
            }
        }
        // A batch can exceed the remaining allowance even when its first datagram fits.
        let max_segments = if self.send_allowance.is_some() {
            1
        } else {
            io.max_transmit_segments()
        };
        for _ in 0..MAX_TRANSMITS_PER_WAKEUP {
            self.send_buf.clear();
            let Some(transmit) = self.poll_transmit_tracked(max_segments) else {
                return;
            };
            // Quinn accounts a datagram as sent when polled and may round its
            // three-times limit up. Keep that complete datagram until it fits.
            if !self.may_send(transmit.size) {
                self.blocked = Some((transmit, mem::take(&mut self.send_buf)));
                return;
            }
            match io.try_send(&transmit, &self.send_buf[..transmit.size]) {
                Ok(()) => self.count_sent(&transmit),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    let contents = mem::take(&mut self.send_buf);
                    self.park_unsent(transmit, contents, &error);
                    return;
                }
                Err(error) => self.send_failed(&error),
            }
        }
        self.more_to_send = true;
    }

    /// Keeps the part of `transmit` a `WouldBlock` left unsent in `blocked`
    /// and counts the part that left (SOCK-6).
    fn park_unsent(&mut self, transmit: Transmit, mut contents: Vec<u8>, error: &std::io::Error) {
        metrics::counter!("zakura.quic.socket.send_wouldblock").increment(1);
        let sent = PartialSend::sent_bytes(error).min(transmit.size);
        if sent == 0 {
            self.blocked = Some((transmit, contents));
            return;
        }
        let rest = transmit.size - sent;
        self.count_sent(&Transmit {
            destination: transmit.destination,
            ecn: transmit.ecn,
            size: sent,
            segment_size: transmit.segment_size,
            src_ip: transmit.src_ip,
        });
        contents.truncate(transmit.size);
        contents.drain(..sent);
        let rest = Transmit {
            destination: transmit.destination,
            ecn: transmit.ecn,
            size: rest,
            segment_size: transmit.segment_size.filter(|segment| *segment < rest),
            src_ip: transmit.src_ip,
        };
        self.blocked = Some((rest, contents));
    }

    fn may_send(&self, bytes: usize) -> bool {
        self.send_allowance
            .as_ref()
            .is_none_or(|allowance| bytes <= allowance.remaining)
    }

    /// Polls `quinn-proto` for the next transmit and adds its bytes to
    /// `probe.live_in_flight` when it carries at least one ACK-eliciting frame
    /// (excluding ACK-only and `CONNECTION_CLOSE` packets, which RFC 9002 never
    /// counts in `bytes_in_flight` and never elicit an ACK to clear them).
    fn poll_transmit_tracked(&mut self, max_segments: usize) -> Option<Transmit> {
        let before = ack_eliciting_frames(&self.conn.stats().frame_tx);
        let transmit = self
            .conn
            .poll_transmit(now(), max_segments, &mut self.send_buf)?;
        let after = ack_eliciting_frames(&self.conn.stats().frame_tx);
        if after > before {
            // usize always fits in u64 on supported targets.
            self.probe.add_live_in_flight(transmit.size as u64);
        }
        Some(transmit)
    }

    fn count_sent(&mut self, transmit: &Transmit) {
        if let Some(allowance) = &mut self.send_allowance {
            allowance.remaining -= transmit.size;
        }
        self.counters.transmits += 1;
        let datagrams = match transmit.segment_size {
            Some(segment) if segment > 0 => transmit.size.div_ceil(segment),
            _ => 1,
        };
        // A transmit holds at most 10 datagrams, so this can't truncate.
        self.counters.datagrams_sent += datagrams as u64;
    }

    fn send_failed(&mut self, error: &std::io::Error) {
        self.counters.send_errors += 1;
        metrics::counter!("zakura.quic.socket.send_errors").increment(1);
        // The packet is lost, so a persistent error (a firewall's EPERM, say)
        // silently stalls the connection: warn, but at most once a minute.
        let now = now();
        if self
            .last_send_warning
            .is_none_or(|at| now.saturating_duration_since(at) >= SEND_WARNING_INTERVAL)
        {
            self.last_send_warning = Some(now);
            tracing::warn!(
                target: "zakura_quic",
                %error,
                remote = %self.conn.remote_address(),
                errors = self.counters.send_errors,
                "UDP send failed",
            );
        } else {
            tracing::debug!(target: "zakura_quic", %error, "UDP send failed");
        }
    }

    fn process_events(&mut self) {
        let mut writable = mem::take(&mut self.writable);
        loop {
            self.poll_events(&mut writable);
            if writable.is_empty() {
                break;
            }
            self.serve_writable(&mut writable);
        }
        self.writable = writable;
    }

    /// Handles quinn-proto's events until none is left, collecting writable
    /// streams into `writable`.
    fn poll_events(&mut self, writable: &mut Vec<StreamId>) {
        while let Some(event) = self.conn.poll() {
            match event {
                Event::HandshakeDataReady | Event::DatagramReceived | Event::DatagramsUnblocked => {
                }
                Event::Connected => self.on_connected(),
                Event::ConnectionLost { reason } => self.terminate(reason),
                Event::Stream(StreamEvent::Opened { dir: Dir::Bi }) => self.serve_acceptors(),
                Event::Stream(StreamEvent::Opened { dir: Dir::Uni }) => {}
                Event::Stream(StreamEvent::Available { dir: Dir::Bi }) => self.serve_openers(),
                Event::Stream(StreamEvent::Available { dir: Dir::Uni }) => {}
                Event::Stream(StreamEvent::Readable { id }) => self.serve_reader(id),
                Event::Stream(StreamEvent::Writable { id }) => writable.push(id),
                // All sent data is acknowledged, so quinn-proto holds none.
                Event::Stream(StreamEvent::Finished { id }) => {
                    self.send_payload.remove(&id);
                }
                Event::Stream(StreamEvent::Stopped { id, error_code }) => {
                    self.on_stopped(id, error_code);
                }
            }
        }
    }

    /// Serves the streams in `writable`, highest stream priority first, and
    /// empties it.
    ///
    /// quinn-proto reports streams blocked on the connection's send window
    /// last-blocked first. When the window is small (CTRL-42), the first
    /// writer served takes all of it, so that order would let a low-priority
    /// stream go ahead of a block in flight. Equal priorities keep
    /// quinn-proto's order.
    fn serve_writable(&mut self, writable: &mut Vec<StreamId>) {
        writable.sort_by_cached_key(|&id| {
            std::cmp::Reverse(self.conn.send_stream(id).priority().unwrap_or_default())
        });
        // Only treat the connection's send window as exhausted when an earlier
        // sibling both wrote bytes AND blocked (`wrote && blocked`), not when
        // it simply finished a finite unblocked write.
        let mut sibling_exhausted_window = false;
        for id in writable.drain(..) {
            let (wrote, blocked) = self.serve_writer(id);
            if wrote && blocked {
                sibling_exhausted_window = true;
            } else if !wrote && blocked {
                if let Some(state) = self.sends.get_mut(&id) {
                    if sibling_exhausted_window {
                        let next = state.starved_wakes.saturating_add(1);
                        state.set_starved_wakes(next);
                    } else {
                        state.set_starved_wakes(0);
                    }
                }
            }
        }
    }

    /// Gives quinn-proto its send window: `send_window`, or with an unsent
    /// low watermark, the congestion window plus the watermark (CTRL-42).
    ///
    /// quinn-proto's send window caps the stream data it holds, sent or not.
    /// The congestion window caps what is in flight. Their difference is what
    /// can wait unsent, which writers can no longer cancel. The bytes in
    /// flight stand in for the congestion window when they exceed it, after
    /// the window shrinks on a loss.
    fn apply_send_window(&mut self) {
        let window = match self.limits.unsent_low_watermark {
            Some(lowat) => self
                .conn
                .congestion_state()
                .window()
                .max(self.probe.in_flight())
                .saturating_add(lowat)
                .min(self.limits.send_window),
            None => self.limits.send_window,
        };
        if window != self.applied_send_window {
            self.conn.set_send_window(window);
            self.applied_send_window = window;
        }
    }

    fn on_connected(&mut self) {
        let session = self.conn.crypto_session();
        let handshake = Handshake {
            remote: tls::remote_credential(session).map(Arc::new),
            alpn: tls::negotiated_alpn(session),
        };
        self.remote_id = handshake.remote.as_ref().map(|remote| remote.node_id());
        #[cfg(any(test, zakura_sim, feature = "test-support"))]
        let _ = self.shared.shared_id.set(tls::shared_id(session));
        metrics::gauge!("zakura.quic.connections").increment(1.0);
        if let Some(reply) = self.handshake.take() {
            let _ = reply.send(Ok(handshake));
        }
    }

    /// Fails every waiter with `reason`. Runs once.
    fn terminate(&mut self, reason: ConnectionError) {
        if self.error.is_some() {
            return;
        }
        self.error = Some(reason.clone());
        self.shared.set_closed(reason.clone());
        if let Some(reply) = self.handshake.take() {
            let _ = reply.send(Err(reason.clone()));
        }
        for reply in self.openers.drain(..).chain(self.acceptors.drain(..)) {
            let _ = reply.send(Err(reason.clone()));
        }
        for (_, (reply, _)) in self.reads.drain() {
            let _ = reply.send(Err(ReadError::ConnectionLost(reason.clone())));
        }
        for (_, state) in self.sends.drain() {
            for write in state.writes {
                if let Some(reply) = write.reply {
                    let _ = reply.send(Err(WriteError::ConnectionLost(reason.clone())));
                }
            }
        }
        if self.remote_id.is_some() {
            metrics::gauge!("zakura.quic.connections").decrement(1.0);
            let reason = match (&reason, self.local_close.take()) {
                (ConnectionError::LocallyClosed, Some(local)) => local,
                _ => reason.to_string(),
            };
            let sample = self.build_sample(Some(reason));
            if let Some(observer) = self.hooks.observer() {
                observer(&sample);
            }
        }
    }

    /// Releases a closed connection's payload and moves its slot to the
    /// closing allowance (ADM-13). Returns `false` when the allowance is full,
    /// and the caller then drops the connection's state at once.
    fn enter_closing(
        &mut self,
        datagrams: &mut mpsc::UnboundedReceiver<(ConnectionEvent, usize, SocketAddr)>,
    ) -> bool {
        self.release_streams();
        let slot = self.slot.clone();
        // The backlog was queued under the live limit. A closed connection
        // only answers with CONNECTION_CLOSE, so dropping it loses nothing.
        // Drop only what was queued at the switch: refunds reopen room, so a
        // loop until empty could run as long as the peer keeps sending.
        // Later datagrams sit under the closing limit, and the run loop
        // handles them as usual.
        slot.begin_closing(|| {
            for _ in 0..datagrams.len() {
                let Ok((_, bytes, _)) = datagrams.try_recv() else {
                    break;
                };
                self.refund_datagram(bytes);
            }
        })
    }

    /// Frees the stream payload quinn-proto still holds for a closed
    /// connection (ADM-13). quinn-proto keeps every stream's buffers until the
    /// connection drains, though a closed connection neither sends nor
    /// receives stream data. Stopping a receive half drops its buffered data
    /// and resetting a send half drops its unacknowledged data.
    fn release_streams(&mut self) {
        // Remote streams the application never accepted can hold data too.
        while let Some(id) = self.conn.streams().accept(Dir::Bi) {
            self.accepted_bidi = id.index() + 1;
            self.recv_payload.insert(id);
        }
        for id in self.recv_payload.drain() {
            let _ = self.conn.recv_stream(id).stop(VarInt::from_u32(0));
        }
        for id in self.send_payload.drain() {
            let _ = self.conn.send_stream(id).reset(VarInt::from_u32(0));
        }
    }

    fn close(&mut self, code: VarInt, reason: Bytes) {
        if self.error.is_none() {
            self.local_close = Some(format!(
                "closed locally (code {code}): {}",
                String::from_utf8_lossy(&reason)
            ));
            self.conn.close(now(), code, reason);
        }
        self.terminate(ConnectionError::LocallyClosed);
    }

    /// The endpoint task ended without draining this connection.
    fn endpoint_gone(&mut self) {
        self.terminate(ConnectionError::TransportError(TransportError {
            code: TransportErrorCode::INTERNAL_ERROR,
            frame: None,
            reason: "the endpoint stopped".into(),
        }));
    }

    fn handle_cmd(&mut self, cmd: ConnCmd) {
        if let Some(error) = &self.error {
            reply_closed(cmd, error);
            return;
        }
        match cmd {
            ConnCmd::OpenBi { reply } => {
                self.openers.retain(|waiter| !waiter.is_closed());
                self.openers.push_back(reply);
                self.serve_openers();
            }
            ConnCmd::AcceptBi { reply } => {
                self.acceptors.retain(|waiter| !waiter.is_closed());
                self.acceptors.push_back(reply);
                self.serve_acceptors();
            }
            ConnCmd::Write {
                id,
                data,
                reply,
                starved_on_send_window,
            } => {
                if let Some(&code) = self.stopped.get(&id) {
                    let _ = reply.send(Err(WriteError::Stopped(code)));
                    return;
                }
                self.sends
                    .entry(id)
                    .or_insert_with(|| SendState::new(starved_on_send_window))
                    .writes
                    .push_back(PendingWrite {
                        data,
                        reply: Some(reply),
                    });
                let _ = self.serve_writer(id);
            }
            ConnCmd::Finish { id } | ConnCmd::DropSend { id } => {
                self.writable_handles.remove(&id);
                self.shared.forget_stop(id);
                if self.stopped.remove(&id).is_none() {
                    match self.sends.get_mut(&id) {
                        Some(state) if !state.writes.is_empty() => state.finish_after = true,
                        _ => {
                            let _ = self.conn.send_stream(id).finish();
                        }
                    }
                }
            }
            ConnCmd::Reset { id, code } => {
                self.writable_handles.remove(&id);
                self.stopped.remove(&id);
                self.shared.forget_stop(id);
                self.fail_writes(id, WriteError::ClosedStream);
                self.send_payload.remove(&id);
                let _ = self.conn.send_stream(id).reset(code);
            }
            ConnCmd::Unclaimed { id, accepted } => {
                // The caller gave up after the reply was sent. Queue the
                // stream for the next caller so no stream ID is lost.
                if accepted {
                    self.accepted_spare.push_front(id);
                    self.serve_acceptors();
                } else {
                    self.opened_spare.push_front(id);
                    self.serve_openers();
                }
            }
            ConnCmd::Read {
                id,
                max,
                hold,
                reply,
            } => {
                // Before the read, so the bytes it takes pay the hold first.
                self.update_credit(hold);
                self.reads.insert(id, (reply, max));
                self.serve_reader(id);
            }
            ConnCmd::Stop { id, code, hold } => {
                self.update_credit(hold);
                self.stop(id, code);
            }
            ConnCmd::DropRecv { id, hold } => {
                self.update_credit(hold);
                self.stop(id, VarInt::from_u32(0));
            }
            ConnCmd::Close { code, reason } => self.close(code, reason),
            ConnCmd::Stats { reply } => {
                let _ = reply.send(self.stats());
            }
            ConnCmd::SetLimits { limits, seq } => {
                self.set_limits(limits);
                self.limits_applied = seq;
            }
            ConnCmd::SetPriority { id, priority } => {
                let _ = self.conn.send_stream(id).set_priority(priority);
            }
        }
    }

    fn set_limits(&mut self, limits: ConnLimits) {
        if let Some(bytes) = limits.receive_window {
            self.limits.receive_window = bytes;
            self.apply_receive_window(true);
        }
        if let Some(bytes) = limits.send_window {
            self.limits.send_window = bytes;
            self.apply_send_window();
        }
        if let Some(streams) = limits.max_bidi_streams {
            self.conn
                .set_max_concurrent_streams(Dir::Bi, VarInt::from_u32(streams));
            self.limits.max_bidi_streams = u64::from(streams);
        }
    }

    /// Takes a reader's new `hold` and every release since the last update
    /// into the receive window (API-10).
    ///
    /// quinn-proto counts a shrink as debt that later reads pay before they
    /// grant the peer more credit, so the bytes the reader takes next return
    /// no credit until the hold drops. A grow grants the released credit, at
    /// once or when `credit_flush_at` passes.
    fn update_credit(&mut self, hold: u64) {
        let released = self.shared.take_released_credit();
        let flush_due = self.credit_flush_at.is_some_and(|at| now() >= at);
        if hold == 0 && released == 0 && !flush_due {
            return;
        }
        self.credit_held = self.credit_held.saturating_add(hold);
        self.credit_released = self.credit_released.saturating_add(released);
        self.apply_receive_window(flush_due);
    }

    /// The credit that live holds keep from the peer.
    fn outstanding_credit(&self) -> u64 {
        self.credit_held.saturating_sub(self.credit_released)
    }

    /// The window the peer should hold: the receive window less live holds.
    fn target_receive_window(&self) -> u64 {
        self.limits
            .receive_window
            .saturating_sub(self.outstanding_credit())
    }

    /// Credit granted beyond [`Self::target_receive_window`] that reads have
    /// not repaid yet ([`ConnLoad::receive_credit_excess`]).
    fn receive_credit_excess(&self) -> u64 {
        self.quinn_receive_window
            .saturating_add(self.quinn_shrink_debt)
            .saturating_sub(self.target_receive_window())
    }

    /// Counts `bytes` that quinn-proto just took off its shrink debt, then
    /// grants whatever the window still owes the peer.
    fn repay_shrink_debt(&mut self, bytes: u64) {
        if bytes > 0 {
            self.quinn_shrink_debt = self.quinn_shrink_debt.saturating_sub(bytes);
            self.apply_receive_window(false);
        }
    }

    /// Gives quinn-proto the receive window less the outstanding credit.
    ///
    /// A shrink applies at once, which keeps the hold bound. A grow first
    /// counts unpaid shrink debt as credit the peer already has. quinn-proto
    /// queues a MAX_DATA frame for every grow, and a hold is released once
    /// per frame read, so granting each release at once costs the peer a
    /// packet per frame. A grow applies at once when `force` is set, when it
    /// reaches an eighth of the window (quinn-proto's own rule for read
    /// credit), or when the window quinn-proto has is down to half.
    /// Otherwise it waits up to [`CREDIT_FLUSH_DELAY`] for more releases.
    ///
    /// The window quinn-proto has never falls below
    /// [`Self::receive_window_floor`]. The debt mirror can count debt that
    /// quinn-proto already took back on its own. Without the floor, a peer
    /// with no credit left and no unread bytes would wait for a read that
    /// never comes.
    fn apply_receive_window(&mut self, force: bool) {
        let window = self.limits.receive_window;
        let desired = self.target_receive_window();
        let current_credit = self
            .quinn_receive_window
            .saturating_add(self.quinn_shrink_debt);
        let owed_window = if desired > current_credit {
            let grow = desired - current_credit;
            let grow_due = grow >= (window / 8).max(1) || self.quinn_receive_window <= window / 2;
            if !force && !grow_due {
                self.credit_flush_at
                    .get_or_insert_with(|| now() + CREDIT_FLUSH_DELAY);
                return;
            }
            self.quinn_receive_window.saturating_add(grow)
        } else if desired < self.quinn_receive_window {
            self.quinn_shrink_debt = self
                .quinn_shrink_debt
                .saturating_add(self.quinn_receive_window - desired);
            desired
        } else {
            // The mirror says the peer holds every byte of credit it is owed.
            self.quinn_receive_window
        };
        let next_window = owed_window.max(self.receive_window_floor());
        self.credit_flush_at = None;
        if next_window == self.quinn_receive_window {
            return;
        }
        self.quinn_receive_window = next_window;
        self.conn
            .set_receive_window(VarInt::from_u64(next_window).unwrap_or(VarInt::MAX));
    }

    /// The least window quinn-proto gets: the target, an eighth of the
    /// receive window or [`MAX_RECEIVE_WINDOW_FLOOR_BYTES`], whichever is
    /// smallest.
    ///
    /// Any floor above 0 keeps the peer sending, so the task keeps reading,
    /// and each read corrects the mirror by its bytes. A larger floor
    /// corrects the mirror in fewer round trips and over-grants more. The
    /// floor never exceeds the target. A grow waits only while the window
    /// is above half, so a waiting grow never leaves the window under the
    /// floor. The floor grants the peer at most its own size beyond what
    /// the mirror owes, and [`ConnLoad::receive_credit_excess`] counts those
    /// bytes.
    fn receive_window_floor(&self) -> u64 {
        self.target_receive_window()
            .min((self.limits.receive_window / 8).max(1))
            .min(MAX_RECEIVE_WINDOW_FLOOR_BYTES)
    }

    /// The task's next timer: quinn-proto's, the drain cap, or a waiting
    /// receive-window grow.
    fn wakeup_deadline(&mut self, closing_deadline: Option<Instant>) -> Option<Instant> {
        self.conn
            .poll_timeout()
            .into_iter()
            .chain(closing_deadline)
            .chain(self.credit_flush_at)
            .min()
    }

    fn stop(&mut self, id: StreamId, code: VarInt) {
        self.reads.remove(&id);
        // Stopping drops whatever quinn-proto buffered for the stream.
        self.recv_payload.remove(&id);
        if self.recv_ends.remove(&id).is_none() {
            // quinn-proto repays shrink debt with the bytes a stop discards
            // and doesn't say how many. Reading the in-order bytes first
            // counts them, so the debt mirror doesn't keep withholding
            // credit for them.
            let discarded = self.discard_readable(id);
            let _ = self.conn.recv_stream(id).stop(code);
            self.repay_shrink_debt(discarded);
        }
    }

    /// Reads and drops the bytes `id` can deliver in order now. Returns how
    /// many it dropped. The bytes are bounded by the stream's receive
    /// window, and no reader sees them, so they don't count as delivered.
    fn discard_readable(&mut self, id: StreamId) -> u64 {
        let mut stream = self.conn.recv_stream(id);
        let Ok(mut chunks) = stream.read(true) else {
            return 0;
        };
        let mut discarded = 0_u64;
        while let Ok(Some(chunk)) = chunks.next(usize::MAX) {
            // usize always fits in u64 on supported targets.
            discarded = discarded.saturating_add(chunk.bytes.len() as u64);
        }
        let _ = chunks.finalize();
        discarded
    }

    fn serve_openers(&mut self) {
        while let Some(reply) = self.openers.pop_front() {
            if reply.is_closed() {
                continue;
            }
            let Some(id) = self.opened_spare.pop_front().or_else(|| {
                let id = self.conn.streams().open(Dir::Bi)?;
                self.recv_payload.insert(id);
                self.send_payload.insert(id);
                Some(id)
            }) else {
                self.openers.push_front(reply);
                return;
            };
            self.writable_handles.insert(id);
            if let Err(Ok(id)) = reply.send(Ok(id)) {
                // The opener gave up; the peer hasn't seen the stream yet, so
                // the next opener can use it.
                self.opened_spare.push_front(id);
            }
        }
    }

    fn serve_acceptors(&mut self) {
        while let Some(reply) = self.acceptors.pop_front() {
            if reply.is_closed() {
                continue;
            }
            let id = match self.accepted_spare.pop_front() {
                Some(id) => id,
                None => {
                    let Some(id) = self.conn.streams().accept(Dir::Bi) else {
                        self.acceptors.push_front(reply);
                        return;
                    };
                    self.accepted_bidi = id.index() + 1;
                    self.recv_payload.insert(id);
                    // The reset `on_stopped` deferred until this accept.
                    if let Some(&code) = self.stopped.get(&id) {
                        let _ = self.conn.send_stream(id).reset(code);
                    } else {
                        self.send_payload.insert(id);
                    }
                    id
                }
            };
            self.writable_handles.insert(id);
            if let Err(Ok(id)) = reply.send(Ok(id)) {
                self.accepted_spare.push_front(id);
            }
        }
    }

    /// Attempts to push queued writes for `id` into `quinn-proto`.
    ///
    /// Returns `(wrote, blocked)`: `wrote` is `true` if at least one byte was
    /// accepted by `quinn-proto` in this call (which also clears
    /// `starved_on_send_window`), and `blocked` is `true` if the stream hit
    /// `WriteError::Blocked`.
    fn serve_writer(&mut self, id: StreamId) -> (bool, bool) {
        let Some(state) = self.sends.get_mut(&id) else {
            return (false, false);
        };
        let mut wrote = false;
        let mut blocked = false;
        let mut failed: Option<WriteError> = None;
        while let Some(front) = state.writes.front_mut() {
            while !front.data.is_empty() {
                let mut chunks = [mem::take(&mut front.data)];
                let result = self.conn.send_stream(id).write_chunks(&mut chunks);
                let [rest] = chunks;
                front.data = rest;
                match result {
                    Ok(written) => {
                        if written.bytes > 0 {
                            wrote = true;
                        }
                        // usize always fits in u64 on supported targets.
                        self.counters.accepted_send_bytes = self
                            .counters
                            .accepted_send_bytes
                            .saturating_add(written.bytes as u64);
                    }
                    Err(quinn_proto::WriteError::Blocked) => {
                        // Flow control or the send window: wait for Writable.
                        blocked = true;
                        break;
                    }
                    Err(quinn_proto::WriteError::Stopped(code)) => {
                        failed = Some(WriteError::Stopped(code));
                        break;
                    }
                    Err(quinn_proto::WriteError::ClosedStream) => {
                        failed = Some(WriteError::ClosedStream);
                        break;
                    }
                }
            }
            if blocked || failed.is_some() {
                break;
            }
            if let Some(since) = state.blocked_since.take() {
                self.counters.send_blocked += now().saturating_duration_since(since);
            }
            let write = state
                .writes
                .pop_front()
                .expect("front_mut returned an element");
            if let Some(reply) = write.reply {
                let _ = reply.send(Ok(()));
            }
        }
        if wrote {
            state.set_starved_wakes(0);
        }
        if blocked {
            state.blocked_since.get_or_insert_with(now);
            return (wrote, true);
        }
        if let Some(error) = failed {
            self.fail_writes(id, error);
            return (wrote, false);
        }
        if state.finish_after {
            let _ = self.conn.send_stream(id).finish();
        }
        self.sends.remove(&id);
        (wrote, false)
    }

    /// Handles the peer's STOP_SENDING: fails pending writes, keeps the code
    /// while a handle can still write or the stream awaits acceptance, and
    /// answers with RESET_STREAM.
    fn on_stopped(&mut self, id: StreamId, error_code: VarInt) {
        self.fail_writes(id, WriteError::Stopped(error_code));
        let awaiting_accept = id.initiator() != self.conn.side()
            && id.dir() == Dir::Bi
            && id.index() >= self.accepted_bidi;
        if awaiting_accept {
            // quinn-proto counts a remote send stream only once it is
            // accepted, so a reset acked before then underflows that count.
            // `serve_acceptors` sends the reset on accept.
            self.record_stop(id, error_code);
            return;
        }
        if self.writable_handles.contains(&id) {
            self.record_stop(id, error_code);
        }
        // RFC 9000 §3.5: answer STOP_SENDING with RESET_STREAM. quinn-proto
        // leaves this to the application, and without it the peer never
        // learns the final size, so it never frees the stream or returns its
        // stream credit.
        self.send_payload.remove(&id);
        let _ = self.conn.send_stream(id).reset(error_code);
    }

    /// Keeps the peer's code for the task's writes and accepts, and publishes
    /// it to the stream's `stopped` waiters.
    fn record_stop(&mut self, id: StreamId, code: VarInt) {
        self.stopped.insert(id, code);
        self.shared.record_stop(id, code);
    }

    fn fail_writes(&mut self, id: StreamId, error: WriteError) {
        let Some(state) = self.sends.remove(&id) else {
            return;
        };
        if let Some(since) = state.blocked_since {
            self.counters.send_blocked += now().saturating_duration_since(since);
        }
        for write in state.writes {
            if let Some(reply) = write.reply {
                let _ = reply.send(Err(error.clone()));
            }
        }
    }

    fn serve_reader(&mut self, id: StreamId) {
        let Some((reply, max)) = self.reads.remove(&id) else {
            return;
        };
        if reply.is_closed() {
            return;
        }
        if let Some(end) = self.recv_ends.remove(&id) {
            let _ = reply.send(end_reply(end));
            return;
        }
        let mut stream = self.conn.recv_stream(id);
        let mut chunks = match stream.read(true) {
            Ok(chunks) => chunks,
            Err(_) => {
                self.recv_payload.remove(&id);
                let _ = reply.send(Err(ReadError::ClosedStream));
                return;
            }
        };
        let mut data = Vec::new();
        let mut budget = max.clamp(1, READ_BATCH_BYTES);
        let mut read_bytes = 0_u64;
        let mut end = None;
        while budget > 0 {
            match chunks.next(budget) {
                Ok(Some(chunk)) => {
                    budget = budget.saturating_sub(chunk.bytes.len());
                    // usize always fits in u64 on supported targets.
                    let len = chunk.bytes.len() as u64;
                    self.counters.delivered_bytes += len;
                    read_bytes = read_bytes.saturating_add(len);
                    data.push(chunk.bytes);
                }
                Ok(None) => {
                    end = Some(RecvEnd::Finished);
                    break;
                }
                Err(quinn_proto::ReadError::Blocked) => break,
                Err(quinn_proto::ReadError::Reset(code)) => {
                    end = Some(RecvEnd::Reset(code));
                    break;
                }
            }
        }
        // Reading pays any held credit first, then frees receive window; the
        // next drive() sends the credit.
        let _ = chunks.finalize();
        self.repay_shrink_debt(read_bytes);
        if end.is_some() {
            // Read to the end or reset: quinn-proto buffers nothing more.
            self.recv_payload.remove(&id);
        }
        match (data.is_empty(), end) {
            (false, end) => {
                if let Some(end) = end {
                    self.recv_ends.insert(id, end);
                }
                let _ = reply.send(Ok(Some(data)));
            }
            (true, Some(end)) => {
                let _ = reply.send(end_reply(end));
            }
            // Nothing to read yet: park until Readable (backpressure: no
            // read, no new credit for the peer).
            (true, None) => {
                self.reads.insert(id, (reply, max));
            }
        }
    }

    fn stats(&self) -> ConnStats {
        let metrics = self.conn.congestion_state().metrics();
        let queued = self.queued_send_bytes();
        let ongoing: Duration = self
            .sends
            .values()
            .filter_map(|state| state.blocked_since)
            .map(|since| now().saturating_duration_since(since))
            .sum();
        ConnStats {
            connection: self.conn.stats(),
            congestion: CongestionStats {
                window: metrics.congestion_window,
                ssthresh: metrics.ssthresh,
                pacing_rate_bps: metrics.pacing_rate,
                bytes_in_flight: self.probe.in_flight(),
                app_limited: self.probe.app_limited(),
                acked_bytes: self.probe.acked_bytes(),
            },
            driver: DriverStats {
                // usize always fits in u64 on supported targets.
                queued_send_bytes: queued as u64,
                send_blocked: self.counters.send_blocked + ongoing,
                transmits: self.counters.transmits,
                datagrams_sent: self.counters.datagrams_sent,
                datagrams_received: self.counters.datagrams_received,
                queue_drops: self.shared.queue_drops.load(Ordering::Relaxed),
                send_errors: self.counters.send_errors,
            },
        }
    }

    fn build_sample(&mut self, close_reason: Option<String>) -> ConnSample {
        let stats = self.stats();
        let path = stats.connection.path;
        let exported = Exported {
            lost_packets: path.lost_packets,
            congestion_events: path.congestion_events,
            bytes_sent: stats.connection.udp_tx.bytes,
            bytes_received: stats.connection.udp_rx.bytes,
            transmits: stats.driver.transmits,
            datagrams_sent: stats.driver.datagrams_sent,
        };
        export_delta(&self.exported, &exported);
        self.exported = exported;
        metrics::histogram!("zakura.quic.path.rtt_seconds").record(path.rtt.as_secs_f64());
        // Precision loss above 2^53 bytes doesn't matter for a histogram.
        metrics::histogram!("zakura.quic.path.cwnd_bytes").record(path.cwnd as f64);
        ConnSample {
            stable_id: self.shared.stable_id,
            outbound: self.conn.side().is_client(),
            remote_id: self.remote_id.unwrap_or_else(|| {
                unreachable!("samples run only after the handshake set remote_id")
            }),
            admitted_ip: canonical_ip(self.admitted.ip()),
            rtt: path.rtt,
            cwnd: path.cwnd,
            lost_packets: path.lost_packets,
            congestion_events: path.congestion_events,
            bytes_sent: stats.connection.udp_tx.bytes,
            bytes_received: stats.connection.udp_rx.bytes,
            current_mtu: path.current_mtu,
            bytes_in_flight: stats.congestion.bytes_in_flight,
            send_blocked: stats.driver.send_blocked,
            close_reason,
        }
    }

    /// The 10 s sample: PATH-3's re-check, then OBS-3.
    fn sample(&mut self) {
        if self.remote_id.is_none() || self.error.is_some() {
            return;
        }
        self.check_path(true);
        if self.error.is_some() {
            return;
        }
        let sample = self.build_sample(None);
        if let Some(observer) = self.hooks.observer() {
            observer(&sample);
        }
    }
}

impl<S: UdpIo> Drop for ConnTask<S> {
    fn drop(&mut self) {
        self.terminate(ConnectionError::LocallyClosed);
        if !self.drained_sent {
            // Let the endpoint free this connection's state (and its slot).
            let _ = self
                .to_endpoint
                .send((self.handle, EndpointEvent::drained()));
        }
    }
}

fn end_reply(end: RecvEnd) -> ReadReply {
    match end {
        RecvEnd::Finished => Ok(None),
        RecvEnd::Reset(code) => Err(ReadError::Reset(code)),
    }
}

/// Answers a command after the connection closed.
/// Total ACK-eliciting frames recorded in `FrameStats` (every QUIC frame type
/// except `ACK` and `CONNECTION_CLOSE`, per RFC 9000 §12.4).
fn ack_eliciting_frames(f: &quinn_proto::FrameStats) -> u64 {
    f.ack_frequency
        .saturating_add(f.crypto)
        .saturating_add(f.data_blocked)
        .saturating_add(f.datagram)
        .saturating_add(u64::from(f.handshake_done))
        .saturating_add(f.immediate_ack)
        .saturating_add(f.max_data)
        .saturating_add(f.max_stream_data)
        .saturating_add(f.max_streams_bidi)
        .saturating_add(f.max_streams_uni)
        .saturating_add(f.new_connection_id)
        .saturating_add(f.new_token)
        .saturating_add(f.path_challenge)
        .saturating_add(f.path_response)
        .saturating_add(f.ping)
        .saturating_add(f.reset_stream)
        .saturating_add(f.retire_connection_id)
        .saturating_add(f.stream_data_blocked)
        .saturating_add(f.streams_blocked_bidi)
        .saturating_add(f.streams_blocked_uni)
        .saturating_add(f.stop_sending)
        .saturating_add(f.stream)
}

fn reply_closed(cmd: ConnCmd, error: &ConnectionError) {
    match cmd {
        ConnCmd::OpenBi { reply } | ConnCmd::AcceptBi { reply } => {
            let _ = reply.send(Err(error.clone()));
        }
        ConnCmd::Write { reply, .. } => {
            let _ = reply.send(Err(WriteError::ConnectionLost(error.clone())));
        }
        ConnCmd::Read { reply, .. } => {
            let _ = reply.send(Err(ReadError::ConnectionLost(error.clone())));
        }
        ConnCmd::Finish { .. }
        | ConnCmd::Unclaimed { .. }
        | ConnCmd::Reset { .. }
        | ConnCmd::Stop { .. }
        | ConnCmd::DropSend { .. }
        | ConnCmd::DropRecv { .. }
        | ConnCmd::Close { .. }
        | ConnCmd::Stats { .. }
        | ConnCmd::SetLimits { .. }
        | ConnCmd::SetPriority { .. } => {}
    }
}

/// Exports the growth since `previous` as counter increments (OBS-1, OBS-12).
fn export_delta(previous: &Exported, next: &Exported) {
    metrics::counter!("zakura.quic.packets.lost")
        .increment(next.lost_packets.saturating_sub(previous.lost_packets));
    metrics::counter!("zakura.quic.congestion_events").increment(
        next.congestion_events
            .saturating_sub(previous.congestion_events),
    );
    metrics::counter!("zakura.quic.bytes.sent")
        .increment(next.bytes_sent.saturating_sub(previous.bytes_sent));
    metrics::counter!("zakura.quic.bytes.received")
        .increment(next.bytes_received.saturating_sub(previous.bytes_received));
    metrics::counter!("zakura.quic.socket.transmits")
        .increment(next.transmits.saturating_sub(previous.transmits));
    metrics::counter!("zakura.quic.socket.datagrams_sent")
        .increment(next.datagrams_sent.saturating_sub(previous.datagrams_sent));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{socket::TokioUdpIo, NodeSecretKey};
    use zakura_rt::sync::atomic::AtomicUsize;

    fn task() -> ConnTask<TokioUdpIo> {
        client_task().1
    }

    /// A task for a client connection that hasn't sent anything yet, and the
    /// client endpoint that routes its datagrams.
    fn client_task() -> (quinn_proto::Endpoint, ConnTask<TokioUdpIo>) {
        client_task_with(quinn_proto::TransportConfig::default())
    }

    /// [`client_task`] with `transport` on the client connection.
    fn client_task_with(
        transport: quinn_proto::TransportConfig,
    ) -> (quinn_proto::Endpoint, ConnTask<TokioUdpIo>) {
        let key = NodeSecretKey::from_bytes(&[1; 32]);
        let crypto = tls::TlsConfig::new(&key)
            .client_config(key.public(), &[b"test"])
            .unwrap();
        let mut endpoint = quinn_proto::Endpoint::new(Arc::default(), None, true, None);
        let admitted = "127.0.0.1:12345".parse().unwrap();
        let mut config = quinn_proto::ClientConfig::new(Arc::new(crypto));
        config.transport_config(Arc::new(transport));
        let (handle, conn) = endpoint
            .connect(now(), config, admitted, tls::UNSENT_SERVER_NAME)
            .unwrap();
        let shared = ConnShared::new(admitted, Arc::new(AtomicUsize::new(0)));
        let to_endpoint = mpsc::unbounded_channel().0;
        let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        udp.set_nonblocking(true).unwrap();
        let socket = Arc::new(SocketCell::new(TokioUdpIo::new(udp, false).unwrap()));
        let socket_generation = socket.subscribe();
        let cached_socket = socket.get();
        let probe = Arc::default();
        let hooks = Arc::default();
        let handshake = oneshot::channel().0;
        let limits = CurrentLimits {
            receive_window: 1024,
            send_window: 1024,
            unsent_low_watermark: None,
            max_bidi_streams: 16,
        };
        let task = ConnTask {
            handle,
            conn,
            shared,
            to_endpoint,
            socket,
            socket_generation,
            cached_socket,
            probe,
            hooks,
            admitted,
            handshake: Some(handshake),
            remote_id: None,
            error: None,
            local_close: None,
            drained_sent: false,
            path_ip: canonical_ip(admitted.ip()),
            quinn_receive_window: limits.receive_window,
            quinn_shrink_debt: 0,
            limits_applied: 0,
            limits,
            credit_held: 0,
            credit_released: 0,
            credit_flush_at: None,
            applied_send_window: limits.send_window,
            writable: Vec::new(),
            load_published: None,
            load_stale: false,
            last_send_warning: None,
            openers: VecDeque::new(),
            opened_spare: VecDeque::new(),
            acceptors: VecDeque::new(),
            accepted_spare: VecDeque::new(),
            sends: HashMap::new(),
            stopped: HashMap::new(),
            writable_handles: HashSet::new(),
            accepted_bidi: 0,
            reads: HashMap::new(),
            recv_ends: HashMap::new(),
            recv_payload: HashSet::new(),
            send_payload: HashSet::new(),
            slot: crate::endpoint::ConnectionSlots::new(1, 0, None, 1)
                .claim_dial()
                .unwrap(),
            send_buf: Vec::new(),
            blocked: None,
            send_allowance: None,
            more_to_send: false,
            hello_pad_pending: false,
            counters: Counters::default(),
            exported: Exported::default(),
            rate_in: RateIn::new(now()),
            max_burst_datagrams: Arc::default(),
        };
        (endpoint, task)
    }

    /// A server endpoint that accepts the test client.
    fn server_endpoint() -> quinn_proto::Endpoint {
        server_endpoint_with(quinn_proto::TransportConfig::default())
    }

    /// [`server_endpoint`] with `transport` on accepted connections.
    fn server_endpoint_with(transport: quinn_proto::TransportConfig) -> quinn_proto::Endpoint {
        let key = NodeSecretKey::from_bytes(&[1; 32]);
        let crypto = tls::TlsConfig::new(&key)
            .server_config(vec![b"test".to_vec()])
            .unwrap();
        let mut config = quinn_proto::ServerConfig::with_crypto(Arc::new(crypto));
        config.transport_config(Arc::new(transport));
        quinn_proto::Endpoint::new(Arc::default(), Some(Arc::new(config)), true, None)
    }

    /// Moves datagrams between the task's connection and the server's in
    /// memory until neither has more to send, accepting the server side on
    /// the client's first Initial.
    fn pump(
        client: &mut quinn_proto::Endpoint,
        task: &mut ConnTask<TokioUdpIo>,
        server: &mut quinn_proto::Endpoint,
        accepted: &mut Option<(ConnectionHandle, quinn_proto::Connection)>,
    ) {
        let client_addr: SocketAddr = "127.0.0.1:54321".parse().unwrap();
        for _ in 0..64 {
            let mut moved = false;
            let mut buf = Vec::new();
            while let Some(transmit) = task.conn.poll_transmit(now(), 1, &mut buf) {
                moved = true;
                let data = bytes::BytesMut::from(&buf[..transmit.size]);
                let mut response = Vec::new();
                match server.handle(now(), client_addr, None, None, data, &mut response) {
                    Some(quinn_proto::DatagramEvent::NewConnection(incoming)) => {
                        *accepted =
                            Some(server.accept(incoming, now(), &mut response, None).unwrap());
                    }
                    Some(quinn_proto::DatagramEvent::ConnectionEvent(_, event)) => {
                        accepted.as_mut().unwrap().1.handle_event(event);
                    }
                    _ => {}
                }
                buf.clear();
            }
            if let Some((handle, conn)) = accepted.as_mut() {
                while let Some(event) = conn.poll_endpoint_events() {
                    if let Some(event) = server.handle_event(*handle, event) {
                        conn.handle_event(event);
                    }
                }
                while let Some(transmit) = conn.poll_transmit(now(), 1, &mut buf) {
                    moved = true;
                    let data = bytes::BytesMut::from(&buf[..transmit.size]);
                    let mut response = Vec::new();
                    if let Some(quinn_proto::DatagramEvent::ConnectionEvent(_, event)) =
                        client.handle(now(), task.admitted, None, None, data, &mut response)
                    {
                        task.conn.handle_event(event);
                    }
                    buf.clear();
                }
            }
            while let Some(event) = task.conn.poll_endpoint_events() {
                if let Some(event) = client.handle_event(task.handle, event) {
                    task.conn.handle_event(event);
                }
            }
            if !moved {
                return;
            }
        }
    }

    /// The connection and stream receive windows of a [`CreditPair`] client.
    const WINDOW: u64 = 64 * 1024;

    /// A connected client task with [`WINDOW`] as both receive windows, and a
    /// server peer that sends on one bidirectional stream as fast as the
    /// client's credit allows.
    struct CreditPair {
        client: quinn_proto::Endpoint,
        task: ConnTask<TokioUdpIo>,
        server: quinn_proto::Endpoint,
        accepted: Option<(ConnectionHandle, quinn_proto::Connection)>,
        stream: StreamId,
        /// Bytes the peer's send stream took, at least what reached the client.
        sent: u64,
    }

    impl CreditPair {
        fn connected() -> Self {
            let mut client_transport = quinn_proto::TransportConfig::default();
            client_transport
                .receive_window(VarInt::from_u64(WINDOW).unwrap())
                .stream_receive_window(VarInt::from_u64(WINDOW).unwrap());
            // A congestion window far above WINDOW, so flow control alone
            // limits the peer and every pump delivers what it sent.
            let mut server_transport = quinn_proto::TransportConfig::default();
            let mut cubic = quinn_proto::congestion::CubicConfig::default();
            cubic.initial_window(64 * WINDOW);
            server_transport.congestion_controller_factory(Arc::new(cubic));
            let (client, mut task) = client_task_with(client_transport);
            task.limits.receive_window = WINDOW;
            task.quinn_receive_window = WINDOW;
            let mut pair = Self {
                client,
                task,
                server: server_endpoint_with(server_transport),
                accepted: None,
                stream: StreamId::new(quinn_proto::Side::Server, Dir::Bi, 0),
                sent: 0,
            };
            pair.pump();
            assert!(!pair.task.conn.is_handshaking());
            let opened = pair.peer().streams().open(Dir::Bi).unwrap();
            assert_eq!(opened, pair.stream);
            pair
        }

        fn peer(&mut self) -> &mut quinn_proto::Connection {
            &mut self.accepted.as_mut().unwrap().1
        }

        fn pump(&mut self) {
            pump(
                &mut self.client,
                &mut self.task,
                &mut self.server,
                &mut self.accepted,
            );
        }

        /// Writes until the peer's flow control blocks, delivers the bytes and
        /// returns how many the peer took.
        fn fill(&mut self) -> u64 {
            let stream = self.stream;
            let mut took = 0;
            while let Ok(written) = self.peer().send_stream(stream).write(&[7; 4096]) {
                // usize fits in u64 on supported targets.
                took += written as u64;
            }
            self.sent += took;
            self.pump();
            took
        }

        /// Fills the window like [`Self::fill`], then has the task accept the
        /// stream.
        async fn fill_and_accept(&mut self) -> u64 {
            let took = self.fill();
            let (reply, accepted) = oneshot::channel();
            self.task.handle_cmd(ConnCmd::AcceptBi { reply });
            assert_eq!(accepted.await.unwrap().unwrap(), self.stream);
            took
        }

        /// Reads up to `max` bytes straight from quinn-proto, bypassing the
        /// task, and delivers the credit the read frees.
        fn read_direct(&mut self, max: u64) -> u64 {
            let mut stream = self.task.conn.recv_stream(self.stream);
            let mut chunks = stream.read(true).unwrap();
            let mut read = 0;
            // usize holds WINDOW on supported targets.
            while let Ok(Some(chunk)) = chunks.next((max - read) as usize) {
                read += chunk.bytes.len() as u64;
                if read == max {
                    break;
                }
            }
            let _ = chunks.finalize();
            // The read pays quinn-proto's shrink debt first, so the task's
            // mirror counts it as the task's own read path does.
            self.task.repay_shrink_debt(read);
            self.pump();
            read
        }
    }

    /// SOCK-6: when the socket took part of a segmented transmit before it
    /// would block, the task counts that part as sent and keeps the rest for
    /// the next writable socket instead of dropping it.
    #[tokio::test]
    async fn a_partial_send_keeps_the_unsent_datagrams() {
        let mut task = task();
        let segment = 1200;
        let peer = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        // Each byte holds its segment's index, below 4, so the cast is exact.
        let contents: Vec<u8> = (0..4 * segment).map(|i| (i / segment) as u8).collect();
        let transmit = Transmit {
            destination: peer.local_addr().unwrap(),
            ecn: None,
            size: contents.len(),
            segment_size: Some(segment),
            src_ip: None,
        };
        let error = std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            PartialSend {
                sent_bytes: 3 * segment,
            },
        );
        task.park_unsent(transmit, contents, &error);
        assert_eq!(task.counters.datagrams_sent, 3);
        assert_eq!(task.counters.transmits, 1);
        let (rest, rest_contents) = task.blocked.as_ref().expect("the rest waits");
        assert_eq!(rest.size, segment);
        assert_eq!(rest.segment_size, None);
        assert_eq!(rest_contents[..rest.size], vec![3u8; segment]);
        let destination = rest.destination;

        // The next transmit on a writable socket sends the kept datagram
        // first.
        let socket = task.socket.get().expect("no rebind runs");
        socket.writable().await.unwrap();
        drop(socket);
        task.transmit();
        assert!(task.blocked.is_none(), "the writable socket took the rest");
        assert!(task.counters.datagrams_sent >= 4);
        let mut received = vec![0; 2 * segment];
        let (len, _) = peer.recv_from(&mut received).unwrap();
        assert_eq!(received[..len], vec![3u8; segment]);

        // A refusal before anything left keeps the whole transmit.
        let sent = task.counters.datagrams_sent;
        let whole = Transmit {
            destination,
            ecn: None,
            size: 2 * segment,
            segment_size: Some(segment),
            src_ip: None,
        };
        task.park_unsent(
            whole,
            vec![0; 2 * segment],
            &std::io::ErrorKind::WouldBlock.into(),
        );
        let (kept, _) = task.blocked.take().unwrap();
        assert_eq!((kept.size, kept.segment_size), (2 * segment, Some(segment)));
        assert_eq!(task.counters.datagrams_sent, sent);
    }

    /// `rate_in` measures what the link delivered. A reader
    /// that falls behind and then drains its backlog in a burst must not
    /// raise it above the link rate.
    #[tokio::test(start_paused = true)]
    async fn a_delayed_reader_does_not_raise_rate_in_above_the_link_rate() {
        const CHUNK: usize = 16 * 1024;
        const STEP: Duration = Duration::from_millis(40);
        // usize fits in u64, and STEP is 40 ms, on supported targets.
        let link_bps = CHUNK as u64 * 1_000 / STEP.as_millis() as u64;
        let mut pair = CreditPair::connected();
        let stream = pair.stream;
        let send_chunk = |pair: &mut CreditPair| {
            let written = pair.peer().send_stream(stream).write(&[7; CHUNK]).unwrap();
            assert_eq!(written, CHUNK);
            pair.pump();
            pair.task.process_events();
        };
        // The client learns of the stream from its first bytes.
        send_chunk(&mut pair);
        let (reply, accepted) = oneshot::channel();
        pair.task.handle_cmd(ConnCmd::AcceptBi { reply });
        assert_eq!(accepted.await.unwrap().unwrap(), stream);
        let read = |task: &mut ConnTask<TokioUdpIo>, max: usize| {
            let (reply, _result) = oneshot::channel();
            task.handle_cmd(ConnCmd::Read {
                id: stream,
                max,
                hold: 0,
                reply,
            });
        };
        let publish = |task: &mut ConnTask<TokioUdpIo>| {
            task.load_stale = true;
            let _ = task.publish_load();
            task.shared.load.borrow().rate_in
        };

        // A reader that keeps up measures the link.
        for _ in 0..16 {
            read(&mut pair.task, CHUNK);
            zakura_rt::time::sleep(STEP).await;
            publish(&mut pair.task);
            send_chunk(&mut pair);
        }
        zakura_rt::time::sleep(STEP * 4).await;
        let measured = publish(&mut pair.task).expect("a busy link yields a rate");
        assert!(measured <= link_bps, "{measured} > {link_bps}");

        // The reader stops while the link fills the receive window, then
        // drains the backlog in four reads 5 ms apart.
        for _ in 1..4 {
            send_chunk(&mut pair);
            zakura_rt::time::sleep(STEP).await;
            publish(&mut pair.task);
        }
        for _ in 0..4 {
            read(&mut pair.task, CHUNK);
            zakura_rt::time::sleep(Duration::from_millis(5)).await;
            publish(&mut pair.task);
        }
        zakura_rt::time::sleep(STEP * 4).await;
        let after = publish(&mut pair.task).expect("the estimate persists");
        assert!(after <= link_bps, "{after} > {link_bps}");
    }

    /// API-10 relies on quinn-proto 0.11 counting a shrink below granted
    /// credit as debt that reads repay before they grant the peer more, and
    /// granting a grow at once.
    #[tokio::test]
    async fn a_receive_window_shrink_is_debt_that_reads_repay() {
        let mut pair = CreditPair::connected();
        assert_eq!(pair.fill(), WINDOW);
        let _ = pair.task.conn.streams().accept(Dir::Bi).unwrap();

        // Hold a quarter: reading it repays the debt and grants nothing.
        let quarter = WINDOW / 4;
        pair.task
            .conn
            .set_receive_window(VarInt::from_u64(WINDOW - quarter).unwrap());
        assert_eq!(pair.read_direct(quarter), quarter);
        assert_eq!(pair.fill(), 0);

        // Releasing it grants the quarter back without a read.
        pair.task
            .conn
            .set_receive_window(VarInt::from_u64(WINDOW).unwrap());
        pair.pump();
        assert_eq!(pair.fill(), quarter);

        // Without a hold, a read grants its bytes.
        assert_eq!(pair.read_direct(quarter), quarter);
        assert_eq!(pair.fill(), quarter);
    }

    /// API-10: with a greedy peer and random holds, reads and releases, the
    /// bytes the peer sent minus the bytes whose credit came back never
    /// exceed the receive window, and every release returns its credit.
    #[tokio::test]
    async fn held_credit_bounds_a_greedy_peer() {
        for seed in 1..=8u64 {
            let mut pair = CreditPair::connected();
            pair.fill_and_accept().await;

            let mut rng = seed;
            let mut next = |bound: u64| {
                // xorshift64: a fixed sequence per seed.
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng % bound
            };
            let mut holds = Vec::new();
            let mut released = 0;
            // The unread bytes of the frame the latest hold covers.
            let mut frame_left = 0;
            let mut read = None;
            for _ in 0..400 {
                if read.is_none() && next(3) != 0 {
                    let (max, hold) = match (frame_left, next(2)) {
                        (0, 0) => (next(WINDOW / 4) + 1, 0),
                        (0, _) => {
                            let frame = next(WINDOW / 4) + 1;
                            holds.push(frame);
                            frame_left = frame;
                            (frame, frame)
                        }
                        (left, _) => (left, 0),
                    };
                    let (reply, result) = oneshot::channel();
                    pair.task.handle_cmd(ConnCmd::Read {
                        id: pair.stream,
                        // usize holds WINDOW on supported targets.
                        max: max as usize,
                        hold,
                        reply,
                    });
                    read = Some((result, frame_left > 0));
                } else if !holds.is_empty() {
                    // Any hold, the unfinished frame's included.
                    // usize holds the hold count on supported targets.
                    let hold = holds.swap_remove(next(holds.len() as u64) as usize);
                    pair.task.shared.release_credit(hold);
                    pair.task.update_credit(0);
                    released += hold;
                }
                pair.pump();
                pair.task.process_events();
                if let Some((result, in_frame)) = read.as_mut() {
                    if let Ok(reply) = result.try_recv() {
                        let chunks = reply.unwrap().unwrap();
                        // usize fits in u64 on supported targets.
                        let n: u64 = chunks.iter().map(|chunk| chunk.len() as u64).sum();
                        if *in_frame {
                            frame_left -= n;
                        } else {
                            released += n;
                        }
                        read = None;
                    }
                }
                pair.fill();
                assert!(
                    pair.sent.saturating_sub(released) <= WINDOW,
                    "seed {seed}: sent {} released {released}",
                    pair.sent
                );
            }

            // Every release returns its credit: with no hold left, reads
            // alone keep the peer sending.
            for hold in holds.drain(..) {
                pair.task.shared.release_credit(hold);
            }
            pair.task.update_credit(0);
            assert_eq!(pair.task.outstanding_credit(), 0);
            let before = pair.sent;
            pair.task.reads.clear();
            loop {
                let (reply, mut result) = oneshot::channel();
                pair.task.handle_cmd(ConnCmd::Read {
                    id: pair.stream,
                    max: usize::MAX,
                    hold: 0,
                    reply,
                });
                if !matches!(result.try_recv(), Ok(Ok(Some(_)))) {
                    break;
                }
            }
            pair.task.reads.clear();
            pair.pump();
            pair.fill();
            assert!(pair.sent > before, "seed {seed}");
        }
    }

    /// ConnLoad reports `cwnd` (`PathStats::cwnd`) and `accepted_send_bytes`.
    /// Shrinking `send_window` below buffered bytes pauses `accepted_send_bytes`
    /// until the peer drains and ACKs unacknowledged data, after which accepting
    /// new bytes advances `accepted_send_bytes` again (`02 §6`).
    #[tokio::test]
    async fn conn_load_reports_cwnd_and_accepted_send_bytes() {
        let mut pair = CreditPair::connected();
        let initial = pair.task.load();
        assert_eq!(initial.cwnd, pair.task.conn.stats().path.cwnd);
        assert!(initial.cwnd > 0, "connected path reports a non-zero cwnd");
        assert_eq!(initial.accepted_send_bytes, 0);

        let (reply, opened) = oneshot::channel();
        pair.task.handle_cmd(ConnCmd::OpenBi { reply });
        let stream = opened.await.unwrap().unwrap();

        // Set a small send window (16 KiB) and write 32 KiB.
        pair.task
            .set_limits(ConnLimits::default().with_send_window(16 * 1024));
        let (wreply, _wres) = oneshot::channel();
        pair.task.handle_cmd(ConnCmd::Write {
            id: stream,
            data: Bytes::from(vec![0xAB; 32 * 1024]),
            reply: wreply,
            starved_on_send_window: Arc::new(AtomicBool::new(false)),
        });
        let mid = pair.task.load();
        assert!(mid.accepted_send_bytes > 0);
        assert!(mid.accepted_send_bytes <= 16 * 1024);

        // Shrink send window to 4 KiB while 16 KiB are buffered: no new bytes
        // are accepted until peer reads & ACKs below 4 KiB.
        pair.task
            .set_limits(ConnLimits::default().with_send_window(4 * 1024));
        let shrunk_accepted = pair.task.load().accepted_send_bytes;
        pair.task.serve_writer(stream);
        assert_eq!(pair.task.load().accepted_send_bytes, shrunk_accepted);

        // Pump packets and let peer accept & read the stream so ACKs free send buffer.
        pair.pump();
        let peer_stream = pair.peer().streams().accept(Dir::Bi).unwrap();
        for _ in 0..8 {
            tokio::time::sleep(Duration::from_millis(30)).await;
            pair.peer().handle_timeout(now());
            pair.task.conn.handle_timeout(now());
            pair.pump();
            if let Ok(mut chunks) = pair.peer().recv_stream(peer_stream).read(true) {
                while let Ok(Some(_)) = chunks.next(64 * 1024) {}
                let _ = chunks.finalize();
            }
            pair.peer().handle_timeout(now());
            pair.pump();
            pair.task.process_events();
            if pair.task.load().accepted_send_bytes > shrunk_accepted {
                break;
            }
        }
        let after_drain = pair.task.load();
        assert!(
            after_drain.accepted_send_bytes > shrunk_accepted,
            "accepted_send_bytes must advance once unacked bytes fall below the shrunk window"
        );
        // Raising the send window back lets quinn-proto accept the rest immediately.
        pair.task
            .set_limits(ConnLimits::default().with_send_window(32 * 1024));
        pair.task.process_events();
        let after = pair.task.load();
        assert_eq!(after.accepted_send_bytes, 32 * 1024);
        assert_eq!(after.cwnd, pair.task.conn.stats().path.cwnd);
    }

    /// A stop discards the stream's unread bytes, and quinn-proto counts them
    /// as reads that repay shrink debt. The task counts them too, so a later
    /// grow gives the peer the whole window again.
    #[tokio::test]
    async fn a_stop_repays_the_shrink_debt_of_its_discarded_bytes() {
        let mut pair = CreditPair::connected();
        assert_eq!(pair.fill_and_accept().await, WINDOW);

        // Halving the window under unread bytes leaves half the credit with
        // the peer until reads repay it.
        pair.task.handle_cmd(ConnCmd::SetLimits {
            limits: ConnLimits::default().with_receive_window(WINDOW / 2),
            seq: 1,
        });
        let load = pair.task.load();
        assert_eq!(load.limits_applied, 1);
        assert_eq!(load.receive_credit_excess, WINDOW / 2);

        pair.task.handle_cmd(ConnCmd::Stop {
            id: pair.stream,
            code: VarInt::from_u32(0),
            hold: 0,
        });
        assert_eq!(pair.task.load().receive_credit_excess, 0);

        pair.task.handle_cmd(ConnCmd::SetLimits {
            limits: ConnLimits::default().with_receive_window(WINDOW),
            seq: 2,
        });
        pair.pump();
        pair.stream = pair.peer().streams().open(Dir::Bi).unwrap();
        assert_eq!(pair.fill(), WINDOW);
    }

    /// quinn-proto repays shrink debt with bytes that arrive for a stopped
    /// stream and doesn't report them, so the debt mirror stays high. The
    /// window floor still gives the peer credit once the hold ends, and
    /// reads of its bytes correct the mirror until the window is whole.
    #[tokio::test]
    async fn debt_quinn_repays_on_its_own_does_not_stall_the_peer() {
        let mut pair = CreditPair::connected();
        assert_eq!(pair.fill_and_accept().await, WINDOW);
        // Reading the window grants the peer a second one.
        assert_eq!(pair.read_direct(WINDOW), WINDOW);

        // A hold on the whole window leaves that grant with the peer as
        // shrink debt.
        pair.task.update_credit(WINDOW);
        assert_eq!(pair.task.quinn_receive_window, 0);
        assert_eq!(pair.task.load().receive_credit_excess, WINDOW);

        // The peer spends the grant on a stream the task stops before the
        // bytes arrive. quinn-proto repays the debt with them, and the
        // mirror doesn't see it.
        let stopped = pair.stream;
        let mut written = 0;
        while let Ok(n) = pair.peer().send_stream(stopped).write(&[7; 4096]) {
            // usize fits in u64 on supported targets.
            written += n as u64;
        }
        assert_eq!(written, WINDOW);
        pair.task.handle_cmd(ConnCmd::Stop {
            id: stopped,
            code: VarInt::from_u32(0),
            hold: 0,
        });
        pair.pump();
        assert_eq!(pair.task.load().receive_credit_excess, WINDOW);

        pair.task.shared.release_credit(WINDOW);
        pair.task.update_credit(0);
        pair.pump();
        pair.stream = pair.peer().streams().open(Dir::Bi).unwrap();
        let mut took = pair.fill();
        assert!(took > 0, "the peer has no credit after the hold ends");
        for _ in 0..64 {
            if took == WINDOW {
                break;
            }
            assert_eq!(pair.read_direct(took), took);
            took = pair.fill();
        }
        assert_eq!(took, WINDOW);
        assert_eq!(pair.task.load().receive_credit_excess, 0);
    }

    /// Repeated shrink-then-grow cycles on `receive_window` before reads repay
    /// debt must never inflate peer credit beyond the target window.
    #[tokio::test]
    async fn shrink_then_grow_receive_window_does_not_leak_credit() {
        let mut pair = CreditPair::connected();
        assert_eq!(pair.fill_and_accept().await, WINDOW);

        // Shrink by half and grow back 10 times with zero reads in between.
        for _ in 0..10 {
            pair.task
                .set_limits(ConnLimits::default().with_receive_window(WINDOW / 2));
            pair.pump();
            pair.task
                .set_limits(ConnLimits::default().with_receive_window(WINDOW));
            pair.pump();
        }
        assert_eq!(
            pair.fill(),
            0,
            "shrink+grow without reads must grant zero extra MAX_DATA credit"
        );
        assert_eq!(pair.sent, WINDOW);
    }

    /// API-10: read-ahead can deliver a frame before its hold reaches the
    /// task, so a release can arrive first. The window still ends where it
    /// started, instead of losing the hold for good.
    #[tokio::test]
    async fn a_release_before_its_hold_leaves_no_credit_held() {
        let mut task = task();
        task.update_credit(100);
        task.shared.release_credit(40);
        task.update_credit(0);
        assert_eq!(task.outstanding_credit(), 60);
        // The second hold's release overtakes it.
        task.shared.release_credit(60 + 25);
        task.update_credit(0);
        assert_eq!(task.outstanding_credit(), 0);
        task.update_credit(25);
        assert_eq!(task.outstanding_credit(), 0);
    }

    /// API-10: a hold released once per frame read must not cost the peer
    /// a MAX_DATA frame per release. Small grows wait for the flush timer,
    /// which the task's wakeup deadline includes, and then go out together.
    #[tokio::test(start_paused = true)]
    async fn small_credit_releases_coalesce_max_data_until_the_flush_timer() {
        const FRAME: u64 = 256;
        let mut pair = CreditPair::connected();
        assert_eq!(pair.fill(), WINDOW);
        let _ = pair.task.conn.streams().accept(Dir::Bi).unwrap();
        let max_data = |pair: &CreditPair| pair.task.conn.stats().frame_tx.max_data;
        let before = max_data(&pair);

        // A reader that holds each frame until the next one arrives.
        let cycles = 64;
        for _ in 0..cycles {
            pair.task.update_credit(FRAME);
            assert_eq!(pair.read_direct(FRAME), FRAME);
            pair.task.shared.release_credit(FRAME);
            pair.task.update_credit(0);
            pair.pump();
            pair.fill();
        }
        // quinn-proto's own rule grants the read bytes once they reach an
        // eighth of the window: 64 × 256 B is two such grants.
        let during = max_data(&pair) - before;
        assert!(
            during <= 2,
            "{during} MAX_DATA frames for {cycles} releases"
        );
        assert_eq!(pair.task.outstanding_credit(), 0);
        assert!(pair.task.quinn_receive_window < WINDOW);
        let flush_at = pair.task.credit_flush_at.expect("a small grow waits");
        assert!(pair
            .task
            .wakeup_deadline(None)
            .is_some_and(|at| at <= flush_at));

        // The timer grants the rest in one frame.
        zakura_rt::time::sleep(CREDIT_FLUSH_DELAY).await;
        pair.task.update_credit(0);
        assert_eq!(pair.task.quinn_receive_window, WINDOW);
        assert_eq!(pair.task.credit_flush_at, None);
        pair.pump();
        assert!(max_data(&pair) - before > during);
    }

    /// API-10: a grow waits only while it is small and the peer keeps at
    /// least half the window. A shrink and an explicit limit apply at once.
    #[tokio::test]
    async fn large_grows_and_shrinks_reach_quinn_at_once() {
        let mut task = task();
        task.limits.receive_window = 1024;
        task.quinn_receive_window = 1024;
        // A hold applies at once.
        task.update_credit(600);
        assert_eq!(task.quinn_receive_window, 424);
        // Reads pay the shrink debt before any grow.
        task.repay_shrink_debt(600);
        assert_eq!(task.quinn_receive_window, 424);
        // At or below half the window, any grow applies at once.
        task.shared.release_credit(10);
        task.update_credit(0);
        assert_eq!(task.quinn_receive_window, 434);
        // An eighth of the window applies at once.
        task.shared.release_credit(128);
        task.update_credit(0);
        assert_eq!(task.quinn_receive_window, 562);
        // Less waits.
        task.shared.release_credit(127);
        task.update_credit(0);
        assert_eq!(task.quinn_receive_window, 562);
        assert!(task.credit_flush_at.is_some());
        // A new limit applies at once, the waiting grow included.
        task.set_limits(ConnLimits::default().with_receive_window(2048));
        assert_eq!(task.quinn_receive_window, 2048 - 335);
        assert_eq!(task.credit_flush_at, None);
    }

    /// A write far larger than a gated window, and within the peer's stream
    /// flow control.
    const GATED_WRITE: usize = 1024 * 1024;

    /// A connected client task with an unsent low watermark (CTRL-42), its
    /// server peer, and client streams.
    struct GatedPair {
        client: quinn_proto::Endpoint,
        task: ConnTask<TokioUdpIo>,
        server: quinn_proto::Endpoint,
        accepted: Option<(ConnectionHandle, quinn_proto::Connection)>,
        streams: Vec<StreamId>,
    }

    impl GatedPair {
        fn connected(lowat: u64, streams: usize) -> Self {
            let (client, task) = client_task();
            let mut pair = Self {
                client,
                task,
                server: server_endpoint(),
                accepted: None,
                streams: Vec::new(),
            };
            pair.pump();
            assert!(!pair.task.conn.is_handshaking());
            pair.task.limits.unsent_low_watermark = Some(lowat);
            pair.task.set_limits(ConnLimits {
                send_window: Some(32 * 1024 * 1024),
                ..ConnLimits::default()
            });
            pair.streams = (0..streams)
                .map(|_| pair.task.conn.streams().open(Dir::Bi).unwrap())
                .collect();
            pair
        }

        /// Delivers what quinn-proto holds and its ACKs, then runs the
        /// task's next drive up to its events.
        fn ack_and_resume(&mut self) {
            self.pump();
            self.task.apply_send_window();
            self.task.process_events();
        }

        fn pump(&mut self) {
            pump(
                &mut self.client,
                &mut self.task,
                &mut self.server,
                &mut self.accepted,
            );
        }

        fn write(&mut self, id: StreamId) {
            self.task.handle_cmd(ConnCmd::Write {
                id,
                data: Bytes::from(vec![5; GATED_WRITE]),
                reply: oneshot::channel().0,
                starved_on_send_window: Arc::new(AtomicBool::new(false)),
            });
        }

        /// Bytes of the [`GATED_WRITE`] on `id` that quinn-proto took.
        fn taken(&self, id: StreamId) -> u64 {
            let left = self
                .task
                .sends
                .get(&id)
                .and_then(|state| state.writes.front())
                .map_or(0, |write| write.data.len());
            // Both fit in u64 on supported targets.
            (GATED_WRITE - left) as u64
        }
    }

    /// CTRL-42: quinn-proto takes the congestion window plus the unsent low
    /// watermark of a large write, and takes more once ACKs free room.
    #[tokio::test]
    async fn the_unsent_gate_holds_a_write_to_the_window_plus_the_watermark() {
        const LOWAT: u64 = 64 * 1024;
        let mut pair = GatedPair::connected(LOWAT, 1);
        let id = pair.streams[0];
        pair.write(id);
        let window = pair.task.conn.congestion_state().window();
        assert_eq!(pair.taken(id), window + LOWAT);

        pair.ack_and_resume();
        assert!(pair.taken(id) > window + LOWAT);
    }

    /// CTRL-42 with CTRL-40's priorities: writers blocked on the gated send
    /// window resume highest priority first, whatever order they blocked in.
    /// CTRL-26, CTRL-42: the gate never lifts quinn-proto's send window
    /// above the window the pool leased the connection, and a larger lease
    /// leaves the gate in charge.
    #[tokio::test]
    async fn the_unsent_gate_stays_within_the_leased_send_window() {
        const LOWAT: u64 = 16 * 1024;
        let mut pair = GatedPair::connected(LOWAT, 1);
        let gated = pair.task.applied_send_window;
        assert!(gated < 32 * 1024 * 1024);

        let leased = gated / 2;
        pair.task.set_limits(ConnLimits {
            send_window: Some(leased),
            ..ConnLimits::default()
        });
        assert_eq!(pair.task.applied_send_window, leased);

        pair.task.set_limits(ConnLimits {
            send_window: Some(32 * 1024 * 1024),
            ..ConnLimits::default()
        });
        assert_eq!(pair.task.applied_send_window, gated);
    }

    #[tokio::test]
    async fn writers_blocked_on_the_send_window_resume_by_priority() {
        let mut pair = GatedPair::connected(16 * 1024, 2);
        let (high, low) = (pair.streams[0], pair.streams[1]);
        pair.task.handle_cmd(ConnCmd::SetPriority {
            id: high,
            priority: 20,
        });
        pair.task.handle_cmd(ConnCmd::SetPriority {
            id: low,
            priority: -20,
        });
        // quinn-proto reports the last-blocked stream first.
        pair.write(high);
        pair.write(low);
        let before = pair.taken(high);
        assert_eq!(pair.taken(low), 0);

        pair.ack_and_resume();
        assert!(pair.taken(high) > before);
        assert_eq!(pair.taken(low), 0);
    }

    /// ADM-13: closing stops every receive half that may buffer data, the
    /// streams the application never accepted included, and resets every
    /// send half that may hold unacknowledged data.
    #[tokio::test]
    async fn closing_releases_every_stream_that_may_hold_payload() {
        let (mut client, mut task) = client_task();
        let mut server = server_endpoint();
        let mut accepted = None;
        pump(&mut client, &mut task, &mut server, &mut accepted);
        assert!(!task.conn.is_handshaking());

        // The peer sends on a stream this node never accepts.
        let (_, peer) = accepted.as_mut().unwrap();
        let unaccepted = peer.streams().open(Dir::Bi).unwrap();
        peer.send_stream(unaccepted).write(&[1; 4096]).unwrap();
        pump(&mut client, &mut task, &mut server, &mut accepted);

        // This node writes data the peer never acknowledges.
        let (reply, opened) = oneshot::channel();
        task.handle_cmd(ConnCmd::OpenBi { reply });
        let unacked = opened.await.unwrap().unwrap();
        let (reply, _written) = oneshot::channel();
        task.handle_cmd(ConnCmd::Write {
            id: unacked,
            data: Bytes::from_static(&[2; 4096]),
            reply,
            starved_on_send_window: Arc::new(AtomicBool::new(false)),
        });

        task.close(VarInt::from_u32(0), Bytes::from_static(b"test"));
        task.release_streams();
        assert!(task.recv_payload.is_empty());
        assert!(task.send_payload.is_empty());
        // Both were released already, so releasing them again fails.
        let code = VarInt::from_u32(0);
        assert!(task.conn.recv_stream(unaccepted).stop(code).is_err());
        assert!(task.conn.send_stream(unacked).reset(code).is_err());
    }

    #[tokio::test]
    async fn draining_datagrams_refunds_only_this_connections_socket_bytes() {
        let mut task = task();
        let key = NodeSecretKey::from_bytes(&[1; 32]);
        let crypto = tls::TlsConfig::new(&key)
            .server_config(vec![b"test".to_vec()])
            .unwrap();
        let config = quinn_proto::ServerConfig::with_crypto(Arc::new(crypto));
        let mut server =
            quinn_proto::Endpoint::new(Arc::default(), Some(Arc::new(config)), true, None);
        let remote = "127.0.0.1:54321".parse().unwrap();
        let mut packet = Vec::new();
        let transmit = task.conn.poll_transmit(now(), 1, &mut packet).unwrap();
        let data = bytes::BytesMut::from(&packet[..transmit.size]);
        let mut response = Vec::new();
        let Some(quinn_proto::DatagramEvent::NewConnection(incoming)) =
            server.handle(now(), remote, None, None, data.clone(), &mut response)
        else {
            panic!("client Initial must create an incoming connection")
        };
        let _connection = server.accept(incoming, now(), &mut response, None).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let other_connection_bytes = 73;
        task.shared
            .socket_queued_bytes
            .store(other_connection_bytes, Ordering::Relaxed);
        for _ in 0..3 {
            let Some(quinn_proto::DatagramEvent::ConnectionEvent(_, event)) =
                server.handle(now(), remote, None, None, data.clone(), &mut response)
            else {
                panic!("duplicate Initial must route to the accepted connection")
            };
            task.shared
                .queued_datagram_bytes
                .fetch_add(data.len(), Ordering::Relaxed);
            task.shared
                .socket_queued_bytes
                .fetch_add(data.len(), Ordering::Relaxed);
            tx.send((event, data.len(), remote)).unwrap();
        }
        task.drain_datagrams(&mut rx).await;
        assert!(tx.is_closed());
        assert_eq!(task.shared.queued_datagram_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(
            task.shared.socket_queued_bytes.load(Ordering::Relaxed),
            other_connection_bytes
        );
    }

    /// ADM-13: entering the closing allowance drops and refunds the datagrams
    /// queued under the live limit, so the closed connection holds no more
    /// than its closing charge.
    #[tokio::test]
    async fn entering_closing_drops_the_live_datagram_backlog() {
        let (_client, mut task) = client_task();
        let mut server = server_endpoint();
        let remote = "127.0.0.1:54321".parse().unwrap();
        let mut packet = Vec::new();
        let transmit = task.conn.poll_transmit(now(), 1, &mut packet).unwrap();
        let data = bytes::BytesMut::from(&packet[..transmit.size]);
        let mut response = Vec::new();
        let Some(quinn_proto::DatagramEvent::NewConnection(incoming)) =
            server.handle(now(), remote, None, None, data.clone(), &mut response)
        else {
            panic!("client Initial must create an incoming connection")
        };
        let _connection = server.accept(incoming, now(), &mut response, None).unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let other_connection_bytes = 73;
        task.shared
            .socket_queued_bytes
            .store(other_connection_bytes, Ordering::Relaxed);
        // More than the closing limit, queued while the connection was live.
        let charged = super::super::CLOSING_QUEUE_BYTES;
        for _ in 0..3 {
            let Some(quinn_proto::DatagramEvent::ConnectionEvent(_, event)) =
                server.handle(now(), remote, None, None, data.clone(), &mut response)
            else {
                panic!("duplicate Initial must route to the accepted connection")
            };
            task.shared
                .queued_datagram_bytes
                .fetch_add(charged, Ordering::Relaxed);
            task.shared
                .socket_queued_bytes
                .fetch_add(charged, Ordering::Relaxed);
            tx.send((event, charged, remote)).unwrap();
        }

        task.close(VarInt::from_u32(0), Bytes::from_static(b"test"));
        assert!(task.enter_closing(&mut rx));
        assert!(task.slot.is_closing());
        assert!(rx.try_recv().is_err());
        assert_eq!(task.shared.queued_datagram_bytes.load(Ordering::Relaxed), 0);
        assert_eq!(
            task.shared.socket_queued_bytes.load(Ordering::Relaxed),
            other_connection_bytes
        );
    }

    #[tokio::test]
    async fn stopped_codes_live_only_until_send_handle_closes() {
        for close_kind in 0..3 {
            let mut task = task();
            let id = StreamId::new(quinn_proto::Side::Client, Dir::Bi, 0);
            let code = VarInt::from_u32(9);
            task.writable_handles.insert(id);
            task.on_stopped(id, code);
            let (reply, result) = oneshot::channel();
            task.handle_cmd(ConnCmd::Write {
                id,
                data: Bytes::from_static(b"x"),
                reply,
                starved_on_send_window: Arc::new(AtomicBool::new(false)),
            });
            assert_eq!(result.await.unwrap(), Err(WriteError::Stopped(code)));
            let close = match close_kind {
                0 => ConnCmd::Finish { id },
                1 => ConnCmd::DropSend { id },
                _ => ConnCmd::Reset { id, code },
            };
            task.handle_cmd(close);
            assert!(!task.writable_handles.contains(&id));
            assert!(task.stopped.is_empty());
            assert_eq!(task.shared.stop_slot_count(), 0);
            task.on_stopped(id, code);
            assert!(task.stopped.is_empty());
            assert_eq!(
                task.shared.stop_slot_count(),
                0,
                "late STOP_SENDING must not retain a code"
            );
        }
    }

    /// Writes and accepts read the task's own copy of each stop code, so they
    /// never take `ConnShared`'s slot lock. Another thread holds that lock
    /// meanwhile, and a write or accept that took it would wait until that
    /// thread gives up.
    #[tokio::test]
    async fn writes_and_accepts_take_no_shared_lock() {
        let (mut client, mut task) = client_task();
        let mut server = server_endpoint();
        let mut accepted = None;
        pump(&mut client, &mut task, &mut server, &mut accepted);
        let (_, peer) = accepted.as_mut().unwrap();
        let stopped_id = peer.streams().open(Dir::Bi).unwrap();
        peer.send_stream(stopped_id).write(b"x").unwrap();
        pump(&mut client, &mut task, &mut server, &mut accepted);
        // The peer stops the stream before this node accepts it.
        let code = VarInt::from_u32(9);
        task.on_stopped(stopped_id, code);
        let (reply, opened) = oneshot::channel();
        task.handle_cmd(ConnCmd::OpenBi { reply });
        let live_id = opened.await.unwrap().unwrap();

        let shared = task.shared.clone();
        let (held_tx, held) = std::sync::mpsc::channel();
        let (done_tx, done) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _slots = shared.stop_slots();
            held_tx.send(()).unwrap();
            done.recv_timeout(Duration::from_secs(1)).is_ok()
        });
        held.recv().unwrap();
        let (reply, accept) = oneshot::channel();
        task.handle_cmd(ConnCmd::AcceptBi { reply });
        let (reply, stopped_write) = oneshot::channel();
        task.handle_cmd(ConnCmd::Write {
            id: stopped_id,
            data: Bytes::from_static(b"x"),
            reply,
            starved_on_send_window: Arc::new(AtomicBool::new(false)),
        });
        let (reply, live_write) = oneshot::channel();
        task.handle_cmd(ConnCmd::Write {
            id: live_id,
            data: Bytes::from_static(b"x"),
            reply,
            starved_on_send_window: Arc::new(AtomicBool::new(false)),
        });
        let _ = done_tx.send(());
        assert!(
            holder.join().unwrap(),
            "a write or accept waited on the shared slot lock"
        );

        assert_eq!(accept.await.unwrap().unwrap(), stopped_id);
        assert_eq!(stopped_write.await.unwrap(), Err(WriteError::Stopped(code)));
        assert_eq!(live_write.await.unwrap(), Ok(()));
        assert_eq!(task.shared.stop_slot_count(), 1);
        task.handle_cmd(ConnCmd::DropSend { id: stopped_id });
        assert!(task.stopped.is_empty());
        assert_eq!(task.shared.stop_slot_count(), 0);
    }

    /// A stop wakes only its own stream's waiter, and a waiter's slot drops
    /// with its handle even when the peer never stopped the stream.
    #[tokio::test]
    async fn a_stop_wakes_only_its_own_stream() {
        let mut task = task();
        let stopped_id = StreamId::new(quinn_proto::Side::Client, Dir::Bi, 0);
        let other_id = StreamId::new(quinn_proto::Side::Client, Dir::Bi, 1);
        task.writable_handles.extend([stopped_id, other_id]);
        let mut stopped = task.shared.watch_stop(stopped_id);
        let mut other = task.shared.watch_stop(other_id);
        assert_eq!(task.shared.stop_slot_count(), 2);

        task.on_stopped(stopped_id, VarInt::from_u32(9));
        assert!(stopped.has_changed().unwrap());
        assert_eq!(*stopped.borrow_and_update(), Some(VarInt::from_u32(9)));
        assert!(
            !other.has_changed().unwrap(),
            "another stream's stop woke this one"
        );

        for id in [stopped_id, other_id] {
            task.handle_cmd(ConnCmd::DropSend { id });
        }
        assert_eq!(task.shared.stop_slot_count(), 0);
        assert!(
            other.changed().await.is_err(),
            "the slot dropped with its handle"
        );
    }

    /// High #2 regression: `is_send_window_starved` must NEVER latch `true`
    /// when a stream hits its own `MAX_STREAM_DATA` in the same `Writable`
    /// batch as a sibling that either finishes unblocked or hits its own
    /// `MAX_STREAM_DATA`, while genuine multi-wake `send_window` starvation
    /// behind a saturating sibling sets it `true` on wake #2.
    #[tokio::test]
    async fn serve_writable_does_not_latch_starved_on_max_stream_data_and_requires_two_wakes() {
        let (mut client, mut task) = client_task();
        let mut transport = quinn_proto::TransportConfig::default();
        transport.stream_receive_window(VarInt::from_u32(16 * 1024));
        transport.receive_window(VarInt::from_u32(256 * 1024));
        let mut server = server_endpoint_with(transport);
        let mut accepted = None;
        pump(&mut client, &mut task, &mut server, &mut accepted);

        let (reply, opened_h) = oneshot::channel();
        task.handle_cmd(ConnCmd::OpenBi { reply });
        let h_id = opened_h.await.unwrap().unwrap();
        let (reply, opened_l) = oneshot::channel();
        task.handle_cmd(ConnCmd::OpenBi { reply });
        let l_id = opened_l.await.unwrap().unwrap();
        task.handle_cmd(ConnCmd::SetPriority {
            id: h_id,
            priority: 10,
        });
        task.handle_cmd(ConnCmd::SetPriority {
            id: l_id,
            priority: -10,
        });

        let h_starved = Arc::new(AtomicBool::new(false));
        let l_starved = Arc::new(AtomicBool::new(false));

        // Fill `L`'s 16 KiB `MAX_STREAM_DATA` window and leave 16 KiB queued
        // behind it while `send_window` remains large (uncongested).
        task.handle_cmd(ConnCmd::Write {
            id: l_id,
            data: Bytes::from(vec![0x11; 32 * 1024]),
            reply: oneshot::channel().0,
            starved_on_send_window: Arc::clone(&l_starved),
        });
        pump(&mut client, &mut task, &mut server, &mut accepted);
        assert!(
            !l_starved.load(Ordering::Relaxed),
            "initial MAX_STREAM_DATA block must not mark L starved"
        );

        // Sub-case A: `H` writes a small finite burst (finishing unblocked) in
        // the same `serve_writable` batch as `L` hitting `L`'s `MAX_STREAM_DATA`.
        task.sends
            .entry(h_id)
            .or_insert_with(|| SendState::new(Arc::clone(&h_starved)))
            .writes
            .push_back(PendingWrite {
                data: Bytes::from(vec![0x22; 4 * 1024]),
                reply: None,
            });
        task.serve_writable(&mut vec![l_id, h_id]);
        assert!(
            !l_starved.load(Ordering::Relaxed),
            "finite unblocked sibling must not mark MAX_STREAM_DATA-blocked L as starved"
        );

        // Sub-case B: `H` hits `H`'s OWN `MAX_STREAM_DATA` (`wrote && blocked`)
        // in the same `serve_writable` batch as `L` hitting `L`'s `MAX_STREAM_DATA`.
        // Wake #1 leaves `starved_wakes == 1 < 2`, so `L` stays `false`, and
        // because `quinn-proto` does not put `L` into `connection_blocked`,
        // subsequent fast transfers on `H` NEVER trigger wake #2 on `L`.
        task.sends
            .entry(h_id)
            .or_insert_with(|| SendState::new(Arc::clone(&h_starved)))
            .writes
            .push_back(PendingWrite {
                data: Bytes::from(vec![0x33; 32 * 1024]),
                reply: None,
            });
        task.serve_writable(&mut vec![l_id, h_id]);
        assert!(
            !l_starved.load(Ordering::Relaxed),
            "single coincidental batch must not latch L starved on MAX_STREAM_DATA"
        );

        // Drain `H` on the server across multiple rounds while leaving `L` unread.
        for _ in 0..4 {
            pump(&mut client, &mut task, &mut server, &mut accepted);
            task.process_events();
            if let Some((_, peer)) = accepted.as_mut() {
                if let Ok(mut chunks) = peer.recv_stream(h_id).read(true) {
                    while let Ok(Some(_)) = chunks.next(usize::MAX) {}
                    let _ = chunks.finalize();
                }
            }
            pump(&mut client, &mut task, &mut server, &mut accepted);
            task.process_events();
            task.handle_cmd(ConnCmd::Write {
                id: h_id,
                data: Bytes::from(vec![0x44; 12 * 1024]),
                reply: oneshot::channel().0,
                starved_on_send_window: Arc::clone(&h_starved),
            });
        }
        pump(&mut client, &mut task, &mut server, &mut accepted);
        task.process_events();
        assert!(
            !l_starved.load(Ordering::Relaxed),
            "L blocked on its own MAX_STREAM_DATA must stay is_send_window_starved() == false"
        );

        // Sub-case C: genuine `send_window` starvation on a fresh stream `L2`
        // (with full 16 KiB `MAX_STREAM_DATA` available!) behind a saturating
        // `H` sets `L2`'s flag `true` once it loses >= 2 `Writable` wakes.
        let (reply, opened_l2) = oneshot::channel();
        task.handle_cmd(ConnCmd::OpenBi { reply });
        let l2_id = opened_l2.await.unwrap().unwrap();
        task.handle_cmd(ConnCmd::SetPriority {
            id: l2_id,
            priority: -10,
        });
        let l2_starved = Arc::new(AtomicBool::new(false));
        task.set_limits(ConnLimits::default().with_send_window(4 * 1024));
        task.handle_cmd(ConnCmd::Write {
            id: h_id,
            data: Bytes::from(vec![0x55; 64 * 1024]),
            reply: oneshot::channel().0,
            starved_on_send_window: Arc::clone(&h_starved),
        });
        task.handle_cmd(ConnCmd::Write {
            id: l2_id,
            data: Bytes::from(vec![0x66; 8 * 1024]),
            reply: oneshot::channel().0,
            starved_on_send_window: Arc::clone(&l2_starved),
        });
        for _ in 0..8 {
            pump(&mut client, &mut task, &mut server, &mut accepted);
            if let Some((_, peer)) = accepted.as_mut() {
                if let Ok(mut chunks) = peer.recv_stream(h_id).read(true) {
                    while let Ok(Some(_)) = chunks.next(usize::MAX) {}
                    let _ = chunks.finalize();
                }
            }
            pump(&mut client, &mut task, &mut server, &mut accepted);
            task.process_events();
            if l2_starved.load(Ordering::Relaxed) {
                break;
            }
        }
        assert!(
            l2_starved.load(Ordering::Relaxed),
            "genuine send_window starvation over >= 2 Writable wakes must report true"
        );
    }
}

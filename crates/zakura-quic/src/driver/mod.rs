//! The async driver over `quinn-proto` (SPEC §6a).
//!
//! The driver follows the P2P stack's routine and reactor pattern:
//!
//! - The endpoint task ([`endpoint`]) is the reactor. It owns the
//!   `quinn_proto::Endpoint`, the socket's receive side, the connection table
//!   and admission. It routes each datagram to its connection over a bounded
//!   queue that drops when full.
//! - The connection task ([`connection`]) is the peer routine. It owns one
//!   `quinn_proto::Connection`, its timer and every stream's transport state,
//!   and sends its own datagrams.
//! - Handles ([`ConnRef`], the stream types) talk to the connection task in
//!   order over one command channel per connection. Each read or write is a
//!   request with a one-shot reply, so a stream has at most one operation in
//!   flight and the peer's flow control limits what the driver buffers.
//!
//! Nothing shares a `quinn-proto` object, so no lock guards one.

use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use quinn_proto::{ConnectionError, StreamId, VarInt};
use zakura_rt::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        counter, mpsc, oneshot, watch, Mutex, MutexGuard, Notify, PoisonError,
    },
};

use crate::{
    credential::NodeCredential,
    error::{ReadError, WriteError},
};

pub(crate) mod connection;
pub(crate) mod endpoint;

/// Bytes one read request moves from quinn-proto to a stream handle.
pub(crate) const READ_BATCH_BYTES: usize = 256 * 1024;
/// Datagram bytes the endpoint queues for one connection before it drops more
/// (SPEC §6a). The peer retransmits anything dropped, but each drop costs it a
/// congestion event, so the budget covers the bursts one endpoint wakeup routes
/// at 10 Gbit/s (64 datagrams or GRO batches of up to 64 KiB). Counting bytes rather than
/// datagrams also bounds memory when a peer sends 64 KiB datagrams.
pub(crate) const CONNECTION_QUEUE_BYTES: usize = 16 * 1024 * 1024;

/// Datagram bytes the endpoint queues for a closed connection (ADM-13). A
/// closed connection only answers with CONNECTION_CLOSE, so it needs little.
pub(crate) const CLOSING_QUEUE_BYTES: usize = 64 * 1024;

/// The datagram bytes one socket may queue across all its connections
/// (SPEC §6a), so many lagging connection tasks can't add up to
/// `CONNECTION_QUEUE_BYTES` each.
pub(crate) const SOCKET_QUEUE_BYTES: usize = 256 * 1024 * 1024;

/// A request from a handle to its connection task.
#[derive(Debug)]
pub(crate) enum ConnCmd {
    OpenBi {
        reply: oneshot::Sender<Result<StreamId, ConnectionError>>,
    },
    AcceptBi {
        reply: oneshot::Sender<Result<StreamId, ConnectionError>>,
    },
    /// An open or accept caller dropped its request after the task replied.
    Unclaimed {
        id: StreamId,
        accepted: bool,
    },
    Write {
        id: StreamId,
        data: Bytes,
        reply: oneshot::Sender<Result<(), WriteError>>,
    },
    /// Trace this connection's reads, writes and credit from now on. With a
    /// frame, also trace that frame, whose write follows on stream `id`.
    Trace {
        id: StreamId,
        frame: Option<Box<crate::boundary::NamedFrame>>,
    },
    Finish {
        id: StreamId,
    },
    Reset {
        id: StreamId,
        code: VarInt,
    },
    Read {
        id: StreamId,
        /// The most bytes to take from quinn-proto, capped at
        /// [`READ_BATCH_BYTES`].
        max: usize,
        /// Receive credit the stream's reader holds since its last command,
        /// which the connection takes from its window before this read.
        hold: u64,
        reply: oneshot::Sender<ReadReply>,
    },
    Stop {
        id: StreamId,
        code: VarInt,
        /// As in [`ConnCmd::Read`].
        hold: u64,
    },
    /// A send handle dropped without finishing or resetting: finish it.
    DropSend {
        id: StreamId,
    },
    /// A receive handle dropped: stop the stream unless it ended.
    DropRecv {
        id: StreamId,
        /// As in [`ConnCmd::Read`].
        hold: u64,
    },
    Close {
        code: VarInt,
        reason: Bytes,
    },
    SetLimits {
        limits: crate::conn::ConnLimits,
        /// This call's place in the order of [`crate::Conn::set_limits`]
        /// calls, which [`crate::ConnLoad::limits_applied`] reports.
        seq: u64,
    },
    SetPriority {
        id: StreamId,
        priority: i32,
    },
    Stats {
        reply: oneshot::Sender<crate::conn::ConnStats>,
    },
}

/// One read's chunks in stream order.
#[derive(Debug)]
pub(crate) struct ReadBatch {
    pub(crate) chunks: Vec<Bytes>,
    /// When the connection task released the chunks, on a traced connection.
    pub(crate) released: Option<zakura_rt::time::Instant>,
}

/// A read's chunks, `None` once the peer finished the stream.
pub(crate) type ReadReply = Result<Option<ReadBatch>, ReadError>;

/// State every handle of one connection shares with its task.
#[derive(Debug)]
pub(crate) struct ConnShared {
    #[cfg(zakura_sim)]
    pub(crate) slot_release: std::sync::OnceLock<crate::SlotProbe>,
    /// Set once, when the connection closes.
    pub(crate) closed: watch::Sender<Option<ConnectionError>>,
    /// One slot per stream that a [`SendStream::stopped`] waits on or that
    /// the peer stopped. A slot holds the peer's STOP_SENDING code once this
    /// node reset the stream in answer, or will reset it once it is accepted,
    /// and [`SendStream::stopped`] resolves. The task keeps its own copy of
    /// each code for writes and accepts, so it locks this map only on a stop
    /// and when a handle finishes, resets or drops.
    ///
    /// The connection task drops a stream's slot once the handle finishes,
    /// resets or drops it. Each stream has its own slot, so a stop wakes
    /// only that stream's waiters, not every waiter on the connection.
    ///
    /// [`SendStream::stopped`]: crate::SendStream::stopped
    stopped: Mutex<HashMap<StreamId, watch::Sender<Option<VarInt>>>>,
    pub(crate) stable_id: usize,
    /// The connection task's latest load snapshot (API-9).
    pub(crate) load: watch::Sender<crate::conn::ConnLoad>,
    /// Datagram bytes the endpoint queued that the task hasn't handled yet.
    pub(crate) queued_datagram_bytes: AtomicUsize,
    /// Datagrams the endpoint dropped because the queue was full.
    pub(crate) queue_drops: counter::AtomicU64,
    /// The queued datagram bytes of every connection on this socket.
    pub(crate) socket_queued_bytes: Arc<AtomicUsize>,
    /// Receive credit that dropped holds returned and the task hasn't added
    /// back to the window yet.
    released_credit: AtomicU64,
    /// Wakes the task when `released_credit` leaves zero.
    credit_released: Notify,
    /// The sequence number of the last `SetLimits` command sent. The lock
    /// spans the send, so sequence numbers follow the command order.
    limits_sent: Mutex<u64>,
    /// The ID both ends derive from the TLS handshake, set when the
    /// handshake completes ([`crate::Conn::shared_id`]).
    #[cfg(any(test, zakura_sim, feature = "test-support"))]
    pub(crate) shared_id: std::sync::OnceLock<[u8; crate::tls::SHARED_ID_LEN]>,
}

impl ConnShared {
    fn new(remote: SocketAddr, socket_queued_bytes: Arc<AtomicUsize>) -> Arc<Self> {
        // A trace ID, so a metrics atomic. It's process-wide, so two runs in
        // one process number their connections differently.
        static NEXT_ID: counter::AtomicUsize = counter::AtomicUsize::new(0);
        Arc::new(Self {
            #[cfg(zakura_sim)]
            slot_release: std::sync::OnceLock::new(),
            closed: watch::Sender::new(None),
            stopped: Mutex::new(HashMap::new()),
            stable_id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            load: watch::Sender::new(crate::conn::ConnLoad::new(remote)),
            queued_datagram_bytes: AtomicUsize::new(0),
            queue_drops: counter::AtomicU64::new(0),
            socket_queued_bytes,
            released_credit: AtomicU64::new(0),
            credit_released: Notify::new(),
            limits_sent: Mutex::new(0),
            #[cfg(any(test, zakura_sim, feature = "test-support"))]
            shared_id: std::sync::OnceLock::new(),
        })
    }

    /// Keeps the peer's STOP_SENDING code for `id` and wakes that stream's
    /// [`SendStream::stopped`](crate::SendStream::stopped) waiters.
    pub(crate) fn record_stop(&self, id: StreamId, code: VarInt) {
        self.stop_slots()
            .entry(id)
            .or_insert_with(|| watch::Sender::new(None))
            .send_replace(Some(code));
    }

    /// Drops the slot for `id` once its handle can't write. A waiter whose
    /// slot drops waits only for the connection's close.
    pub(crate) fn forget_stop(&self, id: StreamId) {
        self.stop_slots().remove(&id);
    }

    /// Subscribes to the slot for `id`, adding the slot if it's missing.
    pub(crate) fn watch_stop(&self, id: StreamId) -> watch::Receiver<Option<VarInt>> {
        self.stop_slots()
            .entry(id)
            .or_insert_with(|| watch::Sender::new(None))
            .subscribe()
    }

    #[cfg(test)]
    pub(crate) fn stop_slot_count(&self) -> usize {
        self.stop_slots().len()
    }

    fn stop_slots(&self) -> MutexGuard<'_, HashMap<StreamId, watch::Sender<Option<VarInt>>>> {
        self.stopped.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns `bytes` of a dropped hold to the connection's window. Only the
    /// release that finds nothing pending wakes the task, which takes every
    /// release since its last drive at once (API-10).
    pub(crate) fn release_credit(&self, bytes: u64) {
        if bytes > 0 && self.released_credit.fetch_add(bytes, Ordering::AcqRel) == 0 {
            self.credit_released.notify_one();
        }
    }

    /// Takes the credit released since the last call.
    pub(crate) fn take_released_credit(&self) -> u64 {
        self.released_credit.swap(0, Ordering::AcqRel)
    }

    /// Resolves after a release that found nothing pending.
    pub(crate) async fn credit_released(&self) {
        self.credit_released.notified().await;
    }

    /// Records the close reason unless one is already set.
    pub(crate) fn set_closed(&self, reason: ConnectionError) {
        self.closed.send_if_modified(|closed| {
            if closed.is_some() {
                return false;
            }
            *closed = Some(reason);
            true
        });
    }

    /// The close reason, or `LocallyClosed` if the task ended without one.
    pub(crate) fn close_reason(&self) -> ConnectionError {
        self.closed
            .borrow()
            .clone()
            .unwrap_or(ConnectionError::LocallyClosed)
    }
}

/// A handle to a connection task.
///
/// Every clone, including the ones inside stream handles, keeps the
/// connection open. When the last one drops, the command channel closes and
/// the task closes the connection with code 0 (API-4).
#[derive(Clone, Debug)]
pub(crate) struct ConnRef {
    pub(crate) cmds: mpsc::UnboundedSender<ConnCmd>,
    pub(crate) shared: Arc<ConnShared>,
}

impl ConnRef {
    /// Sends a command, or returns the close reason if the task has ended.
    pub(crate) fn send(&self, cmd: ConnCmd) -> Result<(), ConnectionError> {
        self.cmds.send(cmd).map_err(|_| self.shared.close_reason())
    }

    /// Sends `limits` to the task with the next sequence number, and returns
    /// that number.
    pub(crate) fn send_limits(
        &self,
        limits: crate::conn::ConnLimits,
    ) -> Result<u64, ConnectionError> {
        let mut sent = self
            .shared
            .limits_sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let seq = *sent + 1;
        self.send(ConnCmd::SetLimits { limits, seq })?;
        *sent = seq;
        Ok(seq)
    }
}

/// What a completed handshake proved (TLS-8).
#[derive(Clone, Debug)]
pub(crate) struct Handshake {
    /// The credential the peer proved, from which its node ID derives.
    pub(crate) remote: Option<Arc<NodeCredential>>,
    pub(crate) alpn: Option<Vec<u8>>,
}

/// A connection whose handshake is in progress. Dropping it closes the
/// connection.
#[derive(Debug)]
pub(crate) struct Connecting {
    pub(crate) conn: ConnRef,
    pub(crate) handshake: oneshot::Receiver<Result<Handshake, ConnectionError>>,
    pub(crate) remote: SocketAddr,
}

impl Connecting {
    /// Waits for the handshake to finish.
    pub(crate) async fn established(self) -> Result<(ConnRef, Handshake), ConnectionError> {
        match self.handshake.await {
            Ok(Ok(handshake)) => Ok((self.conn, handshake)),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(self.conn.shared.close_reason()),
        }
    }
}

//! `tx-relay`'s service and IO: the v2 [`Service`] that takes each session's
//! two streams and runs one routine for it.
//!
//! Each session's routine owns its streams, its [`PeerMachine`], its calls
//! to the pool and the reservations they bring, and its `Have` pacing. It
//! reads and decodes its own frames, so peers' bodies decode in parallel.
//! What the routines share, the wanted table and the reactor, is a
//! [`Shared`] behind one brief lock, which no routine holds across an await.
//! After each step the routine wakes the others the machine's rules name:
//! those an effect reaches, which read their mail first at their next step,
//! and all of them once the wanted table's ring moved or claims opened up.
//! See [`Marks`] and [`NodeEffect::reach`](super::machine::NodeEffect::reach).
//! A session that ends hands its unanswered reserve calls and verdicts to
//! the reactor task, which applies them to the shared state. The reactor
//! task also waits, for every session, until `Consumer::Tx` can lease the
//! memory that bodies short of it need. So all the rules live in the
//! machines, and this file only moves data.

use std::{fmt, future::Future, net::IpAddr, pin::Pin, sync::Arc, time::Duration};

use futures::{stream::FuturesUnordered, StreamExt};
use rand_10::Rng;
use zakura_chain::{
    amount::{Amount, NonNegative},
    block,
    transaction::{self, Transaction, UnminedTx, UnminedTxId, VerifiedUnminedTx},
};
use zakura_node_services::mempool::port::{
    ChainTip, ChangeSeq, ChangesSince, LocalFault, PoolHandle, PoolReader, PoolSnapshot,
    PoolView as PortView, Reservation, ReservationId, Unreserved as PortUnreserved,
    Verdict as PortVerdict,
};
use zakura_rt::{
    collections::HashMap,
    sync::{mpsc, CancellationToken, Mutex, Notify},
    task,
    time::{self, Instant},
};

#[cfg(zakura_sim)]
use super::sim::{Received, SimEffect, SimState, TxRelayEvent, TxRelayObserver};
use super::{
    machine::{
        body_lease, peer::Hello, CallId, CloseReason, Granted, HaveRoom, Mail, Marks, Paid,
        PeerKey, PeerMachine, PoolView, RelayConfig, RelayEffect, SessionId, Shared, Time,
        Unfunded, Unreserved, Verdict, Violation, WaiterId, MAX_SERVES, RANK_INTERVAL,
    },
    sessions::{LiveSession, TxRelaySessions},
    wire::{
        tx_frame, TxRelayMessage, HAVE_RATE, MAX_HAVE_ENTRIES, MAX_TX_BYTES, TX_RELAY_DATA_KIND,
        TX_RELAY_STATE_KIND, TX_RELAY_STREAMS,
    },
    TxRelayStartup,
};
use crate::{
    config::UnconditionalPeers,
    zakura::{
        memory::{Consumer, MemoryPool, PoolLease, PoolWaitToken, Refusal},
        regulation::{ByteBucket, MeteredReady, MeteredSender},
        resume_task_panic,
        transport::OrderedStreamFailure,
        wire_codec::{decode_frame, encode_frame},
        CloseOutcome, CloseRow, Frame, FrameGuard, FramedRecv, FramedSend, NeutralCause, Peer,
        Service, SessionOpening, SessionPolicy, Stream, ZakuraConnId, ZakuraPeerId,
    },
};

/// The `Consumer::Tx` bytes this node holds for each peer: the leases of the
/// bodies the peer delivered, from each body's arrival until the core ends
/// its lease. Without a limit per peer, a few peers could hold the whole
/// `Consumer::Tx` cap in bodies the core holds. The machine names a peer by
/// its identity, so the peer's connections share one limit.
#[derive(Clone, Debug)]
struct PeerTxBytes {
    /// The most bytes one peer holds.
    limit: u64,
    parts: Arc<Mutex<Parts>>,
}

/// Each peer's part of `Consumer::Tx`, as [`PeerTxBytes`] tallies it.
#[derive(Debug, Default)]
struct Parts {
    /// The bytes each peer holds.
    held: HashMap<PeerKey, u64>,
    /// The peers whose last body found no room: the bytes it needed, and
    /// the wake of the routine that waits for them. A body's lease fits an
    /// empty part, so a peer that found no room holds bytes. Each of its
    /// leases ends, so a release wakes it once the bytes fit.
    waiting: HashMap<PeerKey, (u64, Arc<Notify>)>,
}

impl PeerTxBytes {
    /// A tally that lets each peer hold a quarter of `memory_pool`'s
    /// `Consumer::Tx` cap, and at least one largest body's arrival lease.
    fn new(memory_pool: &MemoryPool) -> Self {
        let cap = memory_pool.snapshot().consumers[Consumer::Tx.index()].cap;
        Self {
            limit: (cap / 4).max(body_lease(MAX_TX_BYTES)),
            parts: Arc::default(),
        }
    }

    /// Charges `bytes` to `peer`. If that would take the peer past the
    /// limit, returns `None` and notifies `wake` once a release leaves room
    /// for `bytes`.
    fn try_charge(&self, peer: PeerKey, bytes: u64, wake: &Arc<Notify>) -> Option<TxCharge> {
        let mut parts = self.lock();
        let total = parts
            .held
            .get(&peer)
            .map_or(bytes, |held| held.saturating_add(bytes));
        if total > self.limit {
            parts.waiting.insert(peer, (bytes, wake.clone()));
            return None;
        }
        parts.held.insert(peer, total);
        Some(TxCharge {
            tally: self.clone(),
            peer,
            bytes,
        })
    }

    /// Locks the tally.
    fn lock(&self) -> zakura_rt::sync::MutexGuard<'_, Parts> {
        self.parts
            .lock()
            .expect("the tally is never poisoned: no code panics while holding it")
    }
}

/// Bytes charged to one peer in a [`PeerTxBytes`]. Dropping the charge gives
/// them back.
#[derive(Debug)]
struct TxCharge {
    tally: PeerTxBytes,
    peer: PeerKey,
    bytes: u64,
}

impl TxCharge {
    /// Takes `other`'s bytes, which charge the same peer, into this charge.
    fn absorb(&mut self, mut other: TxCharge) {
        self.bytes = self.bytes.saturating_add(std::mem::take(&mut other.bytes));
    }

    /// Gives the peer back the charge's bytes above `bytes`.
    fn shrink_to(&mut self, bytes: u64) {
        let excess = self.bytes.saturating_sub(bytes);
        self.bytes -= excess;
        self.release(excess);
    }

    /// Takes `bytes` off the peer's tally, and wakes the routine that waits
    /// for room in the peer's part once what it needs fits.
    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut parts = self.tally.lock();
        let mut left = 0;
        if let Some(held) = parts.held.get_mut(&self.peer) {
            *held = held.saturating_sub(bytes);
            left = *held;
            if left == 0 {
                parts.held.remove(&self.peer);
            }
        }
        let fits = |(need, _): &(u64, Arc<Notify>)| left.saturating_add(*need) <= self.tally.limit;
        if parts.waiting.get(&self.peer).is_some_and(fits) {
            if let Some((_, wake)) = parts.waiting.remove(&self.peer) {
                wake.notify_one();
            }
        }
    }
}

impl Drop for TxCharge {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

/// What a relayed fetch holds from its body's arrival until the core ends
/// its memory lease (`02 §7` item 7, `mem-7`): the body's `Consumer::Tx`
/// lease and its peer's charge for the same bytes. The routine, and after
/// the session the reactor, keeps one per reservation and drops it when the
/// core's [`TxLeaseEnd`](zakura_node_services::mempool::port::TxLeaseEnd)
/// resolves. It holds no connection, so a session that ends leaves its
/// connection free to close.
#[derive(Debug)]
struct TxLease {
    lease: PoolLease,
    charge: TxCharge,
}

impl TxLease {
    /// Leases `bytes` of `wiring`'s `Consumer::Tx` for a body that `peer`
    /// sent on connection `conn`, and charges them to the peer's part.
    /// Returns why not if either has no room. A full part notifies
    /// `part_wake` once it has room for `bytes`.
    fn take(
        wiring: &Wiring,
        peer: PeerKey,
        conn: ZakuraConnId,
        bytes: u64,
        part_wake: &Arc<Notify>,
    ) -> Result<Self, Unfunded> {
        let charge = wiring
            .peer_tx
            .try_charge(peer, bytes, part_wake)
            .ok_or(Unfunded::PeerPart)?;
        let lease = wiring
            .memory_pool
            .try_acquire(Consumer::Tx, Some(conn), bytes)
            .map_err(|_| shortfall(&wiring.memory_pool, bytes))?;
        Ok(Self { lease, charge })
    }

    /// Settles the lease and its charge at what `body` holds decoded, or at
    /// its wire bytes if more, since the core checks the lease against those
    /// (`mem-7`). The arrival lease funds the wire bytes and the most their
    /// decoded transaction can retain ([`body_lease`]), so the decoded body
    /// retains nothing the lease does not fund, and this gives back the rest.
    /// The decode's transient scratch is not leased (see [`body_lease`]).
    ///
    /// A body that decodes past its arrival lease grows the lease and its
    /// charge instead, and gets why not if the peer's part or `Consumer::Tx`
    /// has no room. The node drops a body it can't cover. A refetch of the
    /// body leases all of its decoded bytes again, so a refusal from
    /// `Consumer::Tx` returns the lease's bytes and asks the pool about all of
    /// `decoded`. A full part notifies `part_wake` once it has room for the
    /// growth.
    fn cover_decoded(&mut self, body: &UnminedTx, part_wake: &Arc<Notify>) -> Result<(), Unfunded> {
        let decoded = body.transaction().retained_memory_size_bytes();
        let settled = decoded.max(u64::try_from(body.size()).unwrap_or(u64::MAX));
        if settled < self.lease.bytes() {
            self.lease.shrink_to(settled);
            self.charge.shrink_to(settled);
            return Ok(());
        }
        let extra = decoded.saturating_sub(self.lease.bytes());
        if extra > 0 {
            let more = self
                .charge
                .tally
                .try_charge(self.charge.peer, extra, part_wake)
                .ok_or(Unfunded::PeerPart)?;
            if self.lease.try_grow_to(decoded).is_err() {
                self.lease.shrink_to(0);
                return Err(shortfall(self.lease.pool(), decoded));
            }
            self.charge.absorb(more);
        }
        Ok(())
    }
}

/// Why `memory_pool`'s `Consumer::Tx` refused a body's lease of `bytes`,
/// read again under the pool's lock (`02 §5`). The read arms the consumer's
/// notifier.
///
/// The consumer's own cap and its share for a consumer that can't borrow
/// are its own limits. A request larger than the consumer can ever lease
/// would be one too, but no body's lease is: `Consumer::Tx`'s floor is one
/// largest body's arrival lease. When the read finds the bytes, another
/// lease released them after the refusal, and the reactor's wait for them
/// ends at its first check.
fn shortfall(memory_pool: &MemoryPool, bytes: u64) -> Unfunded {
    match memory_pool.poll_available(Consumer::Tx, bytes) {
        Err(Refusal::OwnLimit(_) | Refusal::Final(_)) => Unfunded::OwnLimit(bytes),
        Ok(()) | Err(Refusal::Contended(_)) => Unfunded::Contended(bytes),
    }
}

/// Resolves once `memory_pool`'s `Consumer::Tx` can lease `bytes` more. Each
/// check arms the consumer's notifier first, so no release between the
/// check and the wait goes unheard.
async fn tx_memory(memory_pool: &MemoryPool, bytes: u64) {
    loop {
        let notified = memory_pool.notifier(Consumer::Tx).notified();
        zakura_rt::pin!(notified);
        notified.as_mut().enable();
        if memory_pool.poll_available(Consumer::Tx, bytes).is_ok() {
            return;
        }
        notified.await;
    }
}

/// What a session that ended hands the reactor: its pool calls in flight
/// and the bodies whose memory leases the core still counts.
struct Handoff {
    calls: Calls,
    tx_leases: HashMap<ReservationId, TxLease>,
}

/// Whether a verdict decided at a height may start a cooldown: the node is
/// current and its best tip is still there. `zakurad` supplies it.
pub type MayCool = Arc<dyn Fn(zakura_chain::block::Height) -> bool + Send + Sync>;

/// Jobs a session's data writer queues: a serve job for every request our
/// `Hello` lets a peer have unanswered, each only an id until the writer
/// builds its body, and room for the one unwritten `Have`, which goes out
/// only while the jobs' room is free. A conformant peer never fills it.
const DATA_QUEUE: usize = MAX_SERVES + 4;

/// Frames a session's state writer queues. Requests, `NotFound` answers and
/// our `Hello` are bounded by the machine's per-peer limits, far below this.
const STATE_QUEUE: usize = 64;

/// What a session's writer sends.
enum Outgoing {
    /// A frame, with what it holds until the transport has written it.
    Frame(Frame, Option<FrameGuard>),
    /// A `Tx` answering the peer's request for `id`, built only when the
    /// writer reaches it.
    Serve(UnminedTxId),
}

/// Where a data writer builds the bodies it serves, and answers `NotFound`
/// for those the pool no longer holds.
struct Bodies {
    pool: PoolReader,
    state: mpsc::Sender<Outgoing>,
    /// Where the writer reports to the routine.
    reports: mpsc::UnboundedSender<WriterReport>,
}

/// What a data writer tells its routine.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum WriterReport {
    /// It started answering the peer's request for this id. It says so
    /// before the answer can reach the peer, so the request's place is free
    /// before the peer can count it free.
    Started(UnminedTxId),
    /// Its `NotFound` found the state writer's queue full: the peer stopped
    /// reading.
    Stalled,
}

/// The `tx-relay` service.
pub struct TxRelayService {
    /// What each session's routine is wired to.
    wiring: Wiring,
    /// Keys the hash that names peers to the machine, so no peer can choose
    /// an identity that collides with another's.
    peer_key: blake2b_simd::Params,
}

/// What every routine shares, behind one lock that no routine holds across
/// an await.
struct Node {
    shared: Shared,
    /// Each live session's handle.
    sessions: HashMap<SessionId, Handle>,
    /// Marks `Consumer::Tx` waiting on pool contention while the wanted
    /// table is short of memory. See [`Self::mark_tx_waiting`].
    tx_wait: Option<PoolWaitToken>,
    /// Wakes the reactor task to read the wanted table's memory wait again.
    /// A wake before the reactor waits is kept, so none is lost.
    memory_wake: Arc<Notify>,
    /// The wanted table's memory wait as of the last [`route`], which wakes
    /// the reactor task when it changes.
    memory_wait: Option<u64>,
}

impl Node {
    /// Marks `memory_pool`'s `Consumer::Tx` waiting while the wanted table is
    /// short of memory (`WantedIds::short_of_memory`), and stops once it
    /// isn't (`02 §5`). Rule 3 then holds the consumers above their shares
    /// back for `Consumer::Tx` while it is below its share. A body refused
    /// by `Consumer::Tx`'s own cap, or by its peer's part, marks nothing.
    fn mark_tx_waiting(&mut self, memory_pool: &MemoryPool) {
        if !self.shared.wanted.short_of_memory() {
            self.tx_wait = None;
        } else if self.tx_wait.is_none() {
            self.tx_wait = Some(memory_pool.wait_token(Consumer::Tx));
        }
    }
}

/// What another routine needs of a session: its peer, its closer, and its
/// mail.
struct Handle {
    peer: PeerKey,
    close: Closer,
    /// Wakes the session's routine to look again. A wake before the routine
    /// waits is kept, so none is lost.
    wake: Arc<Notify>,
    /// What other sessions' steps left for it.
    mail: Vec<Mail>,
}

/// Pool calls in flight.
type Calls = FuturesUnordered<PoolCall>;

/// Each connection's `Have` byte rate, which every session on it pays before
/// it queues a frame, so overlapping or replacing sessions share one
/// opening allowance.
type HaveBuckets = Arc<Mutex<HashMap<(ZakuraPeerId, ZakuraConnId), ConnectionHave>>>;

/// The connections tx-relay owns, until the transport removes them. The
/// service adds a session when it takes its streams, and the routine removes
/// it when the session ends.
type Owned = Arc<Mutex<HashMap<(ZakuraPeerId, ZakuraConnId), Ownership>>>;

/// How long a connection whose last session ended stays owned, so the
/// transport can reopen the session before discovery retires the
/// connection: past the transport's 8 second cap on its reopen backoff.
const REOPEN_GAP: Duration = Duration::from_secs(10);

/// How long a routine waits on the pool core for each answer: the 73 second
/// deadline the node's own mempool gives each transaction.
const POOL_ANSWER: Duration = Duration::from_secs(73);

/// One connection's claim: its live sessions, counted since its next
/// session can open before its last one has ended, and the end of the
/// reopen gap after the last one ended.
#[derive(Debug, Default)]
struct Ownership {
    sessions: usize,
    gap_until: Option<Instant>,
}

impl Ownership {
    /// Whether the connection is owned at `now`.
    fn claims(&self, now: Instant) -> bool {
        self.sessions > 0 || self.gap_until.is_some_and(|until| now < until)
    }
}

/// Removes one session of `connection` from `owned` at `now`. The last one
/// leaves a claim for the reopen gap.
fn disown(owned: &Owned, connection: &(ZakuraPeerId, ZakuraConnId), now: Instant) {
    let mut owned = owned.lock().expect("the ownership map is never poisoned");
    if let Some(ownership) = owned.get_mut(connection) {
        ownership.sessions = ownership.sessions.saturating_sub(1);
        if ownership.sessions == 0 {
            ownership.gap_until = Some(now + REOPEN_GAP);
        }
    }
}

impl fmt::Debug for TxRelayService {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TxRelayService")
            .finish_non_exhaustive()
    }
}

impl TxRelayService {
    /// Starts the reactor task on `startup`'s pool with its config's fan-out
    /// and returns the service to register. Each fetched body leases its
    /// bytes from `memory_pool`'s `Consumer::Tx` when it arrives. A body
    /// whose supplier's address is in `startup`'s unconditional peers when
    /// it arrives is never charged. Each session is published in `sessions` from when its routine
    /// holds a view of the pool until the session ends or the pool stops.
    pub fn spawn(
        startup: TxRelayStartup,
        memory_pool: MemoryPool,
        sessions: TxRelaySessions,
    ) -> Arc<Self> {
        Arc::new(Self::start(startup, memory_pool, sessions))
    }

    /// [`Self::spawn`], with every session reporting its steps to
    /// `observer`.
    #[cfg(zakura_sim)]
    pub(crate) fn spawn_observed(
        startup: TxRelayStartup,
        memory_pool: MemoryPool,
        sessions: TxRelaySessions,
        observer: TxRelayObserver,
    ) -> Arc<Self> {
        let mut service = Self::start(startup, memory_pool, sessions);
        service.wiring.observer = Some(observer);
        Arc::new(service)
    }

    /// Starts the reactor task and returns the service. See [`Self::spawn`].
    fn start(startup: TxRelayStartup, memory_pool: MemoryPool, sessions: TxRelaySessions) -> Self {
        let TxRelayStartup {
            pool,
            may_cool,
            config,
            unconditional,
        } = startup;
        let mut key = [0; 8];
        zakura_rt::rand::rng().fill_bytes(&mut key);
        let node = Node {
            shared: Shared::new(RelayConfig {
                fan_out: config.fan_out(),
                short_id_key: u64::from_le_bytes(key),
            }),
            sessions: HashMap::default(),
            tx_wait: None,
            memory_wake: Arc::new(Notify::new()),
            memory_wait: None,
        };
        let (handoff, handed) = mpsc::unbounded_channel();
        let wiring = Wiring {
            node: Arc::new(Mutex::new(node)),
            pool,
            peer_tx: PeerTxBytes::new(&memory_pool),
            memory_pool,
            may_cool,
            handoff,
            owned: Owned::default(),
            record: sessions,
            have_buckets: HaveBuckets::default(),
            base: Instant::now(),
            unconditional,
            #[cfg(zakura_sim)]
            observer: None,
        };
        // The reactor task holds a reader, not a handle, so it does not keep
        // the core running, and it stops once the service, every routine
        // and its last call are gone.
        task::spawn_named(
            "tx-relay-reactor",
            run_reactor(
                wiring.node.clone(),
                wiring.pool.reader(),
                wiring.memory_pool.clone(),
                wiring.may_cool.clone(),
                wiring.base,
                handed,
            ),
        );
        let mut key = [0; 32];
        zakura_rt::rand::rng().fill_bytes(&mut key);
        let mut peer_key = blake2b_simd::Params::new();
        peer_key
            .hash_length(8)
            .key(&key)
            .personal(b"Zakura_TxPeerKey");
        Self { wiring, peer_key }
    }

    /// The machine's name for `peer`, the same for every connection to it: a
    /// keyed hash of its identity, so the service keeps no table of peers.
    fn peer_key(&self, peer: &ZakuraPeerId) -> PeerKey {
        let hash = self.peer_key.hash(peer.as_bytes());
        let bytes: [u8; 8] = hash
            .as_bytes()
            .try_into()
            .expect("the hash is configured to 8 bytes");
        PeerKey(u64::from_le_bytes(bytes))
    }
}

impl Service for TxRelayService {
    fn name(&self) -> &'static str {
        "tx-relay"
    }

    fn streams(&self) -> &[Stream] {
        &TX_RELAY_STREAMS
    }

    /// A session that ends while its connection stays up opens again, as
    /// the plan's reopening rule says. The new session starts clean on the
    /// machine's side and pays the connection's `Have` bucket, so reopening
    /// buys no allowance.
    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::InitiatorOnly,
            reopen: true,
        }
    }

    fn owns_connection_for_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) -> bool {
        self.wiring
            .owned
            .lock()
            .expect("the ownership map is never poisoned")
            .get(&(peer.clone(), conn_id))
            .is_some_and(|ownership| ownership.claims(Instant::now()))
    }

    fn add_peer(&self, mut peer: Peer) {
        let (Some((data_recv, data_send)), Some((state_recv, state_send))) = (
            peer.take_stream(TX_RELAY_DATA_KIND),
            peer.take_stream(TX_RELAY_STATE_KIND),
        ) else {
            return;
        };
        let connection = (peer.id.clone(), peer.conn_id);
        {
            let mut owned = self
                .wiring
                .owned
                .lock()
                .expect("the ownership map is never poisoned");
            let ownership = owned.entry(connection.clone()).or_default();
            ownership.sessions += 1;
            ownership.gap_until = None;
        }
        let peer_key = self.peer_key(&peer.id);
        let rtt = peer.rtt_reader();
        let conn_cancel = peer.cancel_token();
        let session_cancel = peer.service_cancel_token();
        let close_cause = peer.close_cause();
        let close = Closer {
            conn_cancel,
            close_cause,
        };
        let state = spawn_writer(state_send, STATE_QUEUE, session_cancel.clone(), None);
        let (reports, reports_rx) = mpsc::unbounded_channel();
        let bodies = Bodies {
            pool: self.wiring.pool.reader(),
            state: state.clone(),
            reports,
        };
        let data = spawn_writer(data_send, DATA_QUEUE, session_cancel.clone(), Some(bodies));
        let have = MeteredSender::new(open_have_bucket(&self.wiring.have_buckets, &connection));
        let routine = Routine::open(
            self.wiring.clone(),
            peer_key,
            peer.remote_ip,
            SessionIo::new(data, state, close, reports_rx, have, connection),
            session_cancel,
            rtt,
        );
        task::spawn_named("tx-relay-routine", routine.run(data_recv, state_recv));
    }

    fn remove_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) {
        self.wiring
            .owned
            .lock()
            .expect("the ownership map is never poisoned")
            .remove(&(peer.clone(), conn_id));
    }
}

/// Ends a connection with a recorded cause.
#[derive(Clone)]
struct Closer {
    conn_cancel: CancellationToken,
    close_cause: crate::zakura::transport::CloseCause,
}

impl Closer {
    /// Records `reason`, if nothing came first, and closes the connection.
    fn close(&self, reason: CloseOutcome) {
        self.close_cause.record(reason);
        self.conn_cancel.cancel();
    }
}

/// Starts a writer that sends what it is given, in order, and queues at most
/// `depth` of them. A frame with a guard keeps it through the transport
/// write. A data writer builds each served body from `bodies` only when it
/// reaches it, so the transport's output gate, which every body waits for,
/// bounds the bytes queued to the peer, plus the one body being built.
fn spawn_writer(
    send: FramedSend,
    depth: usize,
    cancel: CancellationToken,
    bodies: Option<Bodies>,
) -> mpsc::Sender<Outgoing> {
    let (frames, mut queue) = mpsc::channel::<Outgoing>(depth);
    task::spawn_named("tx-relay-writer", async move {
        loop {
            let frame = zakura_rt::select! {
                () = cancel.cancelled() => return,
                frame = queue.recv() => match frame {
                    Some(frame) => frame,
                    None => return,
                },
            };
            match frame {
                Outgoing::Frame(frame, None) => {
                    if send.send(frame).await.is_err() {
                        return;
                    }
                }
                Outgoing::Frame(frame, Some(guard)) => {
                    let Ok(slot) = send.reserve_guarded().await else {
                        return;
                    };
                    // A closed queue drops the frame and its guard, and the
                    // next reserve returns.
                    slot.send(frame, guard);
                }
                Outgoing::Serve(id) => {
                    let Some(bodies) = &bodies else {
                        continue;
                    };
                    let _ = bodies.reports.send(WriterReport::Started(id));
                    if !serve_body(&send, bodies, id).await {
                        return;
                    }
                }
            }
        }
    });
    frames
}

/// Sends the body of `id` from the pool's latest snapshot, or `NotFound` on
/// the state stream if the snapshot no longer holds it. Returns `false` once
/// the data stream has closed.
///
/// The check is against the latest snapshot, not the one the request was
/// accepted against, so a job waiting behind a peer that stopped reading
/// keeps no evicted body alive: it holds only the id. An id the pool removed
/// is answered `NotFound`, which is true by then, and frees the request on
/// both sides at once. Answering nothing would leave the request
/// outstanding at the peer, holding one of its slots to us until its own
/// deadline, and the peer could not tell the id was gone. The machine
/// withdraws its advert when it reads the removal.
async fn serve_body(send: &FramedSend, bodies: &Bodies, id: UnminedTxId) -> bool {
    // The body is serialized once, into the frame, and the snapshot is
    // dropped before the frame waits for the transport.
    let frame = bodies
        .pool
        .snapshot()
        .and_then(|snapshot| exact(&snapshot, id).and_then(|tx| tx_frame(id, &tx.transaction)));
    let Some(frame) = frame else {
        let message = TxRelayMessage::NotFound(id);
        let Ok(frame) = encode_frame(&message) else {
            return true;
        };
        match bodies.state.try_send(Outgoing::Frame(frame, None)) {
            Ok(()) => count(&message, "sent"),
            Err(mpsc::error::TrySendError::Full(_)) => {
                let _ = bodies.reports.send(WriterReport::Stalled);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
        return true;
    };
    if send.send(frame).await.is_err() {
        return false;
    }
    metrics::counter!("zakura.p2p.tx_relay.tx", "direction" => "sent").increment(1);
    true
}

/// What a pool call returns to its routine, or to the reactor task once its
/// session ended.
enum PoolResult {
    Reserved {
        call: CallId,
        answer: Result<Reservation, PortUnreserved>,
    },
    /// The core no longer counts the fetch's bytes under `reservation`.
    TxLeaseEnded {
        reservation: ReservationId,
    },
    Verdict {
        waiter: WaiterId,
        verdict: PortVerdict,
    },
    Cancelled {
        reservation: ReservationId,
    },
    Done,
}

/// A pool call in flight.
type PoolCall = Pin<Box<dyn Future<Output = PoolResult> + Send>>;

/// One session's streams and regulation tools: its writers, its closer, and
/// its `Have` sender.
struct SessionIo {
    data: mpsc::Sender<Outgoing>,
    state: mpsc::Sender<Outgoing>,
    close: Closer,
    /// What the data writer reports.
    reports: mpsc::UnboundedReceiver<WriterReport>,
    /// A writer's queue was full at this step: the peer stopped reading.
    stalled: bool,
    /// Pays the connection's `Have` byte rate and keeps one `Have` unwritten
    /// at most. One unwritten `Have` of at most about 78 KB, with the
    /// transport's 64 KiB of write-ahead, stays within the row's 512 KiB
    /// sender allowance.
    have: MeteredSender,
    /// The peer and connection the session runs on.
    connection: (ZakuraPeerId, ZakuraConnId),
    /// The session's entry in the live-session record, once the routine
    /// holds a view of the pool. It is removed when this drops.
    live: Option<LiveSession>,
}

impl SessionIo {
    /// A session's IO on these writers, closing with `close`, sending `Have`
    /// through `have`, running on `connection`. `reports` hears from the
    /// data writer.
    fn new(
        data: mpsc::Sender<Outgoing>,
        state: mpsc::Sender<Outgoing>,
        close: Closer,
        reports: mpsc::UnboundedReceiver<WriterReport>,
        have: MeteredSender,
        connection: (ZakuraPeerId, ZakuraConnId),
    ) -> Self {
        Self {
            data,
            state,
            close,
            reports,
            stalled: false,
            have,
            connection,
            live: None,
        }
    }
}

/// One connection's `Have` byte rate, and how many of its sessions are live.
struct ConnectionHave {
    bucket: Arc<Mutex<ByteBucket>>,
    sessions: usize,
}

/// Counts a new session on `connection` in its `Have` bucket, making the
/// bucket if the connection has none, and returns the bucket. A bucket no
/// session uses that has refilled is the same as a new one, so it goes.
fn open_have_bucket(
    buckets: &HaveBuckets,
    connection: &(ZakuraPeerId, ZakuraConnId),
) -> Arc<Mutex<ByteBucket>> {
    let opened = Instant::now();
    let mut buckets = buckets.lock().expect("the bucket map is never poisoned");
    // Widening u32 to u64 is lossless.
    let full = u64::from(HAVE_RATE.opening_allowance);
    buckets.retain(|_, have| {
        let mut bucket = have.bucket.lock().expect("a bucket is never poisoned");
        have.sessions > 0 || bucket.ready_at(full, opened) != Some(opened)
    });
    let have = buckets
        .entry(connection.clone())
        .or_insert_with(|| ConnectionHave {
            bucket: Arc::new(Mutex::new(ByteBucket::sender(HAVE_RATE, opened))),
            sessions: 0,
        });
    have.sessions += 1;
    have.bucket.clone()
}

/// The pool as a routine read it: the snapshot it last read.
#[derive(Clone, Debug)]
struct SnapshotView(Arc<PoolSnapshot>);

impl SnapshotView {
    /// The view before any snapshot: a pool that is off.
    fn empty() -> Self {
        Self(Arc::new(PoolSnapshot::inactive(
            ChainTip {
                hash: block::Hash([0; 32]),
                height: block::Height(0),
            },
            ChangeSeq(0),
        )))
    }
}

impl PoolView for SnapshotView {
    fn live(&self) -> bool {
        self.0.active
    }

    fn tip(&self) -> ChainTip {
        self.0.tip
    }

    fn last_seq(&self) -> u64 {
        self.0.last_change.0
    }

    fn holds(&self, id: &UnminedTxId) -> bool {
        exact(&self.0, *id).is_some()
    }

    fn holds_mined(&self, id: &transaction::Hash) -> bool {
        self.0.transaction(id).is_some()
    }

    fn size(&self, id: &UnminedTxId) -> Option<u32> {
        size_in(&self.0, *id)
    }

    fn ids(&self) -> Vec<UnminedTxId> {
        self.0
            .transactions()
            .map(|tx| tx.transaction.id())
            .collect()
    }

    fn parents(&self, id: &UnminedTxId) -> Vec<UnminedTxId> {
        let snapshot = &self.0;
        let Some(parents) = snapshot.dependencies.dependencies().get(&id.mined_id()) else {
            return Vec::new();
        };
        parents
            .iter()
            .filter_map(|parent| snapshot.transaction(parent))
            .map(|parent| parent.transaction.id())
            .collect()
    }
}

/// What a routine is wired to: the shared state, the pool, the reactor's
/// handoff, and the service's maps.
#[derive(Clone)]
struct Wiring {
    node: Arc<Mutex<Node>>,
    pool: PoolHandle,
    /// The node's memory pool, whose `Consumer::Tx` funds each fetched body
    /// from its arrival (`02 §7` item 7).
    memory_pool: MemoryPool,
    /// Each peer's part of that funding.
    peer_tx: PeerTxBytes,
    may_cool: MayCool,
    handoff: mpsc::UnboundedSender<Handoff>,
    owned: Owned,
    record: TxRelaySessions,
    have_buckets: HaveBuckets,
    base: Instant,
    /// Bodies from these addresses are never charged. See
    /// [`Routine::exempt`].
    unconditional: UnconditionalPeers,
    /// Hears each session's steps, in the simulator.
    #[cfg(zakura_sim)]
    observer: Option<TxRelayObserver>,
}

/// One session's routine. See the module docs.
struct Routine {
    machine: PeerMachine,
    wiring: Wiring,
    /// The peer's address, which [`Self::exempt`] looks up.
    remote_ip: Option<IpAddr>,
    /// Wakes this routine to look again: for its mail, a moved ring, or
    /// claims that opened up.
    wake: Arc<Notify>,
    /// Wakes this routine once its peer's part of `Consumer::Tx` has room
    /// for the body it last had no room for. See [`PeerTxBytes`].
    part_wake: Arc<Notify>,
    io: SessionIo,
    /// The session's cancellation, which stops its writers too.
    cancel: CancellationToken,
    /// Reads the connection's smoothed round-trip time, which the routine
    /// reports to the ranking once a [`RANK_INTERVAL`], from `rtt_due` on.
    rtt: Option<zakura_quic::RttReader>,
    rtt_due: Instant,
    /// The pool as this routine last read it, and its place in the log, or
    /// `None` before the first snapshot.
    view: SnapshotView,
    cursor: Option<ChangeSeq>,
    /// Whether the core behind the pool is still running.
    pool_open: bool,
    calls: Calls,
    reservations: HashMap<ReservationId, Reservation>,
    /// Each fetched body's memory, from its arrival until the core ends its
    /// lease. It outlives the reservation while the core holds the body.
    tx_leases: HashMap<ReservationId, TxLease>,
    /// Ends the wait on each held reservation's cancellation once the
    /// reservation leaves the routine.
    fetch_waits: HashMap<ReservationId, CancellationToken>,
}

impl Routine {
    /// Opens a session of `peer` on `io`, sends our `Hello`, and returns its
    /// routine, which reads the pool before its first step and reports the
    /// round-trip time `rtt` reads on its first tick.
    fn open(
        wiring: Wiring,
        peer: PeerKey,
        remote_ip: Option<IpAddr>,
        io: SessionIo,
        cancel: CancellationToken,
        rtt: Option<zakura_quic::RttReader>,
    ) -> Self {
        let wake = Arc::new(Notify::new());
        let view = SnapshotView::empty();
        let now = Instant::now().saturating_duration_since(wiring.base);
        let (machine, effects, wakes) = {
            let mut node = wiring.node.lock().expect("the node is never poisoned");
            let node = &mut *node;
            let marks = Marks::of(&node.shared);
            let machine = PeerMachine::connect(&mut node.shared, &view, peer, now);
            #[cfg(zakura_sim)]
            if let Some(observer) = &wiring.observer {
                observer(TxRelayEvent::Opened {
                    session: machine.session().0,
                    peer: io.connection.0.clone(),
                    readmitted: machine.readmitted(),
                    parked: machine.is_ended(),
                });
            }
            node.sessions.insert(
                machine.session(),
                Handle {
                    peer,
                    close: io.close.clone(),
                    wake: wake.clone(),
                    mail: Vec::new(),
                },
            );
            count_sessions(node);
            node.mark_tx_waiting(&wiring.memory_pool);
            let effects = std::mem::take(&mut node.shared.effects);
            let wakes = route(node, marks, Some(machine.session()));
            (machine, effects, wakes)
        };
        for wake in wakes {
            wake.notify_one();
        }
        let hello = TxRelayMessage::Hello {
            // `MAX_SERVES` is a small constant that fits a `u16`.
            serves: u16::try_from(MAX_SERVES).unwrap_or(u16::MAX),
            max_tx_bytes: MAX_TX_BYTES,
        };
        if let Ok(frame) = encode_frame(&hello) {
            let _ = io.state.try_send(Outgoing::Frame(frame, None));
        }
        let mut routine = Self {
            machine,
            wiring,
            remote_ip,
            wake,
            part_wake: Arc::new(Notify::new()),
            io,
            cancel,
            rtt,
            rtt_due: Instant::now(),
            view,
            cursor: None,
            pool_open: true,
            calls: FuturesUnordered::new(),
            reservations: HashMap::default(),
            tx_leases: HashMap::default(),
            fetch_waits: HashMap::default(),
        };
        for effect in effects {
            routine.effect(effect);
        }
        routine
    }

    /// The machine's clock: time since the service started.
    fn now(&self) -> Time {
        Instant::now().saturating_duration_since(self.wiring.base)
    }

    /// Whether the peer's address is one of `network.unconditional_peers`
    /// now. A pinned name's address joins the list only once a connection
    /// proves the name's node ID, which can be after the session opened.
    fn exempt(&self) -> bool {
        self.remote_ip
            .is_some_and(|ip| self.wiring.unconditional.contains(ip))
    }

    /// Runs the session until it ends: reads its frames, the pool's answers
    /// and publications, its wakes, and its deadlines.
    async fn run(mut self, mut data: FramedRecv, mut state: FramedRecv) {
        let mut reader = self.wiring.pool.reader();
        self.read_pool();
        self.after_step();
        while !self.machine.is_ended() {
            let wake = self.wake.clone();
            let part_wake = self.part_wake.clone();
            let deadline = self.next_wake();
            zakura_rt::select! {
                () = self.cancel.cancelled() => break,
                frame = data.recv() => {
                    let Some(frame) = frame else { break };
                    if !self.data_frame(frame, &mut data).await {
                        break;
                    }
                }
                frame = state.recv() => {
                    let Some(frame) = frame else { break };
                    if !self.frame(&frame).await {
                        break;
                    }
                }
                Some(result) = self.calls.next(), if !self.calls.is_empty() => {
                    self.pool_result(result);
                }
                changed = reader.snapshot_changed(), if self.pool_open => {
                    if changed {
                        self.read_pool();
                    } else {
                        self.pool_stopped();
                    }
                }
                Some(report) = self.io.reports.recv() => self.writer_report(report),
                () = wake.notified() => self.tick(),
                () = part_wake.notified() => self.part_freed(),
                () = time::sleep_until(deadline) => self.tick(),
            }
            self.after_step();
        }
        // The transport retires a session it cannot write to by its write
        // deadline. That peer stopped reading, a stall as a full writer
        // queue is. The session's streams share one failure record.
        if data.failure() == Some(OrderedStreamFailure::WriteTimeout) {
            self.step(stopped_reading);
        }
        self.finish();
    }

    /// Hands what the data writer reported to the machine.
    fn writer_report(&mut self, report: WriterReport) {
        match report {
            WriterReport::Started(id) => {
                self.step(|machine, shared, pool, now| machine.served(shared, pool, id, now));
            }
            WriterReport::Stalled => {
                self.step(stopped_reading);
            }
        }
    }

    /// Hands one input to the machine under the shared lock, after the mail
    /// other sessions left. Routes the step's effects on other sessions,
    /// wakes the routines that should look, and performs this session's
    /// effects once the lock is gone.
    fn step<R>(
        &mut self,
        input: impl FnOnce(&mut PeerMachine, &mut Shared, &dyn PoolView, Time) -> R,
    ) -> R {
        let now = self.now();
        let view = self.view.clone();
        let session = self.machine.session();
        let (result, effects, closes, wakes) = {
            let mut node = self.wiring.node.lock().expect("the node is never poisoned");
            let node = &mut *node;
            let marks = Marks::of(&node.shared);
            let mail = node
                .sessions
                .get_mut(&session)
                .map(|handle| std::mem::take(&mut handle.mail))
                .unwrap_or_default();
            for mail in mail {
                self.machine.read_mail(&mut node.shared, &view, mail);
            }
            let result = input(&mut self.machine, &mut node.shared, &view, now);
            node.mark_tx_waiting(&self.wiring.memory_pool);
            let effects = std::mem::take(&mut node.shared.effects);
            #[cfg(zakura_sim)]
            self.report_step(&node.shared, &effects);
            let closes = closers(node, &effects, Some(session));
            let wakes = route(node, marks, Some(session));
            (result, effects, closes, wakes)
        };
        for wake in wakes {
            wake.notify_one();
        }
        for (close, reason) in closes {
            close.close(close_outcome(reason));
        }
        for effect in effects {
            self.effect(effect);
        }
        self.stopped_reading();
        result
    }

    /// A writer's queue was full in the last step: the peer stopped
    /// reading, which the machine decides on in a step of its own.
    fn stopped_reading(&mut self) {
        if std::mem::take(&mut self.io.stalled) {
            self.step(stopped_reading);
        }
    }

    /// Time passed, or another step woke this one. A round-trip time due
    /// for the ranking goes in this step.
    fn tick(&mut self) {
        match self.due_rtt() {
            Some(rtt) => self.step(|machine, shared, pool, now| {
                machine.observe_rtt(shared, pool, rtt, now);
            }),
            None => self.step(|machine, shared, pool, now| machine.tick(shared, pool, now)),
        }
    }

    /// The peer's part of `Consumer::Tx` has room for the body this session
    /// last had no room for, so the session may claim again.
    fn part_freed(&mut self) {
        self.step(|machine, shared, pool, now| machine.part_freed(shared, pool, now));
    }

    /// The connection's round-trip time, if a report is due, and when the
    /// next one is. A connection with no sample yet reports nothing.
    fn due_rtt(&mut self) -> Option<Duration> {
        let reader = self.rtt.as_ref()?;
        let now = Instant::now();
        if now < self.rtt_due {
            return None;
        }
        self.rtt_due = now + RANK_INTERVAL;
        reader.rtt().filter(|rtt| !rtt.is_zero())
    }

    /// What this routine does after each input: sends announcements and
    /// joins the live-session record once it holds a view of the pool.
    fn after_step(&mut self) {
        self.flush_adverts();
        let open = !self.machine.is_ended() && self.pool_open;
        if open && self.cursor.is_some() && self.io.live.is_none() {
            let (peer, conn_id) = self.io.connection.clone();
            self.io.live = Some(
                self.wiring
                    .record
                    .open(peer, conn_id, self.machine.session().0),
            );
        }
    }

    /// When this routine next has something due: the machine's deadline,
    /// which covers its next `Have` try, or its next round-trip time report.
    fn next_wake(&self) -> Instant {
        let far = Instant::now() + Duration::from_secs(3600);
        let machine = {
            let node = self.wiring.node.lock().expect("the node is never poisoned");
            self.machine.next_deadline(&node.shared)
        };
        let machine = machine.map_or(far, |at| self.wiring.base + at);
        match self.rtt {
            Some(_) => machine.min(self.rtt_due),
            None => machine,
        }
    }

    /// Handles one frame from the peer. Returns `false` for a frame that
    /// does not decode, which closes the connection and ends the session.
    async fn frame(&mut self, frame: &Frame) -> bool {
        match decode_frame::<TxRelayMessage>(frame) {
            Ok(message) => {
                self.message(message).await;
                true
            }
            Err(_) => {
                self.io.close.close(fault(CloseRow::RELAY_CLOSE_3));
                false
            }
        }
    }

    /// Handles one frame from the data stream. A `Have` also takes the `Have`
    /// frames already queued behind it, up to [`MAX_HAVE_ENTRIES`] entries in
    /// all, and hands them to the machine as one, so a peer that sends
    /// one-entry frames costs a lock step per queued run, not per frame. The
    /// first frame that does not join is handled after them, in order. A
    /// `Tx` body stays in its frame's payload through its decode, and the
    /// stream's receive grant funds those bytes until the next read.
    /// Returns `false` as [`Self::frame`] does.
    async fn data_frame(&mut self, frame: Frame, data: &mut FramedRecv) -> bool {
        let mut first = TxRelayMessage::decode_received(frame);
        let mut next = None;
        if let Ok(TxRelayMessage::Have(entries)) = &mut first {
            // The data stream's inbound queue bounds how many frames wait.
            while let Ok(frame) = data.try_recv() {
                match TxRelayMessage::decode_received(frame) {
                    Ok(TxRelayMessage::Have(more))
                        if entries.len() + more.len() <= MAX_HAVE_ENTRIES =>
                    {
                        entries.extend(more);
                    }
                    other => {
                        next = Some(other);
                        break;
                    }
                }
            }
        }
        for decoded in std::iter::once(first).chain(next) {
            let Ok(message) = decoded else {
                self.io.close.close(fault(CloseRow::RELAY_CLOSE_3));
                return false;
            };
            self.message(message).await;
        }
        true
    }

    /// Hands one decoded message to the machine. A `Tx` body waits for its
    /// decode on the blocking pool first.
    async fn message(&mut self, message: TxRelayMessage) {
        count(&message, "received");
        #[cfg(zakura_sim)]
        self.report_received(&message);
        match message {
            TxRelayMessage::Hello {
                serves,
                max_tx_bytes,
            } => {
                let hello = Hello {
                    serves: usize::from(serves),
                    max_tx_bytes,
                };
                self.step(|machine, shared, pool, now| machine.hello(shared, pool, hello, now));
            }
            TxRelayMessage::Have(entries) => {
                // The decode checked each fee's range, and nothing on this
                // node reads a fee yet.
                let entries: Vec<_> = entries
                    .into_iter()
                    .map(|(id, size, _fee)| (id, size))
                    .collect();
                self.step(|machine, shared, pool, now| machine.have(shared, pool, &entries, now));
            }
            TxRelayMessage::GetTxs(id) => {
                // The writer reports an answer it started before handing it
                // to the transport, so each answer the peer has seen is read
                // here before the peer's next request.
                while let Ok(report) = self.io.reports.try_recv() {
                    self.writer_report(report);
                }
                self.step(|machine, shared, pool, now| machine.get_txs(shared, pool, id, now));
            }
            TxRelayMessage::NotFound(id) => {
                self.step(|machine, shared, pool, now| machine.not_found(shared, pool, id, now));
            }
            TxRelayMessage::Tx { id, body } => {
                // A frame's body is at most the data stream's cap.
                let size = u32::try_from(body.len()).unwrap_or(u32::MAX);
                // The body leases its wire bytes and the most they can decode
                // to as it arrives, and holds the lease until the core decides
                // it (`02 §7` item 7, `mem-7`). The machine drops a body this
                // node has no memory for.
                let reservation = self.reserved_for(id);
                // A body with no reservation is late or unrequested, and the
                // machine reads neither.
                let unleased = Err(Unfunded::OwnLimit(body_lease(size)));
                let funded = reservation.map_or(unleased, |reservation| {
                    self.lease_body(id, reservation, size)
                });
                // The body is judged as of when it arrived, before and after
                // it decodes. A body on time when it came is not late because
                // its decode took time, and its supplier keeps the exemption
                // it had then.
                let arrived = self.now();
                let exempt = self.exempt();
                let read = self.step(|machine, shared, pool, _| {
                    machine.tx_arrived(shared, pool, id, size, funded, arrived)
                });
                if !read {
                    // A body the machine dropped gives its lease back now.
                    if let Some(reservation) = reservation {
                        self.tx_leases.remove(&reservation);
                    }
                    return;
                }
                // Decoding checks the body's curve points and `UnminedTx`
                // hashes it, so both run on the blocking pool, outside the
                // shared lock, and this routine waits for its peer's one body.
                let decoded = task::spawn_blocking_named("tx-relay-decode", move || {
                    let mut bytes = body.as_slice();
                    match Transaction::zcash_deserialize_bounded(&mut bytes) {
                        Ok(transaction) if bytes.is_empty() => Some(UnminedTx::from(transaction)),
                        _ => None,
                    }
                })
                .await;
                // A decode is cancelled only when the runtime shuts down.
                let Ok(decoded) = resume_task_panic(decoded) else {
                    return;
                };
                match decoded {
                    Some(body) => {
                        // The lease settles at the decoded body's bytes before
                        // the machine hands the body to the core. A body that
                        // decodes past its lease finds no room for the rest,
                        // in `Consumer::Tx` or the peer's part, by this node's
                        // doing: the machine drops the body, which charges no
                        // one, and the id is fetched again later.
                        let funded = reservation
                            .and_then(|reservation| self.tx_leases.get_mut(&reservation))
                            .map_or(Err(Unfunded::OwnLimit(body_lease(size))), |fetch| {
                                fetch.cover_decoded(&body, &self.part_wake)
                            });
                        self.step(|machine, shared, pool, _| {
                            machine.tx(shared, pool, id, body, funded, exempt, arrived);
                        });
                    }
                    None => {
                        self.step(|machine, shared, pool, _| {
                            machine.undecodable(shared, pool, arrived);
                        });
                    }
                }
            }
        }
    }

    /// Hands one of this session's pool results to the machine.
    fn pool_result(&mut self, result: PoolResult) {
        match result {
            PoolResult::Reserved { call, answer } => {
                let answer = match answer {
                    Ok(reservation) => Ok(self.hold(reservation)),
                    Err(refused) => Err(unreserved(refused)),
                };
                self.step(|machine, shared, pool, now| {
                    machine.reserve_answer(shared, pool, call, answer, now);
                });
            }
            PoolResult::Verdict { waiter, verdict } => {
                let verdict = verdict_of(verdict);
                let may_cool = read_verdict(&self.wiring.may_cool, verdict);
                self.step(|machine, shared, pool, now| {
                    set_currentness(shared, verdict, may_cool);
                    machine.verdict(shared, pool, waiter, verdict, now);
                });
            }
            PoolResult::Cancelled { reservation } => {
                if self.reservations.contains_key(&reservation) {
                    self.step(|machine, shared, pool, now| {
                        machine.fetch_cancelled(shared, pool, reservation, now);
                    });
                }
            }
            PoolResult::TxLeaseEnded { reservation } => {
                self.tx_leases.remove(&reservation);
            }
            PoolResult::Done => {}
        }
    }

    /// Leases `Consumer::Tx` bytes for the body of `id`, `size` bytes on the
    /// wire, that arrived for the fetch under `reservation`, charges them to
    /// the peer's part, and holds the lease until the core ends it. Returns
    /// why not if it did not.
    ///
    /// The lease covers the body's wire bytes and the most their decoded
    /// transaction can retain ([`body_lease`]), or all the decoded bytes of
    /// an earlier body of the id if more (`Memory::lease`), before the body
    /// decodes. The pool then decides the whole body under the rule that the
    /// memory wait asked about. Leasing less and growing it after the decode
    /// could pass that wait and still be refused, so the id would be fetched
    /// again for the same refusal, and the decoded body would retain memory
    /// no lease funds.
    fn lease_body(
        &mut self,
        id: UnminedTxId,
        reservation: ReservationId,
        size: u32,
    ) -> Result<(), Unfunded> {
        let bytes = self
            .machine
            .state
            .requests
            .get(&id)
            .map_or(body_lease(size), |request| {
                let node = self.wiring.node.lock().expect("the node is never poisoned");
                node.shared.wanted.lease(id, request.generation, size)
            });
        let Some(held) = self.reservations.get_mut(&reservation) else {
            return Err(Unfunded::OwnLimit(bytes));
        };
        let peer = self.machine.state.peer;
        let conn = self.io.connection.1;
        let lease = TxLease::take(&self.wiring, peer, conn, bytes, &self.part_wake)?;
        let ended = held.take_tx_lease_end();
        self.tx_leases.insert(reservation, lease);
        self.calls.push(Box::pin(async move {
            ended.ended().await;
            PoolResult::TxLeaseEnded { reservation }
        }));
        Ok(())
    }

    /// The reservation of the request out for `id`, while it holds one.
    fn reserved_for(&self, id: UnminedTxId) -> Option<ReservationId> {
        self.machine
            .state
            .requests
            .get(&id)
            .and_then(|request| request.reservation)
    }

    /// Holds a granted reservation, waiting on its cancellation unless its
    /// token already fired. Returns the machine's view of the grant.
    fn hold(&mut self, reservation: Reservation) -> Granted {
        let id = reservation.id();
        let token = reservation.cancellation();
        let cancelled = token.is_cancelled();
        self.reservations.insert(id, reservation);
        if !cancelled {
            let done = CancellationToken::new();
            self.fetch_waits.insert(id, done.clone());
            self.calls.push(Box::pin(async move {
                zakura_rt::select! {
                    () = token.cancelled() => PoolResult::Cancelled { reservation: id },
                    () = done.cancelled() => PoolResult::Done,
                }
            }));
        }
        Granted {
            reservation: id,
            cancelled,
        }
    }

    /// Reads the pool's newest publication and hands it to the machine:
    /// every change after this routine's place, or the whole pool when it
    /// has no place in the log.
    fn read_pool(&mut self) {
        let view = match self.cursor {
            Some(cursor) => self.wiring.pool.view(cursor),
            None => self.wiring.pool.snapshot().map(|snapshot| PortView {
                snapshot,
                changes: ChangesSince::Resync,
            }),
        };
        let Some(view) = view else {
            return;
        };
        let activated = !self.view.0.active && view.snapshot.active;
        self.cursor = Some(view.snapshot.last_change);
        self.view = SnapshotView(view.snapshot);
        match view.changes {
            ChangesSince::Entries(entries) => {
                let changes: Vec<(u64, _)> = entries
                    .into_iter()
                    .map(|entry| (entry.seq.0, entry.change))
                    .collect();
                self.step(|machine, shared, pool, now| {
                    let read = shared.log(changes, now);
                    machine.pool_changed(shared, pool, &read, activated, now);
                });
            }
            ChangesSince::Resync => {
                self.step(|machine, shared, pool, now| {
                    machine.pool_resynced(shared, pool, activated, now);
                });
            }
        }
    }

    /// The core is gone. Its receiver stays ready, so this routine stops
    /// watching it, and leaves the live-session record.
    fn pool_stopped(&mut self) {
        self.pool_open = false;
        self.io.live = None;
        self.step(|machine, shared, pool, now| {
            shared.stopped = true;
            machine.tick(shared, pool, now);
        });
    }

    /// Ends the session: hands what it held to the shared state, gives back
    /// its reservations, and hands its unanswered pool calls to the reactor
    /// task.
    fn finish(mut self) {
        self.step(|machine, shared, pool, now| machine.end(shared, pool, now));
        {
            let mut node = self.wiring.node.lock().expect("the node is never poisoned");
            node.sessions.remove(&self.machine.session());
            count_sessions(&node);
        }
        for (_, done) in self.fetch_waits.drain() {
            done.cancel();
        }
        self.reservations.clear();
        if !self.calls.is_empty() {
            // Each held memory lease has its end among the calls.
            let _ = self.wiring.handoff.send(Handoff {
                calls: std::mem::take(&mut self.calls),
                tx_leases: std::mem::take(&mut self.tx_leases),
            });
        }
        disown(&self.wiring.owned, &self.io.connection, Instant::now());
        if let Some(have) = self
            .wiring
            .have_buckets
            .lock()
            .expect("the bucket map is never poisoned")
            .get_mut(&self.io.connection)
        {
            have.sessions = have.sessions.saturating_sub(1);
        }
        self.io.live = None;
    }

    /// Reports a decoded message from the peer, before its step.
    #[cfg(zakura_sim)]
    fn report_received(&self, message: &TxRelayMessage) {
        let Some(observer) = &self.wiring.observer else {
            return;
        };
        let message = match message {
            TxRelayMessage::Hello { .. } => Received::Hello,
            TxRelayMessage::Have(entries) => {
                Received::Have(entries.iter().map(|(id, size, _)| (*id, *size)).collect())
            }
            TxRelayMessage::GetTxs(id) => Received::GetTxs(*id),
            TxRelayMessage::Tx { id, body } => Received::Tx {
                id: *id,
                size: u32::try_from(body.len()).unwrap_or(u32::MAX),
            },
            TxRelayMessage::NotFound(id) => Received::NotFound(*id),
        };
        observer(TxRelayEvent::Received {
            session: self.machine.session().0,
            message,
        });
    }

    /// Reports the step that produced `effects`, under the node's lock, so
    /// every session's steps reach the observer in order.
    #[cfg(zakura_sim)]
    fn report_step(&self, shared: &Shared, effects: &[RelayEffect]) {
        let Some(observer) = &self.wiring.observer else {
            return;
        };
        let session = self.machine.session();
        let peer = self.machine.state.peer;
        let cooling = shared.reactor.is_cooling(peer, self.machine.clock());
        let effects = effects
            .iter()
            .filter_map(|effect| match effect {
                RelayEffect::Ask { id, .. } => Some(SimEffect::Ask(*id)),
                RelayEffect::Serve { id, .. } => Some(SimEffect::Serve(*id)),
                RelayEffect::Submit {
                    reservation, body, ..
                } => Some(SimEffect::Submit {
                    requested: self.reservations.get(reservation).map(Reservation::tx_id),
                    body: body.id(),
                    size: transaction_size(body.size()),
                    cooling,
                }),
                RelayEffect::Park { session: parked } if *parked == session => {
                    Some(SimEffect::Park)
                }
                RelayEffect::Close {
                    session: closed,
                    reason,
                } => Some(SimEffect::Close {
                    session: closed.0,
                    outcome: close_outcome(*reason),
                }),
                _ => None,
            })
            .collect();
        let state = &self.machine.state;
        // An ended session handed its reserve calls and submissions to the
        // reactor, which `unsettled` counts, so it reports none of its own.
        let (asking, in_flight) = if self.machine.is_ended() {
            (0, 0)
        } else {
            (
                state.requests.len().saturating_add(state.reserving.len()),
                state.in_flight(),
            )
        };
        observer(TxRelayEvent::Stepped {
            session: session.0,
            effects,
            state: SimState {
                hello_serves: state.hello.map(|hello| hello.serves),
                window: state.window,
                asking,
                in_flight,
                unsettled: shared.reactor.unsettled_count(peer),
                serving: state.serving.len(),
                pending: state.pending.len(),
                waiting: state.waiting.len(),
                known: state.known.len(),
                cooling,
            },
        });
    }

    /// Performs one of this session's effects.
    fn effect(&mut self, effect: RelayEffect) {
        match effect {
            RelayEffect::Ask { id, .. } => {
                self.send(TX_RELAY_STATE_KIND, &TxRelayMessage::GetTxs(id));
            }
            // The machine queued the id, and `flush_adverts` asks it for an
            // `Have` after every step.
            RelayEffect::Advert { .. } => {}
            RelayEffect::Serve { id, .. } => self.serve(id),
            RelayEffect::NotFound { id, .. } => {
                self.send(TX_RELAY_STATE_KIND, &TxRelayMessage::NotFound(id));
            }
            RelayEffect::Close { session, reason } => {
                if session == self.machine.session() {
                    self.io.close.close(close_outcome(reason));
                }
            }
            // Ending the session leaves the connection, and its other
            // services, alone.
            RelayEffect::Park { session } => {
                if session == self.machine.session() {
                    metrics::counter!("zakura.p2p.tx_relay.parked").increment(1);
                    self.cancel.cancel();
                }
            }
            RelayEffect::Reserve { call, id } => {
                let pool = self.wiring.pool.clone();
                self.calls.push(Box::pin(async move {
                    // A core that does not answer in time is busy, so the
                    // machine tries again later.
                    let answer = pool
                        .reserve_relayed(id, Instant::now() + POOL_ANSWER)
                        .await
                        .unwrap_or(Err(PortUnreserved::NoRoom));
                    PoolResult::Reserved { call, answer }
                }));
            }
            RelayEffect::Submit {
                waiter,
                reservation,
                body,
            } => {
                let Some(mut reservation) = self.take_reservation(reservation) else {
                    return;
                };
                // The machine submits only a body whose decoded bytes the
                // routine leased.
                let leased = self
                    .tx_leases
                    .get(&reservation.id())
                    .map(|fetch| fetch.lease.bytes());
                let Some(bytes) = leased else {
                    self.calls.push(Box::pin(async move {
                        PoolResult::Verdict {
                            waiter,
                            verdict: PortVerdict::NoRoom,
                        }
                    }));
                    return;
                };
                reservation = reservation.with_tx_lease_bytes(bytes);
                // The body goes into the core's queue now or is dropped
                // with a `NoRoom` verdict, so the routine never holds a
                // decoded body while it reads the next frame.
                let verdict =
                    self.wiring
                        .pool
                        .submit_now(reservation, body, Instant::now() + POOL_ANSWER);
                self.calls.push(Box::pin(async move {
                    PoolResult::Verdict {
                        waiter,
                        verdict: verdict
                            .await
                            .unwrap_or(PortVerdict::LocalFault(LocalFault::VerifyTimeout)),
                    }
                }));
            }
            RelayEffect::Release { reservation } => {
                // Dropping the reservation gives its slot back.
                self.take_reservation(reservation);
            }
            RelayEffect::FetchFailed { reservation } => {
                let Some(reservation) = self.take_reservation(reservation) else {
                    return;
                };
                let pool = self.wiring.pool.clone();
                self.calls.push(Box::pin(async move {
                    pool.fetch_failed(reservation, Instant::now() + POOL_ANSWER)
                        .await;
                    PoolResult::Done
                }));
            }
        }
    }

    /// Takes `id` out of the routine and ends the wait on its cancellation.
    fn take_reservation(&mut self, id: ReservationId) -> Option<Reservation> {
        if let Some(done) = self.fetch_waits.remove(&id) {
            done.cancel();
        }
        self.reservations.remove(&id)
    }

    /// Queues the request for `id`, which the machine found servable, for
    /// the data writer to build when it reaches it. The machine counts the
    /// request until the writer starts its answer.
    fn serve(&mut self, id: UnminedTxId) {
        match self.io.data.try_send(Outgoing::Serve(id)) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => self.io.stalled = true,
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    /// Encodes `message` and queues it on the stream of `kind`. A full queue
    /// says the peer stopped reading.
    fn send(&mut self, kind: u16, message: &TxRelayMessage) {
        let Ok(frame) = encode_frame(message) else {
            return;
        };
        let writer = if kind == TX_RELAY_DATA_KIND {
            &self.io.data
        } else {
            &self.io.state
        };
        match writer.try_send(Outgoing::Frame(frame, None)) {
            Ok(()) => count(message, "sent"),
            Err(mpsc::error::TrySendError::Full(_)) => self.io.stalled = true,
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    /// Sends the `Have` the machine lets go now, if any, and asks again until
    /// it lets none go, so with more queued than one frame takes, it sets
    /// its own retry for after this frame is written. The machine decides
    /// when one may go from what the data writer and the `Have` sender say,
    /// so while it waits, new announcements join the frame, and a session
    /// batches only under load.
    fn flush_adverts(&mut self) {
        loop {
            // One instant for the check, the machine's decision and the
            // payment, so a refill between two samples cannot let the
            // machine take ids the rate then refuses to pay for.
            let now = Instant::now();
            let (have, base) = (&self.io.have, self.wiring.base);
            let at = now.saturating_duration_since(base);
            let room = HaveRoom {
                free: self.io.data.capacity(),
                paid: |bytes| match have.ready(bytes, now) {
                    MeteredReady::Now => Paid::Now,
                    MeteredReady::At(paid) => Paid::At(paid.saturating_duration_since(base)),
                    MeteredReady::Unwritten => Paid::Unwritten,
                },
            };
            let entries = self.machine.next_have(&self.view, room, at);
            if entries.is_empty() {
                return;
            }
            let message = TxRelayMessage::Have(with_fees(&self.view.0, entries));
            let Ok(frame) = encode_frame(&message) else {
                return;
            };
            // The frame is within the bound the sender said the rate pays
            // for. Widening usize to u64 is lossless on supported targets.
            let Some(guard) = self.io.have.pay(frame.payload.len() as u64, now) else {
                debug_assert!(false, "the frame is within the bound the rate paid for");
                return;
            };
            // The machine checked the writer had room, and the routine is the
            // only sender besides the writer's own serve jobs, so the frame
            // is queued.
            if self
                .io
                .data
                .try_send(Outgoing::Frame(frame, Some(guard)))
                .is_ok()
            {
                count(&message, "sent");
                #[cfg(zakura_sim)]
                if let (Some(observer), TxRelayMessage::Have(entries)) =
                    (&self.wiring.observer, &message)
                {
                    observer(TxRelayEvent::HaveSent {
                        session: self.machine.session().0,
                        entries: entries.iter().map(|(id, size, _)| (*id, *size)).collect(),
                    });
                }
            }
        }
    }
}

/// The machine's input for a peer that stopped reading. See
/// [`PeerMachine::stopped_reading`].
fn stopped_reading(machine: &mut PeerMachine, shared: &mut Shared, pool: &dyn PoolView, now: Time) {
    machine.stopped_reading(shared, pool, now);
}

/// Counts an admission, and for a rejection returns whether `may_cool` lets
/// it start a cooldown.
fn read_verdict(may_cool: &MayCool, verdict: Verdict) -> Option<bool> {
    match verdict {
        Verdict::Admitted => {
            metrics::counter!("zakura.p2p.tx_relay.tx.admitted").increment(1);
            None
        }
        Verdict::Rejected { tip, .. } => Some(may_cool(tip)),
        _ => None,
    }
}

/// Sets the node's currentness for a rejection's charge: the machine starts
/// a cooldown only when the node is current and its best tip is the
/// verdict's, exactly what `may_cool` answers.
fn set_currentness(shared: &mut Shared, verdict: Verdict, may_cool: Option<bool>) {
    if let (Verdict::Rejected { tip, .. }, Some(may_cool)) = (verdict, may_cool) {
        shared.set_current(may_cool);
        if may_cool {
            shared.set_best_tip(tip);
        }
    }
}

/// The closers of the sessions other than `stepped` that `effects` close,
/// with why. `stepped` performs its own close.
fn closers(
    node: &Node,
    effects: &[RelayEffect],
    stepped: Option<SessionId>,
) -> Vec<(Closer, CloseReason)> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            RelayEffect::Close { session, reason } if Some(*session) != stepped => node
                .sessions
                .get(session)
                .map(|handle| (handle.close.clone(), *reason)),
            _ => None,
        })
        .collect()
}

/// Leaves each effect on another session as mail for the sessions it
/// reaches, and returns the wakes the step owes, by the machine's rules:
/// each session an effect reaches, and every session but `stepped` once
/// [`Marks::wake_all`] says so. `stepped` read the ring in its own step.
/// The reactor task wakes too once the wanted table's memory wait changed,
/// since it alone waits for that memory.
fn route(node: &mut Node, marks: Marks, stepped: Option<SessionId>) -> Vec<Arc<Notify>> {
    let mut wakes = Vec::new();
    let memory_wait = node.shared.wanted.memory_wait();
    if memory_wait != node.memory_wait {
        node.memory_wait = memory_wait;
        wakes.push(node.memory_wake.clone());
    }
    for effect in std::mem::take(&mut node.shared.node) {
        let live = node.sessions.iter();
        let (to, mail) = effect.reach(live.map(|(session, handle)| (*session, handle.peer)));
        for session in to {
            if let Some(handle) = node.sessions.get_mut(&session) {
                handle.mail.extend(mail);
                wakes.push(handle.wake.clone());
            }
        }
    }
    if marks.wake_all(&node.shared) {
        let others = node
            .sessions
            .iter()
            .filter(|(session, _)| Some(**session) != stepped);
        wakes.extend(others.map(|(_, handle)| handle.wake.clone()));
    }
    wakes
}

/// Publishes how many sessions are live.
fn count_sessions(node: &Node) {
    // A session count is far below `f64`'s exact integer range.
    metrics::gauge!("zakura.p2p.tx_relay.sessions").set(node.sessions.len() as f64);
}

/// The reactor task: answers the reserve calls and verdicts of sessions
/// that ended, as they arrive. A grant goes straight back, and a verdict's
/// charge reaches its peer's live sessions. While the service or a routine
/// lives, it also waits until `Consumer::Tx` can lease what the bodies
/// short of memory need, so no routine waits for that memory.
async fn run_reactor(
    node: Arc<Mutex<Node>>,
    pool: PoolReader,
    memory_pool: MemoryPool,
    may_cool: MayCool,
    base: Instant,
    mut handed: mpsc::UnboundedReceiver<Handoff>,
) {
    let mut calls: Calls = FuturesUnordered::new();
    let mut tx_leases: HashMap<ReservationId, TxLease> = HashMap::default();
    let mut open = true;
    let memory_wake = node
        .lock()
        .expect("the node is never poisoned")
        .memory_wake
        .clone();
    loop {
        let memory_wait = node
            .lock()
            .expect("the node is never poisoned")
            .shared
            .wanted
            .memory_wait();
        zakura_rt::select! {
            batch = handed.recv(), if open => match batch {
                Some(batch) => {
                    calls.extend(batch.calls);
                    tx_leases.extend(batch.tx_leases);
                }
                None => open = false,
            },
            // The memory wait changed: read it again.
            () = memory_wake.notified(), if open => {}
            () = tx_memory(&memory_pool, memory_wait.unwrap_or(0)),
                if open && memory_wait.is_some() => memory_freed(&node, &memory_pool),
            Some(result) = calls.next(), if !calls.is_empty() => {
                if let PoolResult::TxLeaseEnded { reservation } = result {
                    tx_leases.remove(&reservation);
                    continue;
                }
                let now = Instant::now().saturating_duration_since(base);
                ended_result(&node, &pool, &memory_pool, &may_cool, result, now);
            }
            else => return,
        }
    }
}

/// `Consumer::Tx` can lease what the smallest waiting body needs. Each id
/// whose next body fits now may be claimed again, as the pool decides a
/// lease. Moving them back in line wakes every session to fetch them. The
/// others keep waiting, and the reactor task waits for the next need.
fn memory_freed(node: &Arc<Mutex<Node>>, memory_pool: &MemoryPool) {
    let wakes = {
        let mut node = node.lock().expect("the node is never poisoned");
        let node = &mut *node;
        let marks = Marks::of(&node.shared);
        let claimers = node.shared.reactor.fetchers();
        node.shared.wanted.memory_freed(
            |need| memory_pool.poll_available(Consumer::Tx, need).is_ok(),
            claimers,
        );
        node.mark_tx_waiting(memory_pool);
        route(node, marks, None)
    };
    for wake in wakes {
        wake.notify_one();
    }
}

/// Applies one pool result of a session that ended.
fn ended_result(
    node: &Arc<Mutex<Node>>,
    pool: &PoolReader,
    memory_pool: &MemoryPool,
    may_cool: &MayCool,
    result: PoolResult,
    now: Time,
) {
    let mut grant = None;
    let (effects, closes, wakes) = {
        let mut node = node.lock().expect("the node is never poisoned");
        let node = &mut *node;
        let marks = Marks::of(&node.shared);
        match result {
            PoolResult::Reserved { call, answer } => {
                let answer = match answer {
                    Ok(reservation) => {
                        let granted = Granted {
                            reservation: reservation.id(),
                            cancelled: reservation.cancellation().is_cancelled(),
                        };
                        grant = Some(reservation);
                        Ok(granted)
                    }
                    Err(refused) => Err(unreserved(refused)),
                };
                if !node.shared.ended_call_answer(call, answer) {
                    node.shared.answer_unknown(answer);
                }
            }
            PoolResult::Verdict { waiter, verdict } => {
                let verdict = verdict_of(verdict);
                let cools = read_verdict(may_cool, verdict);
                set_currentness(&mut node.shared, verdict, cools);
                let view = pool
                    .snapshot()
                    .map_or_else(SnapshotView::empty, SnapshotView);
                node.shared.ended_verdict(&view, waiter, verdict, now);
            }
            PoolResult::Cancelled { .. } | PoolResult::TxLeaseEnded { .. } | PoolResult::Done => {}
        }
        node.mark_tx_waiting(memory_pool);
        let effects = std::mem::take(&mut node.shared.effects);
        let closes = closers(node, &effects, None);
        let wakes = route(node, marks, None);
        (effects, closes, wakes)
    };
    // The only other effects here give a grant back, which dropping it does.
    drop((grant, effects));
    for wake in wakes {
        wake.notify_one();
    }
    for (close, reason) in closes {
        close.close(close_outcome(reason));
    }
}

/// Counts one message `direction` ("sent" or "received"): ids for `Have`, one
/// for each other message. `Hello` is not counted.
fn count(message: &TxRelayMessage, direction: &'static str) {
    let (name, amount) = match message {
        TxRelayMessage::Hello { .. } => return,
        // A `Have` holds at most 1,024 ids.
        TxRelayMessage::Have(entries) => ("zakura.p2p.tx_relay.have_ids", entries.len() as u64),
        TxRelayMessage::GetTxs(_) => ("zakura.p2p.tx_relay.get_txs", 1),
        TxRelayMessage::Tx { .. } => ("zakura.p2p.tx_relay.tx", 1),
        TxRelayMessage::NotFound(_) => ("zakura.p2p.tx_relay.not_found", 1),
    };
    metrics::counter!(name, "direction" => direction).increment(amount);
}

/// The machine's view of a refused reservation.
fn unreserved(refused: PortUnreserved) -> Unreserved {
    match refused {
        PortUnreserved::Inactive => Unreserved::Inactive,
        PortUnreserved::Pooled => Unreserved::Pooled,
        PortUnreserved::Pending => Unreserved::Pending,
        PortUnreserved::Rejected(rejection) => Unreserved::Rejected {
            scope: rejection.scope,
        },
        PortUnreserved::NoRoom => Unreserved::NoRoom,
        PortUnreserved::Stopped => Unreserved::Stopped,
    }
}

/// The machine's view of a verdict.
fn verdict_of(verdict: PortVerdict) -> Verdict {
    match verdict {
        PortVerdict::Admitted => Verdict::Admitted,
        PortVerdict::Rejected(rejection) => Verdict::Rejected {
            scope: rejection.scope,
            charge: rejection.charge,
            tip: rejection.tip,
        },
        PortVerdict::NoRoom => Verdict::NoRoom,
        PortVerdict::LocalFault(fault) => Verdict::LocalFault(fault),
    }
}

/// A fault of `row` on the `tx-relay` session, which its first stream
/// names.
fn fault(row: CloseRow) -> CloseOutcome {
    let [primary, _] = TX_RELAY_STREAMS;
    CloseOutcome::fault(primary.kind, primary.version, row)
}

/// The recorded outcome for a close the machine asked for, as the close
/// table's row for it gives.
///
/// A request past the `Hello`'s limit, or for an id already outstanding,
/// depends on when this node's writer freed the earlier request's place,
/// which no peer sees, so those closes stay neutral. So do the pool's
/// verdicts on a body, which a conformant peer can relay.
fn close_outcome(reason: CloseReason) -> CloseOutcome {
    use NeutralCause::{LocalCancellation, ResourceRefusal, StallPolicy};
    match reason {
        CloseReason::Violation(violation) => match violation {
            Violation::HelloTwice => fault(CloseRow::RELAY_CLOSE_4),
            Violation::BadHello => fault(CloseRow::RELAY_CLOSE_5),
            Violation::NoHelloFirst => fault(CloseRow::RELAY_CLOSE_6),
            Violation::Unrequested => fault(CloseRow::RELAY_CLOSE_9),
            Violation::WrongSize => fault(CloseRow::RELAY_CLOSE_10),
            Violation::WrongId => fault(CloseRow::RELAY_CLOSE_11),
            Violation::Undecodable => fault(CloseRow::RELAY_CLOSE_12),
            Violation::RequestedTwice => {
                CloseOutcome::neutral(ResourceRefusal, "tx-relay: id requested twice")
            }
            Violation::TooManyRequests => {
                CloseOutcome::neutral(ResourceRefusal, "tx-relay: too many requests")
            }
        },
        CloseReason::Ban => {
            CloseOutcome::neutral(LocalCancellation, "tx-relay: banned transaction")
        }
        CloseReason::RepeatedCooldown => {
            CloseOutcome::neutral(LocalCancellation, "tx-relay: repeated cooldown")
        }
        CloseReason::CooldownsFull => {
            CloseOutcome::neutral(ResourceRefusal, "tx-relay: cooldown table full")
        }
        CloseReason::Unresponsive => CloseOutcome::stall_policy("tx-relay: unanswered request"),
        CloseReason::StoppedReading => {
            CloseOutcome::neutral(StallPolicy, "tx-relay: peer stopped reading")
        }
    }
}

/// `entries` with the fee of each transaction `snapshot` holds, the
/// snapshot that [`PeerMachine::next_have`] took the entries and their
/// sizes from.
fn with_fees(
    snapshot: &PoolSnapshot,
    entries: Vec<(UnminedTxId, u32)>,
) -> Vec<(UnminedTxId, u32, Amount<NonNegative>)> {
    entries
        .into_iter()
        .map(|(id, size)| {
            let tx = exact(snapshot, id)
                .expect("the machine announces only ids the snapshot holds exactly");
            (id, size, tx.miner_fee)
        })
        .collect()
}

/// The snapshot's transaction with exactly `id`.
fn exact(snapshot: &PoolSnapshot, id: UnminedTxId) -> Option<&VerifiedUnminedTx> {
    snapshot
        .transaction(&id.mined_id())
        .filter(|tx| tx.transaction.id() == id)
}

/// The serialized size of the snapshot's transaction with exactly `id`.
fn size_in(snapshot: &PoolSnapshot, id: UnminedTxId) -> Option<u32> {
    exact(snapshot, id).map(|tx| transaction_size(tx.transaction.size()))
}

/// A transaction's serialized size on the wire. It fits a `u32`: the pool
/// holds nothing over the protocol's 2,000,000 bytes.
fn transaction_size(size: usize) -> u32 {
    u32::try_from(size).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests;

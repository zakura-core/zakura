//! Serving: a peer's requests are bounded by our `Hello`, and a body is
//! built only when the writer reaches it, from the pool as it is then.

use std::time::Duration;

use futures::FutureExt;
use zakura_chain::{
    amount::Amount,
    block,
    parameters::Network,
    serialization::ZcashSerialize,
    transaction::{UnminedTxId, VerifiedUnminedTx},
};
use zakura_node_services::mempool::{
    port::{
        pool_port, ChainTip, Change, Charge, PoolCommand, PoolInbox, PoolSnapshot, Rejection,
        RejectionScope, RemovalReason, TxLeaseHold,
    },
    TransactionDependencies,
};

use super::*;
use crate::zakura::tx_relay::ZakuraTxRelayConfig;
use crate::zakura::{framed_channel, transport::CloseCause};

/// Distinct Mainnet transactions, each at most the protocol's size.
fn transactions(count: usize) -> Vec<VerifiedUnminedTx> {
    let mut seen = std::collections::HashSet::new();
    Network::Mainnet
        .unmined_transactions_in_blocks(..)
        .filter(|tx| seen.insert(tx.transaction.id()))
        .take(count)
        .collect()
}

/// Publishes an active pool of `transactions` after `changes`.
fn publish(inbox: &PoolInbox, changes: Vec<Change>, transactions: Vec<VerifiedUnminedTx>) {
    inbox.publish(changes, |last| {
        PoolSnapshot::new(
            ChainTip {
                hash: block::Hash([0; 32]),
                height: block::Height(0),
            },
            last,
            transactions,
            TransactionDependencies::default(),
        )
    });
}

/// A closer whose cause the test reads.
fn closer() -> (Closer, CloseCause, CancellationToken) {
    let cause = CloseCause::new();
    let cancel = CancellationToken::new();
    (
        Closer {
            conn_cancel: cancel.clone(),
            close_cause: cause.clone(),
        },
        cause,
        cancel,
    )
}

/// The message in a frame a writer was given.
fn message(outgoing: Outgoing) -> TxRelayMessage {
    match outgoing {
        Outgoing::Frame(frame, _) => {
            decode_frame(&frame).expect("the routine encodes valid frames")
        }
        Outgoing::Serve { .. } => panic!("a serve job, not a frame"),
    }
}

/// A job that waits behind a peer that stopped reading, for an id the pool
/// evicts meanwhile, holds no body. When the writer reaches it, it answers
/// `NotFound` on the state stream. The writer reports each answer it
/// starts, which frees the request's place.
#[tokio::test]
async fn a_body_evicted_while_its_job_waits_is_answered_not_found() {
    let transaction = transactions(1).remove(0);
    let id = transaction.transaction.id();
    let (handle, inbox) = pool_port();
    publish(&inbox, vec![Change::Added(id)], vec![transaction]);

    let (send, mut recv) = framed_channel(1);
    let (state, mut answers) = mpsc::channel(STATE_QUEUE);
    let (reports, mut reports_rx) = mpsc::unbounded_channel();
    let bodies = Bodies {
        pool: handle.reader(),
        state,
        reports,
    };
    let writer = spawn_writer(send, DATA_QUEUE, CancellationToken::new(), Some(bodies));

    // While the pool holds it, the job gets the body.
    writer
        .send(Outgoing::Serve(id))
        .await
        .expect("the writer runs");
    let frame = recv.recv().await.expect("the writer sends the body");
    assert!(matches!(
        decode_frame::<TxRelayMessage>(&frame),
        Ok(TxRelayMessage::Tx { id: sent, .. }) if sent == id
    ));

    // The peer stops reading: one frame fills the transport queue and the
    // next holds the writer, so the job waits behind them.
    let filler = || {
        Outgoing::Frame(
            encode_frame(&TxRelayMessage::Have(vec![(id, 1, Amount::zero())]))
                .expect("a valid frame"),
            None,
        )
    };
    writer.send(filler()).await.expect("the writer runs");
    writer.send(filler()).await.expect("the writer runs");
    writer
        .send(Outgoing::Serve(id))
        .await
        .expect("the writer runs");

    // The pool evicts the id, then the peer reads again.
    publish(
        &inbox,
        vec![Change::Removed {
            id,
            reason: RemovalReason::Evicted,
        }],
        Vec::new(),
    );
    for _ in 0..2 {
        recv.recv().await.expect("the fillers go out");
    }
    let answer = tokio::time::timeout(Duration::from_secs(5), answers.recv())
        .await
        .expect("the writer answers")
        .expect("the state queue is open");
    assert_eq!(message(answer), TxRelayMessage::NotFound(id));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), recv.recv())
            .await
            .is_err(),
        "no body goes out"
    );
    for _ in 0..2 {
        let report = reports_rx.try_recv().expect("each answer is reported");
        assert_eq!(report, WriterReport::Started(id));
    }
}

/// The connection every test session runs on.
fn connection() -> (ZakuraPeerId, ZakuraConnId) {
    (ZakuraPeerId::new(vec![1; 32]).expect("a valid id"), 1)
}

/// A routine's wiring on `pool`, with no reactor task: the test holds what
/// ended sessions hand off.
fn wiring(pool: PoolHandle) -> (Wiring, mpsc::UnboundedReceiver<Handoff>) {
    wiring_with(pool, super::super::test_memory_pool())
}

/// [`wiring`], whose fetches lease from `memory_pool`.
fn wiring_with(
    pool: PoolHandle,
    memory_pool: MemoryPool,
) -> (Wiring, mpsc::UnboundedReceiver<Handoff>) {
    let (handoff, handed) = mpsc::unbounded_channel();
    let node = Node::new(
        &pool,
        RelayConfig {
            fan_out: ZakuraTxRelayConfig::default().fan_out(),
            short_id_key: 7,
        },
    );
    let feed = Feed::new(node.shared.short_ids.clone());
    let wiring = Wiring {
        node: Arc::new(Mutex::new(node)),
        feed: Arc::new(Mutex::new(feed)),
        pool,
        peer_tx: PeerTxBytes::new(&memory_pool),
        memory_pool,
        may_cool: Arc::new(|_| true),
        handoff,
        owned: Owned::default(),
        record: TxRelaySessions::default(),
        have_buckets: HaveBuckets::default(),
        base: Instant::now(),
        unconditional: UnconditionalPeers::default(),
        #[cfg(zakura_sim)]
        observer: None,
    };
    (wiring, handed)
}

/// The address of every test session's peer. No test lists it as
/// unconditional unless it says so.
fn peer_ip() -> IpAddr {
    IpAddr::from([192, 0, 2, 1])
}

/// One session's routine, driven step by step, whose writers' queues the
/// test holds. No writer runs, so no answer starts.
struct Session {
    routine: Routine,
    cause: CloseCause,
    cancel: CancellationToken,
    data: mpsc::Receiver<Outgoing>,
    /// The state writer queue, including the initial Hello.
    state: mpsc::Receiver<Outgoing>,
    _reports: mpsc::UnboundedSender<WriterReport>,
}

impl Session {
    /// Opens a session of peer 1 on [`connection`] from [`peer_ip`], as
    /// `add_peer` does, and lets it read the pool.
    fn open(wiring: &Wiring) -> Self {
        Self::open_as(wiring, PeerKey(1), connection())
    }

    /// [`Self::open`] for the peer the machine names `peer`, on
    /// `connection`.
    fn open_as(wiring: &Wiring, peer: PeerKey, connection: (ZakuraPeerId, ZakuraConnId)) -> Self {
        let (data, data_recv) = mpsc::channel(DATA_QUEUE);
        let (state, state_recv) = mpsc::channel(STATE_QUEUE);
        let (reports, reports_rx) = mpsc::unbounded_channel();
        let (close, cause, cancel) = closer();
        let have = MeteredSender::new(open_have_bucket(&wiring.have_buckets, &connection));
        let io = SessionIo::new(data, state, close, reports_rx, have, connection);
        let mut routine = Routine::open(
            wiring.clone(),
            peer,
            Some(peer_ip()),
            io,
            CancellationToken::new(),
            None,
        );
        routine.read_pool();
        routine.after_step();
        Self {
            routine,
            cause,
            cancel,
            data: data_recv,
            state: state_recv,
            _reports: reports,
        }
    }

    /// Hands the peer's `message` to the routine, and runs what follows a
    /// step.
    async fn deliver(&mut self, message: TxRelayMessage) {
        self.routine.message(message).await;
        self.routine.after_step();
    }
}

/// A routine with a pool of `count` transactions, and one session on
/// connection 1 whose writers the test holds and never reads, as a peer
/// that stopped reading. The session's peer has sent its `Hello`, and every
/// id has gone out to it in one `Have`.
struct Serving {
    session: Session,
    wiring: Wiring,
    ids: Vec<UnminedTxId>,
    /// Held unread, so the core's side of the port stays open.
    _inbox: PoolInbox,
    _handed: mpsc::UnboundedReceiver<Handoff>,
}

impl Serving {
    async fn new(count: usize) -> Self {
        let pool = transactions(count);
        let ids: Vec<UnminedTxId> = pool.iter().map(|tx| tx.transaction.id()).collect();
        let (handle, inbox) = pool_port();
        publish(
            &inbox,
            ids.iter().map(|id| Change::Added(*id)).collect(),
            pool,
        );
        let (wiring, handed) = wiring(handle);
        let mut session = Session::open(&wiring);
        session
            .deliver(TxRelayMessage::Hello {
                serves: 16,
                max_tx_bytes: MAX_TX_BYTES,
            })
            .await;
        match message(
            session
                .data
                .try_recv()
                .expect("the session announces the pool"),
        ) {
            TxRelayMessage::Have(entries) => assert_eq!(entries.len(), ids.len()),
            other => panic!("expected a Have, got {other:?}"),
        }
        Self {
            session,
            wiring,
            ids,
            _inbox: inbox,
            _handed: handed,
        }
    }
}

/// A session that replaces another on the same connection, even before the
/// old one has ended, pays the same `Have` bucket.
#[tokio::test]
async fn sessions_on_one_connection_share_one_have_bucket() {
    let serving = Serving::new(1).await;
    let sessions = |wiring: &Wiring| {
        let buckets = wiring.have_buckets.lock().expect("never poisoned");
        assert_eq!(buckets.len(), 1);
        buckets[&connection()].sessions
    };
    let _second = Session::open(&serving.wiring);
    assert_eq!(sessions(&serving.wiring), 2);
    serving.session.routine.finish();
    assert_eq!(sessions(&serving.wiring), 1);
}

/// A peer may not have one id outstanding twice, including while its first
/// request's serve job waits on the writer.
#[tokio::test]
async fn an_id_requested_again_while_its_job_waits_closes_the_peer() {
    let mut serving = Serving::new(1).await;
    let id = serving.ids[0];
    let session = &mut serving.session;
    session.deliver(TxRelayMessage::GetTxs(id)).await;
    assert!(!session.cancel.is_cancelled());
    session.deliver(TxRelayMessage::GetTxs(id)).await;
    assert_eq!(
        session.cause.get().map(CloseOutcome::label),
        Some("tx-relay: id requested twice")
    );
}

/// Applies `session`'s pool calls as its routine does, up to and including
/// the first result that `last` picks.
async fn apply_calls(session: &mut Session, last: fn(&PoolResult) -> bool) {
    while let Some(result) = session.routine.calls.next().await {
        let done = last(&result);
        session.routine.pool_result(result);
        session.routine.after_step();
        if done {
            return;
        }
    }
    panic!("the routine ran out of calls");
}

/// A peer's address can join or leave `network.unconditional_peers` while
/// its session runs, as a pinned name's joins once a connection proves the
/// name's node ID. A body keeps the exemption its supplier had when it
/// arrived. One that arrived while the address was listed is never charged,
/// even if the address leaves while the body decodes, so the rejection that
/// bans an ordinary supplier leaves the peer connected. One that arrived
/// while the address was not listed is charged, even if the address joins.
#[test]
fn a_body_keeps_the_exemption_its_supplier_had_when_it_arrived() {
    // The runtime has one blocking thread, so holding it holds a decode.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .expect("a test runtime builds");
    runtime.block_on(async {
        for listed in [false, true] {
            let mut pool = transactions(2);
            let supplied = pool.pop().expect("two transactions").transaction;
            let (id, size) = (
                supplied.id(),
                u32::try_from(supplied.size()).expect("a test body is small"),
            );
            let (handle, mut inbox) = pool_port();
            publish(&inbox, vec![Change::Added(pool[0].transaction.id())], pool);
            let (mut wiring, _handed) = wiring(handle);
            let unconditional = toml::from_str::<crate::config::Config>(
                "unconditional_peers = ['a.example.com:8233']",
            )
            .expect("a valid config")
            .unconditional_peers;
            wiring.unconditional = unconditional.clone();
            let mut session = Session::open(&wiring);
            session
                .deliver(TxRelayMessage::Hello {
                    serves: 16,
                    max_tx_bytes: MAX_TX_BYTES,
                })
                .await;
            session
                .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
                .await;

            // The core grants the fetch.
            let grant = async {
                let Some(PoolCommand::Reserve { tx_id, reply, .. }) = inbox.next().await else {
                    panic!("the session reserves the id it was offered");
                };
                let reservation = inbox.grant(ReservationId(1), tx_id, CancellationToken::new());
                let _ = reply.send(Ok(reservation));
            };
            let reserved = apply_calls(&mut session, |result| {
                matches!(result, PoolResult::Reserved { .. })
            });
            tokio::time::timeout(
                Duration::from_secs(5),
                futures::future::join(reserved, grant),
            )
            .await
            .expect("the reservation is granted");

            // The address joins the list after the session opened.
            if listed {
                unconditional.set_resolved_ip(0, Some(peer_ip()));
            }

            // The body arrives while the blocking thread is held, so the routine
            // takes it and waits on its decode.
            let (release, held) = std::sync::mpsc::channel::<()>();
            let hold = tokio::task::spawn_blocking(move || held.recv());
            let body = supplied
                .transaction()
                .zcash_serialize_to_vec()
                .expect("a valid transaction serializes");
            let mut delivery = Box::pin(session.deliver(TxRelayMessage::Tx { id, body }));
            assert!(
                futures::poll!(&mut delivery).is_pending(),
                "the body waits on its decode"
            );

            // While the body decodes, the address leaves the list if it was on
            // it and joins if it was not. It stays that way through the verdict.
            unconditional.set_resolved_ip(0, (!listed).then(peer_ip));
            drop(release);
            delivery.await;
            let _ = hold.await;

            // The core rejects the body with the charge that bans its supplier.
            let reject = async {
                let Some(PoolCommand::Submit { reply, .. }) = inbox.next().await else {
                    panic!("the session submits the body");
                };
                let _ = reply.send(PortVerdict::Rejected(Rejection {
                    scope: RejectionScope::Uncached,
                    charge: Charge::Ban,
                    tip: block::Height(0),
                    detail: Arc::new(std::io::Error::other("an invalid transaction")),
                }));
            };
            let decided = apply_calls(&mut session, |result| {
                matches!(result, PoolResult::Verdict { .. })
            });
            tokio::time::timeout(
                Duration::from_secs(5),
                futures::future::join(decided, reject),
            )
            .await
            .expect("the verdict arrives");

            let cause = session.cause.get().map(CloseOutcome::label);
            if listed {
                assert_eq!(cause, None, "an unconditional supplier is never charged");
            } else {
                assert_eq!(cause, Some("tx-relay: banned transaction"));
            }
        }
    });
}

#[tokio::test(start_paused = true)]
async fn session_demand_waits_for_the_peers_park_to_end() {
    use crate::zakura::tx_relay::{machine::PARK_COOLDOWN, wire::ZAKURA_CAP_TX_RELAY};

    let (handle, _inbox) = pool_port();
    let (wiring, _handed) = wiring(handle);
    let mut peer_key = blake2b_simd::Params::new();
    peer_key.hash_length(8);
    let service = TxRelayService {
        wiring,
        peer_key,
        coordinator: None,
    };
    let (peer, conn_id) = connection();
    let demand = |id| {
        service.session_demand(
            conn_id,
            id,
            ZAKURA_CAP_TX_RELAY,
            ServicePeerDirection::Outbound,
        )
    };
    service
        .wiring
        .node
        .lock()
        .expect("never poisoned")
        .shared
        .reactor
        .stalled(service.peer_key(&peer), Time::ZERO);

    let until = service.wiring.base + PARK_COOLDOWN;
    tokio::time::advance(REOPEN_GAP).await;
    assert!(matches!(demand(&peer), SessionDemand::RetryAt(at) if at == until));
    let other = ZakuraPeerId::new(vec![2; 32]).expect("a valid id");
    assert!(matches!(demand(&other), SessionDemand::OpenNow));

    tokio::time::advance(PARK_COOLDOWN - REOPEN_GAP).await;
    assert!(matches!(demand(&peer), SessionDemand::OpenNow));
}

/// A connection whose last session ended stays owned through the
/// transport's reopen backoff, so discovery cannot retire it before the
/// session reopens, and stops being owned after it.
#[test]
fn a_connection_stays_owned_through_the_reopen_gap() {
    let owned = Owned::default();
    let connection = (ZakuraPeerId::new(vec![1; 32]).expect("a valid id"), 1);
    owned
        .lock()
        .expect("never poisoned")
        .entry(connection.clone())
        .or_default()
        .sessions = 1;
    let ended = Instant::now();
    disown(&owned, &connection, ended);
    let owned = owned.lock().expect("never poisoned");
    let ownership = &owned[&connection];
    assert!(ownership.claims(ended + Duration::from_secs(8)));
    assert!(!ownership.claims(ended + REOPEN_GAP));
}

/// `Have` frames queued on the data stream reach the machine as one `Have`,
/// so a peer that sends one-entry frames costs one lock step per queued
/// run. The frame after them is still handled, after them: here a body
/// nobody asked for, which closes the peer only once all three ids are
/// taken.
#[tokio::test]
async fn queued_have_frames_reach_the_machine_as_one() {
    let (handle, inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring(handle);
    let mut session = Session::open(&wiring);
    session
        .deliver(TxRelayMessage::Hello {
            serves: 16,
            max_tx_bytes: MAX_TX_BYTES,
        })
        .await;

    let announced = transactions(4);
    let frame = |message: &TxRelayMessage| encode_frame(message).expect("a valid frame");
    let have = |tx: &VerifiedUnminedTx| {
        let size = u32::try_from(tx.transaction.size()).expect("a test body is small");
        frame(&TxRelayMessage::Have(vec![(
            tx.transaction.id(),
            size,
            tx.miner_fee,
        )]))
    };
    let (send, mut data) = framed_channel(8);
    for tx in &announced[1..3] {
        send.try_send(have(tx)).expect("the queue has room");
    }
    let unrequested = TxRelayMessage::Tx {
        id: announced[3].transaction.id(),
        body: vec![0],
    };
    send.try_send(frame(&unrequested))
        .expect("the queue has room");

    let open = session
        .routine
        .data_frame(have(&announced[0]), &mut data)
        .await;
    assert!(open, "every frame decodes");
    assert!(data.try_recv().is_err(), "every queued frame is taken");
    assert_eq!(
        session.routine.calls.len(),
        3,
        "each announced id is reserved"
    );
    assert_eq!(
        session.cause.get(),
        Some(fault(CloseRow::RELAY_CLOSE_9)),
        "the unrequested body closes the peer"
    );
}

/// A session announces each transaction with the size and the fee of the
/// transaction its pool holds.
#[tokio::test]
async fn a_session_announces_each_fee() {
    // The vectors all pay one fee, so give each its own.
    let pool: Vec<VerifiedUnminedTx> = transactions(3)
        .into_iter()
        .zip(1..)
        .map(|(mut tx, n)| {
            tx.miner_fee = Amount::try_from(1_000_000 + n).expect("a valid test fee");
            tx
        })
        .collect();
    let mut expected: Vec<_> = pool
        .iter()
        .map(|tx| {
            let size = u32::try_from(tx.transaction.size()).expect("a test body is small");
            (tx.transaction.id(), size, tx.miner_fee)
        })
        .collect();
    let (handle, inbox) = pool_port();
    publish(
        &inbox,
        expected.iter().map(|(id, ..)| Change::Added(*id)).collect(),
        pool,
    );
    let (wiring, _handed) = wiring(handle);
    let mut session = Session::open(&wiring);
    session
        .deliver(TxRelayMessage::Hello {
            serves: 16,
            max_tx_bytes: MAX_TX_BYTES,
        })
        .await;

    let sent = message(session.data.try_recv().expect("the session announces"));
    let TxRelayMessage::Have(mut entries) = sent else {
        panic!("expected a Have, got {sent:?}");
    };
    entries.sort_by_key(|(id, ..)| id.mined_id());
    expected.sort_by_key(|(id, ..)| id.mined_id());
    assert_eq!(entries, expected);
}

/// The `Hello` every test peer sends.
fn hello() -> TxRelayMessage {
    TxRelayMessage::Hello {
        serves: 16,
        max_tx_bytes: MAX_TX_BYTES,
    }
}

/// The bytes `memory_pool`'s `Consumer::Tx` leases.
fn tx_leased(memory_pool: &MemoryPool) -> u64 {
    memory_pool.snapshot().consumers[Consumer::Tx.index()].leased
}

/// Answers the core's next reservation with `answer` while `session` applies
/// its pool calls up to the reservation's result, after checking that the
/// reservation is for a relayed fetch of `tx_id`. Commands before it that
/// need no answer are passed over.
async fn answer_reserve(
    session: &mut Session,
    inbox: &mut PoolInbox,
    tx_id: UnminedTxId,
    answer: Result<Reservation, PortUnreserved>,
) {
    let core = async {
        loop {
            match inbox.next().await {
                Some(PoolCommand::Reserve {
                    tx_id: asked,
                    relayed,
                    reply,
                }) => {
                    assert_eq!((asked, relayed), (tx_id, true));
                    let _ = reply.send(answer);
                    return;
                }
                Some(_) => {}
                None => panic!("the fetch asks the core for a reservation"),
            }
        }
    };
    let reserved = apply_calls(session, |r| matches!(r, PoolResult::Reserved { .. }));
    tokio::time::timeout(
        Duration::from_secs(5),
        futures::future::join(reserved, core),
    )
    .await
    .expect("the reservation's answer comes back promptly");
}

/// Grants `session`'s fetch of `tx_id` as reservation `n`, as the core grants
/// a relayed fetch, and returns the core's hold on the fetch's memory lease.
async fn grant(
    session: &mut Session,
    inbox: &mut PoolInbox,
    tx_id: UnminedTxId,
    n: u64,
) -> TxLeaseHold {
    let (reservation, hold) =
        inbox.grant_relayed(ReservationId(n), tx_id, CancellationToken::new());
    answer_reserve(session, inbox, tx_id, Ok(reservation)).await;
    hold
}

/// The core's next command, past the failed fetches it needs not answer.
async fn next_command(inbox: &mut PoolInbox) -> PoolCommand {
    loop {
        let command = tokio::time::timeout(Duration::from_secs(5), inbox.next())
            .await
            .expect("the core hears from the session promptly")
            .expect("the port stays open");
        if !matches!(command, PoolCommand::FetchFailed(_)) {
            return command;
        }
    }
}

/// Applies `session`'s pool calls up to the end of a fetch's memory lease.
async fn lease_ended(session: &mut Session) {
    tokio::time::timeout(
        Duration::from_secs(5),
        apply_calls(session, |r| matches!(r, PoolResult::TxLeaseEnded { .. })),
    )
    .await
    .expect("the lease's end reaches the routine promptly");
}

/// The wire bytes of `tx`.
fn wire(tx: &UnminedTx) -> Vec<u8> {
    tx.transaction()
        .zcash_serialize_to_vec()
        .expect("a valid transaction serializes")
}

/// `02 §7` item 7, `mem-7`:
/// - A fetch leases nothing before its body arrives, to reserve or to ask.
/// - The body leases its bytes as it arrives, and the lease grows to the
///   decoded size before the core holds the body. The lease stays until the
///   core ends it.
#[tokio::test]
async fn a_body_holds_its_tx_lease_from_arrival_until_the_core_ends_it() {
    let tx = transactions(1).remove(0).transaction;
    let (id, size) = (tx.id(), u32::try_from(tx.size()).expect("fits u32"));
    let decoded = tx.transaction().retained_memory_size_bytes();
    let memory_pool = crate::zakura::tx_relay::test_memory_pool();
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
    let mut session = Session::open(&wiring);
    session.deliver(hello()).await;

    session
        .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
        .await;
    let hold = grant(&mut session, &mut inbox, id, 1).await;
    assert!(
        session.routine.machine.state.requests.contains_key(&id),
        "the fetch asked for its body"
    );
    assert_eq!(tx_leased(&memory_pool), 0, "the fetch leases nothing");

    session
        .deliver(TxRelayMessage::Tx {
            id,
            body: wire(&tx),
        })
        .await;
    let submitted = next_command(&mut inbox).await;
    let PoolCommand::Submit { reservation, .. } = &submitted else {
        panic!("the body is submitted");
    };
    assert_eq!(reservation.tx_lease_bytes(), Some(decoded));
    assert_eq!(tx_leased(&memory_pool), decoded);

    // The core ends the lease, and the lease goes back.
    drop(hold);
    lease_ended(&mut session).await;
    assert_eq!(tx_leased(&memory_pool), 0);
}

/// Records the sizes `Consumer::Tx`'s leases take, in order.
#[derive(Debug, Default)]
struct TxLeaseSizes(std::sync::Mutex<Vec<u64>>);

impl crate::zakura::memory::PoolObserver for TxLeaseSizes {
    fn observe(&self, event: crate::zakura::memory::PoolEvent) {
        use crate::zakura::memory::PoolEvent;
        let bytes = match event {
            PoolEvent::Granted {
                consumer: Consumer::Tx,
                bytes,
                ..
            } => bytes,
            PoolEvent::Resized {
                consumer: Consumer::Tx,
                new_bytes,
                ..
            } => new_bytes,
            _ => return,
        };
        self.0.lock().expect("unpoisoned").push(bytes);
    }
}

/// `mem-7`, F-1156: a decoded body can hold several times its wire bytes,
/// so its lease funds the wire bytes and the most they can decode to before
/// the body decodes, and settles at the decoded size before the core holds
/// the body. The core
/// learns the lease's size with the submission. A `Consumer::Tx` whose own
/// cap has no room for that much drops the body unread, which charges no
/// one and marks `Consumer::Tx` waiting for nothing. The dropped body's
/// lease returns its bytes at once.
#[tokio::test]
async fn a_body_leases_its_decoded_bytes_before_it_decodes() {
    use crate::zakura::memory::{ConsumerSpec, PoolConfig};

    let tx = transactions(1).remove(0).transaction;
    let (id, size) = (tx.id(), u32::try_from(tx.size()).expect("fits u32"));
    let decoded = tx.transaction().retained_memory_size_bytes();
    let bound = zakura_chain::transaction::Transaction::max_retained_memory_size_bytes(size.into());
    assert!(
        u64::from(size) < decoded && decoded <= bound,
        "a decoded body outgrows its wire bytes and stays within its bound"
    );
    // The frame and the decoded body exist together until the decode ends.
    let bound = u64::from(size) + bound;

    for room in [true, false] {
        let cap = bound;
        let sizes = Arc::new(TxLeaseSizes::default());
        let memory_pool = MemoryPool::new(
            PoolConfig::new(cap, 0).with_consumer(Consumer::Tx, ConsumerSpec::bulk(cap, cap, 1)),
        )
        .with_observer(Some(sizes.clone()));
        let (handle, mut inbox) = pool_port();
        publish(&inbox, Vec::new(), Vec::new());
        let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
        let mut session = Session::open(&wiring);
        session.deliver(hello()).await;
        session
            .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
            .await;
        let _hold = grant(&mut session, &mut inbox, id, 1).await;

        // A competing lease can fill the pool after GetTxs.
        let competing = (!room).then(|| memory_pool.try_acquire(Consumer::Tx, None, 1).unwrap());
        session
            .deliver(TxRelayMessage::Tx {
                id,
                body: wire(&tx),
            })
            .await;
        let command = next_command(&mut inbox).await;
        if room {
            let PoolCommand::Submit { reservation, .. } = command else {
                panic!("the leased body is submitted");
            };
            assert_eq!(reservation.tx_lease_bytes(), Some(decoded));
            assert_eq!(tx_leased(&memory_pool), decoded);
            assert_eq!(
                *sizes.0.lock().expect("unpoisoned"),
                vec![bound, decoded],
                "the lease funds the decode, then settles at the decoded size"
            );
            assert_eq!(
                wiring.peer_tx.lock().held.get(&PeerKey(1)).copied(),
                Some(decoded),
                "the peer's charge settles with the lease"
            );
        } else {
            assert!(
                matches!(command, PoolCommand::Released(ReservationId(1))),
                "the body is dropped with its reservation"
            );
            drop(competing);
            assert_eq!(session.cause.get(), None, "a full pool charges no one");
            assert!(
                !memory_pool.snapshot().consumers[Consumer::Tx.index()].waiting,
                "its own cap marks `Consumer::Tx` waiting for nothing"
            );
            assert_eq!(
                tx_leased(&memory_pool),
                0,
                "the dropped body's lease returns its bytes"
            );
        }
    }
}

#[tokio::test]
async fn relay_advertises_the_local_limit_and_skips_oversized_offers() {
    let tx = transactions(1).remove(0).transaction;
    let id = tx.id();
    let (handle, mut inbox) = zakura_node_services::mempool::port::pool_port_with_limit(320_000);
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring_with(handle, super::super::test_memory_pool());
    let mut session = Session::open(&wiring);
    assert!(matches!(
        message(session.state.try_recv().unwrap()),
        TxRelayMessage::Hello {
            max_tx_bytes: 320_000,
            ..
        }
    ));
    session
        .deliver(TxRelayMessage::Have(vec![(id, 320_001, Amount::zero())]))
        .await;
    session.deliver(hello()).await;
    session
        .deliver(TxRelayMessage::Have(vec![(id, 320_001, Amount::zero())]))
        .await;
    assert!(session.routine.machine.state.reserving.is_empty());
    session
        .deliver(TxRelayMessage::Have(vec![(id, 320_000, Amount::zero())]))
        .await;
    let _hold = grant(&mut session, &mut inbox, id, 1).await;
    assert_eq!(session.routine.machine.state.requests[&id].size, 320_000);
}

#[tokio::test(start_paused = true)]
async fn a_full_tx_budget_defers_the_offer_before_get_txs() {
    let tx = transactions(1).remove(0).transaction;
    let (id, size) = (tx.id(), u32::try_from(tx.size()).unwrap());
    let memory_pool = super::super::test_memory_pool();
    let cap = memory_pool.snapshot().consumers[Consumer::Tx.index()].cap;
    let busy = memory_pool
        .try_acquire(Consumer::Tx, None, cap - body_lease(size) + 1)
        .unwrap();
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
    let mut session = Session::open(&wiring);
    session.deliver(hello()).await;
    session
        .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
        .await;
    let _hold = grant(&mut session, &mut inbox, id, 1).await;
    assert!(matches!(
        next_command(&mut inbox).await,
        PoolCommand::Released(ReservationId(1))
    ));
    assert!(session.routine.machine.state.requests.is_empty());
    assert!(session.routine.machine.state.reserving.is_empty());
    assert!(!memory_pool.snapshot().consumers[Consumer::Tx.index()].waiting);
    drop(busy);
    tokio::time::advance(Duration::from_secs(10)).await;
    session.routine.tick();
    let _retry = grant(&mut session, &mut inbox, id, 2).await;
    assert_eq!(session.routine.reserved_for(id), Some(ReservationId(2)));
    assert_eq!(tx_leased(&memory_pool), 0);
}

/// F-901: a peer that withholds the bodies it announced holds no memory.
/// Eight peers, each under its own identity, are asked for a body of the
/// largest size the protocol allows. Together their bodies would fill the
/// `Consumer::Tx` cap. Half answer `NotFound` and half never answer.
/// `Consumer::Tx` holds nothing for them, and a ninth peer's body still
/// leases its bytes and is admitted.
#[tokio::test]
async fn peers_that_withhold_bodies_hold_no_tx_memory() {
    use crate::zakura::memory::{ConsumerSpec, PoolConfig};

    let mut txs = transactions(9);
    let honest = txs.pop().expect("nine transactions").transaction;
    let cap = 8 * u64::from(MAX_TX_BYTES);
    let memory_pool = MemoryPool::new(
        PoolConfig::new(cap, 0).with_consumer(Consumer::Tx, ConsumerSpec::bulk(cap, cap, 1)),
    );
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
    let peer = |n: u8| {
        let id = ZakuraPeerId::new(vec![n; 32]).expect("a valid id");
        Session::open_as(&wiring, PeerKey(n.into()), (id, n.into()))
    };

    let mut withholding = Vec::new();
    let mut holds = Vec::new();
    for (n, tx) in (1..).zip(&txs) {
        let id = tx.transaction.id();
        let mut session = peer(n);
        session.deliver(hello()).await;
        session
            .deliver(TxRelayMessage::Have(vec![(
                id,
                MAX_TX_BYTES,
                Amount::zero(),
            )]))
            .await;
        holds.push(grant(&mut session, &mut inbox, id, n.into()).await);
        assert!(
            session.routine.machine.state.requests.contains_key(&id),
            "the fetch asked for its body"
        );
        if n % 2 == 0 {
            session.deliver(TxRelayMessage::NotFound(id)).await;
        }
        withholding.push(session);
    }
    assert_eq!(tx_leased(&memory_pool), 0, "withheld bodies hold nothing");
    assert!(
        withholding
            .iter()
            .all(|session| session.cause.get().is_none()),
        "withholding a body is no fault"
    );

    // The ninth peer's body leases its bytes and reaches the core.
    let (id, size) = (honest.id(), u32::try_from(honest.size()).expect("fits u32"));
    let decoded = honest.transaction().retained_memory_size_bytes();
    let mut session = peer(9);
    session.deliver(hello()).await;
    session
        .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
        .await;
    let hold = grant(&mut session, &mut inbox, id, 9).await;
    session
        .deliver(TxRelayMessage::Tx {
            id,
            body: wire(&honest),
        })
        .await;
    let PoolCommand::Submit {
        reservation,
        transaction,
        reply,
    } = next_command(&mut inbox).await
    else {
        panic!("the honest peer's body reaches the core");
    };
    assert_eq!(transaction.id(), id);
    assert_eq!(reservation.tx_lease_bytes(), Some(decoded));
    assert_eq!(tx_leased(&memory_pool), decoded);

    // The core admits it and ends its lease.
    let _ = reply.send(PortVerdict::Admitted);
    drop((reservation, hold));
    lease_ended(&mut session).await;
    assert_eq!(session.cause.get(), None);
    assert_eq!(tx_leased(&memory_pool), 0);
}

/// `02 §6`: a peer that started cooling while its body was in flight has the
/// body dropped unread, even a body shorter than it announced, instead of
/// being closed. The body leases nothing, and its reservation goes back to
/// the core.
#[tokio::test]
async fn a_short_body_from_a_cooling_peer_is_dropped_unleased() {
    let tx = transactions(1).remove(0).transaction;
    let (id, size) = (tx.id(), u32::try_from(tx.size()).expect("fits u32"));
    let memory_pool = crate::zakura::tx_relay::test_memory_pool();
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
    let mut session = Session::open(&wiring);
    session.deliver(hello()).await;
    session
        .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
        .await;
    let _hold = grant(&mut session, &mut inbox, id, 1).await;

    // The peer starts cooling, then sends a 1-byte body.
    {
        let mut node = wiring.node.lock().expect("never poisoned");
        let now = session.routine.now();
        let _ = node.shared.reactor.record_invalid(PeerKey(1), now);
    }
    session
        .deliver(TxRelayMessage::Tx { id, body: vec![0] })
        .await;
    assert!(
        session.cause.get().is_none(),
        "a cooling peer's body is dropped, not faulted"
    );
    assert!(!session.routine.machine.state.requests.contains_key(&id));
    assert_eq!(
        tx_leased(&memory_pool),
        0,
        "the dropped body leases nothing"
    );
    assert!(matches!(
        next_command(&mut inbox).await,
        PoolCommand::Released(ReservationId(1))
    ));
}

/// F-901: a peer holds at most a quarter of the `Consumer::Tx` cap, and at
/// least one largest body's arrival lease, in the bodies it delivered. A body
/// past that is dropped unread with its reservation, and the peer is not
/// faulted. Its session claims nothing more until some of the peer's bytes
/// go back (F-1160), and claims again then. Another peer's body still leases
/// its bytes.
#[tokio::test]
async fn a_peer_holds_at_most_its_part_of_tx_memory() {
    let mut txs = transactions(3);
    let tx_a = txs.remove(0).transaction;
    let tx_b = txs.remove(0).transaction;
    let tx_c = txs.remove(0).transaction;
    let (id_a, size_a) = (tx_a.id(), u32::try_from(tx_a.size()).expect("fits u32"));
    let (id_b, size_b) = (tx_b.id(), u32::try_from(tx_b.size()).expect("fits u32"));
    let (id_c, size_c) = (tx_c.id(), u32::try_from(tx_c.size()).expect("fits u32"));
    let memory_pool = crate::zakura::tx_relay::test_memory_pool();
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, handed) = wiring_with(handle, memory_pool.clone());

    // The old session hands its outstanding lease to the reactor. Leave
    // less room than the replacement needs for the first arrival.
    let held = wiring.peer_tx.limit - body_lease(size_a) + 1;
    let mut old = Session::open(&wiring);
    let reservation = ReservationId(99);
    let lease = TxLease::take(&wiring, PeerKey(1), 1, held).unwrap();
    old.routine.tx_leases.insert(reservation, lease);
    old.routine.calls.push(Box::pin(
        async move { PoolResult::TxLeaseEnded { reservation } },
    ));
    old.routine.finish();
    let mut full = Session::open(&wiring);
    full.deliver(hello()).await;
    full.deliver(TxRelayMessage::Have(vec![(id_a, size_a, Amount::zero())]))
        .await;
    let _hold_a = grant(&mut full, &mut inbox, id_a, 1).await;
    full.deliver(TxRelayMessage::Tx {
        id: id_a,
        body: wire(&tx_a),
    })
    .await;
    assert_eq!(full.cause.get(), None, "the peer is not faulted");
    assert!(!full.routine.machine.state.requests.contains_key(&id_a));
    assert_eq!(tx_leased(&memory_pool), held);
    assert!(matches!(
        next_command(&mut inbox).await,
        PoolCommand::Released(ReservationId(1))
    ));

    // Its session claims nothing until some of its peer's bytes go back.
    assert!(full.routine.machine.part_full());
    let have_c = TxRelayMessage::Have(vec![(id_c, size_c, Amount::zero())]);
    full.deliver(have_c).await;
    let reserving = |session: &Session| session.routine.machine.state.reserving.contains_key(&id_c);
    assert!(!reserving(&full), "a full part claims nothing");
    // A smaller acquisition that the pool refuses must leave the pause intact.
    let rest = memory_pool
        .try_acquire(Consumer::Tx, None, memory_pool.available_for(Consumer::Tx))
        .unwrap();
    assert!(matches!(
        TxLease::take(&wiring, PeerKey(1), 1, 1),
        Err(Unfunded::OwnLimit)
    ));
    drop(rest);
    full.routine.tick();
    assert!(full.routine.machine.part_full());
    let reactor = tokio::spawn(run_reactor(
        wiring.node.clone(),
        wiring.pool.reader(),
        wiring.may_cool.clone(),
        wiring.base,
        handed,
    ));
    time::timeout(Duration::from_secs(5), async {
        loop {
            full.routine.wake.notified().await;
            if tx_leased(&memory_pool) == 0 {
                break;
            }
        }
    })
    .await
    .expect("the reactor wakes the replacement without another frame");
    reactor.abort();
    full.routine.tick();
    assert!(!full.routine.machine.part_full());
    assert!(reserving(&full), "it claims once its peer's part has room");

    // Peer 2 has a part of its own.
    let peer = ZakuraPeerId::new(vec![2; 32]).expect("a valid id");
    let mut other = Session::open_as(&wiring, PeerKey(2), (peer, 2));
    other.deliver(hello()).await;
    other
        .deliver(TxRelayMessage::Have(vec![(id_b, size_b, Amount::zero())]))
        .await;
    let _hold_b = grant(&mut other, &mut inbox, id_b, 2).await;
    other
        .deliver(TxRelayMessage::Tx {
            id: id_b,
            body: wire(&tx_b),
        })
        .await;
    let PoolCommand::Submit { reservation, .. } = next_command(&mut inbox).await else {
        panic!("the other peer's body is submitted");
    };
    let decoded = tx_b.transaction().retained_memory_size_bytes();
    assert_eq!(reservation.tx_lease_bytes(), Some(decoded));
    assert_eq!(tx_leased(&memory_pool), decoded);
}

/// Sessions on a real connection. The simulator has no local QUIC endpoint.
#[cfg(not(zakura_sim))]
mod real_connection {
    use super::*;
    use crate::zakura::{
        memory::ConnectionCredit, testkit::LocalEndpointFactory, ServicePeerDirection,
    };

    const CREDIT_ALPN: &[u8] = b"/zakura/test/tx-relay-credit/1";

    /// Accepts every connection on [`CREDIT_ALPN`], holds it open, and
    /// wakes `closed` once the other side closes it.
    struct WatchConnections {
        closed: Arc<Notify>,
    }

    impl zakura_quic::Acceptor for WatchConnections {
        fn admit(&self, _incoming: &zakura_quic::IncomingInfo) -> zakura_quic::Admit {
            zakura_quic::Admit::Accept
        }

        fn alpns(&self) -> Vec<Vec<u8>> {
            vec![CREDIT_ALPN.to_vec()]
        }

        fn handle(&self, connection: zakura_quic::Conn) -> futures::future::BoxFuture<'static, ()> {
            let closed = self.closed.clone();
            Box::pin(async move {
                connection.closed().await;
                closed.notify_one();
            })
        }
    }

    /// The next frame the session sends on `stream`.
    async fn next_frame(stream: &mut FramedRecv) -> TxRelayMessage {
        let frame = tokio::time::timeout(Duration::from_secs(5), stream.recv())
            .await
            .expect("the session sends promptly")
            .expect("the session's stream is open");
        decode_frame(&frame).expect("the session encodes valid frames")
    }

    /// 4983301603: a fetch holds nothing of its connection. A fetch adds no
    /// receive credit: its body rides on the connection's base. A session
    /// that ends while the core verifies its peer's body leaves the
    /// connection free to close before the core decides the body.
    #[tokio::test]
    async fn a_session_that_ends_leaves_its_connection_free_to_close() -> Result<(), crate::BoxError>
    {
        let tx = transactions(1).remove(0).transaction;
        let (id, size) = (tx.id(), u32::try_from(tx.size()).expect("fits u32"));

        let closed = Arc::new(Notify::new());
        let server = LocalEndpointFactory::new().endpoint(93401).await?;
        let client = LocalEndpointFactory::new().endpoint(93402).await?;
        server.serve(WatchConnections {
            closed: closed.clone(),
        })?;
        let conn = tokio::time::timeout(
            Duration::from_secs(5),
            client.connect(
                LocalEndpointFactory::node_addr(&server).await,
                &[CREDIT_ALPN],
            ),
        )
        .await??;
        let base = 1024 * 1024;
        let credit = ConnectionCredit::new_quic(connection().1, conn, base, base, base);

        // The node's service takes a session on the connection, as the
        // transport hands it over.
        let memory_pool = crate::zakura::tx_relay::test_memory_pool();
        let (handle, mut inbox) = pool_port();
        publish(&inbox, Vec::new(), Vec::new());
        let (wiring, mut handed) = wiring_with(handle, memory_pool.clone());
        let mut peer_key = blake2b_simd::Params::new();
        peer_key.hash_length(8);
        let service = TxRelayService {
            wiring,
            peer_key,
            coordinator: None,
        };
        let (to_data, data_recv) = framed_channel(8);
        let (data_send, from_data) = framed_channel(8);
        let (to_state, state_recv) = framed_channel(8);
        let (state_send, mut from_state) = framed_channel(8);
        let cancel = CancellationToken::new();
        let streams = HashMap::from([
            (TX_RELAY_DATA_KIND, (data_recv, data_send)),
            (TX_RELAY_STATE_KIND, (state_recv, state_send)),
        ]);
        let (peer_id, conn_id) = connection();
        let peer = Peer::new_with_conn_id_and_direction(
            conn_id,
            peer_id,
            Some(peer_ip()),
            0,
            ServicePeerDirection::Outbound,
            streams,
            cancel.clone(),
        )
        .with_connection_credit(Some(credit.clone()));
        service.add_peer(peer);

        // The peer announces a body, and the core grants its fetch.
        let send = |stream: &FramedSend, message: &TxRelayMessage| {
            stream
                .try_send(encode_frame(message).expect("a valid frame"))
                .expect("the queue has room");
        };
        send(&to_state, &hello());
        send(
            &to_data,
            &TxRelayMessage::Have(vec![(id, size, Amount::zero())]),
        );
        let PoolCommand::Reserve { tx_id, reply, .. } = next_command(&mut inbox).await else {
            panic!("the session reserves the id it was offered");
        };
        let (reservation, hold) =
            inbox.grant_relayed(ReservationId(1), tx_id, CancellationToken::new());
        let _ = reply.send(Ok(reservation));
        while next_frame(&mut from_state).await != TxRelayMessage::GetTxs(id) {}
        assert_eq!(credit.receive_window(), base, "the fetch adds no credit");

        // The body arrives, and the core holds it while it verifies.
        send(
            &to_data,
            &TxRelayMessage::Tx {
                id,
                body: wire(&tx),
            },
        );
        let submitted = next_command(&mut inbox).await;
        assert!(matches!(submitted, PoolCommand::Submit { .. }));
        assert!(tx_leased(&memory_pool) > 0, "the body is leased");

        // The session ends and hands the reactor its lease. The transport
        // lets go of the connection.
        cancel.cancel();
        let handoff = tokio::time::timeout(Duration::from_secs(5), handed.recv())
            .await
            .expect("the session ends promptly")
            .expect("the service holds the handoff");
        drop((credit, service, from_data));
        tokio::time::timeout(Duration::from_secs(5), closed.notified())
            .await
            .expect("nothing the session left holds the connection open");
        assert!(
            tx_leased(&memory_pool) > 0,
            "the core has not decided the body"
        );

        drop((submitted, hold, handoff));
        Ok(())
    }
}

/// A queued decode owns the body even after shutdown drops its session.
#[test]
fn a_queued_decode_keeps_its_lease_after_session_shutdown() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let memory_pool = crate::zakura::tx_relay::test_memory_pool();
    runtime.block_on(async {
        let tx = transactions(1).remove(0).transaction;
        let (id, size) = (tx.id(), u32::try_from(tx.size()).unwrap());
        let (handle, mut inbox) = pool_port();
        publish(&inbox, Vec::new(), Vec::new());
        let (wiring, _handed) = wiring_with(handle, memory_pool.clone());
        let mut session = Session::open(&wiring);
        session.deliver(hello()).await;
        session
            .deliver(TxRelayMessage::Have(vec![(id, size, Amount::zero())]))
            .await;
        let _hold = grant(&mut session, &mut inbox, id, 1).await;

        // Occupy the only blocking thread so the decoder cannot finish first.
        let (release, wait) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || wait.recv());
        let mut delivery = Box::pin(session.deliver(TxRelayMessage::Tx {
            id,
            body: wire(&tx),
        }));
        assert!(futures::poll!(&mut delivery).is_pending());
        drop(delivery);
        drop(session);
        assert_eq!(tx_leased(&memory_pool), body_lease(size));
        release.send(()).unwrap();
        blocker.await.unwrap().unwrap();
    });
    drop(runtime);
    assert_eq!(tx_leased(&memory_pool), 0);
}

#[tokio::test]
async fn idle_session_releases_snapshot_and_reads_the_next_publication() {
    let mut serving = Serving::new(1).await;
    let pool = &serving.wiring.pool;
    let snapshot = pool.snapshot().unwrap();
    assert_eq!(Arc::strong_count(&snapshot), 2);
    let id = serving.ids[0];
    drop(snapshot);
    publish(
        &serving._inbox,
        vec![Change::Removed {
            id,
            reason: RemovalReason::Evicted,
        }],
        vec![],
    );
    let view = serving.session.routine.current_view();
    assert!(!view.holds(&id));
    assert!(Arc::ptr_eq(&view.0, &pool.snapshot().unwrap()));
}

#[test]
fn a_freed_id_wakes_possible_holders_and_a_freed_slot_wakes_the_first_in_line() {
    use crate::zakura::tx_relay::machine::wanted::Admission::Closed;

    let mut shared = Shared::new(RelayConfig {
        fan_out: ZakuraTxRelayConfig::default().fan_out(),
        short_id_key: 7,
    });
    let id = transactions(1)[0].transaction.id();
    let first = SessionId(1);
    let other = SessionId(2);
    let alias = SessionId(65);
    let now = Duration::ZERO;
    let generation = shared.wanted.hold(id, first, now);
    shared.wanted.hold(id, alias, now);
    shared.wanted.unhold(id, generation);
    let marks = Marks::of(&shared);
    shared.wanted.claim(id, generation, first);
    assert!(
        !marks.take_wakes(&mut shared).any(),
        "a claim frees nothing"
    );
    let marks = Marks::of(&shared);
    shared.wanted.release(id, generation, first, now, false);
    let wakes = marks.take_wakes(&mut shared);
    assert!(wakes.wakes(first, true));
    assert!(wakes.wakes(alias, true));
    assert!(!wakes.wakes(alias, false), "it holds nothing now");
    assert!(!wakes.wakes(other, true));
    assert!(shared.wanted.decide(id, generation));
    let quiet = Marks::of(&shared).take_wakes(&mut shared);
    assert!(
        !quiet.any() && quiet.called.is_empty(),
        "nor does a decision"
    );

    // Two sessions wait for room in the full pool.
    shared.wanted.no_room(now, None);
    for session in [first, other] {
        assert_eq!(shared.wanted.admission(session, now), Closed);
    }
    let marks = Marks::of(&shared);
    shared.wanted.room();
    let wakes = marks.take_wakes(&mut shared);
    assert!(!wakes.any(), "a freed slot changes no id");
    assert_eq!(wakes.called, vec![first]);
}

/// A session outside the fan-out window reads the pool late, so the end of
/// one inside it wakes the session that takes its place.
#[tokio::test]
async fn a_session_that_enters_the_window_is_woken_to_read_the_pool() {
    let (handle, inbox) = pool_port();
    publish(&inbox, vec![], vec![]);
    let (wiring, _handed) = wiring(handle);
    let window = ZakuraTxRelayConfig::default().advert_window_small_tx;
    let mut sessions: Vec<Session> = (0..=window)
        .map(|n| {
            let key = u8::try_from(n).expect("a small window");
            let peer = ZakuraPeerId::new(vec![key; 32]).expect("a valid id");
            Session::open_as(&wiring, PeerKey(u64::from(key)), (peer, 1))
        })
        .collect();
    let reads_late = |session: &Session| !session.routine.machine.reads_from().is_zero();
    for session in &mut sessions {
        session.routine.tick();
    }
    let late = sessions
        .iter()
        .position(reads_late)
        .expect("one is outside");
    let mut late = sessions.remove(late);
    assert!(!sessions.iter().any(reads_late), "the others are inside");
    let _ = late.routine.wake.notified().now_or_never();
    assert!(late.routine.wake.notified().now_or_never().is_none());

    sessions.remove(0).routine.finish();
    assert!(late.routine.wake.notified().now_or_never().is_some());
    late.routine.tick();
    assert!(!reads_late(&late));
}

/// Exercise the real relay routines and coordinator with a synthetic pool.
/// This measures relay capacity. The live Bonsai probe measures verification.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "runs the private 79-session soak for one minute"]
async fn private_mesh_coordinator_load() {
    use zakura_chain::{transaction::LockTime, transparent};
    const PEERS: u32 = 79;
    const ROUNDS: u32 = 900;
    let (handle, mut inbox) = pool_port();
    publish(&inbox, Vec::new(), Vec::new());
    let (wiring, _handed) = wiring(handle);
    {
        let mut node = wiring.node.lock().unwrap();
        node.shared.fan_out.window_small = 10;
        node.shared.fan_out.window_full = 8;
    }
    let (incoming, receiver) = mpsc::channel(128);
    let actor = tokio::spawn(coordinate(receiver));
    let mut clients = tokio::task::JoinSet::new();
    let start = tokio::time::Instant::now() + Duration::from_secs(1);
    for n in 1..=PEERS {
        let connection = (ZakuraPeerId::new(vec![n as u8; 32]).unwrap(), 1);
        let session = Session::open_as(&wiring, PeerKey(u64::from(n)), connection);
        let (data, d) = framed_channel(32);
        let (state, s) = framed_channel(32);
        incoming.send((session.routine, d, s)).await.unwrap();
        clients.spawn(async move {
            let mut outgoing = session.state;
            let mut adverts = session.data;
            let _other = session._reports;
            tokio::spawn(async move { while adverts.recv().await.is_some() {} });
            state.send(encode_frame(&hello()).unwrap()).await.unwrap();
            for i in 0..ROUNDS {
                tokio::time::sleep_until(start + Duration::from_secs_f64(f64::from(i) / 15.0))
                    .await;
                let mut pending: HashMap<UnminedTxId, Vec<u8>> = HashMap::default();
                let mut entries = Vec::new();
                for j in 0..4 {
                    let tx = UnminedTx::from(Transaction::V1 {
                        inputs: Vec::new(),
                        outputs: vec![transparent::Output {
                            value: Amount::zero(),
                            lock_script: transparent::Script::new(&vec![0; 7969]),
                        }],
                        lock_time: LockTime::Height(block::Height(n * 10000 + i * 4 + j)),
                    });
                    entries.push((tx.id(), tx.size() as u32, Amount::zero()));
                    pending.insert(tx.id(), wire(&tx));
                }
                data.send(encode_frame(&TxRelayMessage::Have(entries)).unwrap())
                    .await
                    .unwrap();
                while !pending.is_empty() {
                    let TxRelayMessage::GetTxs(id) = message(outgoing.recv().await.unwrap()) else {
                        continue;
                    };
                    let body = pending.remove(&id).unwrap();
                    if i % 25 == 0 && pending.is_empty() {
                        state
                            .send(encode_frame(&TxRelayMessage::NotFound(id)).unwrap())
                            .await
                            .unwrap();
                    } else {
                        data.send(encode_frame(&TxRelayMessage::Tx { id, body }).unwrap())
                            .await
                            .unwrap();
                    }
                }
            }
            (data, state, outgoing, _other)
        });
    }
    drop(incoming);
    let mut holds: HashMap<ReservationId, TxLeaseHold> = HashMap::default();
    let mut admitted = std::collections::VecDeque::<VerifiedUnminedTx>::new();
    let mut changes = Vec::new();
    let mut verdicts = Vec::new();
    let mut asked = 0;
    let mut accepted = 0;
    let mut missed = 0;
    tokio::time::timeout(Duration::from_secs(85), async {
        while accepted + missed < PEERS * ROUNDS * 4 {
            match inbox.next().await.unwrap() {
                PoolCommand::Reserve { tx_id, reply, .. } => {
                    asked += 1;
                    let (res, hold) =
                        inbox.grant_relayed(ReservationId(asked), tx_id, CancellationToken::new());
                    holds.insert(res.id(), hold);
                    reply.send(Ok(res)).unwrap();
                }
                PoolCommand::Submit {
                    reservation,
                    transaction,
                    reply,
                } => {
                    holds.remove(&reservation.id()).unwrap();
                    changes.push(Change::Added(transaction.id()));
                    admitted.push_back(
                        VerifiedUnminedTx::new(
                            transaction,
                            Amount::try_from(1_000_000).unwrap(),
                            0,
                            0,
                            Arc::new(Vec::new()),
                        )
                        .unwrap(),
                    );
                    verdicts.push(reply);
                    accepted += 1;
                }
                PoolCommand::FetchFailed(res) => {
                    holds.remove(&res.id()).unwrap();
                    missed += 1;
                }
                _ => {}
            }
            // The real pool publishes before answering. Without the new snapshot
            // the relay must assume a reset and ask for the transaction again.
            if verdicts.len() >= 128 || accepted + missed == PEERS * ROUNDS * 4 {
                while admitted.len() > 1024 {
                    changes.push(Change::Removed {
                        id: admitted.pop_front().unwrap().transaction.id(),
                        reason: RemovalReason::Mined,
                    });
                }
                publish(
                    &inbox,
                    std::mem::take(&mut changes),
                    admitted.iter().cloned().collect(),
                );
                for reply in verdicts.drain(..) {
                    reply.send(PortVerdict::Admitted).unwrap();
                }
            }
        }
    })
    .await
    .expect("all sessions made progress");
    let rate = f64::from(accepted) / start.elapsed().as_secs_f64();
    println!("79 sessions, {accepted} submitted, {missed} NotFound, {rate:.1} submissions/s");
    assert_eq!(missed, PEERS * ROUNDS / 25);
    assert!(rate >= 4500.0);
    while let Some(client) = clients.join_next().await {
        drop(client.unwrap());
    }
    tokio::time::timeout(Duration::from_secs(10), actor)
        .await
        .unwrap()
        .unwrap();
    assert!(wiring.node.lock().unwrap().sessions.is_empty());
}

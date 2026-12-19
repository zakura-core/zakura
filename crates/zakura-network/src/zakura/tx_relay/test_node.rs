//! Test nodes for `tx-relay`'s cluster tests: a real v2 node with the real
//! `tx-relay` service over a stand-in for the pool core.
//!
//! The stand-in core runs on the real pool port. It grants reservations,
//! admits or rejects every body it is handed as the test scripts, and
//! publishes what it holds.

use std::sync::{Arc, Weak};

use tokio::sync::Notify;
use zakura_chain::{
    amount::Amount,
    block,
    transaction::{Transaction, UnminedTxId, VerifiedUnminedTx},
};
use zakura_node_services::mempool::{
    port::{
        pool_port, ChainTip, Change, ChangeSeq, PoolCommand, PoolHandle, PoolInbox, PoolSnapshot,
        ReservationId, Unreserved, Verdict,
    },
    TransactionDependencies,
};
use zakura_rt::sync::{oneshot, CancellationToken, Mutex};

use super::{test_memory_pool as memory_pool, tx_relay_service, MayCool, TxRelaySessions};
use crate::{
    zakura::{
        memory::MemoryPool,
        testkit::{ZakuraTestNode, ZakuraTestNodeBuilder},
    },
    BoxError,
};

/// The stand-in core's state: what it holds, how it answers, and what it was
/// handed. Tests change it between steps.
pub(super) struct Held {
    pub(super) active: bool,
    pub(super) transactions: Vec<VerifiedUnminedTx>,
    /// The bodies submitted to it, in order.
    pub(super) received: Vec<UnminedTxId>,
    /// A weak handle on each decoded body submitted, in order, so a test
    /// can count who else still holds it.
    pub(super) bodies: Vec<Weak<Transaction>>,
    /// The answer to every reserve. `None` grants it.
    pub(super) refuse: Option<Unreserved>,
    /// The verdict for every body. Admitted ones join the pool.
    pub(super) verdict: Verdict,
    /// Changes waiting for the next publication.
    pub(super) pending: Vec<Change>,
    /// Holds every verdict, and the body's slot, until a change clears it:
    /// a pool slow to verify. The body is still taken and counted in
    /// `received` at once.
    pub(super) slow: bool,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            active: true,
            transactions: Vec::new(),
            received: Vec::new(),
            bodies: Vec::new(),
            refuse: None,
            verdict: Verdict::Admitted,
            pending: Vec::new(),
            slow: false,
        }
    }
}

/// A pool port with a stand-in core on it, the core's state, and the signal
/// that makes it publish its state again.
pub(super) struct TestPool {
    pub(super) handle: PoolHandle,
    pub(super) held: Arc<Mutex<Held>>,
    pub(super) republish: Arc<Notify>,
    /// Attaches a core started by [`Self::detached`].
    attach: Arc<Notify>,
}

impl TestPool {
    /// A port whose stand-in core starts with `held`.
    pub(super) fn new(held: Held) -> Self {
        let pool = Self::detached(held);
        pool.attach();
        pool
    }

    /// A port whose stand-in core starts with `held` only once
    /// [`Self::attach`] is called. Until then the port has no snapshot and
    /// its commands wait, as while the pool is still attaching.
    pub(super) fn detached(held: Held) -> Self {
        let (handle, inbox) = pool_port();
        let held = Arc::new(Mutex::new(held));
        let republish = Arc::new(Notify::new());
        let attach = Arc::new(Notify::new());
        tokio::spawn(fake_core(
            inbox,
            held.clone(),
            republish.clone(),
            attach.clone(),
        ));
        Self {
            handle,
            held,
            republish,
            attach,
        }
    }

    /// Lets a detached core start. A second call does nothing.
    pub(super) fn attach(&self) {
        self.attach.notify_one();
    }

    /// Changes the core's state with `change`, and publishes it after
    /// `changes`.
    pub(super) fn change(&self, change: impl FnOnce(&mut Held), changes: Vec<Change>) {
        change(&mut self.held.lock().expect("the test never poisons the lock"));
        self.held
            .lock()
            .expect("the test never poisons the lock")
            .pending
            .extend(changes);
        self.republish.notify_one();
    }

    /// The bodies submitted so far.
    pub(super) fn received(&self) -> Vec<UnminedTxId> {
        self.held
            .lock()
            .expect("the test never poisons the lock")
            .received
            .clone()
    }
}

/// A verdict a slow core holds: the reply, the verdict, and the body's
/// reservation and transaction.
type Parked = (
    oneshot::Sender<Verdict>,
    Verdict,
    zakura_node_services::mempool::port::Reservation,
    zakura_chain::transaction::UnminedTx,
);

/// Runs a stand-in core on `inbox` until every handle is gone, once
/// `attach` fires. It publishes again whenever `republish` fires.
async fn fake_core(
    mut inbox: PoolInbox,
    held: Arc<Mutex<Held>>,
    republish: Arc<Notify>,
    attach: Arc<Notify>,
) {
    attach.notified().await;
    let mut next_id = 0;
    let mut parked: Vec<Parked> = Vec::new();
    publish(&inbox, &held, Vec::new());
    loop {
        let command = tokio::select! {
            command = inbox.next() => command,
            () = republish.notified() => {
                let (changes, slow) = {
                    let mut held = held.lock().expect("the test never poisons the lock");
                    (std::mem::take(&mut held.pending), held.slow)
                };
                publish(&inbox, &held, changes);
                if !slow {
                    for (reply, verdict, reservation, transaction) in parked.drain(..) {
                        decide(&inbox, &held, reply, verdict, reservation, transaction);
                    }
                }
                continue;
            }
        };
        let Some(command) = command else {
            return;
        };
        match command {
            PoolCommand::Reserve { tx_id, reply, .. } => {
                let refuse = held
                    .lock()
                    .expect("the test never poisons the lock")
                    .refuse
                    .clone();
                if let Some(refused) = refuse {
                    let _ = reply.send(Err(refused));
                    continue;
                }
                next_id += 1;
                let reservation =
                    inbox.grant(ReservationId(next_id), tx_id, CancellationToken::new());
                let _ = reply.send(Ok(reservation));
            }
            PoolCommand::Submit {
                reservation,
                transaction,
                reply,
            } => {
                let (verdict, slow) = {
                    let mut held = held.lock().expect("the test never poisons the lock");
                    held.received.push(transaction.id());
                    held.bodies.push(Arc::downgrade(transaction.transaction()));
                    (held.verdict.clone(), held.slow)
                };
                if slow {
                    parked.push((reply, verdict, reservation, transaction));
                } else {
                    decide(&inbox, &held, reply, verdict, reservation, transaction);
                }
            }
            _ => {}
        }
    }
}

/// Answers one submission with `verdict`, and publishes the body if it is
/// admitted.
fn decide(
    inbox: &PoolInbox,
    held: &Mutex<Held>,
    reply: oneshot::Sender<Verdict>,
    verdict: Verdict,
    reservation: zakura_node_services::mempool::port::Reservation,
    transaction: zakura_chain::transaction::UnminedTx,
) {
    let id = transaction.id();
    let admitted = matches!(verdict, Verdict::Admitted);
    if admitted {
        // The stand-in does not verify: it pays the body a fee that passes
        // the mempool's fee check for any body up to the protocol's size.
        let verified = VerifiedUnminedTx::new(
            transaction,
            Amount::try_from(1_000_000_000).expect("a valid test fee"),
            0,
            0,
            Arc::new(Vec::new()),
        )
        .expect("the test fee pays for any body up to the protocol's size");
        held.lock()
            .expect("the test never poisons the lock")
            .transactions
            .push(verified);
    }
    drop(reservation);
    let _ = reply.send(verdict);
    if admitted {
        publish(inbox, held, vec![Change::Added(id)]);
    }
}

/// Publishes what the stand-in holds, after `changes`.
fn publish(inbox: &PoolInbox, held: &Mutex<Held>, changes: Vec<Change>) {
    let (active, transactions) = {
        let held = held.lock().expect("the test never poisons the lock");
        (held.active, held.transactions.clone())
    };
    inbox.publish(changes, |last: ChangeSeq| {
        let mut snapshot = PoolSnapshot::new(
            ChainTip {
                hash: block::Hash([0; 32]),
                height: block::Height(0),
            },
            last,
            transactions,
            TransactionDependencies::default(),
        );
        snapshot.active = active;
        snapshot
    });
}

/// A test node with, if `pool` is given, `tx-relay`.
pub(super) struct RelayNode {
    pub(super) node: ZakuraTestNode,
    pub(super) pool: Option<TestPool>,
    pub(super) sessions: Option<TxRelaySessions>,
}

impl RelayNode {
    /// Spawns node `seed`. With `pool`, it runs `tx-relay` over it and
    /// supports its capability.
    pub(super) async fn spawn(seed: u64, pool: Option<TestPool>) -> Result<Self, BoxError> {
        Self::spawn_cooling(seed, pool, Arc::new(|_| true)).await
    }

    /// Spawns node `seed` as [`Self::spawn`] does, with `may_cool` as its
    /// check for whether a verdict may start a cooldown.
    pub(super) async fn spawn_cooling(
        seed: u64,
        pool: Option<TestPool>,
        may_cool: MayCool,
    ) -> Result<Self, BoxError> {
        Self::spawn_with(seed, pool, may_cool, |builder| builder).await
    }

    /// Spawns node `seed` as [`Self::spawn_cooling`] does, with `configure`
    /// applied to its builder first, for limits, capabilities or an
    /// observer.
    pub(super) async fn spawn_with(
        seed: u64,
        pool: Option<TestPool>,
        may_cool: MayCool,
        configure: impl FnOnce(ZakuraTestNodeBuilder) -> ZakuraTestNodeBuilder,
    ) -> Result<Self, BoxError> {
        Self::spawn_funded(seed, pool, may_cool, memory_pool(), configure).await
    }

    /// Spawns node `seed` as [`Self::spawn_with`] does, with each fetched
    /// body leasing its bytes from `memory`.
    pub(super) async fn spawn_funded(
        seed: u64,
        pool: Option<TestPool>,
        may_cool: MayCool,
        memory: MemoryPool,
        configure: impl FnOnce(ZakuraTestNodeBuilder) -> ZakuraTestNodeBuilder,
    ) -> Result<Self, BoxError> {
        let mut builder = configure(ZakuraTestNode::builder(seed));
        let mut sessions = None;
        if let Some(pool) = &pool {
            let relay = tx_relay_service(
                pool.handle.clone(),
                memory,
                may_cool,
                &Default::default(),
                Default::default(),
            );
            sessions = relay.tx_relay_sessions.clone();
            builder = builder.custom_service(relay);
        }
        Ok(Self {
            node: builder.spawn().await?,
            pool,
            sessions,
        })
    }
}

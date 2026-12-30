//! The pool core, run by zakurad behind `[mempool] implementation = "core"`.
//!
//! The core itself is [`zakura_mempool::io::MempoolIO`], which knows nothing
//! of tokio, the peer set or the verifier. This module connects it to the
//! node:
//!
//! - [`verifier`]: the core's verifications, through the transaction
//!   verifier, and the verifier's own pool handle, which answers output
//!   lookups at once from the published pool.
//! - [`adapter`]: the `mempool::Request` service every other component
//!   already calls, served on top of the port, with the fetches it needs.
//! - [`follower`]: the tasks that follow the published pool: the announcer
//!   and the indexer's change stream.
//! - [`activation`]: whether the pool is on, decided as today's pool decides.
//!
//! The mempool handle other components take keeps its type, so nothing
//! outside `start.rs` knows which pool runs.

use std::{collections::HashSet, future::Future, net::IpAddr, pin::Pin, sync::Arc};

use tokio::{sync::watch, task::JoinHandle};
use tower::{buffer::Buffer, timeout::Timeout, util::BoxService};

use zakura_chain::{
    block::{self, Height},
    chain_tip::ChainTip,
};
use zakura_jsonl_trace::JsonlEventEmitter;
use zakura_mempool::io::{ChainFeed, MempoolIO};
use zakura_network::{self as zn, PeerSocketAddr};
use zakura_node_services::{
    mempool::{
        port::{self, pool_port, ChainEvent, ConnectedBlock, PoolHandle, PoolInbox},
        MempoolTxSubscriber, Request, Response,
    },
    task::{spawn_buffer, spawn_erased},
};
use zakura_state::{ChainTipChange, LatestChainTip, TipAction};

use crate::components::sync::SyncStatus;

use super::{
    downloads::{
        MAX_INBOUND_CONCURRENCY, TRANSACTION_DOWNLOAD_TIMEOUT, TRANSACTION_VERIFY_TIMEOUT,
    },
    gossip::MEMPOOL_CHANGE_CHANNEL_CAPACITY,
    trace::{MempoolTrace, TipProcessing},
    Config, Outbound, ReadState, TxVerifier,
};
use crate::BoxError;

mod activation;
mod adapter;
mod follower;
mod verifier;

/// The mempool service type every component takes.
pub(crate) type MempoolService = Buffer<
    Request,
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, BoxError>> + Send>>,
>;

/// What [`start`] gives `start.rs`.
pub(crate) struct CoreParts {
    /// The `mempool::Request` service, for every component that takes the
    /// mempool.
    pub mempool: MempoolService,
    /// The transaction verifier's pool handle. It answers output lookups at
    /// once, from the published pool.
    pub verifier_pool: MempoolService,
    /// The indexer's change stream.
    pub subscriber: MempoolTxSubscriber,
    /// The core's task.
    pub core_task: JoinHandle<Result<(), BoxError>>,
    /// The tasks that decide whether the pool is on and follow what it
    /// publishes.
    pub follower_task: JoinHandle<Result<(), BoxError>>,
}

/// The peers the pool never charges: zcashd-compat sidecars and configured
/// unconditional peers, as today.
#[derive(Clone, Debug, Default)]
pub(crate) struct Exempt {
    /// The canonical IPs of zcashd-compat sidecars.
    pub zcashd_compat: HashSet<IpAddr>,
    /// Configured peers exempt from mempool bans, cooldowns and disconnects.
    pub unconditional: zn::UnconditionalPeers,
}

impl Exempt {
    /// Whether the pool must not charge `peer`.
    pub fn contains(&self, peer: PeerSocketAddr) -> bool {
        self.zcashd_compat.contains(&peer.ip().to_canonical())
            || self.unconditional.contains(peer.ip())
    }
}

/// The pool core's port, built before the network starts so `tx-relay` can
/// hold a handle to it. The core takes the inbox when it starts, and fills in
/// the cooldown rule `tx-relay` reads.
pub(crate) struct TxRelayPort {
    handle: PoolHandle,
    inbox: PoolInbox,
    may_cool: Arc<std::sync::OnceLock<Arc<dyn Fn(Height) -> bool + Send + Sync>>>,
}

impl TxRelayPort {
    /// A new port, with no cooldown rule yet.
    pub fn new(max_transaction_bytes: u64) -> Self {
        let (handle, inbox) = port::pool_port_with_limit(max_transaction_bytes);
        Self {
            handle,
            inbox,
            may_cool: Arc::default(),
        }
    }

    /// A handle for `tx-relay`.
    pub fn handle(&self) -> PoolHandle {
        self.handle.clone()
    }

    /// The cooldown rule for `tx-relay`. Until the core starts, no verdict
    /// may start a cooldown.
    pub fn may_cool(&self) -> zakura_network::zakura::MayCool {
        let rule = self.may_cool.clone();
        Arc::new(move |height| rule.get().is_some_and(|may_cool| may_cool(height)))
    }

    /// Hands the port to the core, filling in its cooldown rule.
    fn into_port(
        self,
        may_cool: Arc<dyn Fn(Height) -> bool + Send + Sync>,
    ) -> (PoolHandle, PoolInbox) {
        let _ = self.may_cool.set(may_cool);
        (self.handle, self.inbox)
    }
}

/// The pool core's settings, from the node's `[mempool]` section, read as
/// today's pool reads them.
pub(crate) fn core_config(config: &Config) -> zakura_mempool::Config {
    zakura_mempool::Config {
        tx_cost_limit: config.tx_cost_limit,
        eviction_memory_time: config.eviction_memory_time,
        max_datacarrier_bytes: config
            .max_datacarrier_bytes
            .unwrap_or(super::config::DEFAULT_MAX_DATACARRIER_BYTES),
        reject_shielded_pools: config.reject_shielded_pools.clone(),
    }
}

/// Starts the pool core and everything that connects it to the node.
#[allow(clippy::too_many_arguments)]
pub(crate) fn start(
    config: &Config,
    expose_peer_addresses: bool,
    outbound: Outbound,
    read_state: ReadState,
    tx_verifier: TxVerifier,
    sync_status: SyncStatus,
    latest_chain_tip: LatestChainTip,
    chain_tip_change: ChainTipChange,
    misbehavior: zn::MisbehaviorReporter,
    exempt: Exempt,
    trace: JsonlEventEmitter,
    tx_relay: Option<TxRelayPort>,
) -> CoreParts {
    let best_tip: Arc<dyn Fn() -> Option<block::Hash> + Send + Sync> = {
        let latest_chain_tip = latest_chain_tip.clone();
        Arc::new(move || latest_chain_tip.best_tip_hash())
    };
    let activation = activation::Activation::new(
        config,
        sync_status,
        latest_chain_tip,
        chain_tip_change.clone(),
    );
    let may_cool: Arc<dyn Fn(Height) -> bool + Send + Sync> = {
        let currentness = activation.currentness();
        Arc::new(move |height| currentness.may_cool(height))
    };
    let port = tx_relay.map(|tx_relay| tx_relay.into_port(may_cool.clone()));
    let (active_tx, active_rx) = tokio::sync::watch::channel(false);
    let Assembled {
        mempool,
        verifier_pool,
        subscriber,
        core,
        follower,
        ..
    } = assemble(
        config,
        expose_peer_addresses,
        outbound,
        read_state,
        chain_tip_change,
        tx_verifier,
        may_cool,
        best_tip,
        misbehavior,
        exempt,
        active_rx,
        port,
    );
    // The same `mempool.jsonl` row today's pool writes for each tip it
    // applies.
    let trace = MempoolTrace(trace);
    let core = core.on_tip_applied(move |applied| record_tip(&trace, applied));
    let core_task = spawn_erased(async move {
        core.run().await;
        Ok::<(), BoxError>(())
    });
    let follower_task = spawn_erased(async move {
        tokio::select! {
            result = follower.run() => result,
            result = activation.run(active_tx) => result,
        }
    });

    CoreParts {
        mempool,
        verifier_pool,
        subscriber,
        core_task,
        follower_task,
    }
}

/// The state's tip changes, as the core's chain feed.
struct TipFeed(
    ChainTipChange,
    ReadState,
    Option<(block::Hash, ConnectedBlock)>,
);

impl TipFeed {
    async fn replacement(&mut self, tip: port::ChainTip) -> Option<ChainEvent> {
        use tower::ServiceExt;
        use zakura_state::{ReadRequest, ReadResponse};
        let (parent, disconnected) = self.2.take()?;
        let depth = tip.height.0.checked_sub(disconnected.height.0)?;
        if depth > 1 {
            return None;
        }
        let mut hash = tip.hash;
        let mut connected = Vec::new();
        for h in (disconnected.height.0..=tip.height.0).rev() {
            let height = Height(h);
            if self.0.rules_change_after(height) {
                return None;
            }
            let ReadResponse::Block(Some(block)) = self
                .1
                .clone()
                .oneshot(ReadRequest::Block(hash.into()))
                .await
                .ok()?
            else {
                return None;
            };
            if block.hash() != hash || block.coinbase_height() != Some(height) {
                return None;
            }
            connected.push(ConnectedBlock {
                hash,
                height,
                transaction_hashes: block.transaction_hashes(),
                transactions: block.transactions().collect(),
            });
            hash = block.view().header().previous_block_hash;
        }
        if hash != parent || self.0.latest_chain_tip().best_tip_hash() != Some(tip.hash) {
            return None;
        }
        connected.reverse();
        Some(ChainEvent::Reorg {
            disconnected,
            connected,
        })
    }
}

impl ChainFeed for TipFeed {
    fn next(&mut self) -> Pin<Box<dyn Future<Output = Option<ChainEvent>> + Send + '_>> {
        Box::pin(async move {
            // Waiting on a watch loses nothing when it is dropped.
            let action = self.0.wait_for_tip_change().await.ok()?;
            Some(match action {
                TipAction::Grow { block } => {
                    let connected = ConnectedBlock {
                        hash: block.hash,
                        height: block.height,
                        transactions: block.transactions,
                        transaction_hashes: block.transaction_hashes,
                    };
                    if option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256") {
                        self.2 = Some((block.previous_block_hash, connected.clone()));
                    }
                    ChainEvent::Grow(connected)
                }
                TipAction::Reset { height, hash } => {
                    let tip = port::ChainTip { height, hash };
                    self.replacement(tip)
                        .await
                        .unwrap_or(ChainEvent::Reset(tip))
                }
            })
        })
    }
}

/// The pool core and its connections, built but not running.
pub(crate) struct Assembled {
    /// The `mempool::Request` service.
    pub mempool: MempoolService,
    /// The transaction verifier's pool handle.
    pub verifier_pool: MempoolService,
    /// The indexer's change stream.
    pub subscriber: MempoolTxSubscriber,
    /// The core, to run.
    pub core: MempoolIO<zakura_consensus::error::TransactionError, verifier::ConsensusVerifier>,
    /// The announcer and change stream, to run.
    pub follower: follower::Follower,
}

/// Builds the pool core and its connections. The core follows
/// `chain_tip_change`, whose first action names the tip. It is on while
/// `active` holds `true`, and the adapter starts a cooldown only when
/// `may_cool` allows it for the verdict's tip. [`start`] decides both as
/// today's pool does.
#[allow(clippy::too_many_arguments)]
pub(crate) fn assemble(
    config: &Config,
    expose_peer_addresses: bool,
    outbound: Outbound,
    read_state: ReadState,
    chain_tip_change: ChainTipChange,
    tx_verifier: TxVerifier,
    may_cool: Arc<dyn Fn(Height) -> bool + Send + Sync>,
    best_tip: Arc<dyn Fn() -> Option<block::Hash> + Send + Sync>,
    misbehavior: zn::MisbehaviorReporter,
    exempt: Exempt,
    active: watch::Receiver<bool>,
    port: Option<(PoolHandle, PoolInbox)>,
) -> Assembled {
    let (handle, inbox) = port.unwrap_or_else(pool_port);

    let adapter_read_state = read_state.clone();
    let verifier = verifier::ConsensusVerifier::new(
        Timeout::new(tx_verifier, TRANSACTION_VERIFY_TIMEOUT),
        read_state,
        config.max_transaction_bytes,
        chain_tip_change.network().clone(),
    );
    let core = MempoolIO::new(
        &core_config(config),
        // A clone starts behind the tip, so its first action is a reset
        // that names it.
        Box::new(TipFeed(
            chain_tip_change.clone(),
            adapter_read_state.clone(),
            None,
        )),
        verifier,
        inbox,
        active,
    );

    let (changes, _) = tokio::sync::broadcast::channel(MEMPOOL_CHANGE_CHANNEL_CAPACITY);
    let subscriber = MempoolTxSubscriber::new(changes.clone());
    let follower = follower::Follower::new(
        handle.reader(),
        outbound.clone(),
        subscriber.clone(),
        changes,
        MEMPOOL_CHANGE_CHANNEL_CAPACITY,
    );

    let adapter = adapter::CoreMempool::new(
        handle.clone(),
        Timeout::new(outbound.clone(), TRANSACTION_DOWNLOAD_TIMEOUT),
        outbound,
        may_cool,
        best_tip,
        adapter_read_state,
        config.max_transaction_bytes,
        expose_peer_addresses,
        misbehavior,
        Arc::new(exempt),
    );
    let mempool = spawn_buffer(BoxService::new(adapter), MAX_INBOUND_CONCURRENCY);
    let verifier_pool = spawn_buffer(
        BoxService::new(verifier::VerifierPool::new(handle.reader())),
        MAX_INBOUND_CONCURRENCY,
    );

    Assembled {
        mempool,
        verifier_pool,
        subscriber,
        core,
        follower,
    }
}

/// Writes today's `mempool_tip_processed` row for a tip the core applied:
/// a reset or a grow, the tip, the pool after it, and what a reset
/// requeued. Today's pool counts as requeued its pool and its pending
/// downloads and verifications from before the tip, and writes zero for a
/// tip that grew by one block.
fn record_tip(trace: &MempoolTrace, applied: &zakura_mempool::io::TipApplied) {
    trace.tip_processed(
        if applied.reset {
            TipProcessing::Reset
        } else {
            TipProcessing::Grow
        },
        (applied.tip.hash, applied.tip.height),
        applied.pooled,
        if applied.reset {
            applied.held_before
        } else {
            0
        },
        applied.took,
    );
}

#[cfg(test)]
mod trace_tests {
    use zakura_jsonl_trace::{JsonlEventEmitter, JsonlTracer};
    use zakura_mempool::io::TipApplied;
    use zakura_node_services::mempool::port::ChainTip;

    use super::*;

    /// Core mode writes today's tip row: a reset counts what the pool held
    /// before it as requeued, and a grow writes zero.
    #[test]
    fn core_mode_writes_todays_tip_row() {
        let (rows_tx, mut rows) = tokio::sync::mpsc::channel(4);
        let trace = MempoolTrace(JsonlEventEmitter::new(JsonlTracer::new(rows_tx), "test"));
        for (byte, reset, held_before) in [(1, true, 3), (2, false, 3)] {
            record_tip(
                &trace,
                &TipApplied {
                    tip: ChainTip {
                        hash: block::Hash([byte; 32]),
                        height: Height(u32::from(byte)),
                    },
                    reset,
                    pooled: 2,
                    held_before,
                    took: std::time::Duration::from_millis(1),
                },
            );
        }
        let mut written = Vec::new();
        while let Ok(row) = rows.try_recv() {
            let row: serde_json::Value =
                serde_json::from_slice(&row.line).expect("each trace row is JSON");
            written.push(row);
        }
        assert_eq!(written.len(), 2, "one row for each tip: {written:?}");
        for (row, (byte, action, requeued)) in
            written.iter().zip([(1u8, "reset", 3), (2, "grow", 0)])
        {
            assert_eq!(row["event"], "mempool_tip_processed");
            assert_eq!(row["action"], action);
            assert_eq!(row["tip_hash"], block::Hash([byte; 32]).to_string());
            assert_eq!(row["tx_count_after"], 2);
            assert_eq!(row["requeued"], requeued, "{row}");
        }
    }
}

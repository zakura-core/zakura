//! `start` subcommand - entry point for starting a Zakura node
//!
//! ## Application Structure
//!
//! A Zakura node consists of the following major services and tasks:
//!
//! Peers:
//!  * Peer Connection Pool Service
//!    * primary external interface for outbound requests from this node to remote peers
//!    * accepts requests from services and tasks in this node, and sends them to remote peers
//!  * Peer Discovery Service
//!    * maintains a list of peer addresses, and connection priority metadata
//!    * discovers new peer addresses from existing peer connections
//!    * initiates new outbound peer connections in response to demand from tasks within this node
//!  * Peer Cache Service
//!    * Reads previous peer cache on startup, and adds it to the configured DNS seed peers
//!    * Periodically updates the peer cache on disk from the latest address book state
//!
//! Blocks & Mempool Transactions:
//!  * Consensus Service
//!    * handles all validation logic for the node
//!    * verifies blocks using zakura-chain, then stores verified blocks in zakura-state
//!    * verifies mempool and block transactions using zakura-chain and zakura-script,
//!      and returns verified mempool transactions for mempool storage
//!  * Inbound Service
//!    * primary external interface for inbound peer requests to this node
//!    * handles requests from peers for network data, chain data, and mempool transactions
//!    * spawns download and verify tasks for each gossiped block
//!    * sends gossiped transactions to the mempool service
//!
//! Blocks:
//!  * Sync Task
//!    * runs in the background and continuously queries the network for
//!      new blocks to be verified and added to the local state
//!    * spawns download and verify tasks for each crawled block
//!  * State Service
//!    * contextually verifies blocks
//!    * handles in-memory storage of multiple non-finalized chains
//!    * handles permanent storage of the best finalized chain
//!  * Old State Version Cleanup Task
//!    * deletes outdated state versions
//!  * Block Gossip Task
//!    * runs in the background and continuously queries the state for
//!      newly committed blocks to be gossiped to peers
//!  * Progress Task
//!    * logs progress towards the chain tip
//!
//! Block Mining:
//!  * Internal Miner Task
//!    * if the user has configured Zakura to mine blocks, spawns tasks to generate new blocks,
//!      and submits them for verification. This automatically shares these new blocks with peers.
//!
//! Mempool Transactions:
//!  * Mempool Service
//!    * activates when the syncer is near the chain tip
//!    * spawns download and verify tasks for each crawled or gossiped transaction
//!    * handles in-memory storage of unmined transactions
//!  * Queue Checker Task
//!    * runs in the background, polling the mempool to store newly verified transactions
//!  * Transaction Gossip Task
//!    * runs in the background and gossips newly added mempool transactions
//!      to peers
//!
//! Remote Procedure Calls:
//!  * JSON-RPC Service
//!    * answers RPC client requests using the State Service and Mempool Service
//!    * submits client transactions to the node's mempool
//!
//! Zakura also has diagnostic support:
//! * [metrics](https://github.com/ZcashFoundation/zebra/blob/main/book/src/user/metrics.md)
//! * [tracing](https://github.com/ZcashFoundation/zebra/blob/main/book/src/user/tracing.md)
//!
//! Some of the diagnostic features are optional, and need to be enabled at compile-time.

pub(crate) mod zakura;

use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    path::Path,
    sync::Arc,
};

use eyre::{eyre, Report};
use futures::{
    future::BoxFuture,
    stream::{FuturesUnordered, StreamExt},
    FutureExt,
};
use tokio::{
    pin, select,
    sync::{mpsc, oneshot, watch},
    task::{AbortHandle, JoinHandle},
};
use tokio_util::sync::CancellationToken;
use tower::{load_shed::LoadShed, timeout::Timeout, util::BoxService, ServiceExt};
use tracing::Instrument;

use zakura_chain::{
    block::{self, genesis::bundled_genesis_block},
    chain_tip::ChainTip,
    miner_mesh::{GatewayId, MinerMeshCommitment},
};
use zakura_consensus::router::BackgroundTaskHandles;
use zakura_jsonl_trace::{JsonlEventEmitter, JsonlTracer};
use zakura_mempool::ShieldedPool;
use zakura_network::types::PeerServices;
use zakura_node_services::task::{spawn_buffer, spawn_erased};
use zakura_rpc::{
    config::mining::{Config as MiningConfig, MAX_MINER_MESH_TEMPLATE_NODES},
    EarlyMinedBlockChannel, MinerAddress,
};
use zakura_state::StorageMode;

use zakura::{
    drive_block_sync_actions, query_block_sync_frontiers, zakura_header_sync_driver_startup,
    BlocksyncThroughputProbe, BlocksyncThroughputSummary,
};

use crate::{
    application::{build_version, user_agent, LAST_WARN_ERROR_LOG_SENDER},
    components::{
        health,
        inbound::{self, InboundSetupData, MAX_INBOUND_RESPONSE_TIME},
        memory_probe::{detect_host_memory, HostMemory, ProcessCgroup},
        mempool::{self, Mempool},
        miner_mesh,
        sync::{self, show_block_chain_progress, VERIFICATION_PIPELINE_SCALING_MULTIPLIER},
        tokio::{new_runtime, RuntimeRun},
        zcashd_compat, ChainSync, Inbound,
    },
    config::ZakuradConfig,
};

/// The background work of whichever pool runs.
enum MempoolTasks {
    /// Today's pool, which needs its queue checker and its gossip task.
    Classic {
        /// The signal its queue checker waits on.
        verification_finished: std::sync::Arc<tokio::sync::Notify>,
    },
    /// The pool core, already running.
    Core {
        /// The core's task.
        core: tokio::task::JoinHandle<Result<(), crate::BoxError>>,
        /// The tasks that turn it on and follow what it publishes.
        follower: tokio::task::JoinHandle<Result<(), crate::BoxError>>,
    },
}

struct BlockSyncDriverExitGuard {
    fatal_events: mpsc::UnboundedSender<()>,
    shutdown: CancellationToken,
}

impl Drop for BlockSyncDriverExitGuard {
    fn drop(&mut self) {
        if !self.shutdown.is_cancelled() {
            let _ = self.fatal_events.send(());
        }
    }
}

fn supervise_block_sync_driver(
    driver: impl std::future::Future<Output = ()>,
    fatal_events: mpsc::UnboundedSender<()>,
    shutdown: CancellationToken,
) -> impl std::future::Future<Output = ()> {
    let exit_guard = BlockSyncDriverExitGuard {
        fatal_events,
        shutdown,
    };
    async move {
        let _exit_guard = exit_guard;
        driver.await;
    }
}

#[cfg(feature = "internal-miner")]
use crate::components;

/// Start the application (default command)
#[derive(Debug, Default, clap::Parser)]
pub struct StartCmd {
    /// Filter strings which override the config file and defaults
    #[clap(help = "tracing filters which override the zakura.toml config")]
    filters: Vec<String>,

    /// Enable zcashd-compat mode and apply zcashd-compat RPC guardrails.
    #[clap(long)]
    zcashd_compat: bool,

    /// Continue startup even when zcashd-compat preflight detects minimum hardware shortfalls.
    #[clap(long = "unsafe-low-specs")]
    unsafe_low_specs: bool,

    /// Shielded pools the mempool refuses, added to `mempool.reject_shielded_pools`.
    #[clap(
        long = "reject-shielded-pool",
        value_name = "POOL",
        value_delimiter = ',',
        help = "refuse this shielded pool's transactions in the mempool: sapling, orchard or \
                ironwood (repeatable)"
    )]
    reject_shielded_pools: Vec<ShieldedPool>,
}

/// Warns if Linux TCP slow-start-after-idle is enabled, which significantly
/// reduces single-peer throughput for block propagation.
///
/// Use `--help` to inspect the available troubleshooting flags.
#[cfg(target_os = "linux")]
fn check_tcp_slow_start_after_idle() {
    const PATH: &str = "/proc/sys/net/ipv4/tcp_slow_start_after_idle";

    let raw = match std::fs::read_to_string(PATH) {
        Ok(raw) => raw,
        Err(error) => {
            debug!(
                ?error,
                path = PATH,
                "could not read TCP sysctl, skipping check"
            );
            return;
        }
    };

    if raw.trim() == "0" {
        return;
    }

    warn!(
        setting = "net.ipv4.tcp_slow_start_after_idle",
        "TCP slow-start-after-idle is enabled, which resets TCP's congestion window \
         between block requests and significantly reduces single-peer throughput for \
         block propagation. \
         Hint: set `net.ipv4.tcp_slow_start_after_idle=0` via sysctl. \
         See https://zebra.zfnd.org/user/troubleshooting.html#linux-tcp-tuning-for-block-propagation"
    );
}

fn use_zakura_block_sync(config: &zakura_network::Config) -> bool {
    config.v2_p2p()
}

/// Claims receipt order in `claims` for each block a legacy peer newly announces, or whose block
/// header arrives at the start of a `block` message, so legacy-only blocks follow the same
/// equal-work rule as blocks whose headers arrive first.
///
/// The best chain tip stands in for header sync's verified tip, which a node without native
/// header sync never reports.
struct LegacyBlockClaims<Tip> {
    claims: zakura_consensus::AnnouncementClaims,
    latest_chain_tip: Tip,
}

impl<Tip: ChainTip + Send + Sync> zakura_network::BlockAnnouncements for LegacyBlockClaims<Tip> {
    fn announced(&self, hash: block::Hash) {
        // Before the first block is committed there is no tip to place a claim above.
        if let Some(verified_tip) = self.latest_chain_tip.best_tip_height() {
            self.claims.note_announcement(hash, verified_tip);
        }
    }

    fn block_header_arrived(&self, hash: block::Hash) {
        // The tip is read when the block header arrives, so a rival committed while the rest
        // of this block arrives does not move it out of the claim window.
        if let Some(verified_tip) = self.latest_chain_tip.best_tip_height() {
            self.claims.note_block_header(hash, verified_tip);
        }
    }
}

/// The tasks spawned by the `start` command, which are all aborted when this is dropped.
#[derive(Default)]
struct NodeTasks {
    /// Tasks that are only aborted on drop.
    tracked: Vec<AbortHandle>,
    /// Tasks whose exit stops the node.
    supervised: Vec<AbortHandle>,
    /// The exit statuses of the supervised tasks.
    supervised_exits: FuturesUnordered<BoxFuture<'static, Result<(), Report>>>,
}

impl NodeTasks {
    /// Aborts `task` when the node tasks are dropped.
    fn track<T>(&mut self, task: &JoinHandle<T>) {
        self.tracked.push(task.abort_handle());
    }

    /// Stops the node when `task` exits, with the status `exit_status` gives its output.
    ///
    /// `name` identifies the task in logs and panic messages. The task is also aborted by
    /// [`Self::abort_supervised`], and when the node tasks are dropped.
    fn supervise<T: Send + 'static>(
        &mut self,
        name: &'static str,
        task: JoinHandle<T>,
        exit_status: impl FnOnce(T) -> Result<(), Report> + Send + 'static,
    ) {
        self.supervised.push(task.abort_handle());
        self.supervised_exits.push(
            async move {
                let output = task.await.unwrap_or_else(|error| {
                    panic!("unexpected panic in the {name} task: {error:?}")
                });
                exit_status(output).map(|()| info!("{name} task exited"))
            }
            .boxed(),
        );
    }

    /// Stops the node without an error when the server `task` exits, and logs the server's result.
    fn supervise_server(
        &mut self,
        name: &'static str,
        task: JoinHandle<Result<(), tower::BoxError>>,
    ) {
        self.supervise(name, task, move |server_result| {
            info!(?server_result, "{name} server stopped");
            Ok(())
        });
    }

    /// Waits for a supervised task to exit, and returns its exit status.
    ///
    /// Returns `None` if every supervised task's exit has already been returned.
    ///
    /// # Panics
    ///
    /// If the task panicked or was aborted.
    async fn next_supervised_exit(&mut self) -> Option<Result<(), Report>> {
        self.supervised_exits.next().await
    }

    /// Aborts the supervised tasks.
    fn abort_supervised(&self) {
        self.supervised.iter().for_each(AbortHandle::abort);
    }
}

impl Drop for NodeTasks {
    fn drop(&mut self) {
        self.tracked
            .iter()
            .chain(&self.supervised)
            .for_each(AbortHandle::abort);
    }
}

/// The exit status of a task that can fail with an error other than a [`Report`].
fn error_exit_status<E: Into<tower::BoxError>>(result: Result<(), E>) -> Result<(), Report> {
    result.map_err(|error| eyre!(error.into()))
}

#[cfg(not(target_os = "linux"))]
fn check_tcp_slow_start_after_idle() {}

impl StartCmd {
    /// Extra time Zakura waits for the zcashd-compat supervisor task beyond the
    /// child's `shutdown_grace_period`. The supervisor's `terminate_child` waits
    /// the full grace period before its SIGKILL last resort, so the outer wait
    /// must be strictly longer or aborting the task races the graceful path.
    const ZCASHD_COMPAT_SHUTDOWN_TIMEOUT_MARGIN: std::time::Duration =
        std::time::Duration::from_secs(30);

    fn validate_consensus_config(config: &ZakuradConfig) -> Result<(), Report> {
        config
            .consensus
            .validate()
            .map_err(|error| eyre!("invalid consensus configuration: {error}"))
    }

    /// Refuses the classic pool on a `zakura`-only stack. The classic pool relays
    /// transactions only through legacy peers, and a `zakura`-only node has none.
    fn validate_mempool_config(config: &ZakuradConfig) -> Result<(), Report> {
        if config.mempool.implementation == mempool::config::Implementation::Classic
            && !config.network.legacy_p2p()
        {
            return Err(eyre!(
                "mempool.implementation = \"classic\" relays transactions only through legacy \
                 peers, and network.p2p_stack = \"zakura\" has none; set \
                 mempool.implementation to \"core\" or \"default\", or network.p2p_stack to \
                 \"dual\""
            ));
        }
        Ok(())
    }

    /// Says which peers this node cannot exchange transactions with, when it runs P2P v2
    /// without `tx-relay`. Over P2P v2 only `tx-relay` carries transactions.
    ///
    /// The node still starts, because the operator chose the config. `validate_mempool_config`
    /// refuses the classic pool on a `zakura`-only stack.
    fn transaction_relay_gap(
        config: &ZakuradConfig,
        pool: mempool::config::Implementation,
    ) -> Option<String> {
        let network = &config.network;
        let runs_tx_relay =
            network.zakura.tx_relay.enabled && pool == mempool::config::Implementation::Core;
        if !network.v2_p2p() || runs_tx_relay {
            return None;
        }
        let reason = if pool == mempool::config::Implementation::Classic {
            "mempool.implementation = \"classic\" runs without tx-relay"
        } else {
            "network.zakura.tx_relay.enabled = false"
        };
        Some(if network.legacy_p2p() {
            format!(
                "{reason}, so this node exchanges transactions only with legacy TCP peers; \
                 its P2P v2 peers get none from it and send it none"
            )
        } else {
            format!(
                "{reason} on network.p2p_stack = \"zakura\", so this node relays no transactions"
            )
        })
    }

    /// Refuses miner mesh settings that cannot work together, and warns when the gateway
    /// would be of no use to other miners.
    ///
    /// A node that names another node as its gateway is not a gateway itself, so it needs
    /// nothing more. A node that is a gateway needs the v2 stack, because other miners find
    /// it by its v2 node ID.
    fn validate_miner_mesh_config(config: &ZakuradConfig) -> Result<(), Report> {
        let mining = &config.mining;
        if mining.miner_mesh_gateways.len() > 1 {
            return Err(eyre!(
                "mining.miner_mesh_gateways names {} gateways, but naming more than one gateway \
                 is not supported yet",
                mining.miner_mesh_gateways.len()
            ));
        }

        Self::validate_miner_mesh_template_nodes(mining)?;

        if !mining.miner_mesh {
            if !mining.miner_mesh_gateways.is_empty() {
                return Err(eyre!(
                    "mining.miner_mesh_gateways has no effect unless mining.miner_mesh is set"
                ));
            }
            return Ok(());
        }

        // The coinbase names a gateway only when the RPC can build coinbases from this config,
        // so a node that would announce must have one it accepts.
        if mining.miner_address.is_some() {
            zakura_rpc::MinerParams::new(&config.network.network, mining.clone()).map_err(
                |error| {
                    eyre!("mining.miner_mesh needs a mining config that builds coinbases: {error}")
                },
            )?;
        }

        if let Some(gateway) = mining.miner_mesh_gateways.first() {
            if mining.miner_address.is_none() {
                warn!(
                    %gateway,
                    "mining.miner_mesh_gateways is set but mining.miner_address is not, so this \
                     node builds no coinbase to name the gateway in"
                );
            }
            return Ok(());
        }

        if !config.network.v2_p2p() {
            return Err(eyre!(
                "mining.miner_mesh requires the Zakura P2P v2 stack; set network.p2p_stack to \
                 \"zakura\" or \"dual\""
            ));
        }

        // An unset address also binds loopback only.
        if config
            .network
            .zakura
            .listen_addr
            .is_none_or(|addr| addr.ip().is_loopback())
        {
            warn!(
                "mining.miner_mesh is set but network.zakura.listen_addr is unset or loopback, \
                 so other miners cannot dial this gateway"
            );
        }

        if mining.miner_address.is_none() {
            info!(
                "mining.miner_mesh is set without mining.miner_address, so this node acts as a \
                 gateway that other nodes' coinbases can name, and prefers other gateways"
            );
        }

        Ok(())
    }

    /// Resolves `[memory] budget` (probing host and cgroup limits for `"auto"`),
    /// publishes `zakura.memory.budget_bytes{source}`, and derives `B` for `zakura-network`
    /// (`02 §2`, `03 §5`, decision-2).
    ///
    /// A fixed budget probes too, best effort, and warns when the budget is
    /// above the detected limit.
    fn resolve_memory_budget(
        config: &ZakuradConfig,
    ) -> Result<zakura_network::zakura::memory::ResolvedMemoryBudget, Report> {
        config.memory.validate().map_err(|error| eyre!(error))?;
        let (host_budget_bytes, source) = match config.memory.budget {
            zakura_network::zakura::memory::MemoryBudget::Auto => {
                let (host_budget_bytes, warning) = auto_host_budget(detect_host_memory())?;
                if let Some(warning) = warning {
                    warn!(host_budget_bytes, "{warning}");
                }
                (host_budget_bytes, "auto")
            }
            zakura_network::zakura::memory::MemoryBudget::Fixed(size) => {
                if let Some(detected_bytes) =
                    limit_below_fixed_budget(size.bytes(), detect_host_memory())
                {
                    warn!(
                        budget_bytes = size.bytes(),
                        detected_bytes,
                        "[memory] budget is above the memory this host or its cgroup allows, \
                         so the node can be throttled or killed before it reaches its budget"
                    );
                }
                (size.bytes(), "config")
            }
        };
        metrics::gauge!("zakura.memory.budget_bytes", "source" => source)
            .set(host_budget_bytes as f64);
        let managed_zcashd = config.zcashd_compat.enabled && config.zcashd_compat.manage_zcashd;
        let mut resolved = config
            .memory
            .resolve(host_budget_bytes, source, managed_zcashd);
        resolved.mempool_tx_cost_limit = config.mempool.tx_cost_limit;
        // The plan counts state reads as one fixed term (`02 §4`).
        let state_config = config.mirrored_state_config();
        resolved.state_read_parser_bytes = state_config
            .read_parser_bytes()
            .map_err(|error| eyre!(error))?;
        resolved.read_result_byte_limit = config
            .state
            .read_result_byte_limit
            .map(std::num::NonZeroU64::get);
        // BPv1's stripe checks code on rayon's global pool, which the
        // application built before the start command runs.
        resolved.coding_threads = zakura_network::zakura::bpv1::coding_threads();
        info!(
            source,
            host_budget_bytes = resolved.derivation.host_budget_bytes,
            base_bytes = resolved.derivation.base_bytes,
            sidecar_bytes = resolved.derivation.sidecar_bytes,
            p2p_budget_b = resolved.p2p_budget_b(),
            "resolved [memory] budget"
        );
        Ok(resolved)
    }

    /// Refuses a `mining.miner_mesh_template_nodes` list that cannot work: on a node that is
    /// not its own gateway, with repeats, or with more entries than
    /// [`MAX_MINER_MESH_TEMPLATE_NODES`].
    ///
    /// Only a gateway keeps places for template nodes, since the template nodes connect to it
    /// as the gateway their coinbases name. [`Self::local_mesh_gateway`] refuses a list that
    /// names this node, once its node ID is known.
    fn validate_miner_mesh_template_nodes(mining: &MiningConfig) -> Result<(), Report> {
        let template_nodes = &mining.miner_mesh_template_nodes;
        if template_nodes.is_empty() {
            return Ok(());
        }
        if !mining.miner_mesh {
            return Err(eyre!(
                "mining.miner_mesh_template_nodes has no effect unless mining.miner_mesh is set"
            ));
        }
        if !mining.miner_mesh_gateways.is_empty() {
            return Err(eyre!(
                "mining.miner_mesh_template_nodes needs this node to be its own gateway, but \
                 mining.miner_mesh_gateways names another node; list the template nodes on that \
                 gateway instead"
            ));
        }
        if template_nodes.len() > MAX_MINER_MESH_TEMPLATE_NODES {
            return Err(eyre!(
                "mining.miner_mesh_template_nodes lists {} template nodes, but at most \
                 {MAX_MINER_MESH_TEMPLATE_NODES} are supported",
                template_nodes.len()
            ));
        }
        let mut seen = HashSet::new();
        if let Some(repeated) = template_nodes.iter().find(|node| !seen.insert(*node)) {
            return Err(eyre!(
                "mining.miner_mesh_template_nodes lists {repeated} more than once"
            ));
        }
        Ok(())
    }

    /// This node is its own gateway: `mining.miner_mesh` is set and
    /// `mining.miner_mesh_gateways` is empty.
    fn is_own_gateway(config: &ZakuradConfig) -> bool {
        config.mining.miner_mesh && config.mining.miner_mesh_gateways.is_empty()
    }

    /// Whether this node prefers to stay connected to the mining gateways that recent blocks
    /// name: it mines, or it sets `mining.miner_mesh`, as a pool's relay node does.
    fn prefers_gateways(config: &ZakuradConfig) -> bool {
        config.mining.miner_address.is_some() || config.mining.miner_mesh
    }

    /// Returns this node's part in the miner mesh: the gateway its coinbases name, if any, and
    /// the gateway it stands for, if any.
    ///
    /// A node announces a gateway only when it builds coinbases, so it needs a miner address
    /// and `mining.miner_mesh`. It announces the gateway `mining.miner_mesh_gateways` names,
    /// or else itself. A node that names itself stands for itself, with or without a miner
    /// address, as a relay does; a node that names a relay stands for the relay while it
    /// announces it.
    ///
    /// `own_node_id` is this node's v2 node ID, or `None` when the v2 endpoint is not running.
    /// A node that lists its own ID in `mining.miner_mesh_gateways` is refused, since it would
    /// name itself without the checks a gateway needs. Without a v2 endpoint the node cannot
    /// be that gateway anyway, so its entry is not compared. A node that lists its own ID in
    /// `mining.miner_mesh_template_nodes` is refused too, since it would keep a place for
    /// itself.
    fn local_mesh_gateway(
        config: &ZakuradConfig,
        own_node_id: Option<&[u8; 32]>,
    ) -> Result<miner_mesh::LocalGateway, Report> {
        let mining = &config.mining;
        if !mining.miner_mesh {
            return Ok(miner_mesh::LocalGateway::default());
        }
        let own_gateway = own_node_id.map(GatewayId::from_node_id);
        if own_gateway.is_some_and(|own| mining.miner_mesh_template_nodes.contains(&own)) {
            return Err(eyre!(
                "mining.miner_mesh_template_nodes lists this node; list only the pool's template \
                 nodes"
            ));
        }
        let stands_for = match mining.miner_mesh_gateways.first() {
            Some(relay) if Some(*relay) == own_gateway => {
                return Err(eyre!(
                    "mining.miner_mesh_gateways names this node; leave it empty to name this node"
                ));
            }
            Some(relay) => *relay,
            None => own_gateway.ok_or_else(|| {
                eyre!("mining.miner_mesh is set but the v2 endpoint is not running")
            })?,
        };
        let announced = mining.miner_address.is_some().then_some(stands_for);
        Ok(miner_mesh::LocalGateway {
            announced,
            stands_for: (announced.is_some() || Self::is_own_gateway(config)).then_some(stands_for),
        })
    }

    /// Prepares the endpoint config, pinning a persistent identity for a node that coinbases
    /// name as a gateway and passing the resolved pure P2P memory budget `B` into `zakura-network`.
    fn network_config_for_start(config: &ZakuradConfig) -> Result<zakura_network::Config, Report> {
        let mut network = config.network.clone();
        if config
            .network
            .zakura
            .deprecated_peer_memory_budget_bytes
            .is_some()
        {
            warn!(
                "[network.zakura] peer_memory_budget_bytes is deprecated and ignored; \
                 [memory] budget sizes the v2 P2P stack from host memory"
            );
        }
        // The budget governs the v2 stack only, so a legacy node neither probes the host
        // nor fails on an unreadable cgroup (`02 §2`).
        if config.network.v2_p2p() {
            network.zakura.memory_budget = Self::resolve_memory_budget(config)?;
        } else if config.memory != zakura_network::zakura::memory::MemoryConfig::default() {
            warn!(
                "[memory] settings have no effect on the legacy P2P stack; \
                 set network.p2p_stack to \"zakura\" or \"dual\" to use them"
            );
        }
        if Self::is_own_gateway(config) {
            network.pin_stable_zakura_identity().map_err(|error| {
                eyre!(
                    "mining.miner_mesh needs a node key that stays the same across restarts: \
                     {error}"
                )
            })?;
        }
        Ok(network)
    }

    fn validate_debug_blocksync_throughput_config(config: &ZakuradConfig) -> Result<(), Report> {
        let Some(target_height) = config.sync.debug_blocksync_throughput_target_height else {
            return Ok(());
        };

        if !config.network.v2_p2p() {
            return Err(eyre!(
                "sync.debug_blocksync_throughput_target_height requires the Zakura P2P v2 \
                 stack; set network.p2p_stack to \"zakura\" or \"dual\""
            ));
        }

        if target_height > block::Height::MAX.0 {
            return Err(eyre!(
                "sync.debug_blocksync_throughput_target_height={target_height} exceeds the maximum supported block height {}",
                block::Height::MAX.0
            ));
        }

        Ok(())
    }

    fn log_blocksync_throughput_summary(summary: BlocksyncThroughputSummary) {
        let elapsed_secs = summary.elapsed.as_secs_f64().max(f64::EPSILON);
        let blocks_per_second = summary.completed_blocks as f64 / elapsed_secs;
        let bytes_per_second = summary.completed_bytes as f64 / elapsed_secs;

        info!(
            target_height = ?summary.target_height,
            verified_block_tip = ?summary.verified_block_tip,
            completed_blocks = summary.completed_blocks,
            completed_bytes = summary.completed_bytes,
            elapsed_ms = u64::try_from(summary.elapsed.as_millis()).unwrap_or(u64::MAX),
            blocks_per_second,
            bytes_per_second,
            "Zakura block-sync throughput probe reached target height"
        );
    }

    /// Returns the Zakura P2P address supervised zcashd should `-connect` to.
    ///
    /// Uses `zcashd_compat.p2p_connect_addr` when set, otherwise Zakura's bound
    /// legacy P2P listener, substituting loopback for unspecified addresses so
    /// zcashd gets a dialable target on the same host.
    fn zcashd_compat_p2p_connect_addr(
        config: &ZakuradConfig,
        local_listener: SocketAddr,
    ) -> SocketAddr {
        if let Some(addr) = config.zcashd_compat.p2p_connect_addr {
            return addr;
        }

        if local_listener.ip().is_unspecified() {
            SocketAddr::from(([127, 0, 0, 1], local_listener.port()))
        } else {
            local_listener
        }
    }

    /// Returns the services advertised to legacy P2P peers in every storage mode.
    ///
    /// Pruned nodes advertise block service so peers can discover and reconnect to them.
    /// Requests for block bodies outside their retention window still return `notfound`.
    ///
    /// Every node advertises [`PeerServices::NODE_BLOCK_PUSH`], because the inbound block
    /// downloader verifies blocks that peers push without a request.
    fn advertised_services(config: &ZakuradConfig) -> PeerServices {
        let mut services = PeerServices::NODE_NETWORK | PeerServices::NODE_BLOCK_PUSH;
        if matches!(config.state.storage_mode, StorageMode::Pruned(_)) {
            services |= PeerServices::NODE_PRUNED;
        }
        services
    }

    fn zcashd_compat_default_block_gossip_peer_ips() -> Vec<IpAddr> {
        vec![
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ]
    }

    /// Returns the supervisor shutdown timeout when zcashd-compat `zcashd` supervision is active.
    ///
    /// This is the configured `shutdown_grace_period` plus a fixed margin, so the
    /// supervisor task always gets to finish its own SIGTERM → grace → SIGKILL
    /// sequence before Zakura gives up on the task.
    fn zcashd_compat_supervisor_shutdown_timeout(
        config: &ZakuradConfig,
    ) -> Option<std::time::Duration> {
        (config.zcashd_compat.enabled && config.zcashd_compat.manage_zcashd).then_some(
            config
                .zcashd_compat
                .shutdown_grace_period
                .saturating_add(Self::ZCASHD_COMPAT_SHUTDOWN_TIMEOUT_MARGIN),
        )
    }

    pub(crate) async fn start(
        &self,
        config: Arc<ZakuradConfig>,
        custom_services: Vec<zakura_network::zakura::CustomService>,
        ready: Option<tokio::sync::oneshot::Sender<crate::node::NodeServices>>,
        shutdown: CancellationToken,
        shutdown_cleanup_required: CancellationToken,
    ) -> Result<(), Report> {
        check_tcp_slow_start_after_idle();

        let block_cap = zakura_chain::block::MAX_BLOCK_BYTES;
        if block_cap > 2_000_000 || option_env!("ZAKURA_LARGE_BLOCK_EXPERIMENT").is_some() {
            let network = &config.network.network;
            let regtest = zakura_rpc::methods::private_regtest_experiment(network);
            let kresko = matches!(network, zakura_chain::parameters::Network::Testnet(params)
                if (match block_cap {
                    256_000_000 => params.network_name() == "Kresko_large_b256_C",
                    _ => matches!(params.network_name(), "Kresko_large_b32_C" | "Kresko_large_b64_C" | "Kresko_large_b128_C"),
                })
                    && !params.is_default_testnet()
                    && !params.is_regtest())
                && network.magic()
                    != zakura_chain::parameters::Network::new_default_testnet().magic();
            if !regtest && !kresko {
                return Err(eyre!(
                    "the {block_cap}-byte build requires a configured Kresko_large_ network or explicitly enabled private Regtest"
                ));
            }
            if config.network.p2p_stack != zakura_network::P2pStack::Zakura {
                return Err(eyre!(
                    "the {block_cap}-byte build requires the Zakura P2P stack"
                ));
            }
            if config
                .rpc
                .listen_addr
                .map_or(regtest, |address| !address.ip().is_loopback())
            {
                return Err(eyre!("the large-block experiment requires loopback RPC"));
            }
        }

        let is_regtest = config.network.network.is_regtest();

        let config = if is_regtest {
            let mut config = Arc::unwrap_or_clone(config);
            config.mempool.debug_enable_at_height = Some(0);
            Arc::new(config)
        } else {
            config
        };

        if !config.zcashd_compat.enabled && !config.zcashd_compat.block_gossip_peer_ips.is_empty() {
            return Err(eyre!(
                "zcashd_compat.block_gossip_peer_ips requires zcashd_compat.enabled = true"
            ));
        }

        let zcashd_compat_block_gossip_peer_ips = if config.zcashd_compat.enabled {
            if config.zcashd_compat.block_gossip_peer_ips.is_empty() {
                Self::zcashd_compat_default_block_gossip_peer_ips()
            } else {
                config.zcashd_compat.block_gossip_peer_ips.clone()
            }
        } else {
            Vec::new()
        };

        Self::validate_consensus_config(&config)?;
        Self::validate_debug_blocksync_throughput_config(&config)?;
        Self::validate_mempool_config(&config)?;
        Self::validate_miner_mesh_config(&config)?;
        let mut network_config = Self::network_config_for_start(&config)?;
        config.rpc.validate().map_err(|error| eyre!(error))?;
        let backend_verifications = config
            .sync
            .backend_verification_total(&config.network.network)
            .map_err(|error| eyre!(error))?;
        info!(
            backend_verifications,
            "checked the backend verification bound"
        );

        if config.zcashd_compat.enabled {
            zcashd_compat::run_preflight(&config, self.unsafe_low_specs)?;
        }

        let resolved_zcashd_path = if config.zcashd_compat.enabled
            && config.zcashd_compat.manage_zcashd
        {
            let zcashd_compat_config = config.zcashd_compat.clone();
            let state_cache_dir = config.state.cache_dir.clone();
            Some(
                tokio::task::spawn_blocking(move || {
                    zcashd_compat::resolve_zcashd_binary_path(
                        &zcashd_compat_config,
                        &state_cache_dir,
                    )
                })
                .await
                .map_err(|err| eyre!("failed to join managed zcashd binary resolver: {err}"))??,
            )
        } else {
            None
        };

        info!("initializing node state");

        // Surface a misconfigured storage mode as a clean startup error, before the
        // (potentially slow) database open panics deep inside the state service.
        config
            .state
            .validate_storage_mode(&config.network.network)
            .map_err(|error| eyre!("invalid state storage configuration: {error}"))?;

        let (checkpoint_list, max_checkpoint_height) =
            zakura_consensus::router::init_checkpoint_list(
                config.consensus.clone(),
                &config.network.network,
            );

        // The state, the verifiers, and block templates must apply the same shielded pool freeze
        // heights. `override_config()` has already refused the configured heights that this
        // release rejects.
        let shielded_pool_freezes = config
            .consensus
            .shielded_pool_freezes(&config.network.network)?;
        for (pool, freeze) in shielded_pool_freezes.iter() {
            info!(
                %pool,
                height = ?freeze.height,
                source = %freeze.source,
                "the {pool} pool is frozen from height {}",
                freeze.height.0,
            );
        }
        if let (Some(freeze), Some(address)) = (
            shielded_pool_freezes.get(ShieldedPool::Ironwood),
            &config.mining.miner_address,
        ) {
            let decoded =
                MinerAddress::try_from_zcash_address(&config.network.network, address.clone());
            if decoded.is_ok_and(|address| {
                !address
                    .has_transparent_coinbase_receiver_at(&config.network.network, freeze.height)
            }) {
                warn!(
                    "the Ironwood pool is frozen from height {}, and mining.miner_address has no \
                     transparent receiver that the coinbase at that height can pay, so \
                     getblocktemplate will fail from that height. Use a unified address with a \
                     transparent receiver",
                    freeze.height.0,
                );
            }
        }

        if config.network.v2_p2p() {
            // Report boundaries from this binary's effective network configuration.
            for (upgrade, metric) in [
                (
                    zakura_chain::parameters::NetworkUpgrade::Sapling,
                    "sync.report.sapling.height",
                ),
                (
                    zakura_chain::parameters::NetworkUpgrade::Nu6_3,
                    "sync.report.ironwood.height",
                ),
            ] {
                if let Some(height) = upgrade.activation_height(&config.network.network) {
                    metrics::gauge!(metric).set(f64::from(height.0));
                }
            }
            metrics::gauge!("sync.report.checkpoint.height")
                .set(f64::from(max_checkpoint_height.0));
            for metric in [
                "sync.block.payload.received.bytes",
                "state.vct.fast.block.count",
                "state.vct.legacy.block.count",
            ] {
                metrics::counter!(metric).increment(0);
            }
            #[cfg(feature = "sync-metrics")]
            metrics::counter!("sync.block.payload.committed.bytes").increment(0);
        }

        info!("opening database, this may take a few minutes");

        let state_config = config.mirrored_state_config();

        let (
            zakura_state::InitializedState {
                state: mut state_service,
                read_state: read_only_state_service,
                latest_chain_tip,
                chain_tip_change,
                block_announcements,
            },
            header_chain_body_evidence,
        ) = zakura_state::init_with_header_chain_body_evidence(
            state_config,
            &config.network.network,
            max_checkpoint_height,
            shielded_pool_freezes,
            config.sync.checkpoint_verify_concurrency_limit
                * (VERIFICATION_PIPELINE_SCALING_MULTIPLIER + 1),
        )
        .boxed()
        .await
        .map_err(|error| eyre!("state initialization failed: {error}"))?;

        state_service
            .ready()
            .await
            .map_err(|error| eyre!("state service startup handoff failed: {error}"))?;

        info!("logging database metrics on startup");
        read_only_state_service.log_db_metrics();

        // Zakura doesn't verify the blocks that it already has, so check that they follow the
        // freezes before syncing on top of them. The check skips the blocks up to a checkpoint
        // in the full checkpoint list that the stored chain has.
        read_only_state_service
            .check_stored_chain_shielded_pool_freezes(
                shielded_pool_freezes,
                checkpoint_list.clone(),
            )
            .await?;

        let (blocksync_throughput_probe, mut blocksync_throughput_completion_rx) =
            if let Some(target_height) = config.sync.debug_blocksync_throughput_target_height {
                let target_height = block::Height(target_height);
                let initial_frontiers = query_block_sync_frontiers(
                    read_only_state_service.clone(),
                    latest_chain_tip.clone(),
                )
                .boxed()
                .await
                .unwrap_or(zakura_network::zakura::BlockSyncFrontiers {
                    finalized_height: block::Height(0),
                    verified_block_tip: block::Height(0),
                    verified_block_hash: config.network.network.genesis_hash(),
                });
                info!(
                    ?target_height,
                    ?initial_frontiers,
                    "Zakura block-sync throughput probe enabled"
                );
                let (probe, completion_rx) =
                    BlocksyncThroughputProbe::new(initial_frontiers, target_height);
                (Some(probe), Some(completion_rx))
            } else {
                (None, None)
            };

        let state = spawn_buffer(state_service, Self::state_buffer_bound(&config));

        let zakura_bootstrap_snapshots = config
            .network
            .v2_p2p()
            .then(|| read_only_state_service.subscribe_header_chain_snapshots());
        let zakura_bootstrap_runtime_status = config
            .network
            .v2_p2p()
            .then(|| read_only_state_service.subscribe_header_runtime_status());
        let legacy_bootstrap_needed = zakura_bootstrap_runtime_status
            .as_ref()
            .is_some_and(|status| !status.borrow().is_ready());
        let zakura_block_sync_handoff = if legacy_bootstrap_needed {
            zakura::SyncCoordinator::new_legacy_bootstrap()
        } else {
            zakura::SyncCoordinator::new()
        };

        // Header sync, legacy block `inv`s and the block headers of legacy `block` messages
        // claim blocks announced first, and the block verifier ranks equal-work bodies by those
        // claims.
        let announcement_claims = zakura_consensus::AnnouncementClaims::default();
        let zakura_header_sync_driver_startup = if config.network.v2_p2p() {
            Some(
                zakura_header_sync_driver_startup(
                    state.clone(),
                    read_only_state_service.clone(),
                    header_chain_body_evidence.clone(),
                    &config.network.network,
                    &zakura_block_sync_handoff,
                    announcement_claims.clone(),
                )
                .boxed()
                .await?,
            )
        } else {
            None
        };

        let mut node_tasks = NodeTasks::default();
        // Cancel detached tasks before dropping the state services, whose teardown blocks.
        let _shutdown_on_drop = shutdown.clone().drop_guard();

        if let Some(task) = crate::components::tracing::raw_endpoint::init(
            config.tracing.raw_endpoint_addr,
            config.network.zakura.trace_dir.clone(),
            shutdown.clone(),
        )
        .await?
        {
            node_tasks.track(&task);
        }

        // BPv1 takes the block verifier when it is built, before the network starts.
        info!("initializing verifiers");
        let (tx_verifier_setup_tx, tx_verifier_setup_rx) = oneshot::channel();
        let (
            block_verifier_router,
            tx_verifier,
            consensus_task_handles,
            max_checkpoint_height,
            stream_verifier,
        ) = zakura_consensus::router::init_with_read_state_and_stream(
            config.consensus.clone(),
            &config.network.network,
            state.clone(),
            read_only_state_service.clone(),
            tx_verifier_setup_rx,
            announcement_claims.clone(),
            read_only_state_service.subscribe_non_finalized_state(),
        )
        .boxed()
        .await;
        node_tasks.track(&consensus_task_handles.state_checkpoint_verify_handle);
        #[cfg(target_os = "linux")]
        {
            let rss_shutdown = shutdown.clone();
            let rss_task = tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    select! {
                        _ = rss_shutdown.cancelled() => break,
                        _ = tick.tick() => {
                            if let Some(rss) =
                                crate::components::memory_probe::read_process_rss_bytes()
                            {
                                metrics::gauge!("zakura.memory.process_rss_bytes")
                                    .set(rss as f64);
                            }
                        }
                    }
                }
            });
            node_tasks.track(&rss_task);
        }

        info!("initializing network");
        // The service that our node uses to respond to requests by peers. The
        // load_shed middleware ensures that we reduce the size of the peer set
        // in response to excess load.
        //
        // # Security
        //
        // This layer stack is security-sensitive, modifying it can cause hangs,
        // or enable denial of service attacks.
        //
        // See `zakura_network::Connection::drive_peer_request()` for details.
        let (setup_tx, setup_rx) = oneshot::channel();
        let zcashd_compat_pruning_retention = config
            .zcashd_compat
            .enabled
            .then(|| config.state.pruning_config())
            .flatten()
            .map(|pruning| pruning.tx_retention);
        let pending_blocks = zakura_rpc::PendingBlockRegistry::default();
        // Submission waits, the mempool and getblocktemplate share one bounded trace writer.
        let template_path_trace = JsonlEventEmitter::new(
            config
                .network
                .zakura
                .trace_dir
                .clone()
                .map(JsonlTracer::spawn)
                .unwrap_or_else(JsonlTracer::noop),
            zakura_jsonl_trace::node_id(),
        );
        let inbound = LoadShed::new(spawn_buffer(
            Timeout::new(
                Inbound::new(
                    config.sync.full_verify_concurrency_limit,
                    config.network.expose_peer_addresses,
                    zcashd_compat_pruning_retention,
                    zcashd_compat_block_gossip_peer_ips.clone(),
                    setup_rx,
                )
                .with_pending_blocks(pending_blocks.clone())
                .with_second_block_request(config.network.block_download_score_and_hedge.enabled)
                .with_trace(template_path_trace.clone()),
                MAX_INBOUND_RESPONSE_TIME,
            ),
            inbound::downloads::MAX_INBOUND_CONCURRENCY,
        ));

        let advertised_services = Self::advertised_services(&config);

        // Transaction relay and BPv1 share the core port. Register both
        // services before network startup and attach the core below.
        let v2_p2p = config.network.v2_p2p();
        let pool_implementation = config.mempool.implementation.resolve(v2_p2p);
        let pool_port = (v2_p2p
            && pool_implementation == mempool::config::Implementation::Core
            && (config.network.zakura.tx_relay.enabled || config.network.zakura.bpv1.enabled))
            .then(|| mempool::core::TxRelayPort::new(config.mempool.max_transaction_bytes));
        if v2_p2p
            && config.network.zakura.bpv1.enabled
            && config.network.zakura.bpv1.compact_reuse
            && pool_port.is_none()
        {
            warn!("BPv1 compact reuse needs the core mempool. BPv1 will fetch parts from peers.");
        }
        let tx_relay_port = pool_port
            .as_ref()
            .filter(|_| config.network.zakura.tx_relay.enabled);
        let tx_relay = tx_relay_port.map(|port| zakura_network::zakura::TxRelayStartup {
            pool: port.handle(),
            may_cool: port.may_cool(),
            config: config.network.zakura.tx_relay.clone(),
            unconditional: config.network.unconditional_peers.clone(),
        });
        if let Some(gap) = Self::transaction_relay_gap(&config, pool_implementation) {
            warn!("{gap}");
        }

        // BPv1 runs when enabled, which is the default, and headerchain is attached
        // (`Zakura` or `Dual` p2p_stack — strictly absent in `Legacy`, `dual-1`).
        let mut zakura_header_sync_driver_startup = zakura_header_sync_driver_startup;
        let bpv1 = if config.network.zakura.bpv1.enabled {
            if let Some(driver_startup) = zakura_header_sync_driver_startup.as_mut() {
                config
                    .network
                    .zakura
                    .bpv1
                    .validate()
                    .map_err(|reason| eyre!("invalid [network.zakura.bpv1] config: {reason}"))?;
                // Resolve the node key once, so BPv1 and the endpoint share one node id.
                let secret_key = network_config
                    .zakura_secret_key()
                    .map_err(|error| eyre!(error))?;
                network_config.zakura_node_secret_key = Some((&secret_key).into());
                Some(zakura::bpv1_wiring::bpv1_startup(
                    &config.network.zakura.bpv1,
                    // decision-26: `Have`s follow block gossip's advertisement pacing.
                    zakura_network::zakura::bpv1::HavePacing::from_network_config(&config.network),
                    config.network.network.clone(),
                    secret_key.public(),
                    Arc::new(
                        zakura::bpv1_wiring::RouterBlockVerifierAdapter::new(
                            block_verifier_router.clone(),
                            zakura_block_sync_handoff.clone(),
                        )
                        .with_stream_verifier(stream_verifier.clone()),
                    ),
                    driver_startup,
                    pool_port.as_ref().map(|port| port.handle().reader()),
                    // Child token so disabling/shutting down BPv1 never shuts down the daemon.
                    shutdown.child_token(),
                ))
            } else {
                // `enabled` is the default, so a legacy-only node reaches this
                // branch without asking for BPv1.
                debug!(
                    "bpv1 requires `Zakura` or `Dual` p2p_stack (headerchain attached), so it stays off"
                );
                None
            }
        } else {
            None
        };

        // The network counts `bpv1` memory shares only when it is registered,
        // not merely enabled. The endpoint decides `tx-relay`'s the same way.
        network_config.zakura.bpv1.enabled = bpv1.is_some();
        let tx_relay_registered = tx_relay_port.is_some();
        info!(
            configured = config.network.zakura.tx_relay.enabled,
            registered = tx_relay_registered,
            "tx-relay"
        );
        metrics::gauge!("zakura.p2p.tx_relay.registered").set(if tx_relay_registered {
            1.0
        } else {
            0.0
        });

        // A mining node, or a relay that runs the miner mesh, prefers to stay connected to the
        // mining gateways that recent blocks name, and a relay keeps places for its template
        // nodes; the tracker started below fills the ranking.
        let (miner_gateways, miner_gateway_publisher) = miner_mesh::ranking_channel(
            Self::prefers_gateways(&config),
            config.mining.miner_mesh_template_nodes.clone(),
            config.network.network.clone(),
            latest_chain_tip.clone(),
        );

        let (peer_set, address_book, misbehavior, zakura_endpoint, block_adverts) =
            zakura_network::init_with_zakura(
                network_config,
                inbound,
                latest_chain_tip.clone(),
                user_agent(),
                advertised_services,
                zcashd_compat_block_gossip_peer_ips.clone(),
                zakura_header_sync_driver_startup,
                custom_services,
                zakura_network::BlockAnnouncementHook::new(LegacyBlockClaims {
                    claims: announcement_claims.clone(),
                    latest_chain_tip: latest_chain_tip.clone(),
                }),
                tx_relay,
                bpv1,
                Some(miner_gateways),
            )
            .await
            .map_err(|error| eyre!(error))?;
        // The endpoint starts BPv1 once it has built the memory pool BPv1 leases from.
        let bpv1_handle = zakura_endpoint
            .as_ref()
            .and_then(zakura_network::zakura::ZakuraEndpoint::bpv1);

        let mut header_sync_fatal_events = match zakura_endpoint.as_ref() {
            Some(endpoint) => endpoint.take_header_sync_fatal_events().await,
            None => None,
        };
        let mut block_sync_fatal_events = None;

        // Not added to node_tasks, because it must outlive start() being dropped to shutdown the
        // endpoint
        let zakura_endpoint_shutdown_task = if let Some(endpoint) = zakura_endpoint.clone() {
            shutdown_cleanup_required.cancel();

            let shutdown = shutdown.clone();
            Some(spawn_erased(async move {
                shutdown.cancelled().await;
                endpoint.shutdown().await;
            }))
        } else {
            None
        };

        // Start health server if configured (after sync_status is available)

        if let Some(endpoint) = zakura_endpoint.clone() {
            let trace = endpoint.trace();
            if endpoint.header_sync().is_some() {
                if let (Some(block_sync), Some(block_actions)) = (
                    endpoint.block_sync(),
                    endpoint.take_block_sync_actions().await,
                ) {
                    let (block_sync_fatal_tx, block_sync_fatal_rx) = mpsc::unbounded_channel();
                    block_sync_fatal_events = Some(block_sync_fatal_rx);
                    let block_driver_shutdown = shutdown.clone();
                    let block_driver_task = spawn_erased(
                        supervise_block_sync_driver(
                            drive_block_sync_actions(
                                block_actions,
                                endpoint.supervisor(),
                                Some(endpoint.clone()),
                                block_sync.clone(),
                                latest_chain_tip.clone(),
                                read_only_state_service.clone(),
                                Some(tower::util::BoxCloneService::new(state.clone())),
                                Some(header_chain_body_evidence.clone()),
                                block_verifier_router.clone(),
                                max_checkpoint_height,
                                config.sync.checkpoint_verify_concurrency_limit,
                                config.sync.full_verify_concurrency_limit,
                                config.sync.zakura_block_apply_concurrency_limit,
                                trace.clone(),
                                blocksync_throughput_probe.clone(),
                                zakura_block_sync_handoff.clone(),
                                shutdown.clone().cancelled_owned(),
                            ),
                            block_sync_fatal_tx,
                            block_driver_shutdown,
                        )
                        .in_current_span(),
                    );
                    endpoint.push_block_sync_task(block_driver_task).await;
                }
            }
        }

        info!("initializing syncer");
        let (mut syncer, sync_status) = ChainSync::new(
            &config,
            max_checkpoint_height,
            peer_set.clone(),
            block_verifier_router.clone(),
            state.clone(),
            latest_chain_tip.clone(),
            misbehavior.clone(),
        );

        info!(
            configured = config.mempool.implementation.as_str(),
            resolved = pool_implementation.as_str(),
            "initializing mempool"
        );
        // A canary's effective pool, read from its metrics rather than from
        // a config that says `default`.
        metrics::gauge!(
            "mempool.implementation",
            "implementation" => pool_implementation.as_str(),
        )
        .set(1.0);
        let (mempool, mempool_transaction_subscriber, verifier_pool, mempool_tasks) =
            if pool_implementation == mempool::config::Implementation::Core {
                let parts = mempool::core::start(
                    &config.mempool,
                    config.network.expose_peer_addresses,
                    peer_set.clone(),
                    tower::util::BoxCloneService::new(read_only_state_service.clone()),
                    tx_verifier,
                    sync_status.clone(),
                    latest_chain_tip.clone(),
                    chain_tip_change.clone(),
                    misbehavior.clone(),
                    mempool::core::Exempt {
                        zcashd_compat: zcashd_compat_block_gossip_peer_ips
                            .iter()
                            .map(|ip| ip.to_canonical())
                            .collect(),
                        unconditional: config.network.unconditional_peers.clone(),
                    },
                    template_path_trace.clone(),
                    pool_port,
                );
                (
                    parts.mempool,
                    parts.subscriber,
                    parts.verifier_pool,
                    MempoolTasks::Core {
                        core: parts.core_task,
                        follower: parts.follower_task,
                    },
                )
            } else {
                let (mempool, mempool_transaction_subscriber) = Mempool::new(
                    &config.mempool,
                    config.network.expose_peer_addresses,
                    peer_set.clone(),
                    state.clone(),
                    tower::util::BoxCloneService::new(read_only_state_service.clone()),
                    tx_verifier,
                    sync_status.clone(),
                    latest_chain_tip.clone(),
                    chain_tip_change.clone(),
                    misbehavior.clone(),
                    zcashd_compat_block_gossip_peer_ips.clone(),
                    config.network.unconditional_peers.clone(),
                );
                let mempool = mempool.with_trace(template_path_trace.clone());
                let verification_finished = mempool.verification_finished();
                let mempool = spawn_buffer(
                    BoxService::new(mempool),
                    mempool::downloads::MAX_INBOUND_CONCURRENCY,
                );
                (
                    mempool.clone(),
                    mempool_transaction_subscriber,
                    mempool,
                    MempoolTasks::Classic {
                        verification_finished,
                    },
                )
            };

        if tx_verifier_setup_tx.send(verifier_pool).is_err() {
            warn!("error setting up the transaction verifier with a handle to the mempool service");
        };

        // Only legacy TCP peers send requests to the inbound service. A `zakura`-only node
        // has none, so the network drops the service and nothing receives its setup data.
        if config.network.legacy_p2p() {
            info!("fully initializing inbound peer request handler");
            // In `Dual` mode, legacy peers' reads hold at most legacy serving's
            // share of the read limit, so they leave the other readers' terms.
            let inbound_state = match config.legacy_read_result_share() {
                Some(share) => inbound::with_reads(
                    state.clone(),
                    read_only_state_service.with_capped_read_memory(share),
                    Self::state_buffer_bound(&config),
                ),
                None => state.clone(),
            };
            // Fully start the inbound service as soon as possible
            let setup_data = InboundSetupData {
                address_book: address_book.clone(),
                block_download_peer_set: peer_set.clone(),
                block_verifier: block_verifier_router.clone(),
                mempool: mempool.clone(),
                state: inbound_state,
                latest_chain_tip: latest_chain_tip.clone(),
                network: config.network.network.clone(),
                misbehavior,
            };
            setup_tx
                .send(setup_data)
                .map_err(|_| eyre!("could not send setup data to inbound service"))?;
            // And give it time to clear its queue
            tokio::task::yield_now().await;
        }

        // Create a channel to send mined blocks to the gossip task
        let submit_block_channel = EarlyMinedBlockChannel::new();

        // Launch RPC server
        let (rpc_impl, rpc_tx_queue_handle) = zakura_rpc::node::new_rpc_impl(
            config.network.network.clone(),
            config.mining.clone(),
            config.rpc.debug_force_finished_sync,
            build_version().to_string(),
            user_agent(),
            zakura_rpc::node::NodeRpcServices {
                mempool: mempool.clone(),
                state: state.clone(),
                read_state: read_only_state_service.clone(),
                block_verifier_router: block_verifier_router.clone(),
                sync_status: zakura_rpc::node::NodeSyncStatus::new(sync_status.clone()),
                latest_chain_tip: latest_chain_tip.clone(),
                address_book: address_book.clone(),
                miner_mesh: zakura_rpc::MinerMeshSources {
                    coverage: miner_gateway_publisher
                        .as_ref()
                        .map(|publisher| publisher.coverage()),
                    endpoint: zakura_endpoint.clone(),
                },
            },
            LAST_WARN_ERROR_LOG_SENDER.subscribe(),
            Some(submit_block_channel.sender()),
            pending_blocks,
            sync::end_of_support::end_of_support_height(&config.network.network),
        );
        let rpc_impl = rpc_impl
            .with_shielded_pool_freezes(shielded_pool_freezes)
            .with_template_trace(template_path_trace)
            .with_local_services(config.network.handshake_services(advertised_services));
        let rpc_impl = if let Some(bpv1) = bpv1_handle.as_ref() {
            rpc_impl.with_bpv1_proposer(Arc::new(bpv1.clone()))
        } else {
            rpc_impl
        };
        let own_node_id = zakura_endpoint
            .as_ref()
            .map(|endpoint| *endpoint.local_node_id().as_bytes());
        let local_mesh_gateway = Self::local_mesh_gateway(&config, own_node_id.as_ref())?;
        let rpc_impl = if let Some(gateway) = local_mesh_gateway.announced {
            info!(%gateway, "coinbases this node builds name this miner's gateway");
            rpc_impl.with_mesh_commitment(MinerMeshCommitment::new(gateway))
        } else {
            rpc_impl
        };
        if !config.mempool.reject_shielded_pools.is_empty() {
            info!(
                pools = ?config.mempool.reject_shielded_pools,
                "the mempool refuses transactions with bundles in these shielded pools"
            );
        }
        let rpc_impl = if config
            .mempool
            .reject_shielded_pools
            .contains(&ShieldedPool::Ironwood)
        {
            info!("coinbases this node builds pay the miner's transparent receiver");
            rpc_impl.with_ironwood_rewards_disabled()
        } else {
            rpc_impl
        };
        node_tasks.supervise("rpc transaction queue", rpc_tx_queue_handle, Ok);

        let node_services = ready.as_ref().map(|_| crate::node::NodeServices {
            read_state: read_only_state_service.clone(),
            latest_chain_tip: latest_chain_tip.clone(),
            chain_tip_change: chain_tip_change.clone(),
            sync_status: sync_status.clone(),
            mempool: mempool.clone(),
        });

        if config.rpc.listen_addr.is_some() {
            let rpc_task_handle = zakura_rpc::node::start_server(&rpc_impl, config.rpc.clone())
                .await
                .expect("server should start");
            node_tasks.supervise_server("rpc", rpc_task_handle);
        }

        if config.rpc.admin_listen_addr.is_some() {
            let admin_rpc_task_handle =
                zakura_rpc::node::start_admin_server(&rpc_impl, config.rpc.clone())
                    .await
                    .expect("admin server should start");
            node_tasks.supervise_server("admin rpc", admin_rpc_task_handle);
        }

        let zcashd_compat_shutdown_timeout =
            Self::zcashd_compat_supervisor_shutdown_timeout(&config);
        let zcashd_compat_supervisor_config =
            if let Some(resolved_zcashd_path) = resolved_zcashd_path {
                let local_listener = address_book
                    .lock()
                    .expect("unexpected panic in address book mutex guard")
                    .local_listener_socket_addr();
                let supervisor_config = zcashd_compat::SupervisorConfig::new(
                    &config.zcashd_compat,
                    resolved_zcashd_path,
                    &config.state.cache_dir,
                    config.network.network.kind(),
                    Self::zcashd_compat_p2p_connect_addr(&config, local_listener),
                );

                info!(
                    connect = %supervisor_config.zakura_p2p_addr,
                    "zcashd-compat source enabled"
                );

                Some(supervisor_config)
            } else {
                if config.zcashd_compat.enabled {
                    zcashd_compat::set_supervision_config_disabled_metrics();
                    info!("zcashd-compat source enabled: zcashd supervision disabled");
                }

                None
            };

        // TODO: Add a shutdown signal and start the server with `serve_with_incoming_shutdown()` if
        //       any related unit tests sometimes crash with memory errors
        match config.rpc.indexer_listen_addr {
            #[cfg(feature = "indexer-rpc")]
            Some(indexer_listen_addr) => {
                info!("spawning indexer RPC server");
                let (indexer_rpc_task_handle, _listen_addr) =
                    zakura_rpc::node::start_indexer_server(
                        indexer_listen_addr,
                        config.rpc.indexer_tls.clone(),
                        read_only_state_service.clone(),
                        latest_chain_tip.clone(),
                        mempool_transaction_subscriber.clone(),
                    )
                    .await
                    .map_err(|err| eyre!(err))?;

                node_tasks.supervise_server("indexer rpc", indexer_rpc_task_handle);
            }
            #[cfg(not(feature = "indexer-rpc"))]
            Some(_) => {
                return Err(eyre!(
                    "rpc.indexer_listen_addr is configured, but this zakurad was built \
                     without the `indexer-rpc` feature"
                ));
            }
            None => {
                #[cfg(feature = "indexer-rpc")]
                warn!("configure an indexer_listen_addr to start the indexer RPC server");
            }
        }

        // Start concurrent tasks which don't add load to other tasks
        //
        // Block gossip advertises to legacy TCP peers only; BPv1 and header sync carry new
        // blocks over v2. A `zakura`-only node has no legacy peers, so it runs no gossip task.
        // It drops the state's announcement feed and the mined-block channel, so neither
        // queues events, and a submission withdraws its early relay at once.
        if config.network.legacy_p2p() {
            info!("spawning block gossip task");
            let block_gossip_task_handle = spawn_erased(
                sync::gossip_best_tip_block_hashes(
                    sync_status.clone(),
                    latest_chain_tip.clone(),
                    block_announcements,
                    block_adverts,
                    read_only_state_service.clone(),
                    Some(submit_block_channel.receiver()),
                )
                .in_current_span(),
            );
            node_tasks.supervise(
                "chain tip block gossip",
                block_gossip_task_handle,
                error_exit_status,
            );
        } else {
            drop((block_announcements, block_adverts, submit_block_channel));
        }

        // The pool core decides and announces in its own tasks, so it runs
        // them in the queue checker's and the gossip task's places.
        match mempool_tasks {
            MempoolTasks::Classic {
                verification_finished,
            } => {
                info!("spawning mempool queue checker task");
                let mempool_queue_checker_task_handle =
                    mempool::QueueChecker::spawn(mempool.clone(), verification_finished);
                node_tasks.supervise(
                    "mempool queue checker",
                    mempool_queue_checker_task_handle,
                    error_exit_status,
                );

                info!("spawning mempool transaction gossip task");
                let tx_gossip_task_handle = spawn_erased(
                    mempool::run_mempool_transaction_id_gossip(
                        mempool_transaction_subscriber.subscribe(),
                        peer_set.clone(),
                        mempool.clone(),
                    )
                    .in_current_span(),
                );
                node_tasks.supervise(
                    "transaction gossip",
                    tx_gossip_task_handle,
                    error_exit_status,
                );
            }
            MempoolTasks::Core { core, follower } => {
                node_tasks.supervise("mempool core", core, error_exit_status);
                node_tasks.supervise("mempool core follower", follower, error_exit_status);
            }
        }

        info!("spawning delete old databases task");
        let mut old_databases_task_handle = zakura_state::check_and_delete_old_state_databases(
            &config.state,
            &config.network.network,
        );
        node_tasks.track(&old_databases_task_handle);

        info!("spawning progress logging task");
        let (chain_tip_metrics_sender, chain_tip_metrics_receiver) =
            health::ChainTipMetrics::channel();
        let progress_task_handle = spawn_erased(
            show_block_chain_progress(
                config.network.network.clone(),
                latest_chain_tip.clone(),
                sync_status.clone(),
                chain_tip_metrics_sender,
            )
            .in_current_span(),
        );
        // The progress task runs forever, unless it panics.
        node_tasks.supervise("chain progress", progress_task_handle, |never| never);

        // Start health server if configured
        info!("initializing health endpoints");
        let (health_task_handle, _) = health::init(
            config.health.clone(),
            config.network.network.clone(),
            chain_tip_metrics_receiver,
            sync_status.clone(),
            address_book.clone(),
        )
        .boxed()
        .await;
        node_tasks.track(&health_task_handle);

        // Spawn never ending end of support task.
        info!("spawning end of support checking task");
        let end_of_support_task_handle = spawn_erased(
            sync::end_of_support::start(config.network.network.clone(), latest_chain_tip.clone())
                .in_current_span(),
        );
        node_tasks.supervise("end of support", end_of_support_task_handle, |result| {
            result
        });

        // Give the inbound service more time to clear its queue,
        // then start concurrent tasks that can add load to the inbound service
        // (by opening more peer connections, so those peers send us requests)
        tokio::task::yield_now().await;

        // The crawler only activates immediately in tests that use mempool debug mode
        info!("spawning mempool crawler task");
        let mempool_crawler_task_handle = mempool::Crawler::spawn(
            &config.mempool,
            peer_set,
            mempool.clone(),
            sync_status.clone(),
            chain_tip_change.clone(),
        );
        node_tasks.supervise(
            "mempool crawler",
            mempool_crawler_task_handle,
            error_exit_status,
        );

        // A node that prefers gateways counts the gateways recent blocks name, to choose
        // which mining gateways to stay connected to.
        if let Some(publisher) = miner_gateway_publisher {
            let miner_mesh_task_handle = miner_mesh::spawn(
                read_only_state_service.clone(),
                chain_tip_change.clone(),
                local_mesh_gateway,
                publisher,
            );
            node_tasks.supervise("miner mesh tracker", miner_mesh_task_handle, |()| Ok(()));
        }

        info!("spawning syncer task");
        // Commit the bundled genesis block directly on Mainnet, the default Testnet, and
        // Regtest, so a fresh node never asks a peer for genesis. A configured network
        // with its own genesis hash has no bundled block, so the syncer still fetches it
        // from legacy TCP peers. A node without one, such as a `zakura`-only node, needs
        // `submitblock`.
        // On Regtest, the syncer then runs normally so that multi-hop block propagation
        // works: gossiped blocks that arrive out of order (e.g. only the latest tip hash
        // was gossiped) will be recovered by the syncer using block locators within
        // REGTEST_SYNC_RESTART_DELAY (2 seconds).
        //
        // `debug_skip_regtest_genesis_self_seed` opts a Regtest node out of this shortcut
        // so it downloads genesis from a legacy TCP peer instead, exercising the
        // genesis-fetch path.
        let skip_bundled_genesis = is_regtest && config.sync.debug_skip_regtest_genesis_self_seed;
        if let Some(genesis_block) =
            bundled_genesis_block(&config.network.network).filter(|_| !skip_bundled_genesis)
        {
            let network_genesis_hash = config.network.network.genesis_hash();
            if !syncer.state_contains(network_genesis_hash).await? {
                let genesis_hash = block_verifier_router
                    .clone()
                    .oneshot(zakura_consensus::Request::Commit(genesis_block.into()))
                    .await
                    .map_err(|error| {
                        eyre!("failed to commit the bundled genesis block: {error}")
                    })?;

                assert_eq!(
                    genesis_hash, network_genesis_hash,
                    "bundled genesis block hash matches the network genesis hash by construction"
                );
                info!(?genesis_hash, "committed the bundled genesis block");
            }
        }
        let syncer_task_handle = if use_zakura_block_sync(&config.network) {
            info!(
                "genesis bootstrap will complete before Zakura block sync takes \
                 ownership at height 1"
            );
            // Only dual-stack nodes (Zakura + legacy peers) fall back to legacy ChainSync on a
            // Zakura stall; a Zakura-only node has no legacy peers to drive body sync. The
            // fallback resumes legacy ChainSync over legacy TCP peers only, so it helps only
            // when this node has TCP peers that do not upgrade to P2P v2. The Zakura reactors
            // stay alive meanwhile and keep serving v2 peers.
            let legacy_fallback = config.network.v2_p2p() && config.network.legacy_p2p();
            spawn_erased(
                syncer
                    .bootstrap_genesis_then_pause(
                        read_only_state_service.clone(),
                        zakura_bootstrap_snapshots
                            .expect("Zakura block sync has a durable snapshot receiver"),
                        zakura_bootstrap_runtime_status
                            .expect("Zakura block sync has a header-runtime status receiver"),
                        legacy_fallback,
                        zakura_block_sync_handoff.clone(),
                    )
                    .in_current_span(),
            )
        } else {
            spawn_erased(syncer.sync().in_current_span())
        };
        node_tasks.supervise("syncer", syncer_task_handle, |result| result);

        // And finally, spawn the internal Zcash miner, if it is compiled in and enabled.
        #[cfg(feature = "internal-miner")]
        if config.mining.is_internal_miner_enabled() {
            info!("spawning Zcash miner");
            let miner_task_handle = components::miner::spawn_init(&config.metrics, rpc_impl);
            node_tasks.supervise("miner", miner_task_handle, |result| result);
        }

        info!("spawned initial Zakura tasks");

        let (zcashd_compat_shutdown_tx, zcashd_compat_shutdown_rx) = watch::channel(false);
        let mut zcashd_compat_task_handle =
            if let Some(supervisor_config) = zcashd_compat_supervisor_config {
                spawn_erased(
                    zcashd_compat::run_supervisor(supervisor_config, zcashd_compat_shutdown_rx)
                        .in_current_span(),
                )
            } else {
                spawn_erased(std::future::pending().in_current_span())
            };
        // The supervisor may own a child after this point, so shutdown must
        // await cleanup. Do not add a yield between the spawn and this marker.
        shutdown_cleanup_required.cancel();

        if let Some((ready, services)) = ready.zip(node_services) {
            let _ = ready.send(services);
        }

        // startup tasks
        let BackgroundTaskHandles {
            mut state_checkpoint_verify_handle,
        } = consensus_task_handles;

        let state_checkpoint_verify_handle_fused = (&mut state_checkpoint_verify_handle).fuse();
        pin!(state_checkpoint_verify_handle_fused);

        let old_databases_task_handle_fused = (&mut old_databases_task_handle).fuse();
        pin!(old_databases_task_handle_fused);

        let writer_health = read_only_state_service.clone();
        let writer_failure = writer_health.wait_for_writer_failure();
        tokio::pin!(writer_failure);

        // Wait for tasks to finish
        let mut zcashd_compat_task_finished = false;
        let exit_status = {
            let zcashd_compat_task_handle_fused = (&mut zcashd_compat_task_handle).fuse();
            pin!(zcashd_compat_task_handle_fused);

            loop {
                let mut exit_when_task_finishes = true;

                let result = select! {
                _ = shutdown.cancelled() => Ok(()),

                failure = &mut writer_failure => {
                    tracing::error!(%failure, "block writer failed; terminating the node");
                    shutdown.cancel();
                    Err(eyre!(failure))
                },

                header_sync_fatal_event = async {
                    match header_sync_fatal_events.as_mut() {
                        Some(events) => events.recv().await,
                        None => std::future::pending().await,
                    }
                } => match header_sync_fatal_event {
                    Some(event) => Self::handle_header_sync_fatal_event(event, &shutdown),
                    None => {
                        header_sync_fatal_events = None;
                        exit_when_task_finishes = false;
                        Ok(())
                    }
                },

                block_sync_fatal_event = async {
                    match block_sync_fatal_events.as_mut() {
                        Some(events) => events.recv().await,
                        None => std::future::pending().await,
                    }
                } => match block_sync_fatal_event {
                    Some(()) => Self::handle_block_sync_driver_exit(&shutdown),
                    None => {
                        block_sync_fatal_events = None;
                        exit_when_task_finishes = false;
                        Ok(())
                    }
                },

                // An ongoing task exited. There is always a syncer task.
                Some(supervised_exit) = node_tasks.next_supervised_exit() => supervised_exit,

                blocksync_throughput_result = async {
                    blocksync_throughput_completion_rx
                        .as_mut()
                        .expect("throughput completion branch is only enabled when receiver exists")
                        .await
                }, if blocksync_throughput_completion_rx.is_some() => {
                    let summary = blocksync_throughput_result
                        .map_err(|_| eyre!("Zakura block-sync throughput probe completion sender dropped before target height"))?;
                    Self::log_blocksync_throughput_summary(summary);
                    Ok(())
                }

                // We also expect the state checkpoint verify task to finish.
                state_checkpoint_verify_result = &mut state_checkpoint_verify_handle_fused => {
                    state_checkpoint_verify_result
                        .unwrap_or_else(|_| panic!(
                            "unexpected panic checking previous state followed the best chain"));

                    exit_when_task_finishes = false;
                    Ok(())
                }

                // And the old databases task should finish while Zakura is running.
                old_databases_result = &mut old_databases_task_handle_fused => {
                    old_databases_result
                        .unwrap_or_else(|_| panic!(
                            "unexpected panic deleting old database directories"));

                    exit_when_task_finishes = false;
                    Ok(())
                }

                    zcashd_compat_result = &mut zcashd_compat_task_handle_fused => {
                        zcashd_compat_task_finished = true;
                        exit_when_task_finishes =
                            Self::zcashd_compat_supervisor_should_exit(zcashd_compat_result);
                        Ok(())
                    },
                };

                // Stop Zakura if a task finished and returned an error,
                // or if an ongoing task exited.
                if let Err(err) = result {
                    break Err(err);
                }

                if exit_when_task_finishes {
                    break Ok(());
                }
            }
        };

        info!("exiting Zakura: asking other tasks to stop");
        shutdown.cancel();
        zakura_chain::shutdown::set_shutting_down();

        // ongoing tasks
        node_tasks.abort_supervised();
        health_task_handle.abort();
        if let Some(zakura_endpoint_shutdown_task) = zakura_endpoint_shutdown_task {
            zakura_endpoint_shutdown_task
                .await
                .expect("unexpected panic in the Zakura endpoint shutdown task");
        }
        if zcashd_compat_task_finished {
            debug!("zcashd-compat supervisor task already exited before shutdown");
        } else if let Some(zcashd_compat_shutdown_timeout) = zcashd_compat_shutdown_timeout {
            info!(
                ?zcashd_compat_shutdown_timeout,
                "requesting zcashd-compat supervisor shutdown"
            );
            if zcashd_compat_shutdown_tx.send(true).is_err() {
                warn!("zcashd-compat supervisor shutdown request was not delivered");
            }
            if tokio::time::timeout(
                zcashd_compat_shutdown_timeout,
                &mut zcashd_compat_task_handle,
            )
            .await
            .is_err()
            {
                warn!(
                    ?zcashd_compat_shutdown_timeout,
                    "zcashd-compat supervisor did not finish before shutdown timeout; \
                     abandoning child process handle"
                );
                // The supervisor spawns zcashd without kill_on_drop, so this
                // abort abandons an already-signalled child rather than
                // SIGKILLing it mid-flush.
                zcashd_compat_task_handle.abort();
            }
        } else {
            debug!("aborting zcashd-compat supervisor task without managed child shutdown");
            zcashd_compat_task_handle.abort();
        }

        // startup tasks
        state_checkpoint_verify_handle.abort();
        old_databases_task_handle.abort();

        info!(
            "exiting Zakura: all tasks have been asked to stop, waiting for remaining tasks to finish"
        );

        Self::finish_shutdown(exit_status, writer_health.writer_failure())
    }

    fn finish_shutdown(
        exit_status: Result<(), Report>,
        writer_failure: Option<zakura_state::BoxError>,
    ) -> Result<(), Report> {
        // Another ready task can win the select after the writer publishes its failure.
        exit_status?;
        if let Some(failure) = writer_failure {
            tracing::error!(%failure, "block writer failed during shutdown");
            Err(eyre!(failure))
        } else {
            Ok(())
        }
    }

    /// Returns `false` so Zakura keeps running if zcashd-compat supervision exits unexpectedly.
    fn zcashd_compat_supervisor_should_exit(
        zcashd_compat_result: Result<Result<(), Report>, tokio::task::JoinError>,
    ) -> bool {
        zcashd_compat::set_supervision_unexpectedly_disabled_metrics();

        match zcashd_compat_result {
            Ok(Ok(())) => {
                warn!(
                    "zcashd-compat supervisor task exited unexpectedly in supervision mode; continuing without zcashd supervision"
                );
            }
            Ok(Err(err)) => {
                warn!(
                    ?err,
                    "zcashd-compat supervisor task failed in supervision mode; continuing without zcashd supervision"
                );
            }
            Err(join_err) => {
                warn!(
                    ?join_err,
                    "zcashd-compat supervisor task panicked in supervision mode; continuing without zcashd supervision"
                );
            }
        }

        false
    }

    fn handle_header_sync_fatal_event(
        event: zakura_network::zakura::HeaderSyncFatalEvent,
        shutdown: &CancellationToken,
    ) -> Result<(), Report> {
        shutdown.cancel();
        Err(eyre!(event))
    }

    fn handle_block_sync_driver_exit(shutdown: &CancellationToken) -> Result<(), Report> {
        shutdown.cancel();
        Err(eyre!(
            "critical Zakura block-sync driver exited unexpectedly"
        ))
    }

    /// Returns the bound for the state service buffer,
    /// based on the configurations of the services that use the state concurrently.
    fn state_buffer_bound(config: &ZakuradConfig) -> usize {
        // Ignore the checkpoint verify limit, because it is very large.
        // Mempool read traffic bypasses this buffer.
        //
        // TODO: do we also need to account for concurrent use across services?
        //       we could multiply the maximum by 3/2, or add a fixed constant
        [
            config.sync.download_concurrency_limit,
            config.sync.full_verify_concurrency_limit,
            inbound::downloads::MAX_INBOUND_CONCURRENCY,
        ]
        .into_iter()
        .max()
        .unwrap()
    }
}

/// Returns an error for a config that `start` can't run with.
///
/// The message keeps the "I/O operation failed" prefix that `zakurad` has always printed
/// for these errors, so existing log searches keep matching.
fn config_error(error: impl std::fmt::Display) -> Report {
    eyre!("I/O operation failed: {error}")
}

impl StartCmd {
    /// Creates the async runtime, runs the node on it until a shutdown signal or a fatal
    /// error, then stops the runtime.
    ///
    /// Returns the node's error after logging it.
    pub(crate) fn run(&self, config: Arc<ZakuradConfig>) -> Result<(), Report> {
        let runtime = new_runtime(config.mirrored_state_config().read_worker_count());

        info!("Starting zakurad");

        runtime.run_with_graceful_shutdown(|shutdown, shutdown_cleanup_required| {
            self.start(
                config,
                Vec::new(),
                None,
                shutdown,
                shutdown_cleanup_required,
            )
        })?;

        info!("stopping zakurad");

        Ok(())
    }

    /// Process the given command line options, overriding settings from
    /// a configuration file using explicit flags taken from command-line
    /// arguments, then checks the resulting config.
    pub(crate) fn override_config(
        &self,
        mut config: ZakuradConfig,
    ) -> Result<ZakuradConfig, Report> {
        if !self.filters.is_empty() {
            config.tracing.filter = Some(self.filters.join(","));
        }

        // `--zcashd-compat` is a one-way override that enables zcashd-compat mode.
        // The actual zcashd-compat guardrails are applied below using
        // `config.zcashd_compat.enabled` so CLI and config-file activation share one path.
        if self.zcashd_compat {
            config.zcashd_compat.enabled = true;
        }

        for pool in &self.reject_shielded_pools {
            if !config.mempool.reject_shielded_pools.contains(pool) {
                config.mempool.reject_shielded_pools.push(*pool);
            }
        }

        // Coinbases then pay the transparent receiver, or from NU8 the post-quantum one. An
        // address that doesn't decode starts the node without miner parameters, as it does
        // without this setting.
        if config
            .mempool
            .reject_shielded_pools
            .contains(&ShieldedPool::Ironwood)
        {
            if let Some(address) = &config.mining.miner_address {
                let decoded =
                    MinerAddress::try_from_zcash_address(&config.network.network, address.clone());
                if decoded.is_ok_and(|address| {
                    address.transparent_receiver().is_none()
                        && !matches!(
                            address,
                            MinerAddress::Unified {
                                pq_transparent: Some(_),
                                ..
                            }
                        )
                }) {
                    return Err(config_error(
                        "mempool.reject_shielded_pools lists ironwood, so coinbases pay the \
                         miner address's transparent receiver, but mining.miner_address has none",
                    ));
                }
            }
        }

        config
            .consensus
            .shielded_pool_freezes(&config.network.network)
            .map_err(config_error)?;

        if !config.zcashd_compat.enabled && !config.zcashd_compat.block_gossip_peer_ips.is_empty() {
            return Err(config_error(
                "zcashd_compat.block_gossip_peer_ips requires zcashd_compat.enabled = true",
            ));
        }

        if config.zcashd_compat.enabled {
            if !config.network.legacy_p2p() {
                return Err(config_error(
                    "zcashd-compat P2P sidecar mode requires the legacy Zcash P2P stack, \
                     because zcashd syncs from Zakura over it; set network.p2p_stack to \
                     \"legacy\" or \"dual\"",
                ));
            }

            if config.zcashd_compat.manage_zcashd {
                zcashd_compat::reject_peer_selection_extra_args(
                    &config.zcashd_compat.zcashd_extra_args,
                )
                .map_err(config_error)?;
            }

            if config.zcashd_compat.manage_zcashd {
                match zcashd_compat::effective_zcashd_source(&config.zcashd_compat) {
                    Ok(zcashd_compat::ZcashdBinarySource::Path(path))
                        if !zcashd_compat::is_command_resolvable(Path::new(&path)) =>
                    {
                        return Err(config_error(format!(
                            "zcashd-compat mode could not resolve zcashd_path={}",
                            path.display()
                        )));
                    }
                    Ok(_) => {}
                    Err(err) => return Err(config_error(err)),
                }
            }
        }

        Self::validate_consensus_config(&config).map_err(config_error)?;
        Self::validate_debug_blocksync_throughput_config(&config).map_err(config_error)?;
        Self::validate_mempool_config(&config).map_err(config_error)?;
        Self::validate_miner_mesh_config(&config).map_err(config_error)?;
        config.rpc.validate().map_err(config_error)?;

        Ok(config)
    }
}

/// The host budget `[memory] budget = "auto"` sizes from: the probe's budget
/// limit, `memory.high` included (`02 §2`), and the warning startup logs
/// with it, if any.
///
/// Refuses, naming `[memory] budget`, when the probe fails, or when a cgroup
/// hierarchy is mounted but doesn't show the process's cgroup, since the
/// probe can then miss the process's limit. Warns, naming `[memory] budget`,
/// when the limits the probe read apply but a tighter one can hide: with no
/// cgroup mount, the budget uses host RAM, and a cgroup v2 subtree mount
/// hides the parent cgroups above its root.
fn auto_host_budget(
    probe: Result<HostMemory, Report>,
) -> Result<(u64, Option<&'static str>), Report> {
    let host = probe.map_err(with_budget_hint)?;
    let warning = match host.cgroup {
        ProcessCgroup::Unmapped => {
            return Err(with_budget_hint(eyre!(
                "the mounted cgroup hierarchy doesn't show this process's cgroup, so the memory \
                 probe can't read its memory limit"
            )))
        }
        ProcessCgroup::Unmounted => Some(
            "no cgroup mount shows this process's memory cgroup, so the budget uses host RAM; \
             set [memory] budget explicitly if the process has a memory limit",
        ),
        ProcessCgroup::MappedSubtree => Some(
            "the cgroup mount hides the parent cgroups above its root, so the budget can miss \
             a tighter limit on one of them; set [memory] budget explicitly if one applies",
        ),
        ProcessCgroup::Absent | ProcessCgroup::Mapped => None,
    };
    Ok((host.budget_bytes(), warning))
}

/// The detected memory limit, when a fixed `[memory] budget` of
/// `budget_bytes` exceeds it. A failed probe gives `None`: a fixed budget is
/// the workaround where the probe fails.
fn limit_below_fixed_budget(budget_bytes: u64, probe: Result<HostMemory, Report>) -> Option<u64> {
    let detected_bytes = probe.ok()?.budget_bytes();
    (budget_bytes > detected_bytes).then_some(detected_bytes)
}

/// `error`, with how to set `[memory] budget` explicitly instead.
fn with_budget_hint(error: Report) -> Report {
    eyre!("{error}; set [memory] budget explicitly in zakura.toml")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod zakura_header_sync_driver_tests;

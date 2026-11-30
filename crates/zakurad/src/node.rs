//! In-process Zakura node lifecycle.

use eyre::Report;
use tokio_util::sync::CancellationToken;

use crate::{commands::StartCmd, components::tokio::run_until_shutdown, config::ZakuradConfig};

pub use zakura_network::zakura::CustomService;

/// Initialized services for an embedding application.
#[derive(Clone)]
pub struct NodeServices {
    /// Queries against the current best chain.
    pub read_state: zakura_state::ReadStateService,
    /// The current best chain tip.
    pub latest_chain_tip: zakura_state::LatestChainTip,
    /// An independent listener for best chain tip changes.
    pub chain_tip_change: zakura_state::ChainTipChange,
    /// The synchronizer's recent-tip status.
    pub sync_status: crate::components::sync::SyncStatus,
    /// Buffered access to the node's mempool.
    pub mempool: tower::buffer::Buffer<
        zakura_node_services::mempool::Request,
        futures::future::BoxFuture<
            'static,
            Result<zakura_node_services::mempool::Response, crate::BoxError>,
        >,
    >,
}

/// Runs a Zakura node on the current Tokio runtime until shutdown or failure.
///
/// tracing, metrics, Rayon setup, and panic hooks are the embedding
/// application's responsibility.
pub async fn run(config: ZakuradConfig, shutdown: CancellationToken) -> Result<(), Report> {
    run_with_services(config, Vec::new(), shutdown).await
}

/// Runs a Zakura node with custom p2p services
pub async fn run_with_services(
    config: ZakuradConfig,
    custom_services: Vec<CustomService>,
    shutdown: CancellationToken,
) -> Result<(), Report> {
    run_with_services_inner(config, custom_services, shutdown, None).await
}

/// Runs a node and sends its service handles after all initial tasks have started.
///
/// The receiver closes without a value if startup fails or is cancelled. Dropping
/// the receiver does not stop the node; use `shutdown` to request cleanup.
pub async fn run_with_services_ready(
    config: ZakuradConfig,
    custom_services: Vec<CustomService>,
    shutdown: CancellationToken,
    ready: tokio::sync::oneshot::Sender<NodeServices>,
) -> Result<(), Report> {
    run_with_services_inner(config, custom_services, shutdown, Some(ready)).await
}

async fn run_with_services_inner(
    config: ZakuradConfig,
    custom_services: Vec<CustomService>,
    shutdown: CancellationToken,
    ready: Option<tokio::sync::oneshot::Sender<NodeServices>>,
) -> Result<(), Report> {
    if shutdown.is_cancelled() {
        return Ok(());
    }

    let command = StartCmd::default();
    let config = command.override_config(config)?;
    let node_shutdown = CancellationToken::new();
    // One-way latch: cancelled means shutdown must await the root future's cleanup.
    let shutdown_cleanup_required = CancellationToken::new();
    let node = command.start(
        config.into(),
        custom_services,
        ready,
        node_shutdown.clone(),
        shutdown_cleanup_required.clone(),
    );

    run_until_shutdown(
        node,
        shutdown.cancelled_owned(),
        node_shutdown,
        shutdown_cleanup_required,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::{
        net::UdpSocket,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    use super::*;
    use tokio::time::timeout;
    use zakura_chain::parameters::Network;
    use zakura_network::zakura::{Peer, Service, Stream, ZakuraConnId, ZakuraPeerId};

    #[derive(Debug)]
    struct RegistrationProbe(Arc<AtomicBool>);

    impl Service for RegistrationProbe {
        fn name(&self) -> &'static str {
            "registration-probe"
        }

        fn streams(&self) -> &[Stream] {
            self.0.store(true, Ordering::Relaxed);
            &[]
        }

        fn add_peer(&self, _peer: Peer) {}

        fn remove_peer(&self, _peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {}
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn embedded_node_registers_custom_service_and_shuts_down_on_drop() {
        let _guard = zakura_test::init();
        let native_socket = UdpSocket::bind("127.0.0.1:0").expect("test UDP port is available");
        let native_addr = native_socket
            .local_addr()
            .expect("test UDP socket has an address");
        drop(native_socket);
        let identity_dir = tempfile::tempdir().expect("temporary identity directory is created");

        let mut config = ZakuradConfig::default();
        config.network.listen_addr = "127.0.0.1:0".parse().expect("valid test address");
        config.network.p2p_stack = zakura_network::P2pStack::Dual;
        config.network.initial_mainnet_peers.clear();
        config.network.cache_dir = zakura_network::CacheDir::disabled();
        config.network.identity_dir = identity_dir.path().to_owned();
        config.network.zakura.listen_addr = Some(native_addr);
        config.network.zakura.bootstrap_peers.clear();
        config.state = zakura_state::Config::ephemeral();
        let service_registered = Arc::new(AtomicBool::new(false));
        let mut node = Box::pin(run_with_services(
            config,
            vec![CustomService {
                service: Arc::new(RegistrationProbe(service_registered.clone())),
                provides: Vec::new(),
                seeks: Vec::new(),
                tx_relay_sessions: None,
            }],
            CancellationToken::new(),
        ));
        timeout(Duration::from_secs(30), async {
            loop {
                tokio::select! {
                    result = &mut node => panic!("node exited before starting: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(25)) => {}
                }
                if service_registered.load(Ordering::Relaxed)
                    && UdpSocket::bind(native_addr).is_err()
                {
                    break;
                }
            }
        })
        .await
        .expect("node registers its custom service and starts its Zakura endpoint");

        drop(node);

        let socket = timeout(Duration::from_secs(30), async {
            loop {
                if let Ok(socket) = UdpSocket::bind(native_addr) {
                    break socket;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("dropping the node future releases its Zakura endpoint");
        drop(socket);
    }

    /// A Regtest node that joins only through v2 `bootstrap_peers` and asks no legacy peer.
    fn regtest_node_config(
        p2p_stack: zakura_network::P2pStack,
        identity_dir: &std::path::Path,
        bootstrap_peers: Vec<String>,
    ) -> ZakuradConfig {
        let native_socket = UdpSocket::bind("127.0.0.1:0").expect("test UDP port is available");
        let native_addr = native_socket
            .local_addr()
            .expect("test UDP socket has an address");
        drop(native_socket);

        let mut config = ZakuradConfig::default();
        config.network.network = Network::new_regtest(Default::default());
        config.network.listen_addr = "127.0.0.1:0".parse().expect("valid test address");
        config.network.p2p_stack = p2p_stack;
        config.network.initial_mainnet_peers.clear();
        config.network.initial_testnet_peers.clear();
        config.network.cache_dir = zakura_network::CacheDir::disabled();
        config.network.identity_dir = identity_dir.to_owned();
        config.network.zakura.listen_addr = Some(native_addr);
        config.network.zakura.bootstrap_peers = bootstrap_peers;
        config.state = zakura_state::Config::ephemeral();
        config
    }

    /// Starts `config` on the current `LocalSet`, because the node future is not `Send`,
    /// and returns its services once every initial task runs.
    async fn start_node(
        config: ZakuradConfig,
        shutdown: CancellationToken,
    ) -> (tokio::task::JoinHandle<Result<(), Report>>, NodeServices) {
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let node = tokio::task::spawn_local(run_with_services_ready(
            config,
            Vec::new(),
            shutdown,
            ready_tx,
        ));
        match timeout(Duration::from_secs(60), ready_rx).await {
            Ok(Ok(services)) => (node, services),
            Ok(Err(_)) => panic!(
                "node exited before it finished starting: {:?}",
                node.await.expect("node task does not panic")
            ),
            Err(_) => panic!("node did not finish starting in time"),
        }
    }

    async fn stop_node(
        node: tokio::task::JoinHandle<Result<(), Report>>,
        shutdown: CancellationToken,
    ) {
        shutdown.cancel();
        timeout(Duration::from_secs(60), node)
            .await
            .expect("node stops in time")
            .expect("node task does not panic")
            .expect("node stops without an error");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zakura_only_node_finishes_starting() {
        let _guard = zakura_test::init();
        let identity_dir = tempfile::tempdir().expect("temporary identity directory is created");
        let config = regtest_node_config(
            zakura_network::P2pStack::Zakura,
            identity_dir.path(),
            Vec::new(),
        );

        let shutdown = CancellationToken::new();
        tokio::task::LocalSet::new()
            .run_until(async {
                let (node, _services) = start_node(config, shutdown.clone()).await;
                stop_node(node, shutdown).await;
            })
            .await;
    }
}

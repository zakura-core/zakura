//! Zakura P2P dependency, identity, handshake, and protocol-handler scaffolding.
//!
//! This module holds the privacy-preserving endpoint posture, persistent
//! identity storage surface, and bounded Zakura handshake wire types. The QUIC
//! transport lives in `zakura-quic`.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use zakura_node_services::task::spawn_erased_named;
use zakura_quic::{NodeAddr, NodeId};
use zakura_rt::sync::CancellationToken;

use crate::{
    meta_addr::{MetaAddr, MetaAddrChange},
    PeerSocketAddr,
};

mod block_sync;
pub mod bpv1;
mod discovery;
#[cfg(all(test, not(zakura_sim)))]
mod example_reactor;
mod handler;
mod handshake;
mod header_sync;
mod ip;
mod legacy_gossip;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub(crate) mod machine_test;
pub mod memory;
mod node_envelope;
mod peer_memory;
mod regulation;
mod retired_seed_node_ids;
#[cfg(any(test, feature = "zakura-testkit", zakura_sim))]
pub mod testkit;
mod trace;
pub mod transport;
mod tx_relay;
pub mod wire_codec;

pub use block_sync::*;
pub use bpv1::{
    bpv1_service_id, Bpv1Handle, Bpv1Ports, Bpv1Service, Bpv1Startup, ZakuraBpv1Config,
    ZAKURA_CAP_BPV1,
};
pub use discovery::*;
pub use handler::*;
pub use handshake::*;
pub use header_sync::*;
pub(crate) use ip::{admission_host, canonical_ip};
pub use legacy_gossip::*;
pub use peer_memory::*;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use regulation::{replay_cadence_bytes, CadenceReplaySummary};
#[cfg(zakura_sim)]
pub use regulation::{FreeSlots, SessionOwnership, SessionSlotsProbe};
pub use retired_seed_node_ids::retired_seed_replacements;
pub use trace::{
    commit_state_trace, peer_label as zakura_trace_peer_label,
    reject_reason_label as zakura_trace_reject_reason_label, ZakuraTrace, ZakuraTraceEvent,
    BLOCK_SYNC_TABLE, COMMIT_STATE_TABLE, CONN_TABLE, HANDSHAKE_TABLE, HEADER_SYNC_TABLE,
    LEGACY_REQUEST_TABLE, MEMORY_TABLE, QUEUE_SEND_TABLE, QUIC_CONN_TABLE, RATELIMIT_TABLE,
    STREAM_TABLE,
};
pub use transport::*;
#[cfg(zakura_sim)]
pub use tx_relay::sim as tx_relay_sim;
pub use tx_relay::{
    tx_relay_service, tx_relay_service_id, MayCool, TxRelaySessions, TxRelayStartup,
    ZakuraTxRelayConfig,
};

#[cfg(any(test, feature = "zakura-testkit"))]
pub(crate) use handler::run_native_initiator_handshake_without_trace as run_native_initiator_handshake;

#[cfg(test)]
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Capability bit for the legacy gossip compatibility service.
pub const ZAKURA_CAP_LEGACY_GOSSIP: u64 = 1 << 0;

/// Capability bit for the native discovery service (stream version 2).
pub const ZAKURA_CAP_DISCOVERY: u64 = 1 << 9;

/// Capability bit for the native header-sync service.
///
/// Bit `1 << 4` belonged to the retired predecessor protocol and remains unused.
pub const ZAKURA_CAP_HEADER_SYNC: u64 = 1 << 10;

// Bit `1 << 1` advertised the retired header-sync stream that correlated responses by order.
// Do not assign it to another service.
// Bit `1 << 3` identified the retired block-sync stream version 2. Do not reuse it.
// Bit `1 << 4` identifies the retired predecessor header-sync protocol.
// Bit `1 << 5` identified the retired header-sync stream version 8. Do not reuse it.
// Bits 6 and 7 are reserved for spentness hints and wallet transaction submission.
// Bit `1 << 8` identifies block sync (stream version 3) in `block_sync::wire`.
// Bit `1 << 2` identified the retired discovery stream version 1. Do not reuse it.
// Bit `1 << 12` identified the retired BPv1 stream version 1. Do not reuse it.

/// Production default for per-service peer caps.
pub const DEFAULT_SERVICE_MAX_PEERS: usize = 256;
/// Production default for per-service bounded inbound work queues.
pub const DEFAULT_SERVICE_INBOUND_QUEUE_DEPTH: usize = 128;
/// Production default for per-service bounded outbound work queues.
pub const DEFAULT_SERVICE_OUTBOUND_QUEUE_DEPTH: usize = 128;
/// Production default for demand-gated service escalations.
pub const DEFAULT_SERVICE_MAX_PENDING_ESCALATIONS: usize = 32;

/// Per-service peer and queue limits owned by a Zakura service reactor.
///
/// `max_inbound_peers` and `max_outbound_peers` default to `None` (unset),
/// meaning the node's connection cap `N_cap` (`DEFAULT_SERVICE_MAX_PEERS` = 256
/// when `[network.zakura] max_connections` is also unset, `02 §8`).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServicePeerLimits {
    /// Maximum inbound peers this service admits (`None` = node connection cap `N_cap`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_inbound_peers: Option<usize>,
    /// Maximum outbound peers this service admits (`None` = node connection cap `N_cap`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_outbound_peers: Option<usize>,
    /// Inbound queue depth reserved for this service.
    ///
    /// Reserved for future transport queue wiring; not enforced in this phase.
    pub inbound_queue_depth: usize,
    /// Outbound queue depth reserved for this service.
    ///
    /// Reserved for future transport queue wiring; not enforced in this phase.
    pub outbound_queue_depth: usize,
    /// Maximum service escalations that may be pending admission.
    ///
    /// Reserved for future lazy service escalation; not enforced in this phase.
    pub max_pending_escalations: usize,
}

impl Default for ServicePeerLimits {
    fn default() -> Self {
        Self {
            max_inbound_peers: None,
            max_outbound_peers: None,
            inbound_queue_depth: DEFAULT_SERVICE_INBOUND_QUEUE_DEPTH,
            outbound_queue_depth: DEFAULT_SERVICE_OUTBOUND_QUEUE_DEPTH,
            max_pending_escalations: DEFAULT_SERVICE_MAX_PENDING_ESCALATIONS,
        }
    }
}

impl ServicePeerLimits {
    /// Effective inbound peer cap when the node connection cap is `connection_cap`.
    #[inline]
    pub const fn effective_max_inbound_peers(&self, connection_cap: usize) -> usize {
        match self.max_inbound_peers {
            Some(limit) => limit,
            None => connection_cap,
        }
    }

    /// Effective outbound peer cap when the node connection cap is `connection_cap`.
    #[inline]
    pub const fn effective_max_outbound_peers(&self, connection_cap: usize) -> usize {
        match self.max_outbound_peers {
            Some(limit) => limit,
            None => connection_cap,
        }
    }

    /// Effective inbound peer cap using [`DEFAULT_SERVICE_MAX_PEERS`] when unset.
    #[inline]
    pub const fn max_inbound(&self) -> usize {
        self.effective_max_inbound_peers(DEFAULT_SERVICE_MAX_PEERS)
    }

    /// Effective outbound peer cap using [`DEFAULT_SERVICE_MAX_PEERS`] when unset.
    #[inline]
    pub const fn max_outbound(&self) -> usize {
        self.effective_max_outbound_peers(DEFAULT_SERVICE_MAX_PEERS)
    }

    /// Effective peer cap in `direction`, using [`DEFAULT_SERVICE_MAX_PEERS`]
    /// when unset.
    #[inline]
    pub const fn max_for(&self, direction: ServicePeerDirection) -> usize {
        match direction {
            ServicePeerDirection::Inbound => self.max_inbound(),
            ServicePeerDirection::Outbound => self.max_outbound(),
        }
    }

    /// Whether the operator explicitly configured either inbound or outbound peer limits.
    #[inline]
    pub const fn has_explicit_peer_caps(&self) -> bool {
        self.max_inbound_peers.is_some() || self.max_outbound_peers.is_some()
    }

    /// Resolve unset (`None`) peer caps to `connection_cap` (`02 §8`).
    #[inline]
    pub const fn resolved_for_connections(mut self, connection_cap: usize) -> Self {
        if self.max_inbound_peers.is_none() {
            self.max_inbound_peers = Some(connection_cap);
        }
        if self.max_outbound_peers.is_none() {
            self.max_outbound_peers = Some(connection_cap);
        }
        self
    }
}

/// Local service admission result.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ServiceAdmissionDecision {
    /// The service accepted the typed peer session.
    Admit,
    /// The local service-specific peer cap is full.
    RejectFull,
    /// The peer is not useful for this service right now.
    RejectNotUseful,
}

/// Direction of the underlying Zakura connection.
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
pub enum ServicePeerDirection {
    /// The remote peer dialed this node.
    Inbound,
    /// This node dialed the remote peer.
    Outbound,
}

/// Monotonically increasing transport connection generation.
pub type ZakuraConnId = u64;

impl ServicePeerDirection {
    pub(crate) fn trace_label(self) -> &'static str {
        match self {
            Self::Inbound => "inbound",
            Self::Outbound => "outbound",
        }
    }
}

/// Current admitted peer counts and slot availability for one service.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ServicePeerSnapshot {
    /// Currently admitted inbound peers.
    pub inbound_peers: usize,
    /// Currently admitted outbound peers.
    pub outbound_peers: usize,
    /// Free inbound slots under the configured cap.
    pub inbound_slots_free: usize,
    /// Free outbound slots under the configured cap.
    pub outbound_slots_free: usize,
}

impl ServicePeerSnapshot {
    /// Build a snapshot from current admitted counts.
    pub fn new(inbound_peers: usize, outbound_peers: usize, limits: ServicePeerLimits) -> Self {
        Self {
            inbound_peers,
            outbound_peers,
            inbound_slots_free: limits.max_inbound().saturating_sub(inbound_peers),
            outbound_slots_free: limits.max_outbound().saturating_sub(outbound_peers),
        }
    }
}

impl Default for ServicePeerSnapshot {
    fn default() -> Self {
        Self::new(0, 0, ServicePeerLimits::default())
    }
}

/// How long the legacy->Zakura liveness keeper waits for the upgraded QUIC
/// connection to register with the supervisor before giving up.
///
/// The native dial spawned by the upgrade is asynchronous, so the peer only
/// appears in the supervisor's registered set a little later. If it never
/// registers (the dial failed), the keeper exits without marking the peer live,
/// so the outbound crawler reconnects to it normally.
const ZAKURA_LIVENESS_APPEAR_TIMEOUT: Duration = Duration::from_secs(15);

/// How often the keeper refreshes an upgraded peer's legacy address-book entry.
///
/// Must stay below [`constants::MIN_PEER_RECONNECTION_DELAY`](crate::constants::MIN_PEER_RECONNECTION_DELAY)
/// so the `Responded` liveness never ages into a reconnection candidate while
/// the Zakura connection is alive.
const ZAKURA_LIVENESS_REFRESH_INTERVAL: Duration = Duration::from_secs(45);

/// The result of routing a mutually P2P-v2-capable legacy handshake.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ZakuraUpgradeOutcome {
    /// The peer was authenticated and registered with the Zakura supervisor.
    Upgraded {
        /// The authenticated Zakura/Iroh peer identity.
        peer_id: ZakuraPeerId,
        /// The exact supervisor connection generation created by this handoff.
        conn_id: ZakuraConnId,
    },

    /// The peer was authenticated, but a better duplicate connection already exists.
    Duplicate {
        /// The authenticated Zakura/Iroh peer identity.
        peer_id: ZakuraPeerId,
    },

    /// The upgrade was rejected neutrally.
    Rejected {
        /// The neutral rejection reason.
        reason: ZakuraRejectReason,
    },
}

/// Result of handing one legacy connection to the native supervisor.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum ZakuraNativeHandoff {
    /// The handoff observed one exact newly registered native generation.
    Registered(ZakuraConnId),
    /// The peer identity already had a connection or a pending handoff.
    Duplicate,
    /// The native dial or registration wait failed.
    Failed,
}

/// Ownership result for a maintained dial requested by a legacy handoff.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum ZakuraUpgradeDialStart {
    /// This handoff started and owns the maintained dial.
    Started,
    /// An earlier handoff owns the maintained dial.
    AlreadyRunning,
    /// The dial address contains an invalid peer identity.
    InvalidPeerId,
    /// An earlier upgrade dial to this peer ended on an ALPN mismatch less
    /// than [`ZAKURA_ALPN_MISMATCH_BACKOFF`] ago (zakura-quic DIAL-5).
    AlpnBackoff,
}

/// An error from the Zakura handshake upgrade hook.
#[derive(Error, Debug)]
pub enum ZakuraUpgradeError {
    /// Local config and the remote service bit selected Zakura, but no supervisor exists yet.
    #[error("Zakura P2P v2 upgrade selected but no Zakura handshake connector is available")]
    Unavailable,
}

/// Handle used by the legacy handshake to enter the Zakura P2P upgrade path.
///
/// After a mutually P2P-v2-capable legacy `version`/`verack` exchange, the legacy
/// handshake swaps a bounded upgrade prelude over the TCP stream to learn the
/// peer's Zakura node address, then uses this connector to dial it over QUIC.
#[derive(Clone, Debug, Default)]
pub struct ZakuraHandshakeConnector {
    /// The live Zakura endpoint, used to read our own dial hints and to dial a
    /// peer over QUIC once the legacy upgrade prelude exchange reveals its
    /// Zakura node address.
    endpoint: Option<ZakuraEndpoint>,
    #[cfg(test)]
    test_outcome: Option<(Arc<AtomicUsize>, ZakuraUpgradeOutcome)>,
}

impl ZakuraHandshakeConnector {
    /// Create a placeholder connector for a node that can advertise P2P v2, but
    /// has no live Zakura endpoint, so it cannot complete a handoff.
    pub fn unavailable() -> Self {
        Self {
            endpoint: None,
            #[cfg(test)]
            test_outcome: None,
        }
    }

    /// Create a connector backed by the live Zakura endpoint, so the legacy
    /// handshake can exchange dial hints and connect to the peer over QUIC.
    pub(crate) fn new_with_endpoint(endpoint: ZakuraEndpoint) -> Self {
        Self {
            endpoint: Some(endpoint),
            #[cfg(test)]
            test_outcome: None,
        }
    }

    /// Records in the trace where a peer connected from and which software it runs, once
    /// its legacy connection has been upgraded to Zakura. `addr` is the address as the
    /// node's privacy setting allows it to be written. Does nothing without a live Zakura
    /// endpoint.
    pub(crate) fn trace_upgraded_peer(
        &self,
        peer_id: &ZakuraPeerId,
        addr: &str,
        user_agent: &str,
        inbound: bool,
    ) {
        if let Some(endpoint) = self.endpoint.as_ref() {
            endpoint
                .trace()
                .emit_peer_upgraded(peer_id, addr, user_agent, inbound);
        }
    }

    /// Returns our local Zakura dial hints (iroh node id, and direct addresses
    /// each encoded as a `SocketAddr` string) for the legacy upgrade prelude, or
    /// `None` if this node has no live Zakura endpoint.
    pub(crate) async fn local_iroh_hints(&self) -> Option<(Vec<u8>, Vec<Vec<u8>>)> {
        let endpoint = self.endpoint.as_ref()?;
        Some(endpoint.local_upgrade_hints().await)
    }

    /// Dial a peer over Zakura QUIC using the node id and direct-address hints it
    /// advertised in the legacy upgrade prelude, then wait until the connection
    /// registers with the local supervisor.
    ///
    /// The legacy side drops its TCP connection once the upgrade is selected, so
    /// the Zakura request adapter must have a usable outbound handle before the
    /// handoff reports success.
    pub(crate) async fn spawn_zakura_dial_to_hints_and_wait(
        &self,
        peer_id: &ZakuraPeerId,
        node_id: &[u8],
        direct_addresses: &[Vec<u8>],
    ) -> ZakuraNativeHandoff {
        let Some(endpoint) = self.endpoint.as_ref() else {
            return ZakuraNativeHandoff::Failed;
        };
        let Some(node_addr) = node_addr_from_hints(node_id, direct_addresses) else {
            return ZakuraNativeHandoff::Failed;
        };
        let registration_wait = match endpoint
            .supervisor()
            .begin_connection_registration_wait(peer_id)
            .await
        {
            ZakuraConnectionRegistrationWaitStart::Waiting(registration_wait) => registration_wait,
            ZakuraConnectionRegistrationWaitStart::Duplicate => {
                return ZakuraNativeHandoff::Duplicate;
            }
            ZakuraConnectionRegistrationWaitStart::Unavailable => {
                return ZakuraNativeHandoff::Failed;
            }
        };
        let dial_start = endpoint.start_upgrade_native_dial(node_addr);
        // The legacy handshake runs this hand-off inside `HANDSHAKE_TIMEOUT`,
        // which is shorter than the registration wait, so the timeout can drop
        // this future before it returns. Cancel the dial we started from a drop
        // guard, so that path also stops it. Otherwise a malicious legacy
        // responder could repeat failed upgrades with distinct node ids and
        // leak a redialing task and its outbound QUIC traffic per upgrade.
        let cancel_guard = match dial_start {
            ZakuraUpgradeDialStart::Started => Some(UpgradeDialCancelGuard { endpoint, peer_id }),
            ZakuraUpgradeDialStart::AlreadyRunning => None,
            ZakuraUpgradeDialStart::InvalidPeerId | ZakuraUpgradeDialStart::AlpnBackoff => {
                return ZakuraNativeHandoff::Failed;
            }
        };
        let conn_id = registration_wait.wait(ZAKURA_LIVENESS_APPEAR_TIMEOUT).await;
        match (cancel_guard, conn_id) {
            // The peer registered, so the dial now owns a live connection.
            (Some(cancel_guard), Some(conn_id)) => {
                cancel_guard.disarm();
                ZakuraNativeHandoff::Registered(conn_id)
            }
            (None, Some(_)) => ZakuraNativeHandoff::Duplicate,
            // A dropped guard cancels the dial this hand-off started.
            (_, None) => ZakuraNativeHandoff::Failed,
        }
    }

    /// Wait until the upgraded peer's inbound native QUIC connection registers
    /// with the local supervisor.
    ///
    /// Used by the inbound legacy responder, which does not dial: after sending
    /// `Accept` the remote peer is expected to dial our advertised Zakura
    /// endpoint, and our iroh router registers that connection separately. The
    /// outer handshake drops the legacy TCP connection once the upgrade is
    /// reported, so the responder must confirm a usable Zakura replacement
    /// exists first. Returns [`ZakuraNativeHandoff::Failed`] if the peer never
    /// registers within [`ZAKURA_LIVENESS_APPEAR_TIMEOUT`] or this node has no
    /// live endpoint. The caller retains the legacy connection after a failed
    /// handoff.
    pub(crate) async fn wait_for_zakura_registration(
        &self,
        peer_id: &ZakuraPeerId,
    ) -> ZakuraNativeHandoff {
        let Some(endpoint) = self.endpoint.as_ref() else {
            return ZakuraNativeHandoff::Failed;
        };
        let registration_wait = match endpoint
            .supervisor()
            .begin_connection_registration_wait(peer_id)
            .await
        {
            ZakuraConnectionRegistrationWaitStart::Waiting(registration_wait) => registration_wait,
            ZakuraConnectionRegistrationWaitStart::Duplicate => {
                return ZakuraNativeHandoff::Duplicate;
            }
            ZakuraConnectionRegistrationWaitStart::Unavailable => {
                return ZakuraNativeHandoff::Failed;
            }
        };
        registration_wait
            .wait(ZAKURA_LIVENESS_APPEAR_TIMEOUT)
            .await
            .map_or(ZakuraNativeHandoff::Failed, ZakuraNativeHandoff::Registered)
    }

    /// Keep an upgraded peer's legacy address-book entry live while the
    /// maintained native dial owns the peer.
    ///
    /// After a legacy->Zakura upgrade the legacy TCP connection is dropped, so
    /// nothing else refreshes the peer's `Responded` liveness. Without this, the
    /// crawler re-dials the peer once its entry ages past
    /// [`constants::MIN_PEER_RECONNECTION_DELAY`](crate::constants::MIN_PEER_RECONNECTION_DELAY),
    /// re-running the upgrade and churning the QUIC connection. The keeper
    /// continues refreshing across native reconnects. It stops when the
    /// maintained native dial ends.
    ///
    /// Only meaningful for outbound connections, where `book_addr` is the
    /// dialable remote address the crawler would otherwise reconnect to. Does
    /// nothing without a live endpoint.
    ///
    /// `address_book_updater` belongs to the legacy address book. Legacy code
    /// stays on tokio, so it's tokio's sender in both builds.
    pub(crate) fn spawn_legacy_liveness_keeper(
        &self,
        peer_id: ZakuraPeerId,
        book_addr: PeerSocketAddr,
        address_book_updater: tokio::sync::mpsc::Sender<MetaAddrChange>,
    ) {
        let Some(endpoint) = self.endpoint.as_ref() else {
            return;
        };
        let Some(dial_lifetime) = endpoint.upgrade_dial_lifetime(&peer_id) else {
            return;
        };
        spawn_erased_named(
            "legacy_liveness_keeper",
            run_legacy_liveness_keeper(
                book_addr,
                address_book_updater,
                dial_lifetime,
                ZAKURA_LIVENESS_REFRESH_INTERVAL,
            ),
        );
    }

    /// Returns the deterministic upgrade outcome injected for handshake routing
    /// tests (incrementing the call counter), if one was configured.
    #[cfg(test)]
    pub(crate) fn consume_test_outcome(&self) -> Option<ZakuraUpgradeOutcome> {
        let (calls, outcome) = self.test_outcome.as_ref()?;
        calls.fetch_add(1, Ordering::SeqCst);
        Some(outcome.clone())
    }

    /// Create a deterministic connector for handshake routing tests.
    #[cfg(test)]
    pub(crate) fn for_test(calls: Arc<AtomicUsize>, outcome: ZakuraUpgradeOutcome) -> Self {
        Self {
            endpoint: None,
            test_outcome: Some((calls, outcome)),
        }
    }
}

/// Cancels the maintained upgrade dial that a hand-off started, unless the
/// hand-off disarms it after the peer registers.
struct UpgradeDialCancelGuard<'a> {
    endpoint: &'a ZakuraEndpoint,
    peer_id: &'a ZakuraPeerId,
}

impl UpgradeDialCancelGuard<'_> {
    /// Leave the dial running. The guard holds only references, so forgetting
    /// it leaks nothing.
    fn disarm(self) {
        std::mem::forget(self);
    }
}

impl Drop for UpgradeDialCancelGuard<'_> {
    fn drop(&mut self) {
        self.endpoint.cancel_upgrade_native_dial(self.peer_id);
    }
}

/// Builds a dial address from the node id and direct-address hints a peer
/// advertised in a legacy upgrade prelude.
///
/// Direct addresses are carried as `SocketAddr` strings (the same encoding used
/// by configured bootstrap peers), so each entry is parsed back into a
/// `SocketAddr`. Returns `None` if the node id is malformed or no direct address
/// parses, since a peer with no reachable address cannot be dialed.
fn node_addr_from_hints(node_id: &[u8], direct_addresses: &[Vec<u8>]) -> Option<NodeAddr> {
    let node_id = NodeId::try_from(node_id).ok()?;

    let mut direct: Vec<std::net::SocketAddr> = direct_addresses
        .iter()
        .filter_map(|address| std::str::from_utf8(address).ok()?.parse().ok())
        .collect();

    if direct.is_empty() {
        return None;
    }
    // Keep the sorted, duplicate-free order Iroh's address set used to give.
    direct.sort_unstable();
    direct.dedup();

    Some(NodeAddr::with_addrs(node_id, direct))
}

/// Refresh an upgraded peer's legacy `Responded` liveness while its maintained
/// native dial owns the peer.
///
/// See [`ZakuraHandshakeConnector::spawn_legacy_liveness_keeper`]. A successful
/// upgrade already proves that the peer registered. The keeper exits when dial
/// ownership ends or when the address book updater closes.
async fn run_legacy_liveness_keeper(
    book_addr: PeerSocketAddr,
    address_book_updater: tokio::sync::mpsc::Sender<MetaAddrChange>,
    dial_lifetime: CancellationToken,
    refresh_interval: Duration,
) {
    loop {
        // Refresh the peer's `Responded` liveness so the crawler treats it as a
        // live (Zakura) peer instead of re-dialing it over legacy TCP.
        let sent = zakura_rt::select! {
            biased;
            _ = dial_lifetime.cancelled() => return,
            sent = address_book_updater.send(MetaAddr::new_responded(book_addr, None)) => sent,
        };
        if sent.is_err() {
            // The address book updater is gone: the node is shutting down.
            break;
        }

        zakura_rt::select! {
            biased;
            _ = dial_lifetime.cancelled() => break,
            _ = zakura_rt::time::sleep(refresh_interval) => {}
        }
    }
}

/// Resumes a task's panic on the caller, and otherwise returns its result.
///
/// A cancelled task stays an `Err`. This is `zakura_chain`'s
/// `check_for_panics_with(false)` for `zakura_rt`'s `JoinError`, which
/// `zakura-chain` can't name.
fn resume_task_panic<T>(
    result: Result<T, zakura_rt::task::JoinError>,
) -> Result<T, zakura_rt::task::JoinError> {
    result.map_err(|error| match error.try_into_panic() {
        Ok(payload) => std::panic::resume_unwind(payload),
        Err(error) => error,
    })
}

#[cfg(any(test, feature = "p2p-fuzz"))]
pub use header_sync::{
    trace_header_publisher_bytes, trace_header_reactor_bytes, HeaderMachineFailure,
    HeaderMachinePhase, HeaderPublisherHistory, HeaderPublisherStep,
    HeaderPublisherSubscriptionView, HeaderPublisherView, HeaderReactorHistory,
    HeaderReactorReadView, HeaderReactorSessionView, HeaderReactorStallView, HeaderReactorStep,
    HeaderReactorView,
};
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CacheDir, Config};

    #[test]
    fn zakura_secret_key_path_uses_identity_dir() {
        let config = Config {
            cache_dir: CacheDir::custom_path("/tmp/zakura-cache"),
            identity_dir: "/tmp/zakura-identities".into(),
            ..Config::default()
        };
        let key_file =
            crate::config::zakura_secret_key_file_path(&config.identity_dir, &config.network);

        assert!(
            !key_file.starts_with("/tmp/zakura-cache"),
            "Zakura identity keys must not be stored under the peer cache directory",
        );
        assert_eq!(
            key_file
                .parent()
                .and_then(|path| path.file_name())
                .and_then(|name| name.to_str()),
            Some("zakura-identities"),
            "Zakura identity keys must be stored under network.identity_dir",
        );
        assert_eq!(
            key_file.file_name().and_then(|name| name.to_str()),
            Some("mainnet.zakura-iroh-secret-key"),
        );
    }

    fn test_book_addr() -> PeerSocketAddr {
        "127.0.0.1:18233"
            .parse::<std::net::SocketAddr>()
            .expect("valid socket addr")
            .into()
    }

    /// The keeper refreshes `Responded` liveness across native reconnects and
    /// stops when maintained dial ownership ends.
    #[tokio::test]
    async fn legacy_liveness_keeper_refreshes_until_dial_ownership_ends() {
        let (updater_tx, mut updater_rx) = tokio::sync::mpsc::channel(16);
        let dial_lifetime = CancellationToken::new();

        let keeper = tokio::spawn(run_legacy_liveness_keeper(
            test_book_addr(),
            updater_tx,
            dial_lifetime.clone(),
            Duration::from_millis(250),
        ));

        let first_change = tokio::time::timeout(Duration::from_secs(1), updater_rx.recv())
            .await
            .expect("keeper refreshes liveness after the peer registers")
            .expect("the keeper holds the sender open");
        assert!(
            matches!(first_change, MetaAddrChange::UpdateResponded { addr, .. } if addr == test_book_addr()),
            "keeper should refresh the upgraded peer's responded liveness, got {first_change:?}",
        );

        // A native disconnect does not release maintained dial ownership, so
        // no connection-registration update tells the keeper to stop.
        let reconnect_change = tokio::time::timeout(Duration::from_secs(1), updater_rx.recv())
            .await
            .expect("keeper refreshes liveness during a native reconnect")
            .expect("the keeper holds the sender open");
        assert!(
            matches!(reconnect_change, MetaAddrChange::UpdateResponded { addr, .. } if addr == test_book_addr()),
            "keeper should suppress legacy dials during a native reconnect, got {reconnect_change:?}",
        );

        dial_lifetime.cancel();
        tokio::time::timeout(Duration::from_secs(2), keeper)
            .await
            .expect("keeper exits after maintained dial ownership ends")
            .expect("keeper task does not panic");
    }

    /// Canceled dial ownership prevents a delayed keeper task from publishing
    /// a stale liveness update.
    #[tokio::test]
    async fn legacy_liveness_keeper_exits_when_dial_ownership_already_ended() {
        let (updater_tx, mut updater_rx) = tokio::sync::mpsc::channel(16);
        let dial_lifetime = CancellationToken::new();
        dial_lifetime.cancel();

        let keeper = tokio::spawn(run_legacy_liveness_keeper(
            test_book_addr(),
            updater_tx,
            dial_lifetime,
            Duration::from_millis(20),
        ));

        tokio::time::timeout(Duration::from_secs(2), keeper)
            .await
            .expect("keeper exits after observing canceled dial ownership")
            .expect("keeper task does not panic");

        assert!(
            updater_rx.try_recv().is_err(),
            "keeper must not refresh liveness after dial ownership ends",
        );
    }
}

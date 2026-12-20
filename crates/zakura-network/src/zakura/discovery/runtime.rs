//! Wiring helpers for constructing the native discovery runtime handle.

use std::net::SocketAddr;

use zakura_quic::NodeSecretKey;
use zakura_rt::sync::watch;

use crate::zakura::{ServicePeerLimits, ZakuraHandshakeConfig, ZakuraPeerId};

use super::protocol::{
    DiscoveryWireError, ZakuraDiscoveryConfig, ZakuraDiscoveryHandle, ZakuraDiscoveryLocalConfig,
    ZakuraServiceId, DEFAULT_DISCOVERY_CONNECTION_HEADROOM,
};
use super::sequence_file::AuthoredSequenceFile;

/// Services advertised in this node's discovery self-record.
pub(crate) fn default_advertised_services() -> Vec<ZakuraServiceId> {
    vec![
        ZakuraServiceId::discovery(),
        ZakuraServiceId::block_sync(),
        ZakuraServiceId::header_sync(),
        ZakuraServiceId::service_discovery(),
    ]
}

/// Reserves at least one connection slot per configured bootstrap peer so
/// bootstrap dials are never starved by discovered-peer dials.
pub(crate) fn effective_discovery_connection_headroom(bootstrap_peer_count: usize) -> usize {
    DEFAULT_DISCOVERY_CONNECTION_HEADROOM.max(bootstrap_peer_count)
}

/// Builds a discovery runtime handle from the local node identity and the
/// negotiated network parameters. With a `sequence_file`, the handle seeds its
/// first self-record sequence from the stored one and stores each sequence it
/// authors.
///
/// `max_zakura_connections` is the ordinary connection cap, which sets
/// discovery's soft cap. `admitted_connections` is every connection the node
/// admits, preferred gateways' places included
/// ([`ZakuraLocalLimits::total_connections`](crate::zakura::ZakuraLocalLimits::total_connections)).
/// Every one of them may run a discovery session, so the unset peer caps
/// resolve to it, as header sync's and block sync's do.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_discovery_handle(
    secret_key: NodeSecretKey,
    sequence_file: Option<AuthoredSequenceFile>,
    direct_addrs: Vec<SocketAddr>,
    advertised_services: Vec<ZakuraServiceId>,
    handshake: &ZakuraHandshakeConfig,
    max_zakura_connections: usize,
    admitted_connections: usize,
    bootstrap_peer_count: usize,
    connected: watch::Receiver<Vec<ZakuraPeerId>>,
) -> Result<ZakuraDiscoveryHandle, DiscoveryWireError> {
    let local_config = ZakuraDiscoveryLocalConfig {
        secret_key,
        direct_addrs,
        services: advertised_services,
        zakura_protocol_min: handshake.zakura_protocol_min,
        zakura_protocol_max: handshake.zakura_protocol_max,
        network_id: handshake.network_id,
        chain_id: handshake.chain_id,
        last_authored_sequence: sequence_file.as_ref().and_then(AuthoredSequenceFile::load),
    };
    let config = ZakuraDiscoveryConfig {
        max_zakura_connections,
        discovery_connection_headroom: effective_discovery_connection_headroom(
            bootstrap_peer_count,
        ),
        peer_limits: ServicePeerLimits::default().resolved_for_connections(admitted_connections),
        ..ZakuraDiscoveryConfig::default()
    };
    let handle = ZakuraDiscoveryHandle::new(local_config, config, connected)?;
    Ok(match sequence_file {
        Some(file) => handle.with_sequence_file(file),
        None => handle,
    })
}

#[cfg(test)]
mod tests {
    use zakura_chain::parameters::Network;

    use super::*;

    /// Production builds the handle through this function, so the stored
    /// sequence must seed the first record here, whatever the wall clock says.
    #[tokio::test]
    async fn the_stored_sequence_seeds_the_first_record() {
        let dir = tempfile::tempdir().unwrap();
        let file = || AuthoredSequenceFile::new(dir.path().join("sequence"));
        // Far ahead of the wall clock, as after a backward clock step.
        let stored = u64::MAX / 2;
        file().store(stored).unwrap();
        let (_connected_tx, connected) = watch::channel(Vec::new());
        let handle = build_discovery_handle(
            NodeSecretKey::generate(),
            Some(file()),
            Vec::new(),
            default_advertised_services(),
            &ZakuraHandshakeConfig::for_network(&Network::Mainnet),
            8,
            8,
            0,
            connected,
        )
        .unwrap();
        assert_eq!(handle.current_self_record().body.sequence, stored + 1);
        assert_eq!(file().load(), Some(stored + 1));
    }

    /// Review 4986063963 (F-1140): discovery caps its sessions in each
    /// direction at every connection the node admits, preferred gateways'
    /// places included, as production passes them, and not at the 256
    /// fallback for unset caps.
    #[test]
    fn discovery_peer_caps_follow_the_node_connection_cap() {
        let mut config = crate::Config::default();
        config.zakura.max_connections = Some(300);
        let limits = crate::zakura::ZakuraLocalLimits::from_config(&config);
        let (_connected_tx, connected) = watch::channel(Vec::new());
        let handle = build_discovery_handle(
            NodeSecretKey::generate(),
            None,
            Vec::new(),
            default_advertised_services(),
            &ZakuraHandshakeConfig::for_network(&Network::Mainnet),
            limits.max_connections,
            limits.total_connections(),
            0,
            connected,
        )
        .unwrap();
        let snapshot = handle.peer_snapshot();
        let admitted = limits.total_connections();
        assert!(admitted > 300, "the gateways' places count: {admitted}");
        assert_eq!(snapshot.inbound_slots_free, admitted);
        assert_eq!(snapshot.outbound_slots_free, admitted);
    }
}

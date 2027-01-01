//! `tx-relay`, the v2 service that moves transactions between peers and
//! hands them to the pool core.
//!
//! [`machine`] is the service's pure state machine, whose module docs state
//! its rules, and [`service`] the IO that drives it against the pool and the
//! wire.

// The cluster, conformance and service tests and their node stand-ins need
// the testkit's QUIC nodes, which the simulator's build leaves out.
#[cfg(all(test, not(zakura_sim)))]
mod cluster_tests;
pub(crate) mod config;
#[cfg(all(test, not(zakura_sim)))]
mod conformance_tests;
pub(crate) mod machine;
pub(in crate::zakura) mod pause;
pub(crate) mod service;
#[cfg(all(test, not(zakura_sim)))]
mod service_tests;
pub(crate) mod sessions;
#[cfg(zakura_sim)]
pub mod sim;
#[cfg(all(test, not(zakura_sim)))]
mod test_node;
pub(crate) mod wire;
#[cfg(test)]
mod wire_tests;

pub use config::ZakuraTxRelayConfig;
pub use service::{MayCool, TxRelayService};
pub use sessions::TxRelaySessions;

use std::sync::Arc;

use zakura_node_services::mempool::port::PoolHandle;

use super::{
    bpv1::{overlap::overlap, tx_holders::TxHolders},
    memory::MemoryPool,
    CustomService, ZakuraServiceId,
};

/// The service id `tx-relay` advertises and seeks in discovery. It names
/// the stream version, so a node never prefers peers it can't open a
/// session with: version 1 advertised `tx-relay`. It keeps that id's
/// length, so a default node's record keeps its size, and a full `Peers`
/// answer its count.
pub fn tx_relay_service_id() -> ZakuraServiceId {
    ZakuraServiceId::try_from("txrelay3")
        .expect("the tx-relay service id is non-empty bounded ASCII")
}

/// What `tx-relay` needs to start, besides the node's memory pool, which
/// the endpoint sizes and builds first. The endpoint starts the service with
/// [`Self::start`].
pub struct TxRelayStartup {
    /// The pool core's port.
    pub pool: PoolHandle,
    /// Whether a verdict at a height may start a cooldown.
    pub may_cool: MayCool,
    /// The service's settings.
    pub config: ZakuraTxRelayConfig,
    /// The peers never charged for a body.
    pub unconditional: crate::UnconditionalPeers,
}

impl TxRelayStartup {
    /// Starts `tx-relay` with its config's fan-out and returns it as a
    /// service to register. Each fetched body leases its bytes from
    /// `memory_pool`'s `Consumer::Tx` when it arrives. A session whose
    /// address is in [`Self::unconditional`] is never charged for a body, as
    /// `network.unconditional_peers` promises.
    ///
    /// The service carries its live-session record.
    pub(crate) fn start(self, memory_pool: MemoryPool) -> CustomService {
        let mut sessions = TxRelaySessions::default();
        if super::bpv1::overlap::parity_enabled()
            && std::env::var_os("WAVE_PAUSE_TX").as_deref() == Some(std::ffi::OsStr::new("1"))
        {
            sessions.pause = pause::Pause::enabled();
            tracing::info!("parity_tx_pause_enabled");
        }
        sessions.holders = overlap().pool_slices.then(TxHolders::default);
        let service: Arc<TxRelayService> =
            TxRelayService::spawn(self, memory_pool, sessions.clone());
        CustomService {
            service,
            provides: vec![tx_relay_service_id()],
            seeks: vec![tx_relay_service_id()],
            tx_relay_sessions: Some(sessions),
        }
    }
}

/// Starts `tx-relay` on `pool` with `config`, funding its fetched bodies from
/// `memory_pool`, as [`TxRelayStartup::start`] does. `may_cool` says whether a
/// verdict at a height may start a cooldown.
pub fn tx_relay_service(
    pool: PoolHandle,
    memory_pool: MemoryPool,
    may_cool: MayCool,
    config: &ZakuraTxRelayConfig,
    unconditional: crate::UnconditionalPeers,
) -> CustomService {
    TxRelayStartup {
        pool,
        may_cool,
        config: config.clone(),
        unconditional,
    }
    .start(memory_pool)
}

/// A memory pool whose `Consumer::Tx` funds every body a test fetches.
#[cfg(test)]
pub(crate) fn test_memory_pool() -> MemoryPool {
    use super::memory::{Consumer, ConsumerSpec, PoolConfig};

    const TX_BYTES: u64 = 64 * 1024 * 1024;
    MemoryPool::new(
        PoolConfig::new(TX_BYTES, 0)
            .with_consumer(Consumer::Tx, ConsumerSpec::bulk(TX_BYTES, TX_BYTES, 1)),
    )
}

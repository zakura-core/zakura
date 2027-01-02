//! The interfaces of some Zakura node services.

pub use zakura_chain::parameters::checkpoint::constants;
pub mod block_memory;
pub mod block_relay;
pub mod body_claims;
pub mod bpv1_proposer;
pub mod header_chain;
pub mod mempool;
pub mod prune_cadence;
pub mod service_traits;
pub mod shared_map;
pub mod sync_lifecycle;
pub mod task;

#[cfg(any(test, feature = "rpc-client"))]
pub mod rpc_client;

/// Error type alias to make working with tower traits easier.
///
/// Note: the 'static lifetime bound means that the *type* cannot have any
/// non-'static lifetimes, (e.g., when a type contains a borrow and is
/// parameterized by 'a), *not* that the object itself has 'static lifetime.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

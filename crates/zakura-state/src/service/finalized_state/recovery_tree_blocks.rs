//! Decides which blocks have the notes of each recovery tree.

use zakura_chain::{
    block::Height,
    parameters::{Network, NetworkUpgrade},
    shielded_pool::ShieldedPool,
};

/// Returns the first block that can have a note of `pool`, or `None` if the pool never activates on
/// `network`.
pub(super) fn first_block(network: &Network, pool: ShieldedPool) -> Option<Height> {
    match pool {
        ShieldedPool::Sapling => NetworkUpgrade::Sapling,
        ShieldedPool::Orchard => NetworkUpgrade::Nu5,
        ShieldedPool::Ironwood => NetworkUpgrade::Nu6_3,
    }
    .activation_height(network)
}

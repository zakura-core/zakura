//! The height at which post-quantum recovery activates, see `docs/design/pq-recovery-trees.md`.
//!
//! The Orchard recovery tree ends with the block before activation, so that a recovery proof can
//! refer to its final root. From the activation height on, no transaction can have an Orchard
//! Action, because the signatures and proofs of the pool can't be trusted any more. That also
//! keeps notes out of the pool that the tree would miss.
//!
//! No activation height is chosen for Mainnet or Testnet, so this is a prototype that only Regtest
//! can turn on.

use crate::{block::Height, shielded_pool::ShieldedPool, transaction::Transaction};

use super::Network;

impl Network {
    /// Returns the height at which post-quantum recovery activates, or `None` if it never does on
    /// this network.
    pub fn recovery_activation_height(&self) -> Option<Height> {
        match self {
            Network::Mainnet => None,
            Network::Testnet(parameters) => parameters.recovery_activation_height(),
        }
    }

    /// Returns whether `transaction` can't be in a block at `height` because recovery is active
    /// there and the transaction uses the Orchard pool in the ordinary way.
    ///
    /// This applies to coinbase transactions too. The Sapling and Ironwood pools are not affected.
    pub fn recovery_forbids(&self, transaction: &Transaction, height: Height) -> bool {
        self.recovery_activation_height()
            .is_some_and(|activation| height >= activation)
            && transaction.uses_shielded_pool(ShieldedPool::Orchard)
    }
}

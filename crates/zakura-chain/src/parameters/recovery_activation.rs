//! The height at which post-quantum recovery activates, see `docs/design/pq-recovery-trees.md`.
//!
//! The Orchard recovery tree ends with the block before activation, so that a recovery proof can
//! refer to its final root. From the activation height on, no transaction can have an Orchard
//! Action, because the signatures and proofs of the pool can't be trusted any more. That also
//! keeps notes out of the pool that the tree would miss.
//!
//! No activation height is chosen for Mainnet or Testnet, so this is a prototype that only Regtest
//! can turn on.

use crate::block::Height;

use super::{Network, NetworkUpgrade};

impl Network {
    /// Returns the height at which post-quantum recovery activates, or `None` if it never does on
    /// this network.
    pub fn recovery_activation_height(&self) -> Option<Height> {
        match self {
            Network::Mainnet => None,
            Network::Testnet(parameters) => parameters.recovery_activation_height(),
        }
    }

    /// Whether Regtest accepts recovery payments and closes ordinary Sapling at this height.
    pub fn recovery_active(&self, height: Height) -> bool {
        self.is_regtest()
            && self
                .recovery_activation_height()
                .is_some_and(|activation| height >= activation)
            && NetworkUpgrade::current(self, height) == NetworkUpgrade::Nu9
    }

    /// Returns whether recovery payments become valid at some height of this network: it has a
    /// recovery activation height and activates NU9.
    pub fn recovery_can_activate(&self) -> bool {
        self.is_regtest()
            && self.recovery_activation_height().is_some()
            && NetworkUpgrade::Nu9.activation_height(self).is_some()
    }

    /// Returns whether recovery has closed Orchard to ordinary transactions at `height`.
    pub fn orchard_closed_by_recovery(&self, height: Height) -> bool {
        self.recovery_activation_height()
            .is_some_and(|activation| height >= activation)
    }
}

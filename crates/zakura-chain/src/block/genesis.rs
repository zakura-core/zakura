//! Bundled genesis blocks for Mainnet, the default Testnet, and Regtest.
//!
//! Each block file holds the hex output of zcashd's `getblock 0 0` RPC method on
//! its network. A node commits the bundled block at startup, so it never asks a
//! peer for genesis on these networks.

use std::sync::Arc;

use hex::FromHex;

use crate::{block::Block, parameters::Network, serialization::ZcashDeserializeInto};

/// Decodes a bundled genesis block from its hex representation.
fn decode_bundled_genesis_block(hex: &str, network_name: &str) -> Arc<Block> {
    let bytes = <Vec<u8>>::from_hex(hex.trim()).unwrap_or_else(|error| {
        panic!("hard-coded {network_name} genesis block must be valid hex: {error}")
    });

    bytes
        .zcash_deserialize_into()
        .map(Arc::new)
        .unwrap_or_else(|error| {
            panic!("hard-coded {network_name} genesis block must deserialize: {error}")
        })
}

/// Genesis block for Mainnet, copied from zcashd via `getblock 0 0` RPC method
pub fn mainnet_genesis_block() -> Arc<Block> {
    decode_bundled_genesis_block(include_str!("genesis/block-main-0-000-000.txt"), "Mainnet")
}

/// Genesis block for the default Testnet, copied from zcashd via `getblock 0 0` RPC method
pub fn testnet_genesis_block() -> Arc<Block> {
    decode_bundled_genesis_block(include_str!("genesis/block-test-0-000-000.txt"), "Testnet")
}

/// Genesis block for Regtest, copied from zcashd via `getblock 0 0` RPC method
pub fn regtest_genesis_block() -> Arc<Block> {
    decode_bundled_genesis_block(
        include_str!("genesis/block-regtest-0-000-000.txt"),
        "Regtest",
    )
}

/// Returns the bundled genesis block whose hash is `network`'s genesis hash.
///
/// Returns `None` for a configured network with its own genesis block. A node on
/// such a network must get genesis some other way, such as `submitblock`.
pub fn bundled_genesis_block(network: &Network) -> Option<Arc<Block>> {
    let genesis_hash = network.genesis_hash();

    [
        mainnet_genesis_block(),
        testnet_genesis_block(),
        regtest_genesis_block(),
    ]
    .into_iter()
    .find(|block| block.hash() == genesis_hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        block::{self, Height},
        parameters::testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters},
        serialization::ZcashSerialize,
    };

    #[test]
    fn bundled_genesis_blocks_match_network_genesis_hashes() {
        let _init_guard = zakura_test::init();

        for network in [
            Network::Mainnet,
            Network::new_default_testnet(),
            Network::new_regtest(RegtestParameters::default()),
        ] {
            let block = bundled_genesis_block(&network)
                .unwrap_or_else(|| panic!("{network} has a bundled genesis block"));

            assert_eq!(block.hash(), network.genesis_hash(), "{network}");
            assert_eq!(block.coinbase_height(), Some(Height(0)), "{network}");
        }
    }

    #[test]
    fn bundled_genesis_blocks_match_test_vectors() {
        let _init_guard = zakura_test::init();

        for (block, vector) in [
            (
                mainnet_genesis_block(),
                &zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES,
            ),
            (
                testnet_genesis_block(),
                &zakura_test::vectors::BLOCK_TESTNET_GENESIS_BYTES,
            ),
        ] {
            let bytes = block
                .zcash_serialize_to_vec()
                .expect("genesis block serializes");
            assert_eq!(&bytes, &***vector);
        }
    }

    #[test]
    fn configured_network_with_its_own_genesis_has_no_bundled_block() {
        let _init_guard = zakura_test::init();

        let custom_genesis_hash = block::Hash([7; 32]);
        let network = Parameters::build()
            .with_network_name("CustomGenesis")
            .expect("network name is valid")
            .with_genesis_hash(custom_genesis_hash)
            .expect("genesis hash is valid")
            // Canopy at height 1 lets a genesis-only checkpoint list cover the
            // mandatory checkpoint height.
            .with_activation_heights(ConfiguredActivationHeights {
                canopy: Some(1),
                ..Default::default()
            })
            .expect("activation heights are valid")
            .with_funding_streams(vec![])
            .clear_checkpoints()
            .expect("a genesis-only checkpoint list is valid")
            .to_network()
            .expect("custom testnet parameters are valid");

        assert_eq!(network.genesis_hash(), custom_genesis_hash);
        assert!(bundled_genesis_block(&network).is_none());
    }
}

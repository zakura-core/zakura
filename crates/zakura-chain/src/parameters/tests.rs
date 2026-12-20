//! Consensus parameter tests for Zebra.

#![allow(clippy::unwrap_in_result)]

use std::collections::HashSet;

use crate::block;

use super::*;

use Network::*;
use NetworkUpgrade::*;

/// Check that the activation heights and network upgrades are unique.
#[test]
fn activation_bijective() {
    let _init_guard = zakura_test::init();

    let mainnet_activations = Mainnet.activation_list();
    let mainnet_heights: HashSet<&block::Height> = mainnet_activations.keys().collect();
    assert_eq!(MAINNET_ACTIVATION_HEIGHTS.len(), mainnet_heights.len());

    let mainnet_nus: HashSet<&NetworkUpgrade> = mainnet_activations.values().collect();
    assert_eq!(MAINNET_ACTIVATION_HEIGHTS.len(), mainnet_nus.len());

    let testnet_activations = Network::new_default_testnet().activation_list();
    let testnet_heights: HashSet<&block::Height> = testnet_activations.keys().collect();
    assert_eq!(TESTNET_ACTIVATION_HEIGHTS.len(), testnet_heights.len());

    let testnet_nus: HashSet<&NetworkUpgrade> = testnet_activations.values().collect();
    assert_eq!(TESTNET_ACTIVATION_HEIGHTS.len(), testnet_nus.len());
}

#[test]
fn activation_extremes_mainnet() {
    let _init_guard = zakura_test::init();
    activation_extremes(Mainnet)
}

#[test]
fn activation_extremes_testnet() {
    let _init_guard = zakura_test::init();
    activation_extremes(Network::new_default_testnet())
}

/// Test the activation_list, activation_height, current, and next functions
/// for `network` with extreme values.
fn activation_extremes(network: Network) {
    // The first three upgrades are Genesis, BeforeOverwinter, and Overwinter
    assert_eq!(
        network.activation_list().get(&block::Height(0)),
        Some(&Genesis)
    );
    assert_eq!(Genesis.activation_height(&network), Some(block::Height(0)));
    assert!(NetworkUpgrade::is_activation_height(
        &network,
        block::Height(0)
    ));

    assert_eq!(NetworkUpgrade::current(&network, block::Height(0)), Genesis);
    assert_eq!(
        NetworkUpgrade::next(&network, block::Height(0)),
        Some(BeforeOverwinter)
    );

    assert_eq!(
        network.activation_list().get(&block::Height(1)),
        Some(&BeforeOverwinter)
    );
    assert_eq!(
        BeforeOverwinter.activation_height(&network),
        Some(block::Height(1))
    );
    assert!(NetworkUpgrade::is_activation_height(
        &network,
        block::Height(1)
    ));

    assert_eq!(
        NetworkUpgrade::current(&network, block::Height(1)),
        BeforeOverwinter
    );
    assert_eq!(
        NetworkUpgrade::next(&network, block::Height(1)),
        Some(Overwinter)
    );

    assert!(!NetworkUpgrade::is_activation_height(
        &network,
        block::Height(2)
    ));

    // We assume that the last upgrade we know about continues forever
    // (even if we suspect that won't be true)
    assert_ne!(
        network.activation_list().get(&block::Height::MAX),
        Some(&Genesis)
    );
    assert!(!NetworkUpgrade::is_activation_height(
        &network,
        block::Height::MAX
    ));

    assert_ne!(
        NetworkUpgrade::current(&network, block::Height::MAX),
        Genesis
    );
    assert_eq!(NetworkUpgrade::next(&network, block::Height::MAX), None);
}

#[test]
fn activation_consistent_mainnet() {
    let _init_guard = zakura_test::init();
    activation_consistent(Mainnet)
}

#[test]
fn activation_consistent_testnet() {
    let _init_guard = zakura_test::init();
    activation_consistent(Network::new_default_testnet())
}

/// Check that the `activation_height`, `is_activation_height`,
/// `current`, and `next` functions are consistent for `network`.
fn activation_consistent(network: Network) {
    let activation_list = network.activation_list();
    let network_upgrades: HashSet<&NetworkUpgrade> = activation_list.values().collect();

    for &network_upgrade in network_upgrades {
        let height = network_upgrade
            .activation_height(&network)
            .expect("activations must have a height");
        assert!(NetworkUpgrade::is_activation_height(&network, height));

        if height > block::Height(0) {
            // Genesis is immediately followed by BeforeOverwinter,
            // but the other network upgrades have multiple blocks between them
            assert!(!NetworkUpgrade::is_activation_height(
                &network,
                (height + 1).unwrap()
            ));
        }

        assert_eq!(NetworkUpgrade::current(&network, height), network_upgrade);
        // Network upgrades don't repeat
        assert_ne!(
            NetworkUpgrade::next(&network, height),
            Some(network_upgrade)
        );
        assert_ne!(
            NetworkUpgrade::next(&network, block::Height(height.0 + 1)),
            Some(network_upgrade)
        );
        assert_ne!(
            NetworkUpgrade::next(&network, block::Height::MAX),
            Some(network_upgrade)
        );
    }
}

/// Check that the network upgrades and branch ids are unique.
#[test]
fn branch_id_bijective() {
    let _init_guard = zakura_test::init();

    let branch_id_list = NetworkUpgrade::branch_id_list();
    let nus: HashSet<&NetworkUpgrade> = branch_id_list.keys().collect();
    assert_eq!(CONSENSUS_BRANCH_IDS.len(), nus.len());

    let branch_ids: HashSet<&ConsensusBranchId> = branch_id_list.values().collect();
    assert_eq!(CONSENSUS_BRANCH_IDS.len(), branch_ids.len());
}

#[test]
fn branch_id_extremes_mainnet() {
    let _init_guard = zakura_test::init();
    branch_id_extremes(Mainnet)
}

#[test]
fn branch_id_extremes_testnet() {
    let _init_guard = zakura_test::init();
    branch_id_extremes(Network::new_default_testnet())
}

/// Test the branch_id_list, branch_id, and current functions for `network` with
/// extreme values.
fn branch_id_extremes(network: Network) {
    // Branch ids were introduced in Overwinter
    assert_eq!(
        NetworkUpgrade::branch_id_list().get(&BeforeOverwinter),
        None
    );
    assert_eq!(ConsensusBranchId::current(&network, block::Height(0)), None);
    assert_eq!(
        NetworkUpgrade::branch_id_list().get(&Overwinter).cloned(),
        Overwinter.branch_id()
    );

    // We assume that the last upgrade we know about continues forever
    // (even if we suspect that won't be true)
    assert_ne!(
        NetworkUpgrade::branch_id_list()
            .get(&NetworkUpgrade::current(&network, block::Height::MAX)),
        None
    );
    assert_ne!(
        ConsensusBranchId::current(&network, block::Height::MAX),
        None
    );
}

#[test]
fn branch_id_consistent_mainnet() {
    let _init_guard = zakura_test::init();
    branch_id_consistent(Mainnet)
}

#[test]
fn branch_id_consistent_testnet() {
    let _init_guard = zakura_test::init();
    branch_id_consistent(Network::new_default_testnet())
}

/// Check that the branch_id and current functions are consistent for `network`.
fn branch_id_consistent(network: Network) {
    let branch_id_list = NetworkUpgrade::branch_id_list();
    let network_upgrades: HashSet<&NetworkUpgrade> = branch_id_list.keys().collect();

    for &network_upgrade in network_upgrades {
        let height = network_upgrade.activation_height(&network);

        // Skip network upgrades that don't have activation heights yet
        if let Some(height) = height {
            assert_eq!(
                ConsensusBranchId::current(&network, height),
                network_upgrade.branch_id()
            );
        }
    }
}

// TODO: split this file in unit.rs and prop.rs
use hex::{FromHex, ToHex};
use proptest::prelude::*;

proptest! {
    #[test]
    fn branch_id_hex_roundtrip(nu in any::<NetworkUpgrade>()) {
        let _init_guard = zakura_test::init();

        if let Some(branch) = nu.branch_id() {
            let hex_branch: String = branch.encode_hex();
            let new_branch = ConsensusBranchId::from_hex(hex_branch.clone()).expect("hex branch_id should parse");
            prop_assert_eq!(branch, new_branch);
            prop_assert_eq!(hex_branch, new_branch.to_string());
        }
    }
}

/// A list of network upgrades in the order that they must be activated.
const NETWORK_UPGRADES_IN_ORDER: &[NetworkUpgrade] = &[
    Genesis,
    BeforeOverwinter,
    Overwinter,
    Sapling,
    Blossom,
    Heartwood,
    Canopy,
    Nu5,
    Nu6,
    Nu6_1,
    Nu6_2,
    #[cfg(any(test, feature = "zakura-test"))]
    Nu6_3,
    Nu7,
    Nu8,
    Nu9,
];

#[test]
fn network_upgrade_iter_matches_order_constant() {
    let iter_upgrades: Vec<NetworkUpgrade> = NetworkUpgrade::iter().collect();
    let expected_upgrades: Vec<NetworkUpgrade> = NETWORK_UPGRADES_IN_ORDER.to_vec();

    assert_eq!(iter_upgrades, expected_upgrades);
}

#[test]
fn full_activation_list_contains_all_upgrades() {
    let network = Network::Mainnet;
    let full_list = network.full_activation_list();

    // ZIP 259 and ZIP 280 schedule every upgrade through NU8 on Mainnet.
    let scheduled: Vec<_> = NetworkUpgrade::iter()
        .filter(|nu| *nu <= NetworkUpgrade::Nu8)
        .collect();
    let listed: Vec<_> = full_list.into_iter().map(|(_, nu)| nu).collect();
    assert_eq!(listed, scheduled);
}

/// No release builds in a shielded pool freeze height until the freeze has been enforced, or
/// lists a superseded one until a freeze has been announced.
#[test]
fn no_shielded_pool_freeze_height_is_built_in() {
    let _init_guard = zakura_test::init();

    for network in [
        Mainnet,
        Network::new_default_testnet(),
        Network::new_regtest(Default::default()),
    ] {
        assert_eq!(
            ShieldedPoolFreezes::builtin(&network),
            ShieldedPoolFreezes::default(),
            "{network}",
        );
        for pool in crate::shielded_pool::ShieldedPool::ALL {
            assert_eq!(
                shielded_pool_freeze::superseded_freeze_heights(&network, pool),
                [],
                "{network} {pool}",
            );
        }
    }
}

/// A pool is frozen from its freeze height, and its freeze applies only to transactions that use
/// it.
#[test]
fn shielded_pool_freeze_applies_from_its_height() {
    use crate::{shielded_pool::ShieldedPool::*, transaction::Transaction};

    let _init_guard = zakura_test::init();

    let freeze_height = block::Height(100);
    let below = block::Height(99);
    let above = block::Height(101);
    let freezes = ShieldedPoolFreezes::default().with_configured_height(Sapling, freeze_height);
    let freeze = ShieldedPoolFreeze {
        height: freeze_height,
        source: FreezeHeightSource::Configured,
    };

    assert_eq!(freezes.get(Sapling), Some(freeze));
    assert_eq!(freezes.get(Orchard), None);
    assert!(!freezes.is_freeze_height(below));
    assert!(freezes.is_freeze_height(freeze_height));
    assert!(!freezes.is_freeze_height(above));

    let find = |kind: &dyn Fn(&Transaction) -> bool| {
        crate::transaction::arbitrary::transactions_from_blocks(Mainnet.block_iter())
            .map(|(_, tx)| tx)
            .find(|tx| kind(tx))
            .expect("the Mainnet block test vectors have a transaction of each kind")
    };
    let sapling = find(&|tx| tx.uses_shielded_pool(Sapling));
    let orchard = find(&|tx| tx.uses_shielded_pool(Orchard) && !tx.uses_shielded_pool(Sapling));

    assert_eq!(freezes.frozen_pool_used_by(&sapling, below), None);
    assert_eq!(
        freezes.frozen_pool_used_by(&sapling, freeze_height),
        Some((Sapling, freeze))
    );
    assert_eq!(
        freezes.frozen_pool_used_by(&sapling, above),
        Some((Sapling, freeze))
    );
    assert_eq!(freezes.frozen_pool_used_by(&orchard, above), None);

    // A transaction that uses two frozen pools is reported in the first of them.
    let both = find(&|tx| tx.uses_shielded_pool(Orchard) && tx.uses_shielded_pool(Sapling));
    let all_frozen = freezes.with_configured_height(Orchard, below);
    assert_eq!(
        all_frozen.frozen_pool_used_by(&both, freeze_height),
        Some((Sapling, freeze))
    );
    assert_eq!(
        all_frozen
            .frozen_pool_used_by(&both, below)
            .map(|(pool, _)| pool),
        Some(Orchard)
    );
}

/// A configured freeze height applies when the pool has no built-in height, and is above the
/// last checkpoint and not superseded. A built-in height takes precedence, and a different
/// configured height is refused.
#[test]
fn configured_shielded_pool_freeze_heights_are_checked() {
    use crate::shielded_pool::ShieldedPool::*;

    let _init_guard = zakura_test::init();

    let builtin_height = block::Height(1_000);
    let superseded_height = block::Height(2_000);
    let max_checkpoint_height = block::Height(500);

    // Sapling has a built-in height, and Orchard a superseded one.
    let builtin = |pool| (pool == Sapling).then_some(builtin_height);
    let superseded = |pool| -> &'static [block::Height] {
        if pool == Orchard {
            &[block::Height(2_000)]
        } else {
            &[]
        }
    };
    let freezes = |configured: ShieldedPoolFreezeHeights| {
        ShieldedPoolFreezes::with_tables(builtin, superseded, &configured, max_checkpoint_height)
    };
    let freeze = |height, source| Some(ShieldedPoolFreeze { height, source });

    // With no configured height, the built-in height applies.
    let unconfigured = freezes(ShieldedPoolFreezeHeights::default()).expect("no height is refused");
    assert_eq!(
        unconfigured.get(Sapling),
        freeze(builtin_height, FreezeHeightSource::Builtin)
    );
    assert_eq!(unconfigured.get(Orchard), None);

    // The same height as the built-in one is accepted, and stays built-in.
    let same = freezes(ShieldedPoolFreezeHeights {
        sapling: Some(builtin_height),
        ..Default::default()
    })
    .expect("the built-in height is accepted");
    assert_eq!(same, unconfigured);

    // Heights for pools without built-in heights apply, unless they are refused.
    let configured = freezes(ShieldedPoolFreezeHeights {
        orchard: Some(block::Height(3_000)),
        ironwood: Some(block::Height(501)),
        ..Default::default()
    })
    .expect("the heights are above the last checkpoint and not superseded");
    assert_eq!(
        configured.get(Orchard),
        freeze(block::Height(3_000), FreezeHeightSource::Configured)
    );
    assert_eq!(
        configured.get(Ironwood),
        freeze(block::Height(501), FreezeHeightSource::Configured)
    );
    assert_eq!(
        configured.get(Sapling),
        freeze(builtin_height, FreezeHeightSource::Builtin)
    );

    let refused = [
        (
            ShieldedPoolFreezeHeights {
                sapling: Some(block::Height(1_001)),
                ..Default::default()
            },
            ShieldedPoolFreezeError::ConflictsWithBuiltin {
                pool: Sapling,
                configured: block::Height(1_001),
                builtin: builtin_height,
            },
        ),
        (
            ShieldedPoolFreezeHeights {
                orchard: Some(superseded_height),
                ..Default::default()
            },
            ShieldedPoolFreezeError::Superseded {
                pool: Orchard,
                configured: superseded_height,
            },
        ),
        (
            ShieldedPoolFreezeHeights {
                ironwood: Some(max_checkpoint_height),
                ..Default::default()
            },
            ShieldedPoolFreezeError::AtOrBelowCheckpoint {
                pool: Ironwood,
                configured: max_checkpoint_height,
                max_checkpoint_height,
            },
        ),
    ];
    for (configured, error) in refused {
        assert_eq!(freezes(configured), Err(error), "{configured:?}");
    }

    // This release builds in no height, so a configured height above the last checkpoint applies
    // on every network.
    for network in [
        Mainnet,
        Network::new_default_testnet(),
        Network::new_regtest(Default::default()),
    ] {
        let freezes = ShieldedPoolFreezes::new(
            &network,
            &ShieldedPoolFreezeHeights {
                sapling: Some(block::Height(10)),
                ..Default::default()
            },
            block::Height(9),
        )
        .expect("the height is above the last checkpoint");
        assert_eq!(
            freezes.get(Sapling),
            freeze(block::Height(10), FreezeHeightSource::Configured),
            "{network}",
        );
    }
}

/// NU9 is a test-network prototype: it has Common's placeholder branch ID, no Mainnet or
/// Testnet height, and a Regtest or configured Testnet activates it with the `NU9` key.
#[test]
fn nu9_is_configurable_only_on_test_networks() {
    let _init_guard = zakura_test::init();

    let branch_id = Nu9.branch_id().expect("NU9 has a placeholder branch ID");
    assert_eq!(u32::from(branch_id), 0x3d9f_4c21);
    assert_eq!(
        zcash_protocol::consensus::BranchId::try_from(branch_id),
        Ok(zcash_protocol::consensus::BranchId::Nu9)
    );
    assert_eq!(
        NetworkUpgrade::from(zcash_protocol::consensus::NetworkUpgrade::Nu9),
        Nu9
    );
    assert_eq!(NetworkUpgrade::try_from(0x3d9f_4c21), Ok(Nu9));

    assert_eq!(Nu9.activation_height(&Mainnet), None);
    assert_eq!(Nu9.activation_height(&Network::new_default_testnet()), None);

    let heights: testnet::ConfiguredActivationHeights =
        serde_json::from_str(r#"{ "NU8": 5, "NU9": 7 }"#).expect("NU9 is a configuration key");
    assert_eq!((heights.nu8, heights.nu9), (Some(5), Some(7)));

    let regtest = Network::new_regtest(heights.into());
    assert_eq!(Nu9.activation_height(&regtest), Some(block::Height(7)));
    assert_eq!(NetworkUpgrade::current(&regtest, block::Height(6)), Nu8);
    assert_eq!(NetworkUpgrade::current(&regtest, block::Height(7)), Nu9);
    assert_eq!(
        <Network as zcash_protocol::consensus::Parameters>::activation_height(
            &regtest,
            zcash_protocol::consensus::NetworkUpgrade::Nu9,
        ),
        Some(zcash_protocol::consensus::BlockHeight::from_u32(7))
    );
}

//! Fixed test vectors for the network consensus parameters.

use zcash_protocol::consensus::{self as zp_consensus, NetworkConstants as _, Parameters};

use crate::{
    amount::{Amount, NonNegative},
    block::Height,
    parameters::{
        network::error::ParametersBuilderError,
        subsidy::{self, block_subsidy, funding_stream_values, FundingStreamReceiver},
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredFundingStreamRecipient,
            ConfiguredFundingStreams, ConfiguredLockboxDisbursement, RegtestParameters,
            MAX_NETWORK_NAME_LENGTH, RESERVED_NETWORK_NAMES,
        },
        ConsensusBranchId, Network, NetworkKind, NetworkUpgrade, MAINNET_ACTIVATION_HEIGHTS,
        TESTNET_ACTIVATION_HEIGHTS,
    },
    work::equihash::Solution,
};

/// Checks that every method in the `Parameters` impl for `zakura_chain::Network` has the same output
/// as the Parameters impl for `zcash_protocol::consensus::NetworkType` on Mainnet and the default Testnet.
#[test]
fn check_parameters_impl() {
    let zp_network_upgrades = [
        zp_consensus::NetworkUpgrade::Overwinter,
        zp_consensus::NetworkUpgrade::Sapling,
        zp_consensus::NetworkUpgrade::Blossom,
        zp_consensus::NetworkUpgrade::Heartwood,
        zp_consensus::NetworkUpgrade::Canopy,
        zp_consensus::NetworkUpgrade::Nu5,
        zp_consensus::NetworkUpgrade::Nu6,
        zp_consensus::NetworkUpgrade::Nu6_1,
        zp_consensus::NetworkUpgrade::Nu6_2,
        zp_consensus::NetworkUpgrade::Nu6_3,
        zp_consensus::NetworkUpgrade::Nu7,
        zp_consensus::NetworkUpgrade::Nu8,
    ];

    for (network, zp_network) in [
        (Network::Mainnet, zp_consensus::Network::MainNetwork),
        (
            Network::new_default_testnet(),
            zp_consensus::Network::TestNetwork,
        ),
    ] {
        for nu in zp_network_upgrades {
            assert_eq!(
                network.activation_height(nu),
                zp_network.activation_height(nu),
                "Parameters::activation_heights() outputs must match"
            );

            let Some(activation_height) = network.activation_height(nu) else {
                continue;
            };

            let activation_height: u32 = activation_height.into();

            for height in (activation_height - 1)..=(activation_height + 1) {
                for nu in zp_network_upgrades {
                    let height = zp_consensus::BlockHeight::from_u32(height);
                    assert_eq!(
                        network.is_nu_active(nu, height),
                        zp_network.is_nu_active(nu, height),
                        "Parameters::is_nu_active() outputs must match",
                    );
                }
            }
        }

        assert_eq!(
            network.coin_type(),
            zp_network.coin_type(),
            "Parameters::coin_type() outputs must match"
        );
        assert_eq!(
            network.hrp_sapling_extended_spending_key(),
            zp_network.hrp_sapling_extended_spending_key(),
            "Parameters::hrp_sapling_extended_spending_key() outputs must match"
        );
        assert_eq!(
            network.hrp_sapling_extended_full_viewing_key(),
            zp_network.hrp_sapling_extended_full_viewing_key(),
            "Parameters::hrp_sapling_extended_full_viewing_key() outputs must match"
        );
        assert_eq!(
            network.hrp_sapling_payment_address(),
            zp_network.hrp_sapling_payment_address(),
            "Parameters::hrp_sapling_payment_address() outputs must match"
        );
        assert_eq!(
            network.b58_pubkey_address_prefix(),
            zp_network.b58_pubkey_address_prefix(),
            "Parameters::b58_pubkey_address_prefix() outputs must match"
        );
        assert_eq!(
            network.b58_script_address_prefix(),
            zp_network.b58_script_address_prefix(),
            "Parameters::b58_script_address_prefix() outputs must match"
        );
    }
}

/// Pins the public-network NU6.3 boundary and branch ID to librustzcash's consensus parameters.
#[test]
fn nu6_3_public_consensus_boundary_matches_librustzcash() {
    assert_eq!(
        NetworkUpgrade::from(zp_consensus::NetworkUpgrade::Nu6_3),
        NetworkUpgrade::Nu6_3,
        "librustzcash's NU6.3 upgrade must map to Zakura's NU6.3 era",
    );

    let expected_branch_id = u32::from(zp_consensus::BranchId::Nu6_3);
    let branch_id = NetworkUpgrade::Nu6_3
        .branch_id()
        .expect("NU6.3 has a published consensus branch ID");

    assert_eq!(u32::from(branch_id), expected_branch_id);
    assert_eq!(
        NetworkUpgrade::try_from(expected_branch_id)
            .expect("librustzcash's NU6.3 branch ID is known to Zakura"),
        NetworkUpgrade::Nu6_3,
    );
    assert_eq!(
        zp_consensus::BranchId::try_from(branch_id)
            .expect("Zakura's NU6.3 branch ID is known to librustzcash"),
        zp_consensus::BranchId::Nu6_3,
    );

    for (network, zp_network) in [
        (Network::Mainnet, zp_consensus::Network::MainNetwork),
        (
            Network::new_default_testnet(),
            zp_consensus::Network::TestNetwork,
        ),
    ] {
        let expected_height: u32 = zp_network
            .activation_height(zp_consensus::NetworkUpgrade::Nu6_3)
            .expect("NU6.3 is scheduled on both public networks")
            .into();
        let activation_height = Height(expected_height);
        let previous_height = (activation_height - 1).expect("NU6.3 is not genesis");

        assert_eq!(
            NetworkUpgrade::Nu6_3.activation_height(&network),
            Some(activation_height),
        );
        assert_eq!(
            NetworkUpgrade::current(&network, previous_height),
            NetworkUpgrade::Nu6_2,
        );
        assert_eq!(
            NetworkUpgrade::current(&network, activation_height),
            NetworkUpgrade::Nu6_3,
        );
        assert_eq!(
            ConsensusBranchId::current(&network, previous_height),
            NetworkUpgrade::Nu6_2.branch_id(),
        );
        assert_eq!(
            ConsensusBranchId::current(&network, activation_height),
            Some(branch_id),
        );
    }
}

/// Pins the NU7 consensus branch ID to ZIP 259 and Zakura Common's parameters.
#[test]
fn nu7_branch_id_matches_zip_259_and_librustzcash() {
    assert_eq!(
        NetworkUpgrade::from(zp_consensus::NetworkUpgrade::Nu7),
        NetworkUpgrade::Nu7,
        "librustzcash's NU7 upgrade must map to Zakura's NU7 era",
    );

    let branch_id = NetworkUpgrade::Nu7
        .branch_id()
        .expect("NU7 has the consensus branch ID from ZIP 259");

    assert_eq!(u32::from(branch_id), 0x77190ad9);
    assert_eq!(u32::from(branch_id), u32::from(zp_consensus::BranchId::Nu7));
    assert_eq!(
        NetworkUpgrade::try_from(0x77190ad9).expect("the ZIP 259 NU7 branch ID is known to Zakura"),
        NetworkUpgrade::Nu7,
    );
    assert_eq!(
        zp_consensus::BranchId::try_from(branch_id)
            .expect("Zakura's NU7 branch ID is known to librustzcash"),
        zp_consensus::BranchId::Nu7,
    );
}

/// Mainnet selects NU7 and its timing rules at Common's ZIP 259 activation height.
#[test]
fn nu7_mainnet_activation_matches_common() {
    let activation_height = zp_consensus::MAIN_NETWORK
        .activation_height(zp_consensus::NetworkUpgrade::Nu7)
        .expect("Common schedules NU7 on Mainnet");
    let activation_height = Height(u32::from(activation_height));
    assert_eq!(activation_height, Height(3_543_405));

    let network = Network::Mainnet;
    assert_eq!(
        NetworkUpgrade::Nu7.activation_height(&network),
        Some(activation_height),
    );
    assert!(NetworkUpgrade::is_activation_height(
        &network,
        activation_height
    ));
    for (height, upgrade) in [
        (
            activation_height.previous().expect("NU7 is not genesis"),
            NetworkUpgrade::Nu6_3,
        ),
        (activation_height, NetworkUpgrade::Nu7),
        (
            activation_height
                .next()
                .expect("NU7 is below the maximum height"),
            NetworkUpgrade::Nu7,
        ),
    ] {
        assert_eq!(NetworkUpgrade::current(&network, height), upgrade);
        assert_eq!(
            ConsensusBranchId::current(&network, height),
            upgrade.branch_id()
        );
        assert_eq!(
            NetworkUpgrade::is_nu7_active(&network, height),
            upgrade == NetworkUpgrade::Nu7,
        );
        assert_eq!(
            NetworkUpgrade::target_spacing_for_height(&network, height),
            upgrade.target_spacing()
        );
        assert_eq!(
            zp_consensus::BranchId::for_height(&network, height.0.into()),
            zp_consensus::BranchId::for_height(&zp_consensus::MAIN_NETWORK, height.0.into()),
        );
    }
}

/// Default Regtest keeps NU7 unscheduled.
#[test]
fn nu7_remains_unscheduled_on_regtest() {
    let network = Network::new_regtest(RegtestParameters::default());
    assert_eq!(NetworkUpgrade::Nu7.activation_height(&network), None);
    assert!(!NetworkUpgrade::is_nu7_active(&network, Height::MAX));
}

/// Default Testnet selects NU7 and its timing rules at Common's activation height.
#[test]
fn nu7_default_testnet_activation_matches_common() {
    let activation_height = zp_consensus::TEST_NETWORK
        .activation_height(zp_consensus::NetworkUpgrade::Nu7)
        .expect("Common schedules NU7 on Testnet");
    let activation_height = Height(u32::from(activation_height));
    assert_eq!(activation_height, Height(4_465_026));

    for network in [
        Network::new_default_testnet(),
        testnet::Parameters::build()
            .to_network()
            .expect("default Testnet parameters are valid"),
    ] {
        assert_eq!(
            NetworkUpgrade::Nu7.activation_height(&network),
            Some(activation_height),
        );
        assert!(NetworkUpgrade::is_activation_height(
            &network,
            activation_height
        ));
        for (height, upgrade) in [
            (
                activation_height.previous().expect("NU7 is not genesis"),
                NetworkUpgrade::Nu6_3,
            ),
            (activation_height, NetworkUpgrade::Nu7),
            (
                activation_height
                    .next()
                    .expect("NU7 is below the maximum height"),
                NetworkUpgrade::Nu7,
            ),
        ] {
            assert_eq!(NetworkUpgrade::current(&network, height), upgrade);
            assert_eq!(
                ConsensusBranchId::current(&network, height),
                upgrade.branch_id()
            );
            assert_eq!(
                NetworkUpgrade::is_nu7_active(&network, height),
                upgrade == NetworkUpgrade::Nu7,
            );
            assert_eq!(
                NetworkUpgrade::target_spacing_for_height(&network, height),
                upgrade.target_spacing()
            );
            assert_eq!(
                zp_consensus::BranchId::for_height(&network, height.0.into()),
                zp_consensus::BranchId::for_height(&zp_consensus::TEST_NETWORK, height.0.into()),
            );
            assert_eq!(
                NetworkUpgrade::minimum_difficulty_spacing_for_height(&network, height)
                    .expect("the Testnet minimum-difficulty rule is active by NU7")
                    .num_seconds(),
                450,
            );
        }
        assert_eq!(
            NetworkUpgrade::target_spacing_for_height(&network, activation_height).num_seconds(),
            25,
        );
    }
}

/// Default Testnet selects NU8 at Common's activation height, and NU8 keeps NU7's timing
/// rules. Mainnet activates NU8 at ZIP 280's height.
#[test]
fn nu8_default_testnet_activation_matches_common() {
    let activation_height = zp_consensus::TEST_NETWORK
        .activation_height(zp_consensus::NetworkUpgrade::Nu8)
        .expect("Common schedules NU8 on Testnet");
    let activation_height = Height(u32::from(activation_height));
    assert_eq!(activation_height, Height(4_726_000));
    assert_eq!(
        NetworkUpgrade::Nu8.activation_height(&Network::Mainnet),
        Some(Height(3_685_000))
    );

    for network in [
        Network::new_default_testnet(),
        testnet::Parameters::build()
            .to_network()
            .expect("default Testnet parameters are valid"),
    ] {
        assert_eq!(
            NetworkUpgrade::Nu8.activation_height(&network),
            Some(activation_height),
        );
        for (height, upgrade) in [
            (
                activation_height.previous().expect("NU8 is not genesis"),
                NetworkUpgrade::Nu7,
            ),
            (activation_height, NetworkUpgrade::Nu8),
            (
                activation_height
                    .next()
                    .expect("NU8 is below the maximum height"),
                NetworkUpgrade::Nu8,
            ),
        ] {
            assert_eq!(NetworkUpgrade::current(&network, height), upgrade);
            assert_eq!(
                ConsensusBranchId::current(&network, height),
                upgrade.branch_id()
            );
            assert_eq!(
                zp_consensus::BranchId::for_height(&network, height.0.into()),
                zp_consensus::BranchId::for_height(&zp_consensus::TEST_NETWORK, height.0.into()),
            );
            assert_eq!(
                NetworkUpgrade::target_spacing_for_height(&network, height).num_seconds(),
                25,
            );
            assert_eq!(
                NetworkUpgrade::minimum_difficulty_spacing_for_height(&network, height)
                    .expect("the Testnet minimum-difficulty rule is active by NU8")
                    .num_seconds(),
                450,
            );
        }
    }
}

/// NU6.3 does not change the post-Blossom timing rules used by difficulty validation.
#[test]
fn nu6_3_keeps_post_blossom_timing_rules() {
    assert_eq!(NetworkUpgrade::Nu6_3.target_spacing().num_seconds(), 75);
    assert_eq!(
        NetworkUpgrade::Nu6_3
            .averaging_window_timespan()
            .num_seconds(),
        75 * 17,
    );

    for network in [Network::Mainnet, Network::new_default_testnet()] {
        let activation_height = NetworkUpgrade::Nu6_3
            .activation_height(&network)
            .expect("NU6.3 is scheduled on both public networks");
        let previous_height = (activation_height - 1).expect("NU6.3 is not genesis");

        assert_eq!(
            NetworkUpgrade::target_spacing_for_height(&network, previous_height),
            NetworkUpgrade::target_spacing_for_height(&network, activation_height),
            "NU6.3 must not introduce a target-spacing transition",
        );
        assert_eq!(
            NetworkUpgrade::target_spacing_for_height(&network, activation_height).num_seconds(),
            75,
        );
    }

    assert_eq!(
        NetworkUpgrade::minimum_difficulty_spacing_for_height(
            &Network::new_default_testnet(),
            NetworkUpgrade::Nu6_3
                .activation_height(&Network::new_default_testnet())
                .expect("NU6.3 is scheduled on default Testnet"),
        )
        .expect("the Testnet minimum-difficulty rule is active by NU6.3")
        .num_seconds(),
        6 * 75,
    );
}

/// Testnet keeps the historical gap until its configured NU7 activation, then
/// requires 18 target spacings before minimum difficulty applies.
#[test]
fn nu7_testnet_minimum_difficulty_gap_starts_at_activation() {
    const NU7: u32 = 400_000;
    let network = Network::new_regtest(
        ConfiguredActivationHeights {
            nu7: Some(NU7),
            ..Default::default()
        }
        .into(),
    );
    let previous_time =
        chrono::DateTime::from_timestamp(2_000_000_000, 0).expect("the test timestamp is in range");

    for (height, expected_gap) in [(NU7 - 1, 6 * 75), (NU7, 18 * 25), (NU7 + 1, 18 * 25)] {
        let height = Height(height);
        assert_eq!(
            NetworkUpgrade::minimum_difficulty_spacing_for_height(&network, height)
                .expect("the testnet rule is active at the test height")
                .num_seconds(),
            expected_gap,
        );
        for (seconds, expected_minimum_difficulty) in
            [(expected_gap, false), (expected_gap + 1, true)]
        {
            assert_eq!(
                NetworkUpgrade::is_testnet_min_difficulty_block(
                    &network,
                    height,
                    previous_time + chrono::Duration::seconds(seconds),
                    previous_time,
                ),
                expected_minimum_difficulty,
                "unexpected minimum difficulty at height {height:?} and gap {seconds}",
            );
        }
    }
}

/// Pins the BIP-70 network names, which appear in payment URIs and RPC
/// responses: Regtest deliberately shares Testnet's "test" name.
#[test]
fn bip70_network_names_are_stable_for_every_network_kind() {
    assert_eq!(NetworkKind::Mainnet.bip70_network_name(), "main");
    assert_eq!(NetworkKind::Testnet.bip70_network_name(), "test");
    assert_eq!(NetworkKind::Regtest.bip70_network_name(), "test");
}

/// Pins each network's default port: Regtest uses zcashd's 18344, not Testnet's 18233.
#[test]
fn default_ports_match_zcashd() {
    assert_eq!(Network::Mainnet.default_port(), 8233);
    assert_eq!(Network::new_default_testnet().default_port(), 18233);
    assert_eq!(
        Network::new_regtest(RegtestParameters::default()).default_port(),
        18344
    );
}

/// Checks that `NetworkUpgrade::activation_height()` returns the activation height of the next
/// network upgrade if it doesn't find an activation height for a prior network upgrade, that the
/// `Genesis` upgrade is always at `Height(0)`, and that the default Mainnet/Testnet/Regtest activation
/// heights are what's expected.
#[test]
fn activates_network_upgrades_correctly() {
    let expected_nu6_3_activation_height = 1;
    let expected_nu7_activation_height = 2;
    let expected_nu8_activation_height = 3;
    let expected_nu9_activation_height = 4;
    let network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(expected_nu6_3_activation_height),
            nu7: Some(expected_nu7_activation_height),
            nu8: Some(expected_nu8_activation_height),
            nu9: Some(expected_nu9_activation_height),
            ..Default::default()
        })
        .expect("failed to set activation heights")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    let genesis_activation_height = NetworkUpgrade::Genesis
        .activation_height(&network)
        .expect("must return an activation height");

    assert_eq!(
        genesis_activation_height,
        Height(0),
        "activation height for all networks after Genesis and BeforeOverwinter should match NU5 activation height"
    );

    for nu in NetworkUpgrade::iter().skip(1) {
        let expected_activation_height = match nu {
            NetworkUpgrade::Nu7 => expected_nu7_activation_height,
            NetworkUpgrade::Nu8 => expected_nu8_activation_height,
            NetworkUpgrade::Nu9 => expected_nu9_activation_height,
            _ => expected_nu6_3_activation_height,
        };

        let activation_height = nu
            .activation_height(&network)
            .expect("must return an activation height");

        assert_eq!(
            activation_height, Height(expected_activation_height),
            "activation height for all networks after Genesis and BeforeOverwinter \
            should match NU5 activation height, network_upgrade: {nu}, activation_height: {activation_height:?}"
        );
    }

    let expected_default_regtest_activation_heights = &[
        (Height(0), NetworkUpgrade::Genesis),
        (Height(1), NetworkUpgrade::Canopy),
        (Height(1), NetworkUpgrade::Nu6_3),
    ];

    for (network, expected_activation_heights) in [
        (Network::Mainnet, MAINNET_ACTIVATION_HEIGHTS),
        (Network::new_default_testnet(), TESTNET_ACTIVATION_HEIGHTS),
        (
            Network::new_regtest(
                ConfiguredActivationHeights {
                    nu6_3: Some(1),
                    ..Default::default()
                }
                .into(),
            ),
            expected_default_regtest_activation_heights,
        ),
    ] {
        assert_eq!(
            network.activation_list(),
            expected_activation_heights.iter().cloned().collect(),
            "network activation list should match expected activation heights"
        );
    }
}

/// Configured testnets must keep network upgrades in protocol order around
/// NU6.3: a later upgrade may share NU6.3's activation height (and wins the
/// height lookup), but an earlier upgrade configured above it must be
/// rejected.
#[test]
fn configured_nu6_3_activation_preserves_upgrade_order() {
    let activation_height = Height(23);

    let nu6_3_network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_2: Some(activation_height.0),
            nu6_3: Some(activation_height.0),
            ..Default::default()
        })
        .expect("same-height upgrades are valid")
        .clear_funding_streams()
        .to_network()
        .expect("valid configured network");

    assert_eq!(
        NetworkUpgrade::current(&nu6_3_network, activation_height),
        NetworkUpgrade::Nu6_3,
        "NU6.3 must overwrite NU6.2 when both activate at the same height"
    );
    assert_eq!(
        NetworkUpgrade::Nu6_2.activation_height(&nu6_3_network),
        Some(activation_height),
        "an overwritten NU6.2 activation must remain implicit at the NU6.3 height"
    );

    let nu7_network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_3: Some(activation_height.0),
            nu7: Some(activation_height.0),
            ..Default::default()
        })
        .expect("same-height upgrades are valid")
        .clear_funding_streams()
        .to_network()
        .expect("valid configured network");

    assert_eq!(
        NetworkUpgrade::current(&nu7_network, activation_height),
        NetworkUpgrade::Nu7,
        "NU7 must overwrite NU6.3 when both activate at the same height"
    );
    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&nu7_network),
        Some(activation_height),
        "an overwritten NU6.3 activation must remain implicit at the NU7 height"
    );

    let out_of_order = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu6_2: Some(activation_height.0 + 1),
            nu6_3: Some(activation_height.0),
            ..Default::default()
        })
        .expect_err("NU6.3 must not activate before NU6.2");

    assert_eq!(out_of_order, ParametersBuilderError::OutOfOrderUpgrades);
}

#[test]
fn nu9_activation_collisions_follow_the_schedule_policy() {
    let nu8 = ConfiguredActivationHeights {
        nu8: Some(23),
        ..Default::default()
    };
    let network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu9: Some(23),
            ..nu8
        })
        .expect("a full schedule allows simultaneous activation")
        .clear_funding_streams()
        .to_network()
        .expect("valid configured network");
    assert_eq!(
        NetworkUpgrade::current(&network, Height(23)),
        NetworkUpgrade::Nu9
    );
    assert_eq!(
        NetworkUpgrade::Nu8.activation_height(&network),
        Some(Height(23))
    );

    let error = testnet::Parameters::build()
        .with_activation_heights(nu8)
        .expect("valid NU8 schedule")
        .with_activation_height_overlay(ConfiguredActivationHeights {
            nu9: Some(23),
            ..Default::default()
        })
        .expect_err("an overlay must not replace the inherited NU8 activation");
    assert_eq!(error, ParametersBuilderError::InvalidActivationHeight);
}

#[test]
fn configured_max_block_time_policy_is_local() {
    let public_testnet = Network::new_default_testnet();
    assert!(!public_testnet.is_max_block_time_enforced(Height(653_605)));
    assert!(public_testnet.is_max_block_time_enforced(Height(653_606)));

    // Unset activation height inherits public Testnet's soft-fork height so a
    // configured Testnet that otherwise matches public consensus does not reject
    // historically valid pre-653,606 blocks.
    let custom = testnet::Parameters::build()
        .to_network()
        .expect("the default custom-network builder is valid");
    assert!(!custom.is_max_block_time_enforced(Height(653_605)));
    assert!(custom.is_max_block_time_enforced(Height(653_606)));

    let named = testnet::Parameters::build()
        .with_network_name("NamedPublicCompatible")
        .expect("the custom network name is valid")
        .to_network()
        .expect("a named public-compatible Testnet is valid");
    assert!(!named.is_max_block_time_enforced(Height(653_605)));
    assert!(named.is_max_block_time_enforced(Height(653_606)));

    let configured_height = Height(42);
    let configured = testnet::Parameters::build()
        .with_max_block_time_start_height(configured_height)
        .to_network()
        .expect("the configured max-time policy is valid");
    assert!(!configured.is_max_block_time_enforced(Height(41)));
    assert!(configured.is_max_block_time_enforced(configured_height));

    let default_regtest = Network::new_regtest(RegtestParameters::default());
    assert!(!default_regtest.is_max_block_time_enforced(Height(1)));
    assert!(default_regtest.is_max_block_time_enforced(Height(2)));

    let regtest_height = Height(42);
    let configured_regtest = Network::new_regtest(RegtestParameters {
        max_block_time_start_height: Some(regtest_height),
        ..Default::default()
    });
    assert_eq!(configured_regtest.kind(), NetworkKind::Regtest);
    assert!(!configured_regtest.is_max_block_time_enforced(Height(41)));
    assert!(configured_regtest.is_max_block_time_enforced(regtest_height));
    Solution::for_proposal_for_network(&configured_regtest)
        .validate_shape(&configured_regtest)
        .expect("a configured Regtest keeps the authenticated (48, 5) solution shape");
    assert!(Solution::for_proposal()
        .validate_shape(&configured_regtest)
        .is_err());
}

/// Regtest must not activate NU6.3 unless it is explicitly configured, and
/// must preserve a configured NU6.3 height in its activation map.
#[test]
fn regtest_preserves_optional_nu6_3_activation() {
    let default_regtest = Network::new_regtest(RegtestParameters::default());

    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&default_regtest),
        None,
        "NU6.3 must remain disabled when it is not configured"
    );
    assert!(
        !default_regtest
            .activation_list()
            .values()
            .any(|upgrade| *upgrade == NetworkUpgrade::Nu6_3),
        "NU6.3 must not be inserted into the explicit activation map by Regtest defaults"
    );

    let nu6_3_height = Height(23);
    let configured_regtest = Network::new_regtest(
        ConfiguredActivationHeights {
            nu6_3: Some(nu6_3_height.0),
            ..Default::default()
        }
        .into(),
    );

    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&configured_regtest),
        Some(nu6_3_height),
        "Regtest conversion must preserve the configured NU6.3 height"
    );
    assert_eq!(
        configured_regtest.activation_list().get(&nu6_3_height),
        Some(&NetworkUpgrade::Nu6_3),
        "the configured NU6.3 height must remain explicit"
    );
}

/// Checks that configured testnet names are validated and used correctly.
#[test]
fn check_configured_network_name() {
    // Checks that reserved network names cannot be used for configured testnets.
    for reserved_network_name in RESERVED_NETWORK_NAMES {
        let err = testnet::Parameters::build()
            .with_network_name(reserved_network_name.to_string())
            .expect_err("should fail when using reserved network name");

        assert!(
            matches!(err, ParametersBuilderError::ReservedNetworkName { .. }),
            "unexpected error: {err:?}"
        )
    }

    // Check that max length is enforced
    let err = testnet::Parameters::build()
        .with_network_name("a".repeat(MAX_NETWORK_NAME_LENGTH + 1))
        .expect_err("should fail for invalid name");

    assert!(
        matches!(err, ParametersBuilderError::NetworkNameTooLong { .. }),
        "unexpected error: {err:?}"
    );

    // Check that network names may only contain alphanumeric characters and '_'.
    let err = testnet::Parameters::build()
        .with_network_name("!!!!non-alphanumeric-name".to_string())
        .expect_err("should fail for invalid name");

    assert!(
        matches!(err, ParametersBuilderError::InvalidCharacter),
        "unexpected error: {err:?}"
    );

    // Checks that network names are displayed correctly
    assert_eq!(
        Network::new_default_testnet().to_string(),
        "Testnet",
        "default testnet should be displayed as 'Testnet'"
    );
    assert_eq!(
        Network::Mainnet.to_string(),
        "Mainnet",
        "Mainnet should be displayed as 'Mainnet'"
    );
    assert_eq!(
        Network::new_regtest(Default::default()).to_string(),
        "Regtest",
        "Regtest should be displayed as 'Regtest'"
    );

    // Check that network name can contain alphanumeric characters and '_'.
    let expected_name = "ConfiguredTestnet_1";
    let network = testnet::Parameters::build()
        // Check that network name can contain `MAX_NETWORK_NAME_LENGTH` characters
        .with_network_name("a".repeat(MAX_NETWORK_NAME_LENGTH))
        .expect("failed to set first network name")
        .with_network_name(expected_name)
        .expect("failed to set expected network name")
        .to_network()
        .expect("failed to build configured network");

    // Check that configured network name is displayed
    assert_eq!(
        network.to_string(),
        expected_name,
        "network must be displayed as configured network name"
    );
}

/// Checks that configured testnets can't use a reserved name in another case, since a network's
/// state directory is its lowercase name.
#[test]
fn check_reserved_network_names_in_any_case() {
    let public_networks = [
        Network::Mainnet,
        Network::new_default_testnet(),
        Network::new_regtest(RegtestParameters::default()),
    ];
    let public_directory_names = public_networks.iter().map(Network::lowercase_name);
    let case_variants = RESERVED_NETWORK_NAMES
        .iter()
        .flat_map(|name| [name.to_ascii_lowercase(), name.to_ascii_uppercase()]);

    for network_name in public_directory_names.chain(case_variants) {
        let err = testnet::Parameters::build()
            .with_network_name(&network_name)
            .expect_err("should fail when using a reserved network name in another case");

        assert!(
            matches!(err, ParametersBuilderError::ReservedNetworkName { .. }),
            "unexpected error for {network_name}: {err:?}"
        );
    }
}

/// Checks that configured testnet names are validated and used correctly.
#[test]
fn check_network_name() {
    // Checks that reserved network names cannot be used for configured testnets.
    for reserved_network_name in RESERVED_NETWORK_NAMES {
        let err = testnet::Parameters::build()
            .with_network_name(reserved_network_name.to_string())
            .expect_err("should fail when using reserved network name");

        assert!(
            matches!(err, ParametersBuilderError::ReservedNetworkName { .. }),
            "unexpected error: {err:?}"
        )
    }

    // Check that max length is enforced
    let err = testnet::Parameters::build()
        .with_network_name("a".repeat(MAX_NETWORK_NAME_LENGTH + 1))
        .expect_err("should fail for invalid name");

    assert!(
        matches!(err, ParametersBuilderError::NetworkNameTooLong { .. }),
        "unexpected error: {err:?}"
    );

    // Check that network names may only contain alphanumeric characters and '_'.
    let err = testnet::Parameters::build()
        .with_network_name("!!!!non-alphanumeric-name".to_string())
        .expect_err("should fail for invalid name");

    assert!(
        matches!(err, ParametersBuilderError::InvalidCharacter),
        "unexpected error: {err:?}"
    );

    // Checks that network names are displayed correctly
    assert_eq!(
        Network::new_default_testnet().to_string(),
        "Testnet",
        "default testnet should be displayed as 'Testnet'"
    );
    assert_eq!(
        Network::Mainnet.to_string(),
        "Mainnet",
        "Mainnet should be displayed as 'Mainnet'"
    );

    // TODO: Check Regtest

    // Check that network name can contain alphanumeric characters and '_'.
    let expected_name = "ConfiguredTestnet_1";
    let network = testnet::Parameters::build()
        // Check that network name can contain `MAX_NETWORK_NAME_LENGTH` characters
        .with_network_name("a".repeat(MAX_NETWORK_NAME_LENGTH))
        .expect("failed to set first network name")
        .with_network_name(expected_name)
        .expect("failed to set expected network name")
        .to_network()
        .expect("failed to build configured network");

    // Check that configured network name is displayed
    assert_eq!(
        network.to_string(),
        expected_name,
        "network must be displayed as configured network name"
    );
}

#[test]
fn check_full_activation_list() {
    let network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            // Update this to be the latest network upgrade in Zebra, and update
            // the code below to expect the latest number of network upgrades.
            nu6_3: Some(1),
            ..Default::default()
        })
        .expect("failed to set activation heights")
        .clear_funding_streams()
        .to_network()
        .expect("failed to build configured network");

    // We expect the first 11 network upgrades to be included, up to and including NU6.3
    let expected_network_upgrades = NetworkUpgrade::iter().take(11);
    let full_activation_list_network_upgrades: Vec<_> = network
        .full_activation_list()
        .into_iter()
        .map(|(_, nu)| nu)
        .collect();

    for expected_network_upgrade in expected_network_upgrades {
        assert!(
            full_activation_list_network_upgrades.contains(&expected_network_upgrade),
            "full activation list should contain expected network upgrade"
        );
    }
}

/// Tests that a set of constraints are enforced when building Testnet parameters,
/// and that funding stream configurations that should be valid can be built.
#[test]
fn check_configured_funding_stream_constraints() {
    let configured_funding_streams = [
        Default::default(),
        ConfiguredFundingStreams {
            height_range: Some(Height(4_000_000)..Height(4_200_000)),
            ..Default::default()
        },
        ConfiguredFundingStreams {
            height_range: Some(Height(20)..Height(30)),
            recipients: None,
        },
        ConfiguredFundingStreams {
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Ecc,
                numerator: 20,
                addresses: Some(
                    subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES
                        .map(Into::into)
                        .to_vec(),
                ),
            }]),
            ..Default::default()
        },
        ConfiguredFundingStreams {
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Ecc,
                numerator: 100,
                addresses: Some(
                    subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES
                        .map(Into::into)
                        .to_vec(),
                ),
            }]),
            ..Default::default()
        },
    ];

    for configured_funding_streams in configured_funding_streams {
        for is_pre_nu6 in [false, true] {
            let (network_funding_streams, default_funding_streams) = if is_pre_nu6 {
                (
                    testnet::Parameters::build()
                        .with_funding_streams(vec![configured_funding_streams.clone()])
                        .to_network()
                        .expect("failed to build configured network")
                        .all_funding_streams()[0]
                        .clone(),
                    subsidy::constants::testnet::FUNDING_STREAMS[0].clone(),
                )
            } else {
                (
                    testnet::Parameters::build()
                        .with_funding_streams(vec![
                            Default::default(),
                            configured_funding_streams.clone(),
                        ])
                        .to_network()
                        .expect("failed to build configured network")
                        .all_funding_streams()[1]
                        .clone(),
                    subsidy::constants::testnet::FUNDING_STREAMS[1].clone(),
                )
            };

            let expected_height_range = configured_funding_streams
                .height_range
                .clone()
                .unwrap_or(default_funding_streams.height_range().clone());

            assert_eq!(
                network_funding_streams.height_range().clone(),
                expected_height_range,
                "should use default start height when unconfigured"
            );

            let expected_recipients = configured_funding_streams
                .recipients
                .clone()
                .map(|recipients| {
                    recipients
                        .into_iter()
                        .map(ConfiguredFundingStreamRecipient::into_recipient)
                        .collect()
                })
                .unwrap_or(default_funding_streams.recipients().clone());

            assert_eq!(
                network_funding_streams.recipients().clone(),
                expected_recipients,
                "should use default recipients when unconfigured"
            );
        }
    }

    std::panic::set_hook(Box::new(|_| {}));

    // should panic when there are fewer addresses than the max funding stream address index.
    let expected_panic_num_addresses = std::panic::catch_unwind(|| {
        testnet::Parameters::build()
            .with_funding_streams(vec![ConfiguredFundingStreams {
                recipients: Some(vec![ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Ecc,
                    numerator: 10,
                    addresses: Some(vec![]),
                }]),
                ..Default::default()
            }])
            .to_network()
    });

    // should panic when sum of numerators is greater than funding stream denominator.
    let expected_panic_numerator = std::panic::catch_unwind(|| {
        testnet::Parameters::build()
            .with_funding_streams(vec![ConfiguredFundingStreams {
                recipients: Some(vec![ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Ecc,
                    numerator: 101,
                    addresses: Some(
                        subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES
                            .map(Into::into)
                            .to_vec(),
                    ),
                }]),
                ..Default::default()
            }])
            .to_network()
    });

    // should panic when recipient addresses are for Mainnet.
    let expected_panic_wrong_addr_network = std::panic::catch_unwind(|| {
        testnet::Parameters::build()
            .with_funding_streams(vec![ConfiguredFundingStreams {
                recipients: Some(vec![ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Ecc,
                    numerator: 10,
                    addresses: Some(
                        subsidy::constants::mainnet::FUNDING_STREAM_ECC_ADDRESSES
                            .map(Into::into)
                            .to_vec(),
                    ),
                }]),
                ..Default::default()
            }])
            .to_network()
    });

    // drop panic hook before expecting errors.
    let _ = std::panic::take_hook();

    expected_panic_num_addresses.expect_err("should panic when there are too few addresses");
    expected_panic_numerator.expect_err(
        "should panic when sum of numerators is greater than funding stream denominator",
    );
    expected_panic_wrong_addr_network
        .expect_err("should panic when recipient addresses are for Mainnet");
}

/// Checks that funding stream numerators which sum to a multiple of `2^64` are rejected,
/// instead of wrapping to a value inside the valid range.
#[test]
fn check_configured_funding_stream_numerator_sum_does_not_wrap() {
    std::panic::set_hook(Box::new(|_| {}));

    // These numerators sum to exactly `2^64`, which wraps to zero.
    let wrapping_sum = std::panic::catch_unwind(|| {
        testnet::Parameters::build()
            .with_funding_streams(vec![ConfiguredFundingStreams {
                recipients: Some(vec![
                    ConfiguredFundingStreamRecipient {
                        receiver: FundingStreamReceiver::Ecc,
                        numerator: u64::MAX,
                        addresses: Some(
                            subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES
                                .map(Into::into)
                                .to_vec(),
                        ),
                    },
                    ConfiguredFundingStreamRecipient {
                        receiver: FundingStreamReceiver::ZcashFoundation,
                        numerator: 1,
                        addresses: Some(
                            subsidy::constants::testnet::FUNDING_STREAM_ZF_ADDRESSES
                                .map(Into::into)
                                .to_vec(),
                        ),
                    },
                ]),
                ..Default::default()
            }])
            .to_network()
    });

    let _ = std::panic::take_hook();

    let panic = wrapping_sum.expect_err("wrapping numerator sum must be rejected");
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or_default();

    // Without the checked sum, release builds accept the wrapped total, and debug builds
    // abort with the generic overflow panic instead of this invariant.
    assert!(
        message.contains("sum of funding stream numerators must not overflow"),
        "numerator sum must be checked explicitly, got panic: {message}"
    );
}

/// Checks that funding stream recipient addresses which are not P2SH are rejected when the
/// network is configured, rather than panicking in block validation at the activation height.
#[test]
fn check_configured_funding_stream_addresses_are_p2sh() {
    // A valid Testnet address that is P2PKH instead of P2SH.
    const TESTNET_P2PKH_ADDRESS: &str = "tmWbBGi7TjExNmLZyMcFpxVh3ZPbGrpbX3H";

    let num_addresses = subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES.len();

    let error = testnet::Parameters::build()
        .with_funding_streams(vec![ConfiguredFundingStreams {
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Ecc,
                numerator: 10,
                addresses: Some(vec![TESTNET_P2PKH_ADDRESS.to_string(); num_addresses]),
            }]),
            ..Default::default()
        }])
        .to_network()
        .expect_err("P2PKH funding stream addresses must be rejected");

    assert_eq!(
        error,
        ParametersBuilderError::FundingStreamAddressNotP2SH {
            receiver: FundingStreamReceiver::Ecc,
            address: TESTNET_P2PKH_ADDRESS.to_string(),
        },
        "configuring a non-P2SH funding stream address must report which address is invalid"
    );
}

/// Checks that a receiver configured twice in the same funding stream is rejected, instead of
/// the last entry silently replacing the earlier one.
#[test]
fn check_configured_funding_stream_receivers_are_unique() {
    std::panic::set_hook(Box::new(|_| {}));

    let duplicate_receiver = std::panic::catch_unwind(|| {
        let addresses = subsidy::constants::testnet::FUNDING_STREAM_ECC_ADDRESSES
            .map(Into::into)
            .to_vec();

        testnet::Parameters::build().with_funding_streams(vec![ConfiguredFundingStreams {
            recipients: Some(vec![
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Ecc,
                    numerator: 10,
                    addresses: Some(addresses.clone()),
                },
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Ecc,
                    numerator: 90,
                    addresses: Some(addresses),
                },
            ]),
            ..Default::default()
        }])
    });

    let _ = std::panic::take_hook();

    duplicate_receiver.expect_err("a receiver configured twice must be rejected");
}

/// Checks that a slow start interval which makes the founders reward inexact is rejected when
/// the network is configured, rather than panicking in block validation at the first block.
#[test]
fn check_configured_slow_start_interval_keeps_founders_reward_exact() {
    // The block subsidy limit divided by three leaves a remainder modulo five, so the founders
    // reward for the first block cannot be calculated with exact division.
    // The funding streams are cleared because the slow start interval also moves the first
    // halving, which changes how many funding stream addresses the height range needs.
    let error = testnet::Parameters::build()
        .with_slow_start_interval(Height(3))
        .clear_funding_streams()
        .to_network()
        .expect_err("an indivisible slow start interval must be rejected");

    assert_eq!(
        error,
        ParametersBuilderError::IndivisibleFoundersReward {
            slow_start_interval: Height(3)
        },
        "configuring an indivisible slow start interval must report the interval"
    );

    // The default interval divides the block subsidy limit into a multiple of five.
    testnet::Parameters::build()
        .to_network()
        .expect("the default slow start interval must keep the founders reward exact");
}

/// Checks that a configured lockbox disbursement address which is not P2SH is rejected when the
/// network is configured, rather than panicking in block validation at the NU6.1 activation
/// height.
#[test]
fn check_configured_lockbox_disbursement_addresses_are_p2sh() {
    // A valid Testnet address that is P2PKH instead of P2SH.
    const TESTNET_P2PKH_ADDRESS: &str = "tmWbBGi7TjExNmLZyMcFpxVh3ZPbGrpbX3H";

    let error = testnet::Parameters::build()
        .with_lockbox_disbursements(vec![ConfiguredLockboxDisbursement {
            address: TESTNET_P2PKH_ADDRESS.to_string(),
            amount: Amount::new_from_zec(78_750),
        }])
        .to_network()
        .expect_err("a P2PKH lockbox disbursement address must be rejected");

    assert_eq!(
        error,
        ParametersBuilderError::LockboxDisbursementAddressNotP2SH {
            address: TESTNET_P2PKH_ADDRESS.to_string(),
        },
        "configuring a non-P2SH lockbox disbursement address must report which address is invalid"
    );

    // Regtest skips the `to_network()` checks, so it must reject the address on its own path.
    testnet::Parameters::new_regtest(RegtestParameters {
        lockbox_disbursements: Some(vec![ConfiguredLockboxDisbursement {
            address: TESTNET_P2PKH_ADDRESS.to_string(),
            amount: Amount::new_from_zec(78_750),
        }]),
        ..Default::default()
    })
    .expect_err("a P2PKH lockbox disbursement address must be rejected on Regtest");
}

/// Checks that a configured lockbox disbursement address which does not parse is rejected when
/// the network is configured, rather than panicking in the `lockbox_disbursements()` accessor.
#[test]
fn check_configured_lockbox_disbursement_addresses_parse() {
    const INVALID_ADDRESS: &str = "not a transparent address";

    let error = testnet::Parameters::build()
        .with_lockbox_disbursements(vec![ConfiguredLockboxDisbursement {
            address: INVALID_ADDRESS.to_string(),
            amount: Amount::new_from_zec(78_750),
        }])
        .to_network()
        .expect_err("an unparsable lockbox disbursement address must be rejected");

    assert!(
        matches!(
            error,
            ParametersBuilderError::InvalidLockboxDisbursementAddress { ref address, .. }
                if address == INVALID_ADDRESS
        ),
        "configuring an unparsable lockbox disbursement address must report it, got: {error:?}"
    );
}

/// Checks that configured lockbox disbursement amounts which sum above the money supply are
/// rejected when the network is configured, rather than panicking when the deferred pool
/// balance is calculated during sync.
#[test]
fn check_configured_lockbox_disbursement_total_is_valid() {
    // A valid Testnet P2SH address, so the amounts are what fails the check.
    const TESTNET_P2SH_ADDRESS: &str = "t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8";

    // Two disbursements of the whole money supply cannot be summed into an `Amount`.
    let max_money = Amount::<NonNegative>::try_from(crate::amount::MAX_MONEY)
        .expect("the money supply is a valid amount");
    let disbursement = ConfiguredLockboxDisbursement {
        address: TESTNET_P2SH_ADDRESS.to_string(),
        amount: max_money,
    };

    let error = testnet::Parameters::build()
        .with_lockbox_disbursements(vec![disbursement.clone(), disbursement])
        .to_network()
        .expect_err("an overflowing lockbox disbursement total must be rejected");

    assert_eq!(
        error,
        ParametersBuilderError::InvalidLockboxDisbursementTotal,
        "configuring an overflowing lockbox disbursement total must report it"
    );
}

/// Check that `new_regtest()` constructs a network with the provided funding streams.
#[test]
fn check_configured_funding_stream_regtest() {
    let default_testnet = Network::new_default_testnet();

    let default_pre_nu6_funding_streams = &default_testnet.all_funding_streams()[0];
    let mut configured_pre_nu6_funding_streams =
        ConfiguredFundingStreams::from(default_pre_nu6_funding_streams);
    configured_pre_nu6_funding_streams.height_range = Some(
        default_pre_nu6_funding_streams.height_range().start
            ..(default_pre_nu6_funding_streams.height_range().start + 20).unwrap(),
    );

    let default_post_nu6_funding_streams = &default_testnet.all_funding_streams()[1];
    let mut configured_post_nu6_funding_streams =
        ConfiguredFundingStreams::from(default_post_nu6_funding_streams);
    configured_post_nu6_funding_streams.height_range = Some(
        default_post_nu6_funding_streams.height_range().start
            ..(default_post_nu6_funding_streams.height_range().start + 20).unwrap(),
    );

    let regtest = Network::new_regtest(RegtestParameters {
        funding_streams: Some(vec![
            configured_pre_nu6_funding_streams.clone(),
            configured_post_nu6_funding_streams.clone(),
        ]),
        ..Default::default()
    });

    let expected_pre_nu6_funding_streams =
        configured_pre_nu6_funding_streams.into_funding_streams_unchecked();
    let expected_post_nu6_funding_streams =
        configured_post_nu6_funding_streams.into_funding_streams_unchecked();

    assert_eq!(
        &expected_pre_nu6_funding_streams,
        &regtest.all_funding_streams()[0]
    );
    assert_eq!(
        &expected_post_nu6_funding_streams,
        &regtest.all_funding_streams()[1]
    );
}

#[test]
fn sum_of_one_time_lockbox_disbursements_is_correct() {
    let mut configured_activation_heights: ConfiguredActivationHeights =
        Network::new_default_testnet().activation_list().into();
    configured_activation_heights.nu6_1 = Some(2_976_000 + 420_000);

    let custom_testnet = testnet::Parameters::build()
        .with_activation_heights(configured_activation_heights)
        .expect("failed to set activation heights")
        .with_lockbox_disbursements(vec![ConfiguredLockboxDisbursement {
            address: "t26ovBdKAJLtrvBsE2QGF4nqBkEuptuPFZz".to_string(),
            amount: Amount::new_from_zec(78_750),
        }])
        .to_network()
        .expect("failed to build configured network");

    for network in Network::iter().chain(std::iter::once(custom_testnet)) {
        let Some(nu6_1_activation_height) = NetworkUpgrade::Nu6_1.activation_height(&network)
        else {
            tracing::warn!(
                ?network,
                "skipping check as there's no NU6.1 activation height for this network"
            );
            continue;
        };

        let total_disbursement_output_value = network
            .lockbox_disbursements(nu6_1_activation_height)
            .into_iter()
            .map(|(_addr, expected_amount)| expected_amount)
            .try_fold(crate::amount::Amount::zero(), |a, b| a + b)
            .expect("sum of output values should be valid Amount");

        assert_eq!(
            total_disbursement_output_value,
            network.lockbox_disbursement_total_amount(nu6_1_activation_height),
            "sum of lockbox disbursement output values should match expected total"
        );

        let last_nu6_height = nu6_1_activation_height.previous().unwrap();
        let expected_total_lockbox_disbursement_value =
            lockbox_input_value(&network, last_nu6_height);

        assert_eq!(
            expected_total_lockbox_disbursement_value,
            network.lockbox_disbursement_total_amount(nu6_1_activation_height),
            "total lockbox disbursement value should match expected total"
        );
    }
}

/// Lockbox funding stream total input value for a block height.
///
/// Assumes a constant funding stream amount per block.
fn lockbox_input_value(network: &Network, height: Height) -> Amount<NonNegative> {
    let Some(nu6_activation_height) = NetworkUpgrade::Nu6.activation_height(network) else {
        return Amount::zero();
    };

    let total_block_subsidy = block_subsidy(height, network, None).unwrap();
    let &deferred_amount_per_block =
        funding_stream_values(nu6_activation_height, network, total_block_subsidy)
            .expect("we always expect a funding stream hashmap response even if empty")
            .get(&FundingStreamReceiver::Deferred)
            .expect("we expect a lockbox funding stream after NU5");

    let post_nu6_funding_stream_height_range = network.all_funding_streams()[1].height_range();

    // `min(height, last_height_with_deferred_pool_contribution) - (nu6_activation_height - 1)`,
    // We decrement NU6 activation height since it's an inclusive lower bound.
    // Funding stream height range end bound is not incremented since it's an exclusive end bound
    let num_blocks_with_lockbox_output = (height.0 + 1)
        .min(post_nu6_funding_stream_height_range.end.0)
        .saturating_sub(post_nu6_funding_stream_height_range.start.0);

    (deferred_amount_per_block * num_blocks_with_lockbox_output.into())
        .expect("lockbox input value should fit in Amount")
}

#[test]
fn funding_streams_default_values() {
    let _init_guard = zakura_test::init();

    let fs = vec![
        ConfiguredFundingStreams {
            height_range: Some(Height(1_028_500 - 1)..Height(2_796_000 - 1)),
            // Will read from existing values
            recipients: None,
        },
        ConfiguredFundingStreams {
            // Will read from existing values
            height_range: None,
            recipients: Some(vec![
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Deferred,
                    numerator: 1,
                    addresses: None,
                },
                ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::MajorGrants,
                    numerator: 2,
                    addresses: Some(
                        subsidy::constants::testnet::POST_NU6_FUNDING_STREAM_FPF_ADDRESSES
                            .iter()
                            .map(|s| s.to_string())
                            .collect(),
                    ),
                },
            ]),
        },
    ];

    let network = testnet::Parameters::build()
        .with_funding_streams(fs)
        .to_network()
        .expect("failed to build configured network");

    // Check if value hasn't changed
    assert_eq!(
        network.all_funding_streams()[0].height_range().clone(),
        Height(1_028_500 - 1)..Height(2_796_000 - 1)
    );
    // Check if value was copied from default
    assert_eq!(
        network.all_funding_streams()[0]
            .recipients()
            .get(&FundingStreamReceiver::ZcashFoundation)
            .unwrap()
            .addresses(),
        subsidy::constants::testnet::FUNDING_STREAMS[0]
            .recipients()
            .get(&FundingStreamReceiver::ZcashFoundation)
            .unwrap()
            .addresses()
    );
    // Check if value was copied from default
    assert_eq!(
        network.all_funding_streams()[1].height_range(),
        subsidy::constants::testnet::FUNDING_STREAMS[1].height_range()
    );
    // Check if value hasn't changed
    assert_eq!(
        network.all_funding_streams()[1]
            .recipients()
            .get(&FundingStreamReceiver::Deferred)
            .unwrap()
            .numerator(),
        1
    );
}

/// Checks the temporary Orchard-disabling soft fork height accessors, including the
/// activation-height boundary used to trigger a mempool reset.
#[test]
fn temporary_orchard_disabling_soft_fork_heights() {
    let _init_guard = zakura_test::init();

    // Mainnet uses a fixed activation height.
    let mainnet_height = Height(3_363_426);
    assert_eq!(
        Network::Mainnet.temporary_orchard_disabling_soft_fork_height(),
        Some(mainnet_height),
    );
    assert!(!Network::Mainnet
        .temporary_orchard_disabling_soft_fork_active((mainnet_height - 1).unwrap()),);
    assert!(Network::Mainnet.temporary_orchard_disabling_soft_fork_active(mainnet_height));
    // Only the exact activation height is the boundary that triggers a reset.
    assert!(!Network::Mainnet
        .is_temporary_orchard_disabling_soft_fork_activation_height((mainnet_height - 1).unwrap()));
    assert!(
        Network::Mainnet.is_temporary_orchard_disabling_soft_fork_activation_height(mainnet_height)
    );
    assert!(!Network::Mainnet
        .is_temporary_orchard_disabling_soft_fork_activation_height((mainnet_height + 1).unwrap()));

    // The default Testnet uses a fixed activation height, below its NU6.2 activation height.
    let testnet_default_height = Height(4_048_500);
    assert_eq!(
        Network::new_default_testnet().temporary_orchard_disabling_soft_fork_height(),
        Some(testnet_default_height),
    );

    // Regtest does not apply the temporary Orchard-disabling soft fork.
    assert_eq!(
        Network::new_regtest(Default::default()).temporary_orchard_disabling_soft_fork_height(),
        None,
    );

    // A configured Testnet uses its configured height.
    let testnet_height = Height(2_000_000);
    let configured = testnet::Parameters::build()
        .with_temporary_orchard_disabling_soft_fork_height(testnet_height)
        .to_network()
        .expect("failed to build configured network");

    assert_eq!(
        configured.temporary_orchard_disabling_soft_fork_height(),
        Some(testnet_height),
    );
    assert!(configured.is_temporary_orchard_disabling_soft_fork_activation_height(testnet_height));
    assert!(!configured
        .is_temporary_orchard_disabling_soft_fork_activation_height((testnet_height + 1).unwrap()));

    // A Testnet with the soft fork disabled has no activation height.
    let disabled = testnet::Parameters::build()
        .disable_temporary_orchard_disabling_soft_fork()
        .to_network()
        .expect("failed to build configured network");

    assert_eq!(
        disabled.temporary_orchard_disabling_soft_fork_height(),
        None,
    );
    assert!(!disabled.is_temporary_orchard_disabling_soft_fork_activation_height(testnet_height));
}

#[test]
fn regtest_requires_mandatory_checkpoint_coverage() {
    use testnet::ConfiguredCheckpoints;

    let genesis = Network::new_regtest(Default::default()).genesis_hash();
    let params = RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            canopy: Some(10),
            ..Default::default()
        },
        ..Default::default()
    };
    for checkpoints in [
        None,
        Some(ConfiguredCheckpoints::HeightsAndHashes(vec![
            (Height(0), genesis),
            (Height(8), crate::block::Hash([1; 32])),
        ])),
    ] {
        assert!(matches!(
            testnet::Parameters::new_regtest(RegtestParameters {
                checkpoints,
                ..params.clone()
            }),
            Err(ParametersBuilderError::InsufficientCheckpointCoverage)
        ));
    }

    let checkpoints = ConfiguredCheckpoints::HeightsAndHashes(vec![
        (Height(0), genesis),
        (Height(9), crate::block::Hash([1; 32])),
    ]);
    let network = Network::new_regtest(RegtestParameters {
        checkpoints: Some(checkpoints),
        ..params
    });
    assert_eq!(network.mandatory_checkpoint_height(), Height(9));
    assert_eq!(network.checkpoint_list().max_height(), Height(9));
}

#[test]
fn regtest_rejects_checkpoints_from_another_genesis() {
    let checkpoints = testnet::ConfiguredCheckpoints::HeightsAndHashes(vec![(
        Height(0),
        Network::Mainnet.genesis_hash(),
    )]);
    assert!(matches!(
        testnet::Parameters::new_regtest(RegtestParameters {
            checkpoints: Some(checkpoints),
            ..Default::default()
        }),
        Err(ParametersBuilderError::CheckpointGenesisMismatch)
    ));
}

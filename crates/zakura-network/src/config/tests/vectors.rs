//! Fixed test vectors for zakura-network configuration.

use std::{
    fs,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use zakura_chain::{
    amount::Amount,
    block::Height,
    parameters::{
        testnet::{self, ConfiguredActivationHeights, ConfiguredFundingStreams},
        Network, NetworkKind, NetworkUpgrade,
    },
};

use crate::{
    config::zakura_listens_on_loopback_with_non_loopback_bootstrap_peers,
    config::zakura_secret_key_file_path,
    config::{UnstableZakuraIdentityError, ZakuraSecretKeyError},
    constants::{
        INBOUND_PEER_LIMIT_MULTIPLIER, OUTBOUND_PEER_LIMIT_DIVISOR, OUTBOUND_PEER_LIMIT_MULTIPLIER,
    },
    zakura::{
        retired_seed_replacements, ZakuraConfig, ZakuraLocalLimits, DEFAULT_HS_RANGE,
        DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS, DEFAULT_TESTNET_ZAKURA_BOOTSTRAP_PEERS,
        DEFAULT_ZAKURA_BOOTSTRAP_PEERS, DEFAULT_ZAKURA_LISTEN_ADDR,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP,
    },
    CacheDir, Config, P2pStack, PeerSocketAddr, UnconditionalPeers,
};

/// Cache line order survives parsing, deduplication, and fallback peer discovery.
#[tokio::test]
async fn peer_cache_preserves_order_and_alternates_with_seeds() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let mut config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        initial_mainnet_peers: ["127.0.0.1:8233".to_owned(), "127.0.0.2:8233".to_owned()]
            .into_iter()
            .collect(),
        ..Config::default()
    };
    let ordered: indexmap::IndexSet<crate::PeerSocketAddr> = ["127.0.0.9:9000", "127.0.0.1:8233"]
        .into_iter()
        .map(|addr| addr.parse().unwrap())
        .collect();
    config.update_peer_cache(ordered.clone()).await.unwrap();
    let file = config
        .cache_dir
        .peer_cache_file_path(&config.network)
        .unwrap();
    assert_eq!(
        fs::read_to_string(&file).unwrap(),
        "127.0.0.9:9000\n127.0.0.1:8233"
    );
    fs::write(
        &file,
        "127.0.0.9:9000\ninvalid\n127.0.0.1:8233\n127.0.0.9:9000\n",
    )
    .unwrap();
    assert_eq!(
        config
            .load_peer_cache()
            .await
            .unwrap()
            .into_iter()
            .collect::<Vec<_>>(),
        ordered.iter().copied().collect::<Vec<_>>()
    );
    let expected: Vec<crate::PeerSocketAddr> =
        ["127.0.0.9:9000", "127.0.0.2:8233", "127.0.0.1:8233"]
            .into_iter()
            .map(|addr| addr.parse().unwrap())
            .collect();
    assert_eq!(
        config.initial_peers().await.into_iter().collect::<Vec<_>>(),
        expected
    );
    fs::remove_file(file).unwrap();
    assert_eq!(config.initial_peers().await.len(), 2);
    config.cache_dir = CacheDir::disabled();
    assert_eq!(config.initial_peers().await.len(), 2);
    assert!(config.load_peer_cache().await.unwrap().is_empty());
}

/// Records each counter's key and total, so tests can check metric labels.
#[derive(Default)]
struct CounterTotals(Mutex<Vec<(metrics::Key, Arc<AtomicU64>)>>);

impl metrics::Recorder for CounterTotals {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        let mut counters = self.0.lock().expect("the test recorder is never poisoned");
        let total = match counters.iter().find(|(registered, _)| registered == key) {
            Some((_, total)) => total.clone(),
            None => {
                let total = Arc::new(AtomicU64::new(0));
                counters.push((key.clone(), total.clone()));
                total
            }
        };
        metrics::Counter::from_arc(total)
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// Peer cache writes count their peers in one series per cache file. Caching different peers
/// over time must not add a series per peer address, since the exporter never removes series.
#[tokio::test]
async fn peer_cache_metric_has_one_series_per_cache_file() {
    const CACHE_METRIC: &str = "zcash.net.peers.cache";
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        ..Config::default()
    };
    // Distinct ports too: the default address redaction keeps only the port.
    let peers = |first: u16| -> indexmap::IndexSet<PeerSocketAddr> {
        (first..first + 3)
            .map(|host| format!("127.0.0.{host}:{}", 18_000 + host).parse().unwrap())
            .collect()
    };

    let recorder = CounterTotals::default();
    {
        let _recorder_guard = metrics::set_default_local_recorder(&recorder);
        config.update_peer_cache(peers(1)).await.unwrap();
        config.update_peer_cache(peers(4)).await.unwrap();
    }

    let counters = recorder
        .0
        .lock()
        .expect("the test recorder is never poisoned");
    let cache_series: Vec<_> = counters
        .iter()
        .filter(|(key, _)| key.name() == CACHE_METRIC)
        .collect();
    assert_eq!(cache_series.len(), 1, "one series for the one cache file");
    let (key, total) = cache_series[0];
    assert_eq!(
        key.labels().map(|label| label.key()).collect::<Vec<_>>(),
        vec!["cache"]
    );
    assert_eq!(
        total.load(Ordering::Relaxed),
        6,
        "both writes count their 3 peers"
    );
}

/// A one-slot startup uses a fresh seed when available and cached peers as fallback.
#[tokio::test]
async fn single_startup_slot_prefers_seed_over_cached_peer() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let cached: crate::PeerSocketAddr = "127.0.0.9:9000".parse().unwrap();
    let seed: crate::PeerSocketAddr = "127.0.0.1:8233".parse().unwrap();
    let mut config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        peerset_initial_target_size: 1,
        initial_mainnet_peers: [seed.remove_socket_addr_privacy().to_string()]
            .into_iter()
            .collect(),
        ..Config::default()
    };
    config
        .update_peer_cache([cached].into_iter().collect())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), config.initial_peers())
            .await
            .expect("loopback seed lookup finishes within the test deadline")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![seed, cached]
    );

    // Seeds retain their source priority even behind a faster peer in the cache.
    config
        .update_peer_cache([cached, seed].into_iter().collect())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), config.initial_peers())
            .await
            .expect("loopback seed lookup finishes within the test deadline")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![seed, cached]
    );
    config
        .update_peer_cache([cached].into_iter().collect())
        .await
        .unwrap();

    // A seed already in the cache is deduplicated and the cache remains usable.
    config.initial_mainnet_peers = [cached.remove_socket_addr_privacy().to_string()]
        .into_iter()
        .collect();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), config.initial_peers())
            .await
            .expect("loopback seed lookup finishes within the test deadline")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![cached]
    );
    config.initial_mainnet_peers.clear();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), config.initial_peers())
            .await
            .expect("loopback seed lookup finishes within the test deadline")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![cached]
    );
    config.initial_mainnet_peers = [seed.remove_socket_addr_privacy().to_string()]
        .into_iter()
        .collect();
    config.cache_dir = CacheDir::disabled();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), config.initial_peers())
            .await
            .expect("loopback seed lookup finishes within the test deadline")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![seed]
    );
}

/// A restart with cached peers dials them even when every seed lookup fails,
/// instead of retrying DNS until a seed resolves.
#[tokio::test]
async fn cached_peers_are_returned_when_seed_dns_fails() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let cached: crate::PeerSocketAddr = "127.0.0.9:9000".parse().unwrap();
    let config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        // The reserved `.invalid` TLD never resolves (RFC 6761).
        initial_mainnet_peers: ["seed.zakura-test.invalid:8233".to_string()]
            .into_iter()
            .collect(),
        ..Config::default()
    };
    config
        .update_peer_cache([cached].into_iter().collect())
        .await
        .unwrap();

    // One failed lookup round takes at most one DNS timeout.
    let initial_peers = tokio::time::timeout(
        crate::constants::DNS_LOOKUP_TIMEOUT * 3,
        config.initial_peers(),
    )
    .await
    .expect("cached peers are returned after one failed seed lookup round");
    assert_eq!(initial_peers.into_iter().collect::<Vec<_>>(), vec![cached]);
}

/// Cached peers retain their turns, and seed membership does not depend on the port.
#[tokio::test]
async fn peer_cache_alternates_with_seeds_on_any_network_port() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    for network in [Network::Mainnet, Network::new_default_testnet()] {
        let seed_addresses = ["127.0.0.2:8233", "127.0.0.3:18233", "127.0.0.4:9000"];
        let seeds = seed_addresses
            .iter()
            .map(|addr| (*addr).to_owned())
            .collect();
        let mut config = Config {
            network,
            cache_dir: CacheDir::custom_path(cache_dir.path()),
            ..Config::default()
        };
        if config.network == Network::Mainnet {
            config.initial_mainnet_peers = seeds;
        } else {
            config.initial_testnet_peers = seeds;
        }
        let cached = "127.0.0.9:9000";
        config
            .update_peer_cache([cached.parse().unwrap()].into_iter().collect())
            .await
            .unwrap();
        let actual: Vec<_> = config.initial_peers().await.into_iter().collect();
        assert_eq!(actual[0], cached.parse().unwrap());
        let expected: std::collections::HashSet<crate::PeerSocketAddr> = seed_addresses
            .into_iter()
            .map(|addr| addr.parse().unwrap())
            .collect();
        assert_eq!(
            actual[1..]
                .iter()
                .copied()
                .collect::<std::collections::HashSet<_>>(),
            expected
        );
        assert_eq!(actual.len(), 4);
    }
}

/// Invalid addresses do not consume turns, and either source can exhaust first.
#[tokio::test]
async fn peer_cache_alternation_handles_exhaustion_and_invalid_addresses() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let cached: Vec<crate::PeerSocketAddr> = ["127.0.0.9:9000", "127.0.0.8:9000"]
        .into_iter()
        .map(|addr| addr.parse().unwrap())
        .collect();
    for seed_count in 0..=4 {
        let seeds: indexmap::IndexSet<String> = (1..=seed_count)
            .map(|ip| format!("127.0.0.{ip}:8233"))
            .collect();
        let config = Config {
            initial_mainnet_peers: seeds.clone(),
            cache_dir: CacheDir::custom_path(cache_dir.path()),
            ..Config::default()
        };
        config
            .update_peer_cache(
                ["0.0.0.0:8233".parse().unwrap()]
                    .into_iter()
                    .chain(cached.iter().copied())
                    .collect(),
            )
            .await
            .unwrap();
        let actual: Vec<_> = config.initial_peers().await.into_iter().collect();
        assert_eq!(actual.len(), cached.len() + seeds.len());
        assert_eq!(actual[0], cached[0]);
        assert_eq!(actual[if seed_count == 0 { 1 } else { 2 }], cached[1]);
        let actual_seeds: std::collections::HashSet<_> = actual
            .into_iter()
            .filter(|addr| !cached.contains(addr))
            .collect();
        let expected_seeds = seeds.iter().map(|addr| addr.parse().unwrap()).collect();
        assert_eq!(actual_seeds, expected_seeds);
    }
}

/// Truncation retains the first addresses, rather than an arbitrary set subset.
#[tokio::test]
async fn peer_cache_truncates_in_preference_order() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        ..Config::default()
    };
    let peers: indexmap::IndexSet<crate::PeerSocketAddr> = (10000..10310)
        .rev()
        .map(|ip| SocketAddr::from((std::net::Ipv4Addr::from(0x7f00_0000_u32 + ip), 9000)).into())
        .collect();
    config.update_peer_cache(peers.clone()).await.unwrap();
    let saved = config.load_peer_cache().await.unwrap();
    assert_eq!(
        saved.into_iter().collect::<Vec<_>>(),
        peers
            .into_iter()
            .take(crate::constants::MAX_PEER_DISK_CACHE_SIZE)
            .collect::<Vec<_>>()
    );
}

/// Many ports on one IP cannot crowd independent peers out of the saved cache.
#[tokio::test]
async fn peer_cache_limits_ports_per_ip_before_truncation() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    for max_connections_per_ip in [1, 2] {
        let config = Config {
            cache_dir: CacheDir::custom_path(cache_dir.path()),
            max_connections_per_ip,
            ..Config::default()
        };
        let peers: indexmap::IndexSet<crate::PeerSocketAddr> = (10000..10310)
            .map(|port| SocketAddr::from(([127, 0, 0, 1], port)).into())
            .chain(["127.0.0.2:9000".parse().unwrap()])
            .collect();
        config.update_peer_cache(peers.clone()).await.unwrap();
        let saved: Vec<_> = config
            .load_peer_cache()
            .await
            .unwrap()
            .into_iter()
            .collect();
        let expected: Vec<_> = peers
            .iter()
            .take(max_connections_per_ip)
            .copied()
            .chain(["127.0.0.2:9000".parse().unwrap()])
            .collect();
        assert_eq!(saved, expected);
    }
}

/// Regtest never imports cache entries or non-local seed addresses.
#[tokio::test]
async fn peer_cache_is_ignored_on_regtest() {
    let _init_guard = zakura_test::init();
    let cache_dir = tempfile::tempdir().unwrap();
    let config = Config {
        network: Network::new_regtest(Default::default()),
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        initial_testnet_peers: ["127.0.0.1:18244".to_owned(), "192.0.2.1:18244".to_owned()]
            .into_iter()
            .collect(),
        ..Config::default()
    };
    config
        .update_peer_cache(["127.0.0.9:18244".parse().unwrap()].into_iter().collect())
        .await
        .unwrap();
    assert_eq!(
        config.initial_peers().await.into_iter().collect::<Vec<_>>(),
        vec!["127.0.0.1:18244".parse().unwrap()]
    );
}

use super::super::load_or_generate_zakura_secret_key;

fn default_zakura_bootstrap_peers() -> Vec<String> {
    DEFAULT_ZAKURA_BOOTSTRAP_PEERS
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn default_testnet_zakura_bootstrap_peers() -> Vec<String> {
    DEFAULT_TESTNET_ZAKURA_BOOTSTRAP_PEERS
        .iter()
        .map(ToString::to_string)
        .collect()
}

#[test]
fn parse_config_listen_addr() {
    let _init_guard = zakura_test::init();

    let fixtures = vec![
        ("listen_addr = '0.0.0.0'", "0.0.0.0:8233"),
        ("listen_addr = '0.0.0.0:9999'", "0.0.0.0:9999"),
        (
            "listen_addr = '0.0.0.0'\nnetwork = 'Testnet'",
            "0.0.0.0:18233",
        ),
        (
            "listen_addr = '0.0.0.0:8233'\nnetwork = 'Testnet'",
            "0.0.0.0:8233",
        ),
        ("listen_addr = '[::]'", "[::]:8233"),
        ("listen_addr = '[::]:9999'", "[::]:9999"),
        ("listen_addr = '[::]'\nnetwork = 'Testnet'", "[::]:18233"),
        (
            "listen_addr = '[::]:8233'\nnetwork = 'Testnet'",
            "[::]:8233",
        ),
        ("listen_addr = '[::1]:8233'", "[::1]:8233"),
        ("listen_addr = '[2001:db8::1]:8233'", "[2001:db8::1]:8233"),
    ];

    for (config, value) in fixtures {
        let config: Config = toml::from_str(config).unwrap();
        assert_eq!(config.listen_addr.to_string(), value);
    }
}

/// Make sure the peer connection limits are consistent with each other.
#[test]
fn ensure_peer_connection_limits_consistent() {
    let _init_guard = zakura_test::init();

    // Zakura accepts more inbound connections than it opens outbound connections,
    // so peers which can not accept inbound connections can still reach these nodes.
    const {
        assert!(
            INBOUND_PEER_LIMIT_MULTIPLIER * OUTBOUND_PEER_LIMIT_DIVISOR
                >= OUTBOUND_PEER_LIMIT_MULTIPLIER
        );
    }

    let config = Config::default();

    assert!(
        config.peerset_inbound_connection_limit() >= config.peerset_outbound_connection_limit(),
        "the inbound connection limit is at least the outbound limit, \
         so unreachable peers can still connect to this node",
    );
}

#[tokio::test]
async fn empty_peer_cache_update_preserves_existing_cache() {
    let _init_guard = zakura_test::init();

    let cache_dir = tempfile::tempdir().expect("temporary peer cache directory creation failed");
    let config = Config {
        cache_dir: CacheDir::custom_path(cache_dir.path()),
        ..Config::default()
    };
    let peer_cache_file = config
        .cache_dir
        .peer_cache_file_path(&config.network)
        .expect("test cache directory enables the peer cache");
    let cached_peers = "127.0.0.1:8233\n";
    fs::create_dir_all(
        peer_cache_file
            .parent()
            .expect("peer cache file has a parent directory"),
    )
    .expect("peer cache directory should be creatable");
    fs::write(&peer_cache_file, cached_peers).expect("pre-seeded peer cache should be writable");

    config
        .update_peer_cache(indexmap::IndexSet::new())
        .await
        .expect("an empty peer cache update should succeed");

    assert_eq!(
        fs::read_to_string(peer_cache_file).expect("pre-seeded peer cache should remain readable"),
        cached_peers,
        "an empty peer list must not overwrite the existing peer cache",
    );
}

#[test]
fn configured_nsm_seed_is_preserved_and_controls_public_peer_compatibility() {
    use zakura_chain::parameters::subsidy::ParameterSubsidy;

    let public_seed = i64::from(Network::new_default_testnet().initial_nsm_value_balance());
    for seed in [None, Some(0), Some(1), Some(public_seed)] {
        for public_peers in [false, true] {
            let peers = if public_peers {
                ""
            } else {
                "initial_testnet_peers = []\n"
            };
            let seed_field = seed
                .map(|seed| format!(", initial_nsm_value_balance = {seed}"))
                .unwrap_or_default();
            let config = format!("network = {{ checkpoints = true{seed_field} }}\n{peers}");
            let parsed = toml::from_str::<Config>(&config);
            if public_peers && seed.is_some_and(|seed| seed != public_seed) {
                assert!(
                    parsed.is_err(),
                    "a different seed changes consensus: {config}"
                );
                continue;
            }
            let parsed = parsed.unwrap_or_else(|error| panic!("{config}: {error}"));
            assert_eq!(
                i64::from(parsed.network.initial_nsm_value_balance()),
                seed.unwrap_or(public_seed)
            );
            let roundtrip: Config = toml::from_str(&toml::to_string(&parsed).unwrap()).unwrap();
            assert_eq!(parsed.network, roundtrip.network);
        }
    }
}

#[test]
fn public_network_parameters_are_not_configurable() {
    let _init_guard = zakura_test::init();

    for network in ["Mainnet", "Testnet"] {
        let plain_config: Config =
            toml::from_str(&format!("network = \"{network}\"")).expect("public network parses");
        assert_eq!(plain_config.network.to_string(), network);

        let config = format!(
            r#"
            network = "{network}"

            [testnet_parameters]
            funding_streams = [
                {{}},
                {{}},
                {{ height_range = {{ start = 3536500, end = 4476000 }} }},
            ]
            "#,
        );

        let error = toml::from_str::<Config>(&config)
            .expect_err("public network parameters must be fixed")
            .to_string();
        assert!(
            error.contains("Mainnet and public Testnet parameters are fixed"),
            "unexpected configuration error: {error}",
        );
    }
}

#[test]
fn old_revision_2_range_is_allowed_only_on_a_configured_testnet() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        initial_testnet_peers = []
        network = {
            checkpoints = true,
            funding_streams = [
                {},
                {},
                { height_range = { start = 3536500, end = 4476000 } },
            ],
        }
        "#,
    )
    .expect("an explicit configured Testnet can set its own funding stream range");

    assert!(!config.network.is_default_testnet());
    assert_eq!(
        config.network.all_funding_streams()[2].height_range(),
        &(Height(3_536_500)..Height(4_476_000)),
    );

    let serialized = toml::to_string(&config).expect("configured Testnet serializes");
    let round_trip: Config = toml::from_str(&serialized).expect("configured Testnet round-trips");
    assert_eq!(config, round_trip);
}

#[test]
fn testnet_params_serialization_roundtrip() {
    let _init_guard = zakura_test::init();

    let mut config = Config {
        network: testnet::Parameters::build()
            .with_disable_pow(true)
            .to_network()
            .expect("failed to build configured network"),
        initial_testnet_peers: [].into(),
        ..Config::for_test(P2pStack::Dual)
    };
    config.zakura.apply_network_defaults(&config.network);

    let serialized = toml::to_string(&config).unwrap();
    let deserialized: Config = toml::from_str(&serialized).unwrap();

    assert_eq!(config, deserialized);
}

#[test]
fn zakura_node_secret_key_is_redacted_from_debug_and_serialization() {
    let _init_guard = zakura_test::init();

    let secret = "not-a-real-iroh-secret-but-sensitive";
    let config: Config = toml::from_str(&format!("zakura_node_secret_key = '{secret}'")).unwrap();

    assert_eq!(
        config
            .zakura_node_secret_key
            .as_ref()
            .expect("test config should parse the Zakura secret key")
            .expose_secret(),
        secret
    );

    let debug = format!("{config:?}");
    assert!(debug.contains("zakura_node_secret_key"));
    assert!(debug.contains("[redacted]"));
    assert!(!debug.contains(secret));

    let serialized = toml::to_string(&config).unwrap();
    assert!(!serialized.contains("zakura_node_secret_key"));
    assert!(!serialized.contains(secret));
}

#[test]
fn test_configs_keep_identity_files_out_of_the_real_identity_dir() {
    let _init_guard = zakura_test::init();

    let config = Config::for_test(P2pStack::Dual);
    let other = Config::for_test(P2pStack::Dual);
    let node_id = zakura_quic::NodeSecretKey::from_bytes(&[7; 32]).public();

    for path in [
        config.identity_dir.clone(),
        crate::config::zakura_secret_key_file_path(&config.identity_dir, &config.network),
        config.zakura_discovery_sequence_file(&node_id),
    ] {
        assert!(
            !path.starts_with(crate::config::default_network_identity_dir()),
            "test identity files must not land in the real identity dir: {path:?}",
        );
        assert!(path.starts_with(std::env::temp_dir()), "{path:?}");
    }
    assert_ne!(
        config.identity_dir, other.identity_dir,
        "parallel test nodes must not share identity files",
    );
}

#[test]
fn identity_dir_defaults_and_roundtrips() {
    let _init_guard = zakura_test::init();

    let default_config = Config::default();
    assert_eq!(
        default_config
            .identity_dir
            .file_name()
            .and_then(|name| name.to_str()),
        Some(".zakura"),
    );

    let config: Config = toml::from_str("identity_dir = '/tmp/zakura-identities'")
        .expect("identity_dir should parse as a path");
    assert_eq!(
        config.identity_dir,
        std::path::PathBuf::from("/tmp/zakura-identities"),
    );

    let serialized = toml::to_string(&config).expect("config should serialize");
    assert!(
        serialized.contains("identity_dir = \"/tmp/zakura-identities\""),
        "identity_dir should be included in generated network config",
    );
    let deserialized: Config = toml::from_str(&serialized).expect("serialized config should parse");
    assert_eq!(config, deserialized);
}

#[test]
fn p2p_stack_defaults_by_network_and_roundtrips() {
    let _init_guard = zakura_test::init();

    // An unset `p2p_stack` follows the network's binary default: Mainnet is legacy-only,
    // every other network runs both stacks.
    assert_eq!(Config::default().p2p_stack, P2pStack::Default);
    assert!(Config::default().legacy_p2p());
    assert!(!Config::default().v2_p2p());
    assert_eq!(
        Config::default().zakura.bootstrap_peers,
        default_zakura_bootstrap_peers()
    );

    for (network, stack) in [
        ("Mainnet", P2pStack::Legacy),
        ("Testnet", P2pStack::Dual),
        ("Regtest", P2pStack::Dual),
    ] {
        let config: Config = toml::from_str(&format!("network = '{network}'")).unwrap();

        assert_eq!(config.p2p_stack, P2pStack::Default);
        assert_eq!(config.p2p_stack.resolve(&config.network), stack);
        assert_eq!(config.legacy_p2p(), stack != P2pStack::Zakura);
        assert_eq!(config.v2_p2p(), stack != P2pStack::Legacy);
    }

    // Overriding `network` with struct-update syntax resolves against the new network, so a
    // struct-built config and the equivalent `zakurad.toml` always agree.
    let testnet = Config {
        network: Network::new_default_testnet(),
        ..Config::default()
    };
    assert!(testnet.legacy_p2p());
    assert!(testnet.v2_p2p());

    // An explicit stack overrides the network default in both directions.
    let mainnet_dual: Config = toml::from_str("network = 'Mainnet'\np2p_stack = 'dual'").unwrap();
    assert!(mainnet_dual.legacy_p2p());
    assert!(mainnet_dual.v2_p2p());

    let testnet_legacy: Config =
        toml::from_str("network = 'Testnet'\np2p_stack = 'legacy'").unwrap();
    assert!(testnet_legacy.legacy_p2p());
    assert!(!testnet_legacy.v2_p2p());

    // Every stack round-trips through its canonical name, and the deprecated flags are
    // never written back out.
    for stack in [
        P2pStack::Default,
        P2pStack::Legacy,
        P2pStack::Zakura,
        P2pStack::Dual,
    ] {
        let config = Config {
            p2p_stack: stack,
            ..Config::default()
        };

        let serialized = toml::to_string(&config).unwrap();
        assert!(!serialized.contains("legacy_p2p"));
        assert!(!serialized.contains("v2_p2p"));

        let deserialized: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(config, deserialized);
        assert_eq!(deserialized.p2p_stack, stack);
    }

    let serialized = toml::to_string(&Config::default()).unwrap();
    assert!(serialized.contains("p2p_stack = \"default\""));
}

#[test]
fn zakura_bootstrap_peers_default_to_selected_network() {
    let _init_guard = zakura_test::init();

    let mainnet_config: Config = toml::from_str("network = 'Mainnet'").unwrap();
    assert_eq!(
        mainnet_config.zakura.bootstrap_peers,
        default_zakura_bootstrap_peers()
    );

    let testnet_config: Config = toml::from_str("network = 'Testnet'").unwrap();
    assert_eq!(
        testnet_config.zakura.bootstrap_peers,
        default_testnet_zakura_bootstrap_peers()
    );
}

#[test]
fn explicit_zakura_bootstrap_peers_override_network_defaults() {
    let _init_guard = zakura_test::init();

    let empty_config: Config = toml::from_str(
        r#"
        network = 'Testnet'

        [zakura]
        bootstrap_peers = []
        "#,
    )
    .unwrap();
    assert!(empty_config.zakura.bootstrap_peers.is_empty());

    let custom_config: Config = toml::from_str(
        r#"
        network = 'Testnet'

        [zakura]
        bootstrap_peers = ["ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6@127.0.0.1:8233"]
        "#,
    )
    .unwrap();
    assert_eq!(
        custom_config.zakura.bootstrap_peers,
        vec!["ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6@127.0.0.1:8233"]
    );
}

#[test]
fn zakura_warns_on_loopback_listener_with_public_bootstrap_peers() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        network = 'Testnet'

        [zakura]
        listen_addr = "127.0.0.1:18234"
        "#,
    )
    .unwrap();

    assert!(zakura_listens_on_loopback_with_non_loopback_bootstrap_peers(&config.zakura));
}

#[test]
fn zakura_loopback_listener_allows_loopback_bootstrap_peers() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        network = 'Testnet'

        [zakura]
        listen_addr = "127.0.0.1:18234"
        bootstrap_peers = ["ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6@127.0.0.1:8234"]
        "#,
    )
    .unwrap();

    assert!(!zakura_listens_on_loopback_with_non_loopback_bootstrap_peers(&config.zakura));
}

#[test]
fn zakura_public_listener_allows_public_bootstrap_peers() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        network = 'Testnet'

        [zakura]
        listen_addr = "0.0.0.0:18234"
        "#,
    )
    .unwrap();

    assert!(!zakura_listens_on_loopback_with_non_loopback_bootstrap_peers(&config.zakura));
    assert_eq!(
        config.zakura.listen_addr,
        Some("0.0.0.0:18234".parse::<SocketAddr>().unwrap())
    );
}

#[test]
fn zakura_dev_network_defaults_off_and_roundtrips() {
    let _init_guard = zakura_test::init();

    // Absent by default, so nodes join the public Zakura overlay.
    assert_eq!(Config::default().zakura.dev_network, None);

    let config: Config = toml::from_str(
        r#"
        [zakura]
        dev_network = "evan-breaking-change"
        "#,
    )
    .unwrap();
    assert_eq!(
        config.zakura.dev_network.as_deref(),
        Some("evan-breaking-change")
    );

    let serialized = toml::to_string(&config).unwrap();
    let deserialized: Config = toml::from_str(&serialized).unwrap();
    assert_eq!(config, deserialized);
}

#[test]
fn canonical_p2p_stack_names_parse() {
    let _init_guard = zakura_test::init();

    for (value, stack) in [
        ("default", P2pStack::Default),
        ("legacy", P2pStack::Legacy),
        ("zakura", P2pStack::Zakura),
        ("dual", P2pStack::Dual),
    ] {
        let config: Config = toml::from_str(&format!("p2p_stack = '{value}'"))
            .unwrap_or_else(|error| panic!("p2p_stack = '{value}' should parse: {error}"));

        assert_eq!(config.p2p_stack, stack, "p2p_stack = '{value}'");
    }
}

#[test]
fn p2p_stack_rejects_unknown_values() {
    let _init_guard = zakura_test::init();

    for value in ["enabled", "zebra", "v1", "v2", "combined"] {
        let error = toml::from_str::<Config>(&format!("p2p_stack = '{value}'")).unwrap_err();
        assert!(
            error.to_string().contains("unknown variant"),
            "unexpected p2p_stack error for {value:?}: {error}",
        );
    }
}

#[test]
fn deprecated_p2p_flags_map_onto_p2p_stack() {
    let _init_guard = zakura_test::init();

    // Both flags absent means the config predates them, so it follows the network default.
    let config: Config = toml::from_str("network = 'Mainnet'").unwrap();
    assert_eq!(config.p2p_stack, P2pStack::Default);

    // A flag that is absent falls back to the `true` default it had in the releases that
    // understood these flags.
    for (toml, stack) in [
        ("legacy_p2p = true\nv2_p2p = true", P2pStack::Dual),
        ("legacy_p2p = true\nv2_p2p = false", P2pStack::Legacy),
        ("legacy_p2p = false\nv2_p2p = true", P2pStack::Zakura),
        ("enable_p2p_v2 = false", P2pStack::Legacy),
        ("legacy_p2p = false", P2pStack::Zakura),
        ("v2_p2p = true", P2pStack::Dual),
    ] {
        let config: Config =
            toml::from_str(toml).unwrap_or_else(|error| panic!("{toml:?} should parse: {error}"));

        assert_eq!(config.p2p_stack, stack, "{toml:?}");
    }
}

#[test]
fn deprecated_p2p_flags_reject_disabling_all_networking() {
    let _init_guard = zakura_test::init();

    let error = toml::from_str::<Config>("legacy_p2p = false\nv2_p2p = false")
        .expect_err("a node with no P2P stack can't sync");

    assert!(
        error.to_string().contains("disables all"),
        "unexpected both-flags-false error: {error}",
    );
}

#[test]
fn deprecated_p2p_flags_conflict_with_p2p_stack() {
    let _init_guard = zakura_test::init();

    for toml in [
        "p2p_stack = 'dual'\nlegacy_p2p = true",
        "p2p_stack = 'dual'\nv2_p2p = true",
        "p2p_stack = 'legacy'\nenable_p2p_v2 = false",
    ] {
        let error = toml::from_str::<Config>(toml)
            .expect_err("p2p_stack and the deprecated flags can disagree, so both is an error");

        assert!(
            error.to_string().contains("can't be combined"),
            "unexpected conflict error for {toml:?}: {error}",
        );
    }
}

#[test]
fn p2p_v2_old_config_without_zakura_fields_uses_safe_defaults() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        network = "Testnet"
        listen_addr = "127.0.0.1:8233"
        peerset_initial_target_size = 25
        "#,
    )
    .unwrap();

    assert_eq!(config.listen_addr.to_string(), "127.0.0.1:8233");
    assert!(config.v2_p2p());
    assert!(config.legacy_p2p());
    assert_eq!(
        config.zakura.bootstrap_peers,
        default_testnet_zakura_bootstrap_peers()
    );
    assert!(!config.zakura.nat_traversal);
    assert!(config.zakura.effective_max_connections() > 0);
    assert_eq!(
        config.zakura.max_connections_per_ip,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP
    );
    assert!(config.zakura.max_pending_handshakes > 0);
    assert_eq!(
        config.zakura.header_sync.max_headers_per_response,
        DEFAULT_HS_RANGE
    );
    assert_eq!(
        config.zakura.header_sync.status_refresh_interval,
        Duration::from_secs(30)
    );
    assert_eq!(config.zakura.header_sync.anchor_height, None);
    assert_eq!(config.zakura.header_sync.anchor_hash, None);
}

#[test]
fn p2p_v2_unknown_future_config_fields_are_rejected() {
    let _init_guard = zakura_test::init();

    let top_level = toml::from_str::<Config>("future_zakura_field = true")
        .expect_err("deny_unknown_fields rejects unknown top-level fields");
    assert!(
        top_level.to_string().contains("unknown field"),
        "unexpected error for unknown top-level field: {top_level}",
    );

    let nested = toml::from_str::<Config>(
        r#"
        [zakura]
        future_field = true
        "#,
    )
    .expect_err("deny_unknown_fields rejects unknown Zakura fields");
    assert!(
        nested.to_string().contains("unknown field"),
        "unexpected error for unknown nested field: {nested}",
    );

    let header_sync = toml::from_str::<Config>(
        r#"
        [zakura.header_sync]
        future_field = true
        "#,
    )
    .expect_err("deny_unknown_fields rejects unknown header-sync fields");
    assert!(
        header_sync.to_string().contains("unknown field"),
        "unexpected error for unknown header-sync field: {header_sync}",
    );

    let block_sync = toml::from_str::<Config>(
        r#"
        [zakura.block_sync]
        future_field = true
        "#,
    )
    .expect_err("deny_unknown_fields rejects unknown block-sync fields");
    assert!(
        block_sync.to_string().contains("unknown field"),
        "unexpected error for unknown block-sync field: {block_sync}",
    );
}

#[test]
fn p2p_v2_config_roundtrip_keeps_dconfig_zakura_fields() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        p2p_stack = "dual"

        [zakura]
        bootstrap_peers = ["ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6@127.0.0.1:8233"]
        max_connections = 7
        max_connections_per_ip = 5
        max_pending_handshakes = 3
        stream_open_rate_per_second = 11
        message_rate_per_second = 13
        trace_dir = "target/zakura-test-traces"

        [zakura.header_sync]
        max_headers_per_response = 333
        status_refresh_interval = "45s"

        [zakura.block_sync]
        replace_legacy_syncer = true
        status_refresh_interval = "12s"

        [zakura.quic]
        recv_buffer_bytes = 16777216
        congestion_controller = "new_reno"
        handshake_timeout_secs = 20
        "#,
    )
    .unwrap();

    let serialized = toml::to_string(&config).unwrap();
    assert!(serialized.contains("p2p_stack = \"dual\""));
    assert!(serialized.contains("[zakura]"));
    assert!(serialized.contains("bootstrap_peers"));
    assert!(serialized.contains("[zakura.quic]"));
    assert!(serialized.contains("recv_buffer_bytes = 16777216"));
    assert!(serialized.contains("congestion_controller = \"new_reno\""));
    assert!(serialized.contains("handshake_timeout_secs = 20"));
    assert!(serialized.contains("max_connections = 7"));
    assert!(serialized.contains("max_connections_per_ip = 5"));
    assert!(serialized.contains("trace_dir = \"target/zakura-test-traces\""));
    assert!(serialized.contains("[zakura.header_sync]"));
    assert!(serialized.contains("max_headers_per_response = 333"));
    assert!(serialized.contains("status_refresh_interval = \"45s\""));
    assert!(serialized.contains("[zakura.block_sync]"));
    assert!(!serialized.contains("replace_legacy_syncer"));
    assert!(serialized.contains("status_refresh_interval = \"12s\""));
    assert_eq!(toml::from_str::<Config>(&serialized).unwrap(), config);
    assert!(
        !config.zakura.block_sync.replace_legacy_syncer,
        "deprecated replace_legacy_syncer config is accepted but ignored"
    );
}

#[test]
fn zakura_nat_traversal_fails_and_names_the_transport_spec() {
    let _init_guard = zakura_test::init();

    let error = toml::from_str::<Config>("[zakura]\nnat_traversal = true\n")
        .expect_err("nat_traversal = true must fail at startup")
        .to_string();
    assert!(error.contains("hole punching"), "{error}");
    assert!(error.contains("docs/specs/zakura-quic.md"), "{error}");

    let config: Config = toml::from_str("[zakura]\nnat_traversal = false\n")
        .expect("nat_traversal = false keeps parsing");
    assert!(!config.zakura.nat_traversal);
}

/// Each native stream kind receives one stream window, so a window below a
/// block-sync frame fails config validation instead of the endpoint's startup.
#[test]
fn zakura_stream_window_below_the_largest_native_frame_fails_for_v2_stacks() {
    let _init_guard = zakura_test::init();
    let largest = crate::zakura::MAX_BS_FRAME_BYTES;
    let config = |stack: &str, window: u32| {
        format!("p2p_stack = \"{stack}\"\n[zakura.quic]\nstream_receive_window_bytes = {window}\n")
    };

    let error = toml::from_str::<Config>(&config("dual", largest - 1))
        .expect_err("a stream window below a block-sync frame must fail at startup")
        .to_string();
    assert!(error.contains("stream_receive_window_bytes"), "{error}");
    assert!(error.contains(&largest.to_string()), "{error}");

    toml::from_str::<Config>(&config("dual", largest))
        .expect("a stream window that holds a block-sync frame is valid");
    toml::from_str::<Config>(&config("legacy", 64 * 1024))
        .expect("a legacy-only node creates no QUIC endpoint, so its stream window is unused");
}

#[test]
fn zakura_quic_out_of_range_value_fails_and_names_the_key() {
    let _init_guard = zakura_test::init();

    let error = toml::from_str::<Config>("[zakura.quic]\nidle_timeout_secs = 5\n")
        .expect_err("an out-of-range transport value must fail at startup")
        .to_string();
    assert!(error.contains("idle_timeout_secs"), "{error}");

    let error = toml::from_str::<Config>("[zakura.quic]\nnot_a_key = 1\n")
        .expect_err("an unknown transport key must fail at startup")
        .to_string();
    assert!(error.contains("not_a_key"), "{error}");
}

/// Review 4986063932 (F-1143): config load bounds the unsent low watermark
/// by `send_window_bytes`, the admitted send window, so the 1.9.2 knob
/// above the 64 KiB handshake send window still loads, and the bound
/// endpoint config it gives validates.
#[test]
fn zakura_unsent_low_watermark_is_bounded_by_the_admitted_send_window() {
    let _init_guard = zakura_test::init();
    let config = |lowat: u64| {
        format!(
            "p2p_stack = \"dual\"\n[zakura.quic]\nsend_window_bytes = 1048576\n\
             unsent_low_watermark_bytes = {lowat}\n"
        )
    };

    for lowat in [192 * 1024, 1024 * 1024] {
        let loaded = toml::from_str::<Config>(&config(lowat))
            .expect("a watermark within the admitted send window loads");
        let limits = crate::zakura::ZakuraLocalLimits::from_config(&loaded);
        assert!(limits.quic.send_window_bytes < lowat, "{lowat}");
        limits
            .quic
            .validate()
            .expect("the endpoint binds with the loaded watermark");
    }

    let error = toml::from_str::<Config>(&config(1024 * 1024 + 1))
        .expect_err("a watermark above the admitted send window must fail at startup")
        .to_string();
    assert!(error.contains("unsent_low_watermark_bytes"), "{error}");
}

#[test]
fn configured_regtest_checkpoints_preserve_regtest_identity() {
    let _init_guard = zakura_test::init();

    // Mirrors the per-node config the zakura-regtest-e2e harness writes for the from-scratch
    // catch-up node: a Regtest node that overrides only the checkpoint list (derived at
    // runtime from the miner's chain). Regtest identity — genesis hash and network magic —
    // must be preserved so the node still peers with a plain-Regtest miner; only checkpoint
    // verification is added.
    let genesis = Network::new_regtest(Default::default()).genesis_hash();
    let checkpoint = zakura_chain::block::Hash([7; 32]);

    // The exact minimal `[network.params]` table the harness writes: it overrides only the
    // checkpoint list and lets every other Regtest parameter default. `block::Hash`
    // serializes as a 32-byte array in internal (display-reversed) order, so the harness must
    // emit byte arrays, not hex — this asserts that exact form parses.
    let bytes_csv = |hash: zakura_chain::block::Hash| {
        hash.0
            .iter()
            .map(|byte| byte.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    // The harness rewrites node2's `network = "Regtest"` line in place with this inline table
    // (a single-line `sed` replacement), so verify exactly that form.
    let inline = format!(
        "network = {{ params = {{ checkpoints = [[0, [{}]], [10, [{}]]] }} }}\n",
        bytes_csv(genesis),
        bytes_csv(checkpoint),
    );

    let config: Config = toml::from_str(&inline)
        .expect("the harness's inline ConfiguredRegtest checkpoint TOML deserializes");

    assert!(
        config.network.is_regtest(),
        "a checkpoint-only override must stay Regtest",
    );
    assert_eq!(
        config.network.genesis_hash(),
        genesis,
        "Regtest genesis hash is preserved, so the node still peers with a plain-Regtest miner",
    );

    let checkpoints = config.network.checkpoint_list();
    assert_eq!(
        checkpoints.max_height(),
        Height(10),
        "the derived checkpoint list replaces the genesis-only Regtest default",
    );
    assert_eq!(checkpoints.hash(Height(0)), Some(genesis));
    assert_eq!(checkpoints.hash(Height(10)), Some(checkpoint));
}

#[test]
fn zakura_bootstrap_peers_parse_in_nested_config() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        p2p_stack = "dual"

        [zakura]
        bootstrap_peers = ["ae58ff8833241ac82d6ff7611046ed67b5072d142c588d0063e942d9a75502b6@127.0.0.1:8233"]
        max_connections = 4
        max_pending_handshakes = 2
        stream_open_rate_per_second = 3
        message_rate_per_second = 5
        "#,
    )
    .unwrap();

    assert!(config.v2_p2p());
    assert!(config.legacy_p2p());
    assert_eq!(config.zakura.bootstrap_peers.len(), 1);
    assert_eq!(config.zakura.max_connections, Some(4));
    assert_eq!(
        config.zakura.max_connections_per_ip,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP
    );
    assert_eq!(config.zakura.max_pending_handshakes, 2);
    assert_eq!(config.zakura.stream_open_rate_per_second, 3);
    assert_eq!(config.zakura.message_rate_per_second, 5);
}

/// The transport holds the admitted connections and the headroom, keeps one
/// discovery record's 8 addresses for dials, lets inbound hold its connection
/// and handshake shares (zakura-quic ADM-12), and keeps two closing connections
/// per live slot (ADM-13). A config that predates `[memory]` keeps loading.
#[test]
fn zakura_connection_cap_sets_the_transport_slots() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str(
        r#"
        [zakura]
        max_connections = 256
        "#,
    )
    .unwrap();
    assert_eq!(config.zakura.max_connections, Some(256));
    for config in [config, Config::default()] {
        let bind = ZakuraLocalLimits::from_config(&config).quic_bind_config(Vec::new());
        assert_eq!(
            (
                bind.max_connections,
                bind.dial_reserve,
                bind.max_inbound_connections,
                bind.max_closing_connections
            ),
            (298, 8, Some(226), 596)
        );
    }
}

/// mem-14: config load never sizes memory, because `zakurad` resolves
/// `[memory] budget` after it. A raised QUIC window loads on every stack, and
/// the memory plan names it when the plan doesn't fit the resolved `B`.
#[test]
fn a_raised_quic_window_loads_and_the_plan_sizes_it_against_the_budget() {
    use crate::zakura::memory::MemoryPlan;

    let _init_guard = zakura_test::init();

    const GIB: u64 = 1 << 30;
    for stack in ["zakura", "dual"] {
        let config: Config = toml::from_str(&format!(
            r#"
            p2p_stack = "{stack}"

            [zakura.quic]
            receive_window_bytes = 268435456
            "#
        ))
        .unwrap_or_else(|error| panic!("{stack}: {error}"));
        let network = config.network.clone();

        let short = MemoryPlan::size(16 * GIB, &config, &network)
            .expect("sizes")
            .shortfall
            .unwrap_or_else(|| panic!("{stack}: 256 MiB handshake windows don't fit 16 GiB"));
        assert!(
            short
                .raised_settings
                .iter()
                .any(|raised| raised.setting == "[network.zakura.quic] receive_window_bytes"),
            "{stack}: {short}"
        );
        let funded = MemoryPlan::size(64 * GIB, &config, &network).expect("sizes");
        assert!(
            funded.shortfall.is_none(),
            "{stack}: 64 GiB funds the raised window"
        );
    }
}

/// Configs from older releases set `[network.zakura] peer_memory_budget_bytes`.
/// They still load on every stack, the value is ignored, and it is never
/// written back (`02 §2`).
#[test]
fn deprecated_peer_memory_budget_bytes_loads_and_is_not_written() {
    let _init_guard = zakura_test::init();

    for network in ["Mainnet", "Testnet"] {
        for stack in [
            None,
            Some("default"),
            Some("legacy"),
            Some("zakura"),
            Some("dual"),
        ] {
            let stack_config = stack
                .map(|stack| format!("p2p_stack = \"{stack}\"\n"))
                .unwrap_or_default();
            let source = format!(
                "network = \"{network}\"\n{stack_config}\n[zakura]\npeer_memory_budget_bytes = 1\n"
            );
            let config = toml::from_str::<Config>(&source).expect("an old config still loads");
            assert_eq!(config.zakura.deprecated_peer_memory_budget_bytes, Some(1));
            let written = toml::to_string(&config).expect("config serializes");
            assert!(!written.contains("peer_memory_budget_bytes"), "{written}");
        }
    }
}

#[test]
fn default_config_uses_ipv6() {
    let _init_guard = zakura_test::init();
    let config = Config::default();

    assert_eq!(config.listen_addr.to_string(), "[::]:8233");
    assert!(config.listen_addr.is_ipv6());
    assert_eq!(config.zakura.listen_addr, Some(DEFAULT_ZAKURA_LISTEN_ADDR));
    assert_eq!(
        config.zakura.max_connections_per_ip,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP
    );
}

#[test]
fn funding_streams_serialization_roundtrip() {
    let _init_guard = zakura_test::init();

    let fs = testnet::Parameters::default()
        .funding_streams()
        .iter()
        .map(ConfiguredFundingStreams::from)
        .collect();

    let mut config = Config {
        network: testnet::Parameters::build()
            .with_funding_streams(fs)
            .to_network()
            .expect("failed to build configured network"),
        initial_testnet_peers: [].into(),
        ..Config::for_test(P2pStack::Dual)
    };
    config.zakura.apply_network_defaults(&config.network);

    let serialized = toml::to_string(&config).unwrap();
    let deserialized: Config = toml::from_str(&serialized).unwrap();

    assert_eq!(config, deserialized);
}

/// Checks that a configured Testnet's temporary Orchard-disabling soft fork height
/// survives a serialization round-trip.
#[test]
fn temporary_orchard_disabling_soft_fork_height_serialization_roundtrip() {
    let _init_guard = zakura_test::init();

    let soft_fork_height = Height(2_000_000);

    let mut config = Config {
        network: testnet::Parameters::build()
            .with_temporary_orchard_disabling_soft_fork_height(soft_fork_height)
            .to_network()
            .expect("failed to build configured network"),
        initial_testnet_peers: [].into(),
        ..Config::for_test(P2pStack::Dual)
    };
    config.zakura.apply_network_defaults(&config.network);

    let serialized = toml::to_string(&config).unwrap();
    let deserialized: Config = toml::from_str(&serialized).unwrap();

    assert_eq!(config, deserialized);

    // The configured height must be preserved through the round-trip.
    let Network::Testnet(params) = &deserialized.network else {
        panic!("deserialized network must be a Testnet");
    };
    assert_eq!(
        params.temporary_orchard_disabling_soft_fork_height(),
        Some(soft_fork_height),
    );
}

#[test]
fn max_block_time_start_height_serialization_roundtrip() {
    let _init_guard = zakura_test::init();
    let start_height = Height(42);
    let mut config = Config {
        network: testnet::Parameters::build()
            .with_max_block_time_start_height(start_height)
            .to_network()
            .expect("failed to build configured network"),
        initial_testnet_peers: [].into(),
        ..Config::for_test(P2pStack::Dual)
    };
    config.zakura.apply_network_defaults(&config.network);

    let serialized = toml::to_string(&config).expect("the custom network serializes");
    let deserialized: Config =
        toml::from_str(&serialized).expect("the custom network deserializes");
    assert_eq!(config, deserialized);
    assert!(!deserialized.network.is_max_block_time_enforced(Height(41)));
    assert!(deserialized
        .network
        .is_max_block_time_enforced(start_height));
}

/// Checks that a configured Testnet with no funding streams keeps none after a
/// serialization round-trip, instead of inheriting the built-in Testnet streams.
#[test]
fn cleared_funding_streams_serialization_roundtrip() {
    let _init_guard = zakura_test::init();
    let mut config = Config {
        network: testnet::Parameters::build()
            .clear_funding_streams()
            .to_network()
            .expect("failed to build configured network"),
        initial_testnet_peers: [].into(),
        ..Config::for_test(P2pStack::Dual)
    };
    config.zakura.apply_network_defaults(&config.network);

    let serialized = toml::to_string(&config).expect("the custom network serializes");
    let deserialized: Config =
        toml::from_str(&serialized).expect("the custom network deserializes");
    assert_eq!(config, deserialized);
    let Network::Testnet(params) = &deserialized.network else {
        panic!("deserialized network must be a Testnet");
    };
    assert!(params.funding_streams().is_empty());
}

#[test]
fn nsm_reissuance_height_is_derived_after_config_roundtrip() {
    use zakura_chain::parameters::{
        subsidy::{is_zip234_active, nsm_reissuance_height},
        testnet::{ConfiguredActivationHeights, RegtestParameters},
    };

    let _init_guard = zakura_test::init();
    let mut activation_heights: ConfiguredActivationHeights = Network::new_default_testnet()
        .parameters()
        .expect("Testnet has parameters")
        .activation_heights()
        .into();
    activation_heights.nu7 = Some(4_200_000);
    let testnet = testnet::Parameters::build()
        .with_activation_heights(activation_heights)
        .expect("valid activation heights")
        .to_network()
        .expect("valid Testnet");
    let regtest = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu7: Some(10),
            ..Default::default()
        },
        ..Default::default()
    });
    assert!(nsm_reissuance_height(&testnet).is_some());
    assert_eq!(nsm_reissuance_height(&regtest), None);

    for network in [testnet, regtest] {
        let expected = nsm_reissuance_height(&network);
        let mut config = Config {
            network,
            initial_testnet_peers: [].into(),
            ..Config::for_test(P2pStack::Dual)
        };
        config.zakura.apply_network_defaults(&config.network);
        let serialized = toml::to_string(&config).expect("network serializes");
        assert!(!serialized.contains("nsm_reissuance_height"));
        let deserialized: Config = toml::from_str(&serialized).expect("network deserializes");
        assert_eq!(config, deserialized);
        assert_eq!(nsm_reissuance_height(&deserialized.network), expected);
        if let Some(height) = expected {
            assert!(!is_zip234_active(
                &deserialized.network,
                height.previous().expect("positive height")
            ));
            assert!(is_zip234_active(&deserialized.network, height));
        } else {
            assert!(!is_zip234_active(&deserialized.network, Height::MAX));
        }

        // Both ordinary Testnet and Regtest configuration reject the removed override.
        let mut value: toml::Value = toml::from_str(&serialized).expect("valid TOML");
        let network = value
            .get_mut("network")
            .expect("network is serialized")
            .as_table_mut()
            .expect("configured network is a table");
        let params = if network.contains_key("params") {
            network
                .get_mut("params")
                .expect("Regtest has params")
                .as_table_mut()
                .expect("params are a table")
        } else {
            network
        };
        params.insert(
            "nsm_reissuance_height".to_owned(),
            toml::Value::Integer(4_200_010),
        );
        assert!(toml::from_str::<Config>(&toml::to_string(&value).expect("valid TOML")).is_err());
    }
}

/// With no `zakura_node_secret_key` and a writable identity directory, the
/// generated Zakura iroh identity must be persisted on first use and reused on
/// every later startup, so the node's `NodeId` is stable across restarts.
///
/// This is the regression test for `claude-ephemeral-node-secret-on-restart`:
/// before the fix, `Config::zakura_secret_key` generated a fresh ephemeral key on
/// every call and never wrote the reserved identity key file, so two startups
/// produced different `NodeId`s and no key file existed.
#[test]
fn zakura_secret_key_is_persisted_and_stable_across_restarts() {
    let _init_guard = zakura_test::init();

    let key_dir = tempfile::tempdir().expect("failed to create temp key dir");
    let key_file = key_dir.path().join("mainnet.zakura-iroh-secret-key");

    // The key file must not exist before first use.
    assert!(
        !key_file.exists(),
        "key file should not exist before the first startup",
    );

    // First startup: generate and persist a fresh key.
    let first = load_or_generate_zakura_secret_key(&key_file);

    // The reserved identity key file must now exist (atomic create+persist).
    assert!(
        key_file.exists(),
        "first startup must persist the generated identity key file",
    );

    // On Unix, the long-term private identity file must be owner-only (0o600).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&key_file)
            .expect("key file metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "persisted secret key file must be owner-only");
    }

    // Second startup reading the same key file (simulating a process restart)
    // must reuse the persisted key, yielding the same `NodeId`.
    let after_restart = load_or_generate_zakura_secret_key(&key_file);

    assert_eq!(
        first.public(),
        after_restart.public(),
        "node identity must be stable across restarts when persisted to the identity file",
    );

    // Calling again must also be stable.
    let again = load_or_generate_zakura_secret_key(&key_file);
    assert_eq!(
        first.public(),
        again.public(),
        "repeat resolution must reuse the persisted key",
    );
}

/// A configured `zakura_node_secret_key` must always win and is never overwritten
/// by the automatic persistence path; a disabled cache dir still yields a
/// persistent Zakura identity path outside the cache directory.
#[test]
fn zakura_secret_key_honors_configured_key_and_disabled_cache() {
    let _init_guard = zakura_test::init();

    let key_dir = tempfile::tempdir().expect("failed to create temp key dir");
    let key_file = key_dir.path().join("mainnet.zakura-iroh-secret-key");

    // Persist a key first so an automatic key exists.
    let persisted = load_or_generate_zakura_secret_key(&key_file);

    // A configured key (64-char lowercase hex of the all-ones secret) must override
    // the persisted automatic key.
    let configured = "01".repeat(32);
    let with_key: Config = toml::from_str(&format!("zakura_node_secret_key = '{configured}'"))
        .expect("valid configured key parses");
    let from_config = with_key
        .zakura_secret_key()
        .expect("configured key should resolve");
    assert_ne!(
        from_config.public(),
        persisted.public(),
        "configured key must override the persisted automatic key",
    );

    // A disabled cache dir still has a persistent Zakura identity path, which is
    // outside the cache directory.
    let disabled = Config {
        cache_dir: CacheDir::disabled(),
        zakura_node_secret_key: None,
        p2p_stack: P2pStack::Dual,
        ..Config::default()
    };
    let disabled_key_file = disabled.identity_dir.join("mainnet.zakura-iroh-secret-key");
    assert_eq!(
        disabled_key_file,
        zakura_secret_key_file_path(&disabled.identity_dir, &disabled.network),
    );
    assert_eq!(
        disabled.cache_dir.peer_cache_file_path(&disabled.network),
        None,
        "disabled cache dir must still disable the peer cache",
    );
    assert_eq!(
        disabled_key_file
            .parent()
            .and_then(|path| path.file_name())
            .and_then(|name| name.to_str()),
        Some(".zakura"),
        "disabled cache dir must still store the Zakura identity outside the peer cache",
    );
    assert_eq!(
        disabled_key_file
            .file_name()
            .and_then(|name| name.to_str()),
        Some("mainnet.zakura-iroh-secret-key"),
        "disabled cache dir must still yield a persistent Zakura identity path outside the peer cache",
    );
}

/// Key files written before the move off Iroh's key type, and both text forms
/// of the config override, must keep yielding the same node ID.
#[test]
fn zakura_secret_key_text_forms_keep_their_node_id() {
    let _init_guard = zakura_test::init();

    // RFC 8032 §7.1 test 1: the seed and the public key it derives.
    const SEED_HEX: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";
    const SEED_BASE32: &str = "TVQ3DHPP7VNGBOUEJL2JF3BMYRCETRLJPMZGSGLQHOWAGHFOP5QA";
    // The node ID of the key list that holds that public key, `d75a98...511a`,
    // and the fingerprint of the ML-DSA-65 key the same seed derives.
    const NODE_ID: &str = "12ffc5e1bb88a852797a9b981b411a1b6a87f73aa3758e967d3c0d2bada0cddd";

    let key_dir = tempfile::tempdir().expect("failed to create temp key dir");
    let key_file = key_dir.path().join("mainnet.zakura-iroh-secret-key");
    fs::write(&key_file, format!("{SEED_HEX}\n")).expect("write existing key file");
    let from_file = load_or_generate_zakura_secret_key(&key_file);
    assert_eq!(from_file.public().to_string(), NODE_ID);
    assert_eq!(
        fs::read_to_string(&key_file).expect("read key file"),
        format!("{SEED_HEX}\n"),
        "loading an existing key file must not rewrite it",
    );

    for configured in [SEED_HEX, SEED_BASE32, &SEED_BASE32.to_lowercase()] {
        let config: Config = toml::from_str(&format!("zakura_node_secret_key = '{configured}'"))
            .expect("valid configured key parses");
        let secret_key = config
            .zakura_secret_key()
            .expect("configured key should resolve");
        assert_eq!(secret_key.public().to_string(), NODE_ID);
    }

    // A fresh key file holds 64 lowercase hex characters and reloads to the same node ID.
    let fresh_file = key_dir.path().join("testnet.zakura-iroh-secret-key");
    let fresh = load_or_generate_zakura_secret_key(&fresh_file);
    let contents = fs::read_to_string(&fresh_file).expect("read fresh key file");
    assert_eq!(contents.len(), 64);
    assert!(contents
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
    assert_eq!(
        load_or_generate_zakura_secret_key(&fresh_file).public(),
        fresh.public()
    );
}

/// A config whose key file is under `identity_dir`, and that key file's path.
fn config_with_identity_dir(identity_dir: &Path) -> (Config, PathBuf) {
    let config = Config {
        identity_dir: identity_dir.to_path_buf(),
        zakura_node_secret_key: None,
        ..Config::default()
    };
    let key_file = zakura_secret_key_file_path(&config.identity_dir, &config.network);
    (config, key_file)
}

/// A node with no key file yet gets one, and then starts with that key.
#[test]
fn stable_identity_check_saves_a_first_key() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    let (mut config, key_file) = config_with_identity_dir(dir.path());

    config
        .pin_stable_zakura_identity()
        .expect("a new key can be saved to an empty directory");

    let saved = fs::read_to_string(&key_file).expect("the check wrote the key file");
    let started_with = config.zakura_secret_key().expect("the saved key loads");
    assert_eq!(started_with.to_hex(), saved);

    // A fresh startup loads the same file.
    let (mut config, _) = config_with_identity_dir(dir.path());
    config
        .pin_stable_zakura_identity()
        .expect("an existing key file is stable");
    assert_eq!(fs::read_to_string(&key_file).expect("read key file"), saved);
}

/// Two initializers that both observed a missing key must use the first installed key.
#[test]
fn first_key_creation_preserves_a_concurrent_winner() {
    let dir = tempfile::tempdir().expect("create identity directory");
    let (_, path) = config_with_identity_dir(dir.path());
    let first =
        crate::config::create_zakura_secret_key(&path, crate::config::FirstKeyWrite::NoReplace)
            .expect("first key is installed");
    let second =
        crate::config::create_zakura_secret_key(&path, crate::config::FirstKeyWrite::NoReplace)
            .expect("existing key is loaded");
    assert_eq!(first.public(), second.public());
}

/// A key file that cannot be parsed or read is an error, and is left as it is.
#[test]
fn stable_identity_check_refuses_a_broken_key_file_and_keeps_it() {
    let _init_guard = zakura_test::init();

    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    let (mut config, key_file) = config_with_identity_dir(dir.path());
    fs::write(&key_file, "not a key").expect("write a broken key file");
    assert!(matches!(
        config.pin_stable_zakura_identity(),
        Err(UnstableZakuraIdentityError::Unparsable { path }) if path == key_file,
    ));
    assert_eq!(
        fs::read_to_string(&key_file).expect("read key file"),
        "not a key",
    );

    // A directory in the key file's place cannot be read as a key.
    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    let (mut config, key_file) = config_with_identity_dir(dir.path());
    fs::create_dir(&key_file).expect("create a directory in the key file's place");
    assert!(matches!(
        config.pin_stable_zakura_identity(),
        Err(UnstableZakuraIdentityError::Unreadable { path, .. }) if path == key_file,
    ));
    assert!(key_file.is_dir());
}

/// A node that cannot save its first key would change identity on every start.
#[cfg(unix)]
#[test]
fn stable_identity_check_refuses_a_key_it_cannot_save() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    // The identity directory is a link to nowhere: it holds no key file, and
    // it cannot be created.
    let blocked = dir.path().join("identity");
    std::os::unix::fs::symlink(dir.path().join("missing"), &blocked)
        .expect("create the dangling link");
    let (mut config, key_file) = config_with_identity_dir(&blocked);

    assert!(matches!(
        config.pin_stable_zakura_identity(),
        Err(UnstableZakuraIdentityError::NotSaved { path, .. }) if path == key_file,
    ));
}

/// A key file that is a link to a missing file is not replaced with a new key.
#[cfg(unix)]
#[test]
fn stable_identity_check_refuses_a_key_file_link_with_no_target() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    let (mut config, key_file) = config_with_identity_dir(dir.path());
    std::os::unix::fs::symlink(dir.path().join("missing"), &key_file)
        .expect("create the dangling link");

    assert!(matches!(
        config.pin_stable_zakura_identity(),
        Err(UnstableZakuraIdentityError::Unreadable { path, .. }) if path == key_file,
    ));
    assert!(key_file.is_symlink());
    assert!(!dir.path().join("missing").exists());
}

/// A configured key is stable when it parses, and no key file is written for it.
#[test]
fn stable_identity_check_accepts_a_configured_key() {
    let _init_guard = zakura_test::init();
    let dir = tempfile::tempdir().expect("failed to create temp key dir");
    let (file_config, key_file) = config_with_identity_dir(dir.path());

    let configured = "01".repeat(32);
    let mut config = Config {
        identity_dir: file_config.identity_dir.clone(),
        ..toml::from_str(&format!("zakura_node_secret_key = '{configured}'"))
            .expect("valid configured key parses")
    };
    config
        .pin_stable_zakura_identity()
        .expect("a valid configured key is stable");
    assert!(!key_file.exists());

    let mut config = Config {
        identity_dir: file_config.identity_dir,
        ..toml::from_str("zakura_node_secret_key = 'not a key'")
            .expect("the key is only parsed when it is used")
    };
    assert!(matches!(
        config.pin_stable_zakura_identity(),
        Err(UnstableZakuraIdentityError::Configured(
            ZakuraSecretKeyError::InvalidConfigured
        )),
    ));
}

#[test]
fn configured_nsm_seed_roundtrip_distinguishes_derived_and_explicit_zero() {
    for seed in [None, Some(0), Some(123)] {
        let field = seed
            .map(|seed| format!("initial_nsm_value_balance = {seed}\n"))
            .unwrap_or_default();
        let text = format!("network = 'Regtest'\n[testnet_parameters]\n{field}");
        let config: Config = toml::from_str(&text).unwrap();
        let roundtrip: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(config.network, roundtrip.network);
        let Network::Testnet(params) = &roundtrip.network else {
            panic!("Regtest uses testnet parameters")
        };
        assert_eq!(
            params.configured_initial_nsm_value_balance().map(i64::from),
            seed
        );
    }
}

#[test]
fn recovery_activation_height_requires_a_private_network() {
    let activation = "recovery_activation_height = 9";
    for regtest in [
        format!("network = 'Regtest'\n[testnet_parameters]\n{activation}"),
        format!("[network]\nregtest = true\n[network.params]\n{activation}"),
    ] {
        let config: Config =
            toml::from_str(&regtest).expect("Regtest accepts an activation height");
        let roundtrip: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(config.network, roundtrip.network);
        assert_eq!(
            roundtrip.network.recovery_activation_height(),
            Some(Height(9))
        );
    }

    let regtest = |height: u32| {
        let activation = format!("recovery_activation_height = {height}");
        toml::from_str::<Config>(&format!(
            "[network]\nregtest = true\n[network.params]\n{activation}"
        ))
    };
    let last = regtest(2_147_483_647).expect("the last block height is accepted");
    assert_eq!(last.network.recovery_activation_height(), Some(Height::MAX));
    regtest(2_147_483_648).expect_err("no block can have this height");

    let testnet = |settings: &str| {
        toml::from_str::<Config>(&format!(
            "initial_testnet_peers = []\n[network]\nnetwork_name = 'Other'\ncheckpoints = true\n{activation}\n{settings}"
        ))
    };
    let private = testnet(
        "network_magic = [110, 117, 57, 1]\nallow_unshielded_coinbase_spends = true\n\
         inherit_activation_heights = true\nactivation_heights = { NU9 = 9000000 }",
    )
    .unwrap();
    assert!(!private.network.is_regtest());
    assert_eq!(
        private.network.recovery_activation_height(),
        Some(Height(9))
    );
    let reloaded: Config = toml::from_str(&toml::to_string(&private).unwrap()).unwrap();
    assert_eq!(reloaded.network, private.network);
    for magic in ["", "network_magic = [250, 26, 249, 191]"] {
        let error = testnet(magic).expect_err("public Testnet has no recovery height");
        assert!(
            error.to_string().contains("network_magic of its own"),
            "{error}"
        );
    }

    assert_eq!(
        testnet::Parameters::default().with_recovery_activation_height(Height(9)),
        None,
    );
}

/// Once recovery is active under NU9, every ordinary shielded transaction is closed and a
/// recovery payment takes no transparent input. A private Testnet that can reach that point
/// must let coinbase outputs be spent to transparent outputs, or its mining rewards could
/// never be spent.
#[test]
fn recovery_under_nu9_needs_unshielded_coinbase_spends() {
    let _init_guard = zakura_test::init();

    let testnet = |settings: &str| {
        toml::from_str::<Config>(&format!(
            "initial_testnet_peers = []\n[network]\nnetwork_name = 'Other'\n\
             network_magic = [110, 117, 57, 1]\ncheckpoints = true\n\
             recovery_activation_height = 9\n{settings}"
        ))
    };
    let nu9 = "inherit_activation_heights = true\nactivation_heights = { NU9 = 9000000 }\n";

    for coinbase in ["", "allow_unshielded_coinbase_spends = false\n"] {
        let error = testnet(&format!("{nu9}{coinbase}"))
            .expect_err("coinbase outputs would have no output left to pay");
        assert!(
            error
                .to_string()
                .contains("needs allow_unshielded_coinbase_spends = true"),
            "{error}"
        );
    }

    let allowed = testnet(&format!("{nu9}allow_unshielded_coinbase_spends = true\n"))
        .expect("transparent coinbase spends keep mining rewards spendable");
    assert!(allowed.network.recovery_can_activate());
    assert!(allowed.network.should_allow_unshielded_coinbase_spends());
    let reloaded: Config = toml::from_str(&toml::to_string(&allowed).unwrap()).unwrap();
    assert_eq!(reloaded.network, allowed.network);

    // Without NU9 the height would close Orchard, and no payment could move its notes again.
    for coinbase in ["", "allow_unshielded_coinbase_spends = true\n"] {
        let error = testnet(coinbase).expect_err("Orchard notes would be frozen for good");
        assert!(
            error.to_string().contains("needs an NU9 activation height"),
            "{error}"
        );
    }

    // Regtest always allows transparent coinbase spends.
    let regtest: Config = toml::from_str(
        "[network]\nregtest = true\n[network.params]\nrecovery_activation_height = 9\n\
         activation_heights = { NU9 = 5 }",
    )
    .expect("Regtest accepts recovery under NU9");
    assert!(regtest.network.recovery_can_activate());
    assert!(regtest.network.should_allow_unshielded_coinbase_spends());
}

/// The hardcoded recovery trees are part of the source, so no config can set them.
#[test]
fn no_config_sets_the_recovery_trees() {
    for network in [
        "network = 'Regtest'\n[testnet_parameters]\nrecovery_trees = {}",
        "[network]\nregtest = true\n[network.params]\nrecovery_trees = {}",
        "[network]\nnetwork_name = 'Other'\nrecovery_trees = {}",
    ] {
        let error = toml::from_str::<Config>(network)
            .expect_err("the key is unknown")
            .to_string();
        assert!(error.contains("recovery_trees"), "{error}");
    }
}

#[test]
fn configured_network_rejects_an_oversized_omitted_nsm_seed() {
    let network = testnet::Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            blossom: Some(1),
            canopy: Some(2),
            nu7: Some(20_000_000),
            ..Default::default()
        })
        .unwrap()
        .with_initial_nsm_value_balance(Amount::zero())
        .extend_funding_streams()
        .to_network()
        .expect("the explicit bounded seed makes the configured network valid");
    let explicit = Config {
        network,
        initial_testnet_peers: Default::default(),
        ..Config::default()
    };
    let explicit = toml::to_string(&explicit).unwrap();
    toml::from_str::<Config>(&explicit).expect("the explicit bounded seed must round-trip");

    let derived = explicit.replace("initial_nsm_value_balance = 0\n", "");
    let error = toml::from_str::<Config>(&derived)
        .expect_err("the oversized omitted seed must be rejected")
        .to_string();
    assert!(
        error.contains("scheduled issuance") && error.contains("exceeds MAX_MONEY"),
        "unexpected configuration error: {error}",
    );
}

#[test]
fn regtest_missing_mandatory_checkpoints_returns_config_error() {
    // Exercise both supported forms of the network parameter table.
    for config in [
        "network = { params = { activation_heights = { Canopy = 10 } } }",
        "network = 'Regtest'\n[testnet_parameters.activation_heights]\nCanopy = 10",
    ] {
        let error = toml::from_str::<Config>(config).unwrap_err();
        assert!(
            error.to_string().contains("mandatory checkpoint height"),
            "insufficient coverage must be a configuration error: {error}"
        );
    }

    let default_config: Config = toml::from_str("network = 'Regtest'").unwrap();
    assert_eq!(
        default_config.network.mandatory_checkpoint_height(),
        zakura_chain::block::Height(0)
    );
    assert_eq!(
        default_config.network.checkpoint_list().max_height(),
        zakura_chain::block::Height(0)
    );
}

#[test]
fn regtest_form_keys_are_only_accepted_directly_inside_network() {
    let config: Config =
        toml::from_str("network = { params = { checkpoints = false }, regtest = true }")
            .expect("the Regtest form accepts `regtest` next to `params`");
    assert_eq!(config.network.kind(), NetworkKind::Regtest);

    for (config, field) in [
        ("network = { params = { params = {} } }", "params"),
        ("network = { params = { regtest = true } }", "regtest"),
        (
            "network = { network_name = 'ConfiguredTestnet', regtest = true }",
            "regtest",
        ),
        ("network = 'Regtest'\n[testnet_parameters.params]", "params"),
    ] {
        let error = toml::from_str::<Config>(config).unwrap_err().to_string();
        assert!(
            error.contains(&format!("unknown field `{field}`")),
            "{config:?} must reject `{field}`: {error}"
        );
    }
}

#[test]
fn regtest_accepts_checkpoints_covering_delayed_canopy() {
    let genesis = Network::new_regtest(Default::default()).genesis_hash();
    let checkpoint = zakura_chain::block::Hash([7; 32]);
    let config = format!(
        "network = {{ params = {{ activation_heights = {{ Canopy = 10 }}, checkpoints = [[0, {:?}], [9, {:?}]] }} }}",
        genesis.0, checkpoint.0,
    );
    let config: Config = toml::from_str(&config).unwrap();
    assert!(config.network.is_regtest());
    assert_eq!(
        config.network.mandatory_checkpoint_height(),
        zakura_chain::block::Height(9)
    );
    assert_eq!(
        config.network.checkpoint_list().max_height(),
        zakura_chain::block::Height(9)
    );
}

#[test]
fn unconditional_peers_default_to_empty() {
    assert!(Config::default().unconditional_peers.is_empty());

    let config: Config = toml::from_str("").unwrap();
    assert!(config.unconditional_peers.is_empty());
}

#[test]
fn unconditional_peers_parse_ips_and_cidr_ranges_and_roundtrip() {
    let config: Config = toml::from_str(
        "unconditional_peers = ['192.0.2.1', '198.51.100.0/24', '2001:db8::1', '2001:db8:1::/48']",
    )
    .expect("IP addresses and CIDR ranges parse");

    assert_eq!(config.unconditional_peers.len(), 4);

    let serialized = toml::to_string(&config).expect("config serializes");
    assert!(
        serialized.contains(
            r#"unconditional_peers = ["192.0.2.1", "198.51.100.0/24", "2001:db8::1", "2001:db8:1::/48"]"#
        ),
        "plain IP addresses serialize without a prefix length:\n{serialized}"
    );

    let roundtrip: Config = toml::from_str(&serialized).expect("serialized config parses");
    assert_eq!(roundtrip.unconditional_peers, config.unconditional_peers);
}

/// An entry can give the port to dial, and keeps it across a config round trip.
#[test]
fn unconditional_peers_parse_ports_and_roundtrip() {
    let config: Config = toml::from_str(
        "unconditional_peers = ['192.0.2.1:8233', '[2001:db8::1]:18233', '192.0.2.1']",
    )
    .expect("IP addresses with ports parse");

    assert_eq!(config.unconditional_peers.len(), 3);

    let serialized = toml::to_string(&config).expect("config serializes");
    assert!(
        serialized.contains(
            r#"unconditional_peers = ["192.0.2.1:8233", "[2001:db8::1]:18233", "192.0.2.1"]"#
        ),
        "entries keep their ports and their order:\n{serialized}"
    );

    let roundtrip: Config = toml::from_str(&serialized).expect("serialized config parses");
    assert_eq!(roundtrip.unconditional_peers, config.unconditional_peers);

    // A port only chooses where to dial. The exemption still covers the whole IP.
    let ip = |ip: &str| ip.parse::<IpAddr>().unwrap();
    assert!(config.unconditional_peers.contains(ip("192.0.2.1")));
    assert!(config.unconditional_peers.contains(ip("2001:db8::1")));
    assert!(!config.unconditional_peers.contains(ip("192.0.2.2")));
}

/// A DNS name with a port is a dialed entry. It round-trips, after the addresses and
/// ranges, and matches no address until it resolves.
#[test]
fn unconditional_peers_parse_dns_names_and_roundtrip() {
    let config: Config = toml::from_str(
        "unconditional_peers = ['peer.example.com:8233', '192.0.2.1', 'localhost:18233', 'a.b.:1']",
    )
    .expect("unconditional peers parse");
    let peers = &config.unconditional_peers;

    assert_eq!(peers.len(), 4);
    assert_eq!(
        peers
            .dial_names()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        vec!["peer.example.com:8233", "localhost:18233", "a.b.:1"],
    );
    assert!(peers.dial_names().all(|name| name.node_id.is_none()));
    assert_eq!(peers.dial_limit(), 4);
    assert_eq!(config.unconditional_peer_connection_limit(), 4);
    assert_eq!(peers.dial_addrs(8233).len(), 1);

    let serialized = toml::to_string(&config).expect("config serializes");
    assert!(
        serialized.contains(
            r#"unconditional_peers = ["192.0.2.1", "peer.example.com:8233", "localhost:18233", "a.b.:1"]"#
        ),
        "serialized config should include unconditional peers:\n{serialized}"
    );
    let roundtrip: Config = toml::from_str(&serialized).expect("serialized config parses");
    assert_eq!(roundtrip.unconditional_peers, config.unconditional_peers);

    let only_names: Config =
        toml::from_str("unconditional_peers = ['peer.example.com:8233']").unwrap();
    assert!(!only_names.unconditional_peers.is_empty());
    assert_ne!(only_names.unconditional_peers, config.unconditional_peers);
}

/// A DNS name can be pinned to a node ID. The pin round-trips, makes the entry differ
/// from the same name without a pin, and needs a node that runs both P2P stacks.
#[test]
fn unconditional_peers_parse_pinned_dns_names_and_roundtrip() {
    let (node_id, _addr) = DEFAULT_ZAKURA_BOOTSTRAP_PEERS[0]
        .split_once('@')
        .expect("a bootstrap peer starts with its node ID");
    let pinned = format!("{node_id}@peer.example.com:8233");

    let config: Config = toml::from_str(&format!(
        "p2p_stack = 'dual'\nunconditional_peers = ['{pinned}', 'other.example.com:8233']"
    ))
    .expect("a pinned DNS name parses on a node that runs both stacks");
    let peers = &config.unconditional_peers;

    assert_eq!(peers.len(), 2);
    assert_eq!(peers.dial_limit(), 2);
    let names: Vec<_> = peers.dial_names().collect();
    assert_eq!(names[0].to_string(), pinned);
    assert_eq!(
        names[0]
            .node_id
            .map(|node_id| node_id.to_string())
            .as_deref(),
        Some(node_id),
    );
    assert_eq!(names[1].node_id, None);

    let serialized = toml::to_string(&config).expect("config serializes");
    assert!(
        serialized.contains(&format!(
            r#"unconditional_peers = ["{pinned}", "other.example.com:8233"]"#
        )),
        "the pin is kept:\n{serialized}"
    );
    let roundtrip: Config = toml::from_str(&serialized).expect("serialized config parses");
    assert_eq!(roundtrip.unconditional_peers, config.unconditional_peers);

    let unpinned: Config = toml::from_str(
        "p2p_stack = 'dual'\nunconditional_peers = ['peer.example.com:8233', 'other.example.com:8233']",
    )
    .unwrap();
    assert_ne!(unpinned.unconditional_peers, config.unconditional_peers);

    for p2p_stack in ["legacy", "zakura"] {
        let error = toml::from_str::<Config>(&format!(
            "p2p_stack = '{p2p_stack}'\nunconditional_peers = ['{pinned}']"
        ))
        .expect_err("a pin needs both stacks");
        assert!(error.to_string().contains("dual"), "{error}");
    }
    // Mainnet runs only the legacy stack by default.
    toml::from_str::<Config>(&format!("unconditional_peers = ['{pinned}']"))
        .expect_err("a pin needs both stacks");
}

/// The discovery sequence file a release from before key lists wrote, named
/// after the node's key, is renamed to the node ID's name once.
#[test]
fn legacy_discovery_sequence_file_moves_to_the_node_id_name_once() {
    let _init_guard = zakura_test::init();

    let identity_dir = tempfile::tempdir().expect("failed to create temp identity dir");
    let config = Config {
        identity_dir: identity_dir.path().to_owned(),
        ..Config::default()
    };
    let secret_key = zakura_quic::NodeSecretKey::from_bytes(&[7; 32]);
    let (key, node_id) = (secret_key.public_key(), secret_key.public());
    let legacy = identity_dir.path().join(format!(
        "{}.{key}.zakura-discovery-sequence",
        config.network.lowercase_name()
    ));
    let current = config.zakura_discovery_sequence_file(&node_id);
    assert_ne!(legacy, current);

    // A node that never wrote a sequence file has nothing to move.
    config.move_legacy_zakura_discovery_sequence_file(&key, &node_id);
    assert!(!current.exists());

    fs::write(&legacy, "41\n").expect("write the older release's file");
    config.move_legacy_zakura_discovery_sequence_file(&key, &node_id);
    assert!(!legacy.exists());
    assert_eq!(
        fs::read_to_string(&current).expect("read moved file"),
        "41\n"
    );

    // A file under the old name never replaces the one the node now writes.
    fs::write(&legacy, "7\n").expect("write a stale file under the old name");
    config.move_legacy_zakura_discovery_sequence_file(&key, &node_id);
    assert_eq!(
        fs::read_to_string(&current).expect("read kept file"),
        "41\n"
    );
    assert!(legacy.exists());
}

/// A node ID can only pin a DNS name with a port, and must be a valid node ID.
#[test]
fn unconditional_peers_reject_invalid_pins() {
    let (node_id, _addr) = DEFAULT_ZAKURA_BOOTSTRAP_PEERS[0]
        .split_once('@')
        .expect("a bootstrap peer starts with its node ID");

    for (entry, reason) in [
        (format!("{node_id}@192.0.2.1:8233"), "only pins a DNS name"),
        (format!("{node_id}@2001:db8::/32"), "only pins a DNS name"),
        (format!("{node_id}@peer.example.com"), "needs a port"),
        (format!("{node_id}@"), "needs a name"),
        ("abcd@peer.example.com:8233".to_string(), "not a node ID"),
        (
            format!("{node_id}@{node_id}@peer.example.com:8233"),
            "has one pin",
        ),
    ] {
        let error = toml::from_str::<Config>(&format!(
            "p2p_stack = 'dual'\nunconditional_peers = ['{entry}']"
        ))
        .expect_err(reason);
        assert!(
            error.to_string().contains("network.unconditional_peers"),
            "{entry} {reason}: {error}"
        );
    }
}

/// The address that a DNS name last resolved to is treated like a listed address, in
/// every copy of the list. A new address replaces it.
#[test]
fn unconditional_peers_follow_the_resolved_addresses_of_dns_names() {
    let peers = toml::from_str::<Config>(
        "unconditional_peers = ['a.example.com:8233', '198.51.100.0/24', 'b.example.com:8233']",
    )
    .unwrap()
    .unconditional_peers;
    // The copies that the address book, the listener and the mempool hold.
    let copy = peers.clone();
    let filtered_copy = peers.leave_out_undialable(8233, |_addr| true);
    let ip = |ip: &str| ip.parse::<IpAddr>().unwrap();

    assert!(!peers.contains(ip("192.0.2.1")));

    peers.set_resolved_ip(0, Some(ip("192.0.2.1")));
    peers.set_resolved_ip(1, Some(ip("::ffff:192.0.2.2")));
    for peers in [&peers, &copy, &filtered_copy] {
        for resolved in ["192.0.2.1", "::ffff:192.0.2.1", "192.0.2.2"] {
            assert!(peers.contains(ip(resolved)), "{resolved} is exempt");
            assert!(peers.is_dial_address(ip(resolved)), "{resolved} is dialed");
        }
        assert!(!peers.contains(ip("192.0.2.3")));
        assert!(peers.contains(ip("198.51.100.7")), "ranges still match");
        assert!(!peers.is_dial_address(ip("198.51.100.7")));
    }

    peers.set_resolved_ip(0, Some(ip("192.0.2.3")));
    assert!(copy.contains(ip("192.0.2.3")));
    assert!(
        !copy.contains(ip("192.0.2.1")),
        "the old address is replaced"
    );
    assert!(
        copy.contains(ip("192.0.2.2")),
        "the other name is unchanged"
    );

    assert!(peers.set_resolved_ip(0, None), "the address changed");
    assert!(!peers.set_resolved_ip(0, None), "the address is unchanged");
    assert!(
        !copy.contains(ip("192.0.2.3")),
        "a name can stand for no address"
    );
    assert!(copy.contains(ip("192.0.2.2")));

    assert_eq!(peers, copy, "resolved addresses are not part of the config");
}

/// An entry that this node cannot dial stays exempt, but is no longer a dial address,
/// is not dialed and adds no slots. The config still serializes as written.
#[test]
fn unconditional_peers_leave_out_undialable_entries() {
    let config: Config =
        toml::from_str("unconditional_peers = ['192.0.2.1', '192.0.2.2:9000', '192.0.2.4/30']")
            .expect("unconditional peers parse");
    let undialable: std::net::IpAddr = "192.0.2.1".parse().unwrap();
    let dialed: std::net::IpAddr = "192.0.2.2".parse().unwrap();

    let peers = config
        .unconditional_peers
        .leave_out_undialable(8233, |addr| addr.ip() != undialable);

    assert!(peers.contains(undialable), "the entry stays exempt");
    assert!(!peers.is_dial_address(undialable));
    assert!(peers.is_dial_address(dialed));
    assert_eq!(
        peers.dial_addrs(8233),
        vec!["192.0.2.2:9000".parse::<PeerSocketAddr>().unwrap()],
    );
    assert_eq!(peers.dial_limit(), 1);

    let serialized = toml::to_string(&Config {
        unconditional_peers: peers,
        ..config
    })
    .expect("config serializes");
    assert!(
        serialized
            .contains(r#"unconditional_peers = ["192.0.2.1", "192.0.2.2:9000", "192.0.2.4/30"]"#),
        "the config serializes as written:\n{serialized}"
    );
}

/// Every entry that names one address is dialed, on the default port unless it gives
/// one. Ranges are never dialed.
#[test]
fn unconditional_peers_dial_single_addresses() {
    let peers = toml::from_str::<Config>(
        "unconditional_peers = [
            '192.0.2.1',
            '192.0.2.2:18233',
            '198.51.100.0/24',
            '198.51.100.7/32',
            '[2001:db8::1]:8233',
            '::ffff:192.0.2.3',
            '192.0.2.1:8233',
        ]",
    )
    .unwrap()
    .unconditional_peers;

    let addr = |addr: &str| PeerSocketAddr::from(addr.parse::<SocketAddr>().unwrap());

    assert_eq!(
        peers.dial_addrs(8233),
        vec![
            addr("192.0.2.1:8233"),
            addr("192.0.2.2:18233"),
            // A full-length range is one address.
            addr("198.51.100.7:8233"),
            addr("[2001:db8::1]:8233"),
            // An IPv4-mapped entry is dialed over IPv4.
            addr("192.0.2.3:8233"),
            // `192.0.2.1:8233` repeats the first entry on this default port.
        ],
    );

    // The limit counts entries, so it also covers the repeated address.
    assert_eq!(peers.dial_limit(), 6);
    assert_eq!(peers.dial_addrs(18233).len(), 6);

    // The dialed addresses, in their IPv4 and IPv4-mapped forms. An address that is
    // only in a range is not one.
    let ip = |ip: &str| ip.parse::<IpAddr>().unwrap();
    for dialed in [
        "192.0.2.1",
        "::ffff:192.0.2.1",
        "192.0.2.2",
        "198.51.100.7",
        "2001:db8::1",
        "192.0.2.3",
    ] {
        assert!(peers.is_dial_address(ip(dialed)), "{dialed} is dialed");
    }
    for not_dialed in ["198.51.100.8", "::ffff:198.51.100.8", "192.0.2.4"] {
        assert!(
            !peers.is_dial_address(ip(not_dialed)),
            "{not_dialed} is not dialed"
        );
    }
    assert!(
        peers.contains(ip("198.51.100.8")),
        "the range still matches"
    );
}

/// Each dialed unconditional peer gets an outbound slot and an inbound slot on top of
/// the outbound and inbound limits, so the peer set's connection limit check allows
/// them.
#[test]
fn unconditional_peer_dials_raise_the_total_connection_limit() {
    let default_config: Config = toml::from_str("").unwrap();
    let config: Config =
        toml::from_str("unconditional_peers = ['192.0.2.1', '192.0.2.2:8233', '198.51.100.0/24']")
            .unwrap();

    assert_eq!(default_config.unconditional_peer_connection_limit(), 0);
    assert_eq!(config.unconditional_peer_connection_limit(), 2);

    assert_eq!(
        config.peerset_outbound_connection_limit(),
        default_config.peerset_outbound_connection_limit(),
    );
    assert_eq!(
        config.peerset_inbound_connection_limit(),
        default_config.peerset_inbound_connection_limit(),
    );
    assert_eq!(
        config.peerset_total_connection_limit(),
        default_config.peerset_total_connection_limit() + 2 * 2,
    );
}

#[test]
fn unconditional_peers_reject_invalid_entries() {
    for entry in [
        "not an ip",
        // A DNS name needs a port, and a mistyped IP address is not a name.
        "zakura.example.com",
        "zakura.example.com:0",
        "zakura.example.com:65536",
        "192.0.2.300:8233",
        "192.0.2.1.:8233",
        "zakura..example.com:8233",
        "-zakura.example.com:8233",
        "zakura_1.example.com:8233",
        "http://zakura.example.com:8233",
        ":8233",
        "2001:db8::zz",
        "192.0.2.1:0",
        "192.0.2.1:65536",
        "192.0.2.0/24:8233",
        "[2001:db8::1]",
        "192.0.2.0/33",
        "192.0.2.5/24",
        "2001:db8::1/32",
        "::ffff:192.0.2.5/120",
        "",
    ] {
        let error = toml::from_str::<Config>(&format!("unconditional_peers = ['{entry}']"))
            .expect_err("invalid unconditional peer entries must fail config load");

        assert!(
            error
                .to_string()
                .contains("invalid network.unconditional_peers entry"),
            "unexpected error for {entry:?}: {error}"
        );
    }
}

#[test]
fn unconditional_peers_match_addresses_in_configured_ranges() {
    let peers: UnconditionalPeers = toml::from_str::<Config>(
        "unconditional_peers = ['192.0.2.1', '198.51.100.0/24', '2001:db8:1::/48']",
    )
    .unwrap()
    .unconditional_peers;

    let ip = |ip: &str| ip.parse::<IpAddr>().unwrap();

    assert!(peers.contains(ip("192.0.2.1")));
    assert!(!peers.contains(ip("192.0.2.2")));

    assert!(peers.contains(ip("198.51.100.0")));
    assert!(peers.contains(ip("198.51.100.255")));
    assert!(!peers.contains(ip("198.51.101.0")));

    assert!(peers.contains(ip("2001:db8:1:ffff::1")));
    assert!(!peers.contains(ip("2001:db8:2::1")));
}

#[test]
fn unconditional_peers_match_ipv4_mapped_ipv6_forms() {
    let ip = |ip: &str| ip.parse::<IpAddr>().unwrap();

    let ipv4_entry: Config = toml::from_str("unconditional_peers = ['192.0.2.0/24']").unwrap();
    assert!(ipv4_entry
        .unconditional_peers
        .contains(ip("::ffff:192.0.2.7")));
    assert!(!ipv4_entry
        .unconditional_peers
        .contains(ip("::ffff:192.0.3.7")));

    let mapped_entry: Config =
        toml::from_str("unconditional_peers = ['::ffff:192.0.2.1']").unwrap();
    assert!(mapped_entry.unconditional_peers.contains(ip("192.0.2.1")));
    assert!(mapped_entry
        .unconditional_peers
        .contains(ip("::ffff:192.0.2.1")));
    assert!(!mapped_entry.unconditional_peers.contains(ip("192.0.2.2")));
}

/// The deployer's rendered NU7 fork node config, kept in sync with the renderer by
/// `deploy/nu7-fork/test_fork.py`. Loading it here proves zakurad accepts the shape
/// the deployer writes, which a TOML parser alone cannot.
#[test]
fn rendered_nu7_fork_config_loads() {
    let document: toml::Value = toml::from_str(include_str!("data/nu7-fork-node.toml"))
        .expect("the rendered fork config is TOML");
    let config: Config = document
        .get("network")
        .expect("the rendered fork config has a [network] section")
        .clone()
        .try_into()
        .expect("the rendered [network] section deserializes");

    assert_eq!(config.network.to_string(), "Nu7Fork");
    assert!(!config.network.is_default_testnet());
    assert_eq!(
        NetworkUpgrade::Nu7.activation_height(&config.network),
        Some(Height(4_400_010)),
    );
    // The public Testnet upgrades survive: a partial activation list would
    // silently drop them.
    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&config.network),
        Some(Height(4_134_000)),
    );
}

/// The live `Nu7StagingV3` parameters, with every activation height listed, including
/// the NU8 height that the overlay form inherits from public Testnet.
const NU7_STAGING_V3_EXPLICIT: &str = r#"
    initial_testnet_peers = []
    network = { network_name = "Nu7StagingV3", network_magic = [122, 107, 117, 57], checkpoints = true, initial_nsm_value_balance = 55768414957, activation_heights = { BeforeOverwinter = 1, Overwinter = 207500, Sapling = 280000, Blossom = 584000, Heartwood = 903800, Canopy = 1028500, NU5 = 1842420, NU6 = 2976000, "NU6.1" = 3536500, "NU6.2" = 4052000, "NU6.3" = 4134000, NU7 = 4420652, NU8 = 4726000 } }
"#;

/// The same network, with only NU7 overlaid on the public Testnet heights.
const NU7_STAGING_V3_OVERLAY: &str = r#"
    initial_testnet_peers = []
    network = { network_name = "Nu7StagingV3", network_magic = [122, 107, 117, 57], checkpoints = true, initial_nsm_value_balance = 55768414957, inherit_activation_heights = true, activation_heights = { NU7 = 4420652 } }
"#;

fn configured_testnet(activation_heights: &str, inherit: Option<bool>) -> Result<Config, String> {
    let inherit = inherit.map_or(String::new(), |inherit| {
        format!("inherit_activation_heights = {inherit}, ")
    });
    toml::from_str(&format!(
        "initial_testnet_peers = []\n\
         network = {{ network_name = \"Overlay\", checkpoints = true, {inherit}activation_heights = {{ {activation_heights} }} }}"
    ))
    .map_err(|error| error.to_string())
}

#[test]
fn activation_height_overlay_preserves_public_testnet_history() {
    let _init_guard = zakura_test::init();

    let explicit: Config = toml::from_str(NU7_STAGING_V3_EXPLICIT).expect("explicit V3 parses");
    let overlay: Config = toml::from_str(NU7_STAGING_V3_OVERLAY).expect("overlay V3 parses");

    // The same consensus network, so the header-chain policy digest and every
    // historical upgrade stay unchanged when a node switches config forms.
    assert_eq!(overlay.network, explicit.network);
    let public = Network::new_default_testnet();
    let mut expected = public.activation_list();
    expected.retain(|_, upgrade| *upgrade != NetworkUpgrade::Nu7);
    expected.insert(Height(4_420_652), NetworkUpgrade::Nu7);
    assert_eq!(overlay.network.activation_list(), expected);

    // A serialized config lists every height and round-trips without the flag.
    let serialized = toml::to_string(&overlay).expect("config serializes");
    assert!(!serialized.contains("inherit_activation_heights"));
    let reloaded: Config = toml::from_str(&serialized).expect("serialized config reloads");
    assert_eq!(reloaded.network, explicit.network);
}

/// Every public Testnet height except NU6.3, plus a fork's NU7.
const ALL_BUT_NU6_3: &str = r#"BeforeOverwinter = 1, Overwinter = 207500, Sapling = 280000, Blossom = 584000, Heartwood = 903800, Canopy = 1028500, NU5 = 1842420, NU6 = 2976000, "NU6.1" = 3536500, "NU6.2" = 4052000, NU7 = 4420652"#;

#[test]
fn activation_heights_still_replace_the_defaults_unless_inherited() {
    let _init_guard = zakura_test::init();

    for inherit in [None, Some(false)] {
        let replaced = configured_testnet(ALL_BUT_NU6_3, inherit).expect("partial list parses");
        assert_eq!(
            NetworkUpgrade::Nu7.activation_height(&replaced.network),
            Some(Height(4_420_652))
        );
        // Unchanged replacement semantics: an omitted upgrade loses its public height.
        assert!(!replaced
            .network
            .activation_list()
            .contains_key(&Height(4_134_000)));
    }

    let inherited = configured_testnet(ALL_BUT_NU6_3, Some(true)).expect("overlay parses");
    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&inherited.network),
        Some(Height(4_134_000))
    );

    // Without any activation heights, the public Testnet heights are kept either way.
    let omitted: Config = toml::from_str(
        "initial_testnet_peers = []\nnetwork = { network_name = \"Overlay\", checkpoints = true, inherit_activation_heights = true }",
    )
    .expect("overlay flag without heights parses");
    assert_eq!(
        omitted.network.activation_list(),
        Network::new_default_testnet().activation_list()
    );
}

#[test]
fn activation_height_overlay_changes_only_configured_upgrades() {
    let _init_guard = zakura_test::init();

    let custom = configured_testnet(r#""NU6.3" = 4200000, NU7 = 4300000"#, Some(true))
        .expect("custom overlay parses");
    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&custom.network),
        Some(Height(4_200_000))
    );
    assert_eq!(
        NetworkUpgrade::Nu7.activation_height(&custom.network),
        Some(Height(4_300_000))
    );
    assert_eq!(
        NetworkUpgrade::Nu6_2.activation_height(&custom.network),
        NetworkUpgrade::Nu6_2.activation_height(&Network::new_default_testnet()),
    );

    // The overlaid list is validated as a whole: NU7 cannot precede inherited NU6.3.
    let error = configured_testnet("NU7 = 4000000", Some(true))
        .expect_err("an overlay below an inherited upgrade is out of order");
    assert!(error.contains("order"), "unexpected error: {error}");

    // Nor may it share an inherited upgrade's height, which would drop that upgrade.
    let error = configured_testnet("NU7 = 4134000", Some(true))
        .expect_err("an overlay at an inherited upgrade's height is ambiguous");
    assert!(
        error.contains("activation height must be valid"),
        "unexpected error: {error}"
    );
}

#[test]
fn activation_height_overlay_is_only_for_configured_testnets() {
    let _init_guard = zakura_test::init();

    let regtest = toml::from_str::<Config>(
        "network = { params = { inherit_activation_heights = true, activation_heights = { NU7 = 10 } } }",
    )
    .expect_err("Regtest has its own activation-height defaults")
    .to_string();
    assert!(
        regtest.contains("only applies to configured Testnets"),
        "unexpected error: {regtest}"
    );

    // The public networks stay fixed: no parameter table may sit beside them.
    for network in ["Mainnet", "Testnet"] {
        let error = toml::from_str::<Config>(&format!(
            "network = \"{network}\"\n[testnet_parameters]\ninherit_activation_heights = true\n\
             activation_heights = {{ NU7 = 4420652 }}"
        ))
        .expect_err("public network parameters must be fixed")
        .to_string();
        assert!(
            error.contains("Mainnet and public Testnet parameters are fixed"),
            "unexpected configuration error: {error}"
        );
    }
}

/// Each block-sync session slot funds its own GetBlocks bookkeeping, so a
/// config loads past the former limit of 3,633 inbound plus outbound slots.
#[test]
fn loaded_block_sync_session_slots_must_fund_one_request_each() {
    let _init_guard = zakura_test::init();

    let load = |inbound: u64, outbound: u64| {
        toml::from_str::<Config>(&format!(
            r#"
            [zakura.block_sync.peer_limits]
            max_inbound_peers = {inbound}
            max_outbound_peers = {outbound}
            "#
        ))
    };

    assert!(load(256, 256).is_ok(), "defaults load");
    assert!(load(0, 0).is_ok(), "zero slots load and serve nobody");
    // Serving bookkeeping now lives in each session's `b_block_sync` lease
    // (`02 §8`), so large explicit reactor caps validate cleanly while the
    // memory pool caps how many sessions actually open.
    assert!(load(3_000, 633).is_ok());
    assert!(load(3_000, 634).is_ok());
}

/// The TCP ingress partition follows the connection limit and cannot overflow.
#[test]
fn tcp_ingress_bound_follows_the_connection_limit() {
    let config = Config::default();
    assert_eq!(
        config.tcp_ingress_bound_bytes(),
        config.peerset_total_connection_limit() as u64
            * crate::protocol::external::MAX_INCOMPLETE_MESSAGE_BYTES as u64,
    );
    assert!(config.tcp_ingress_bound_bytes() > 0);
}

#[test]
fn advert_fanout_config_parses_with_defaults_and_roundtrips() {
    let _init_guard = zakura_test::init();

    let config: Config = toml::from_str("").expect("empty config parses");
    assert_eq!(config.advert_window_full_block, 32);
    assert_eq!(config.advert_window_small_block, 64);
    assert_eq!(config.advert_window_small_size_bytes, 102_400);
    assert_eq!(config.advert_window_full_size_bytes, 1_572_864);

    let config: Config = toml::from_str(
        "advert_window_full_block = 2\n\
         advert_window_small_block = 16\n\
         advert_window_small_size_bytes = 100\n\
         advert_window_full_size_bytes = 1000\n",
    )
    .expect("configured fan-out parses");
    assert_eq!(config.advert_window_full_block, 2);
    assert_eq!(config.advert_window_small_block, 16);
    assert_eq!(config.advert_window_small_size_bytes, 100);
    assert_eq!(config.advert_window_full_size_bytes, 1000);

    let serialized = toml::to_string(&config).expect("config serializes");
    let roundtrip: Config = toml::from_str(&serialized).expect("serialized config parses");
    assert_eq!(roundtrip, config);

    // Equal bounds are a fixed window.
    let config: Config =
        toml::from_str("advert_window_full_block = 50\nadvert_window_small_block = 50")
            .expect("equal bounds parse");
    assert_eq!(
        config.advert_window_full_block,
        config.advert_window_small_block
    );

    let config: Config = toml::from_str("advert_window_small_size_bytes = 0")
        .expect("a zero small-size boundary parses");
    assert_eq!(config.advert_window_small_size_bytes, 0);
}

/// Explicit values survive config loading; omitted bounds respect the configured bound.
#[test]
fn advert_windows_preserve_explicit_values() {
    let _init_guard = zakura_test::init();
    for (text, expected) in [
        ("", (32, 64)),
        (
            "advert_window_full_block = 32\nadvert_window_small_block = 64",
            (32, 64),
        ),
        (
            "advert_window_full_block = 1000\nadvert_window_small_block = 1000",
            (1000, 1000),
        ),
        (
            "advert_window_full_block = 16\nadvert_window_small_block = 64",
            (16, 64),
        ),
        ("advert_window_small_block = 16", (16, 16)),
        ("advert_window_full_block = 1001", (1001, 1001)),
    ] {
        let config: Config = toml::from_str(text).unwrap();
        assert_eq!(
            (
                config.advert_window_full_block,
                config.advert_window_small_block
            ),
            expected
        );
    }
}

/// The previous names `advert_window_min` and `advert_window_max` still load, and resolve
/// omitted windows the same way as the new names.
#[test]
fn previous_advert_window_names_still_load() {
    let _init_guard = zakura_test::init();
    for (text, expected) in [
        ("advert_window_min = 16\nadvert_window_max = 48", (16, 48)),
        ("advert_window_min = 32\nadvert_window_max = 64", (32, 64)),
        ("advert_window_max = 16", (16, 16)),
        ("advert_window_min = 1001", (1001, 1001)),
    ] {
        let config: Config = toml::from_str(text).unwrap();
        assert_eq!(
            (
                config.advert_window_full_block,
                config.advert_window_small_block
            ),
            expected,
            "{text}"
        );
    }
    assert!(
        toml::from_str::<Config>("advert_window_min = 10\nadvert_window_max = 9").is_err(),
        "the previous names keep the same validation"
    );
}

#[test]
fn advert_delay_roundtrips_and_validates() {
    let _init_guard = zakura_test::init();
    let config: Config = toml::from_str("advert_delay = '250ms'").unwrap();
    assert_eq!(config.advert_delay, Duration::from_millis(250));
    let roundtrip: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
    assert_eq!(config, roundtrip);
    let default: Config = toml::from_str("").unwrap();
    assert_eq!(default.advert_delay, Duration::from_millis(500));
    assert!(toml::from_str::<Config>("advert_delay = '-1s'").is_err());
}

#[test]
fn push_relayed_blocks_defaults_off_and_roundtrips() {
    let _init_guard = zakura_test::init();
    let default: Config = toml::from_str("").unwrap();
    assert!(!default.push_relayed_blocks);
    let config: Config = toml::from_str("push_relayed_blocks = true").unwrap();
    assert!(config.push_relayed_blocks);
    let serialized = toml::to_string(&config).unwrap();
    let reloaded: Config = toml::from_str(&serialized).unwrap();
    assert!(reloaded.push_relayed_blocks, "{serialized}");
}

/// Configs written by v1.8.5 set `advert_delay_min` and `advert_delay_max`. They still load:
/// the maximum becomes the delay, and the minimum is ignored.
#[test]
fn previous_advert_delay_names_load() {
    let _init_guard = zakura_test::init();
    let config: Config =
        toml::from_str("advert_delay_min = '0s'\nadvert_delay_max = '500ms'").unwrap();
    assert_eq!(config.advert_delay, Duration::from_millis(500));
    let config: Config = toml::from_str("advert_delay_max = '0s'\nadvert_delay = '250ms'").unwrap();
    assert_eq!(
        config.advert_delay,
        Duration::from_millis(250),
        "the new name wins over the previous name"
    );
    let config: Config = toml::from_str("advert_delay_min = '25ms'").unwrap();
    assert_eq!(config.advert_delay, Duration::from_millis(500));
    let serialized = toml::to_string(&config).unwrap();
    assert!(serialized.contains("advert_delay = "), "{serialized}");
    assert!(!serialized.contains("advert_delay_m"), "{serialized}");
}

#[test]
fn invalid_advert_fanout_config_is_rejected() {
    let _init_guard = zakura_test::init();

    for (config, field) in [
        ("advert_window_full_block = 0", "advert_window_full_block"),
        (
            "advert_window_full_block = 10\nadvert_window_small_block = 9",
            "advert_window_full_block",
        ),
        (
            "advert_window_full_size_bytes = 0",
            "advert_window_full_size_bytes",
        ),
        (
            "advert_window_small_size_bytes = 1572864",
            "advert_window_small_size_bytes",
        ),
        (
            "advert_window_small_size_bytes = 1572865",
            "advert_window_small_size_bytes",
        ),
        (
            "advert_window_full_size_bytes = 102400",
            "advert_window_full_size_bytes",
        ),
        // Removed settings.
        ("advert_target_secs = 1.0", "advert_target_secs"),
        ("advert_window_initial = 32", "advert_window_initial"),
        ("advert_window_fixed = 8", "advert_window_fixed"),
    ] {
        let error = toml::from_str::<Config>(config)
            .expect_err("invalid fan-out config is rejected")
            .to_string();
        assert!(error.contains(field), "{config:?} gave {error}");
    }
}

/// Trace labels deserialize as typed IP addresses and survive config serialization.
#[test]
fn trace_peer_names_are_typed_and_optional() {
    let config: Config = toml::from_str(
        r#"[zakura]
trace_peer_names = { "192.0.2.1" = "us-0", "2001:db8::9" = "asia-0" }
"#,
    )
    .expect("valid peer addresses");
    assert_eq!(
        config.zakura.trace_peer_names[&"192.0.2.1".parse::<IpAddr>().unwrap()],
        "us-0"
    );
    assert_eq!(
        config.zakura.trace_peer_names[&"2001:db8::9".parse::<IpAddr>().unwrap()],
        "asia-0"
    );
    let encoded = toml::to_string(&config).expect("serialize config");
    let decoded: Config = toml::from_str(&encoded).expect("read serialized config");
    assert_eq!(
        config.zakura.trace_peer_names,
        decoded.zakura.trace_peer_names
    );
    assert!(Config::default().zakura.trace_peer_names.is_empty());
}

/// Invalid peer addresses fail at the configuration boundary.
#[test]
fn trace_peer_names_reject_invalid_addresses() {
    assert!(toml::from_str::<Config>(
        r#"[zakura]
trace_peer_names = { "not-an-ip" = "us-0" }
"#,
    )
    .is_err());
}

#[test]
fn block_download_score_and_hedge_is_off_by_default_and_rejects_unknown_keys() {
    let _init_guard = zakura_test::init();

    assert!(!Config::default().block_download_score_and_hedge.enabled);
    let config: Config = toml::from_str("").expect("an empty config parses");
    assert!(!config.block_download_score_and_hedge.enabled);

    let config: Config = toml::from_str("[block_download_score_and_hedge]\nenabled = true")
        .expect("the setting parses");
    assert!(config.block_download_score_and_hedge.enabled);
    let roundtrip: Config = toml::from_str(&toml::to_string(&config).expect("config serializes"))
        .expect("serialized config parses");
    assert_eq!(
        roundtrip.block_download_score_and_hedge,
        config.block_download_score_and_hedge
    );

    assert!(
        toml::from_str::<Config>("[block_download_score_and_hedge]\nenabeld = true").is_err(),
        "a misspelled key is rejected"
    );
}

/// The p2p-v2/3 Mainnet defaults, as configs written then spell them out.
const RETIRED_MAINNET_DEFAULTS: [&str; 9] = [
    "1398f62c6d1a457c51ba6a4b5f3dbd2f69fca93216218dc8997e416bd17d93ca@165.22.54.66:8234",
    "fd1724385aa0c75b64fb78cd602fa1d991fdebf76b13c58ed702eac835e9f618@104.131.184.123:8234",
    "9ec67ad6834bc2ca0d659c240e042d3446c37cabcc092b527d459c87d938b4a4@159.65.183.89:8234",
    "bd3dc5d2a3d44c6bf90e364bf446231dbf9737e38a562ccf9e91ea631ea59b22@143.244.184.176:8234",
    "14ab98fa0c4b07d40119e1dbc9f3c36d20c8f226ae5ba4216218a2034f148e57@159.203.38.10:8234",
    "681d21b18644cd82ec13256a97f92bec1fff815683ef6f65dc7c993f098a4fe5@64.227.44.93:8234",
    "058b3f20dc9bef7bb447f94d7663d793cfbc036720f97e52d7f13661b21818e1@161.35.156.226:8234",
    "291323d78eb7186c3fa225ef5e305e95363e0ef06d42dca91bd4ef0254aed1ae@139.59.64.115:8234",
    "85e425233a68697d4be91dd5d542305a8a327cd06d992d53c0913cef2fa75084@168.144.173.250:8234",
];

/// The p2p-v2/3 Testnet defaults.
const RETIRED_TESTNET_DEFAULTS: [&str; 3] = [
    "57ad39fad4f0bca46cf1ea831772a99d5027b372fef2be5a0ea68e1b5bb4da49@167.99.103.111:8234",
    "2bbb907b5d90598ef49f2e637066586b311a64587479be6ed43e8388587fcd2a@164.92.209.78:8234",
    "50999835f48f4a048c0e9042e5332844c9673943d7fab1f7e993bae698c27ea3@206.189.148.0:8234",
];

/// Replaces `entry` as the only entry of a list.
fn replace_one(entry: &str) -> Option<String> {
    retired_seed_replacements(&[entry]).remove(0)
}

/// Each seed's old default entry becomes its current default entry, on both networks,
/// and a current entry is left alone.
#[test]
fn retired_default_entries_map_onto_the_current_defaults() {
    let old = RETIRED_MAINNET_DEFAULTS
        .iter()
        .chain(&RETIRED_TESTNET_DEFAULTS);
    let current = DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS
        .iter()
        .chain(DEFAULT_TESTNET_ZAKURA_BOOTSTRAP_PEERS);

    for (old, current) in old.zip(current) {
        assert_eq!(replace_one(old).as_deref(), Some(*current), "{old}");
        assert_eq!(replace_one(current), None, "{current}");
    }
}

#[test]
fn only_the_version_3_seed_pin_is_migrated() {
    let protocol_4_seed =
        "a5f148b592404c5fcdc27f06919681c1dceddb274336abf5c91e70780471bc12@165.22.54.66:8234";
    assert_eq!(replace_one(protocol_4_seed), None);
}

#[test]
fn replace_retired_seed_node_id_keeps_the_written_address() {
    let (retired, _) = RETIRED_MAINNET_DEFAULTS[0].split_once('@').unwrap();
    let (current, _) = DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS[0]
        .split_once('@')
        .unwrap();

    assert_eq!(
        replace_one(&format!("{retired}@192.0.2.7:9000")),
        Some(format!("{current}@192.0.2.7:9000")),
    );
    assert_eq!(
        replace_one(&format!("{}@192.0.2.7:9000", retired.to_uppercase())),
        Some(format!("{current}@192.0.2.7:9000")),
        "node IDs compare as values, not as text",
    );

    for untouched in [
        format!("{}@192.0.2.7:9000", "ab".repeat(32)),
        retired.to_string(),
        "not-a-node-id@192.0.2.7:9000".to_string(),
    ] {
        assert_eq!(replace_one(&untouched), None, "{untouched}");
    }
}

#[test]
fn replace_retired_seed_node_ids_reports_each_replacement() {
    let other = format!("{}@192.0.2.9:8234", "cd".repeat(32));
    let mut zakura = ZakuraConfig {
        bootstrap_peers: vec![
            RETIRED_MAINNET_DEFAULTS[2].to_string(),
            other.clone(),
            RETIRED_TESTNET_DEFAULTS[1].to_string(),
        ],
        ..ZakuraConfig::default()
    };

    let replaced = zakura.replace_retired_seed_node_ids();

    let expected = vec![
        DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS[2].to_string(),
        other,
        DEFAULT_TESTNET_ZAKURA_BOOTSTRAP_PEERS[1].to_string(),
    ];
    assert_eq!(zakura.bootstrap_peers, expected);
    assert_eq!(
        replaced,
        vec![
            (RETIRED_MAINNET_DEFAULTS[2].to_string(), expected[0].clone()),
            (RETIRED_TESTNET_DEFAULTS[1].to_string(), expected[2].clone()),
        ]
    );
    assert!(
        zakura.replace_retired_seed_node_ids().is_empty(),
        "a second pass finds nothing"
    );
}

/// A generated config spells out the Mainnet defaults, possibly by their retired IDs. On
/// Testnet that list still counts as the implicit default, so the node gets the Testnet
/// seeds. On Mainnet it is kept as written, so the startup replacement reports it.
#[test]
fn retired_mainnet_defaults_follow_the_network() {
    let peers = RETIRED_MAINNET_DEFAULTS
        .iter()
        .map(|entry| format!("'{entry}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let parse = |network: &str| -> Config {
        toml::from_str(&format!(
            "network = '{network}'\n[zakura]\nbootstrap_peers = [{peers}]"
        ))
        .expect("config with retired default seeds parses")
    };

    assert_eq!(
        parse("Testnet").zakura.bootstrap_peers,
        default_testnet_zakura_bootstrap_peers()
    );
    assert_eq!(
        parse("Mainnet").zakura.bootstrap_peers,
        RETIRED_MAINNET_DEFAULTS.map(String::from)
    );
}

/// A list that already names a seed by its current ID keeps the seed's retired entry, so
/// the two never join into one wider bootstrap dial.
#[test]
fn retired_entry_is_kept_when_the_current_id_is_listed() {
    let (retired, _) = RETIRED_MAINNET_DEFAULTS[0].split_once('@').unwrap();
    let (current, _) = DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS[0]
        .split_once('@')
        .unwrap();
    let other_seed = RETIRED_MAINNET_DEFAULTS[1];
    let retired_entry = format!("{retired}@192.0.2.1:8234");
    let current_entry = format!("{current}@192.0.2.2:8234");

    assert_eq!(
        retired_seed_replacements(&[&retired_entry, &current_entry, other_seed]),
        vec![
            None,
            None,
            Some(DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS[1].to_string())
        ],
    );
}

/// Post-quantum (PQ) inputs and outputs activate at the NU8 activation height, so the node
/// refuses a configuration that still sets the removed `pq_activation_height`, on Regtest in
/// both forms, next to the Regtest `params` table, and on a configured Testnet, with an
/// error that names the NU8 setting.
#[test]
fn removed_pq_activation_height_is_refused() {
    for source in [
        "network = { params = { pq_activation_height = 10, \
         activation_heights = { \"NU8\" = 1 } } }",
        "network = 'Regtest'\n[testnet_parameters]\npq_activation_height = 10\n\
         [testnet_parameters.activation_heights]\n\"NU8\" = 1",
        "network = { pq_activation_height = 10, \
         params = { activation_heights = { \"NU8\" = 1 } } }",
        "network = { network_name = 'PqTestnet', pq_activation_height = 10, \
         activation_heights = { \"NU8\" = 1 } }",
    ] {
        let error = toml::from_str::<Config>(source).unwrap_err().to_string();
        assert!(
            error.contains("`pq_activation_height` was removed")
                && error.contains("set `activation_heights.NU8` instead"),
            "{source}: {error}"
        );
    }

    // NU8 is the only activation setting. It survives being written back out and read
    // again, so a node that rewrites its own configuration stays on the same rules.
    for source in [
        "network = { params = { activation_heights = { \"NU8\" = 1 } } }",
        "network = 'Regtest'\n[testnet_parameters.activation_heights]\n\"NU8\" = 1",
    ] {
        let config = toml::from_str::<Config>(source).unwrap();
        let nu8 = zakura_chain::parameters::NetworkUpgrade::Nu8;
        assert_eq!(nu8.activation_height(&config.network), Some(Height(1)));
        let serialized = toml::to_string(&config).unwrap();
        assert!(!serialized.contains("pq_activation_height"), "{serialized}");
        let restored: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(nu8.activation_height(&restored.network), Some(Height(1)));
    }
}

/// An isolated fork may spend coinbase to transparent outputs, and keeps that rule
/// across a config round trip. A fork that keeps the public Testnet magic may not.
#[test]
fn unshielded_coinbase_spends_need_a_private_magic() {
    let _init_guard = zakura_test::init();

    let fork = |magic: &str| {
        toml::from_str::<Config>(&format!(
            "initial_testnet_peers = []\n\
             network = {{ network_name = \"Nu8Fork\", {magic}checkpoints = true, \
             allow_unshielded_coinbase_spends = true }}"
        ))
    };

    let config = fork("network_magic = [110, 117, 56, 1], ").expect("a private fork parses");
    assert!(config.network.should_allow_unshielded_coinbase_spends());
    let reloaded: Config = toml::from_str(&toml::to_string(&config).expect("config serializes"))
        .expect("serialized config reloads");
    assert_eq!(reloaded.network, config.network);

    for magic in ["", "network_magic = [250, 26, 249, 191], "] {
        let error = fork(magic).expect_err("the public Testnet magic is refused");
        assert!(
            error.to_string().contains("network_magic of its own"),
            "{error}"
        );
    }
}

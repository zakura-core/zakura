//! Integration tests for layered configuration loading.
//!
//! Verifies layered configuration (defaults, TOML file, env) and
//! `ZAKURA_`-prefixed environment variable mappings used in Docker or
//! other environments.

#![allow(clippy::unwrap_in_result)]

use std::{env, fs, io::Write, path::PathBuf, sync::Mutex};

use tempfile::{Builder, TempDir};
use zakura_chain::{block::Height, parameters::NetworkUpgrade};
use zakura_network::zakura::{DEFAULT_ZAKURA_LISTEN_ADDR, DEFAULT_ZAKURA_MAX_CONNS_PER_IP};
use zakurad::components::{
    tracing::{Config as TracingConfig, InnerConfig as TracingInnerConfig, ProgressConfig},
    zcashd_compat::ConfigZcashdBinarySource,
};
use zakurad::config::ZakuradConfig;

// Prefixes used for environment variables mapped to config values in tests.
const CONFIG_ENV_PREFIXES: [&str; 2] = ["ZEBRA_", "ZAKURA_"];

// Global mutex to ensure tests run sequentially to avoid env var races
static TEST_MUTEX: Mutex<()> = Mutex::new(());

/// Helper to isolate and manage config environment variables in tests.
struct EnvGuard {
    _guard: std::sync::MutexGuard<'static, ()>,
    original_vars: Vec<(String, String)>,
}

impl EnvGuard {
    /// Acquire the global lock and clear all config env vars, saving originals.
    fn new() -> Self {
        // If a test panics, the mutex guard is dropped, but the mutex remains poisoned.
        // We can recover from the poison error and get the lock, because we're going
        // to overwrite the environment variables anyway.
        let guard = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());

        let original_vars: Vec<(String, String)> = env::vars()
            .filter(|(key, _val)| {
                CONFIG_ENV_PREFIXES
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
            })
            .collect();

        for (key, _) in &original_vars {
            env::remove_var(key);
        }

        Self {
            _guard: guard,
            original_vars,
        }
    }

    /// Set a config environment variable for this test.
    fn set_var(&self, key: &str, value: &str) {
        env::set_var(key, value);
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        // Clear any config env vars set during the test.
        let current_vars: Vec<String> = env::vars()
            .filter(|(key, _)| {
                CONFIG_ENV_PREFIXES
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
            })
            .map(|(key, _)| key)
            .collect();
        for key in current_vars {
            env::remove_var(&key);
        }

        // Restore originals
        for (key, value) in &self.original_vars {
            env::set_var(key, value);
        }
    }
}

// --- Defaults and file loading ---

#[test]
fn config_load_defaults() {
    let _env = EnvGuard::new();

    let config = ZakuradConfig::load(None).expect("Should load default config");

    assert_eq!(config.network.network.to_string(), "Mainnet");
    assert_eq!(
        config.network.zakura.listen_addr,
        Some(DEFAULT_ZAKURA_LISTEN_ADDR)
    );
    assert_eq!(
        config.network.zakura.max_connections_per_ip,
        DEFAULT_ZAKURA_MAX_CONNS_PER_IP
    );
    assert_eq!(config.rpc.listen_addr, None); // RPC disabled by default
    assert_eq!(config.metrics.endpoint_addr, None); // Metrics disabled by default
    assert!(!config.network.expose_peer_addresses); // Peer addresses redacted by default
}

#[test]
fn legacy_progress_bar_is_accepted_without_redirecting_logs() {
    let _env = EnvGuard::new();
    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("legacy_progress.toml");

    for mode in ["summary", "detailed"] {
        fs::write(
            &config_path,
            format!("[tracing]\nprogress_bar = {mode:?}\n"),
        )
        .expect("write legacy config");

        let config = ZakuradConfig::load(Some(config_path.clone()))
            .expect("legacy progress settings remain valid");

        assert!(config.tracing.log_file.is_none());
        let serialized = toml::to_string(&config).expect("serialize config");
        assert!(!serialized.contains("progress_bar"));
    }
}

#[test]
fn legacy_use_journald_is_accepted_and_not_serialized() {
    let _env = EnvGuard::new();
    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("legacy_journald.toml");
    fs::write(&config_path, "[tracing]\nuse_journald = true\n").expect("write legacy config");

    let config =
        ZakuradConfig::load(Some(config_path)).expect("legacy journald setting remains valid");

    let serialized = toml::to_string(&config).expect("serialize config");
    assert!(!serialized.contains("use_journald"));
}

#[test]
fn legacy_opentelemetry_settings_are_accepted_and_not_serialized() {
    let _env = EnvGuard::new();
    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("legacy_opentelemetry.toml");
    fs::write(
        &config_path,
        "[tracing]\n\
         opentelemetry_endpoint = \"http://localhost:4318\"\n\
         opentelemetry_service_name = \"zakura\"\n\
         opentelemetry_sample_percent = 10\n",
    )
    .expect("write legacy config");

    let config =
        ZakuradConfig::load(Some(config_path)).expect("legacy OpenTelemetry settings remain valid");

    let serialized = toml::to_string(&config).expect("serialize config");
    assert!(!serialized.contains("opentelemetry"));
}

#[test]
fn legacy_progress_bar_preserves_explicit_log_file() {
    let log_file = PathBuf::from("custom-zakura.log");
    let tracing_config = TracingConfig::from(TracingInnerConfig {
        progress_bar: Some(ProgressConfig::Summary),
        log_file: Some(log_file.clone()),
        ..TracingInnerConfig::default()
    });

    assert_eq!(tracing_config.log_file.as_ref(), Some(&log_file));
    let serialized = toml::to_string(&tracing_config).expect("serialize config");
    assert!(!serialized.contains("progress_bar"));
    let reloaded: TracingConfig = toml::from_str(&serialized).expect("reload config");
    assert_eq!(reloaded.log_file.as_ref(), Some(&log_file));
}

#[test]
fn config_load_from_file() {
    let _env = EnvGuard::new();

    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("test_config.toml");

    let test_config = r#"
[network]
network = "Testnet"
expose_peer_addresses = true

[rpc]
listen_addr = "127.0.0.1:8232"

[metrics]
endpoint_addr = "127.0.0.1:9999"
"#;

    fs::write(&config_path, test_config).expect("write test config");

    let config = ZakuradConfig::load(Some(config_path)).expect("load config from file");

    assert_eq!(config.network.network.to_string(), "Testnet");
    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:8232"
    );
    assert_eq!(
        config.metrics.endpoint_addr.unwrap().to_string(),
        "127.0.0.1:9999"
    );
    assert!(config.network.expose_peer_addresses);
}

/// The NU6.3 activation height must be configurable from a zakurad config
/// file. The serde key contains a dot ("NU6.3"), so the TOML key must be
/// quoted — this pins the exact spelling an operator has to write.
#[test]
fn config_loads_quoted_nu6_3_activation_height() {
    let _env = EnvGuard::new();

    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("nu6_3_config.toml");

    let test_config = r#"
[network]
network = "Regtest"

[network.testnet_parameters.activation_heights]
"NU6.3" = 23
"#;

    fs::write(&config_path, test_config).expect("write test config");

    let config = ZakuradConfig::load(Some(config_path)).expect("load NU6.3 config from file");

    assert_eq!(
        NetworkUpgrade::Nu6_3.activation_height(&config.network.network),
        Some(Height(23)),
        "the exact dotted TOML key must configure the requested NU6.3 height"
    );
}

#[test]
fn config_nonexistent_file_errors() {
    let _env = EnvGuard::new();

    let nonexistent_path = PathBuf::from("/this/path/does/not/exist.toml");
    ZakuradConfig::load(Some(nonexistent_path)).expect_err("Should fail to load nonexistent file");
}

// --- Environment variable precedence ---

#[test]
fn config_env_override_defaults() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_NETWORK__NETWORK", "Testnet");
    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "127.0.0.1:8232");

    let config = ZakuradConfig::load(None).expect("load config with env vars");

    assert_eq!(config.network.network.to_string(), "Testnet");
    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:8232"
    );
}

#[test]
fn config_zakura_env_overrides_legacy_zebra_env() {
    let env = EnvGuard::new();

    env.set_var("ZEBRA_RPC__LISTEN_ADDR", "127.0.0.1:18231");
    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "127.0.0.1:18232");

    let config = ZakuradConfig::load(None).expect("load config with both env prefixes");

    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:18232"
    );
}

#[test]
fn config_env_override_file() {
    let env = EnvGuard::new();

    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("test_config.toml");

    let test_config = r#"
[network]
network = "Mainnet"

[rpc]
listen_addr = "127.0.0.1:8233"
"#;

    fs::write(&config_path, test_config).expect("write test config");

    env.set_var("ZAKURA_NETWORK__NETWORK", "Testnet");
    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "127.0.0.1:8232");

    let config = ZakuradConfig::load(Some(config_path)).expect("load config");

    assert_eq!(config.network.network.to_string(), "Testnet");
    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:8232"
    );
}

#[test]
fn config_invalid_toml_errors() {
    let _env = EnvGuard::new();

    let temp_dir = TempDir::new().expect("create temp dir");
    let config_path = temp_dir.path().join("invalid_config.toml");

    let invalid_config = r#"
[network
network = "Testnet"
"#;

    fs::write(&config_path, invalid_config).expect("write invalid config");

    ZakuradConfig::load(Some(config_path)).expect_err("Should fail to load invalid TOML");
}

#[test]
fn config_invalid_env_values_error() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "invalid_address");

    ZakuradConfig::load(None).expect_err("Should fail with invalid RPC listen address");
}

#[test]
fn config_nested_env_vars() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_TRACING__FILTER", "debug");

    let config = ZakuradConfig::load(None).expect("load config with nested env vars");

    assert_eq!(config.tracing.filter.as_deref(), Some("debug"));
}

#[test]
fn config_zcashd_compat_source_and_path_env() {
    let env = EnvGuard::new();
    env.set_var("ZAKURA_ZCASHD_COMPAT__ZCASHD_SOURCE", "path");
    env.set_var("ZAKURA_ZCASHD_COMPAT__ZCASHD_PATH", "/usr/local/bin/zcashd");

    let config = ZakuradConfig::load(None).expect("load config with zcashd compat env vars");
    assert_eq!(
        config.zcashd_compat.zcashd_source,
        ConfigZcashdBinarySource::Path
    );
    assert_eq!(
        config.zcashd_compat.zcashd_path,
        Some(PathBuf::from("/usr/local/bin/zcashd"))
    );
}

#[test]
fn config_zcashd_compat_embedded_source_env() {
    let env = EnvGuard::new();
    env.set_var("ZAKURA_ZCASHD_COMPAT__ZCASHD_SOURCE", "embedded");

    let config = ZakuradConfig::load(None).expect("load config with embedded source");
    assert_eq!(
        config.zcashd_compat.zcashd_source,
        ConfigZcashdBinarySource::Embedded
    );
}

// --- Specific env mappings used in Docker examples ---

#[test]
fn config_zakura_network_network_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_NETWORK__NETWORK", "Testnet");

    let config = ZakuradConfig::load(None).expect("load config with ZAKURA_NETWORK__NETWORK");
    assert_eq!(config.network.network.to_string(), "Testnet");
}

#[test]
fn config_zakura_rpc_listen_addr_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "127.0.0.1:18232");

    let config = ZakuradConfig::load(None).expect("load config with ZAKURA_RPC__LISTEN_ADDR");
    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:18232"
    );
    assert_eq!(config.rpc.cookie_file_name, ".cookie");
}

#[test]
fn config_zakura_state_cache_dir_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_STATE__CACHE_DIR", "/test/cache");

    let config = ZakuradConfig::load(None).expect("load config with ZAKURA_STATE__CACHE_DIR");
    assert_eq!(config.state.cache_dir, PathBuf::from("/test/cache"));
}

#[test]
fn config_zakura_metrics_endpoint_addr_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_METRICS__ENDPOINT_ADDR", "0.0.0.0:9999");

    let config = ZakuradConfig::load(None).expect("load config with ZAKURA_METRICS__ENDPOINT_ADDR");
    assert_eq!(
        config.metrics.endpoint_addr.unwrap().to_string(),
        "0.0.0.0:9999"
    );
}

#[test]
fn config_zakura_network_expose_peer_addresses_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_NETWORK__EXPOSE_PEER_ADDRESSES", "true");

    let config =
        ZakuradConfig::load(None).expect("load config with ZAKURA_NETWORK__EXPOSE_PEER_ADDRESSES");
    assert!(config.network.expose_peer_addresses);
}

#[test]
fn config_zakura_network_tcp_warmup_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_NETWORK__TCP_WARMUP__ENABLED", "true");
    env.set_var("ZAKURA_NETWORK__TCP_WARMUP__PEER_COOLDOWN", "6h");
    env.set_var("ZAKURA_NETWORK__TCP_WARMUP__MAX_CONCURRENT", "4");

    let config = ZakuradConfig::load(None).expect("load config with TCP warm-up overrides");
    let warmup = &config.network.tcp_warmup;
    assert!(warmup.enabled);
    assert_eq!(
        warmup.peer_cooldown,
        std::time::Duration::from_secs(6 * 60 * 60)
    );
    assert_eq!(warmup.max_concurrent, 4);

    env.set_var("ZAKURA_NETWORK__TCP_WARMUP__MAX_CHUNK_BYTES", "2097145");
    ZakuradConfig::load(None).expect_err("reject padding over the message limit");
}

#[test]
fn config_tcp_warmup_keeps_legacy_defaults_for_a_single_ping_size() {
    let _env = EnvGuard::new();
    let temp_dir = TempDir::new().expect("create temp dir");
    let path = temp_dir.path().join("warmup.toml");

    for (settings, first, max) in [
        ("max_chunk_bytes = 500000", 14_000, 500_000),
        ("first_chunk_bytes = 1800000", 1_800_000, 2_097_144),
        ("enabled = true", 800_000, 1_600_000),
        (
            "first_chunk_bytes = 1000\nmax_chunk_bytes = 3000",
            1000,
            3000,
        ),
    ] {
        fs::write(&path, format!("[network.tcp_warmup]\n{settings}\n"))
            .expect("write warm-up config");
        let warmup = ZakuradConfig::load(Some(path.clone()))
            .expect("load warm-up config")
            .network
            .tcp_warmup;
        assert_eq!(
            (warmup.first_chunk_bytes, warmup.max_chunk_bytes),
            (first, max)
        );
    }

    fs::write(
        &path,
        "[network.tcp_warmup]\nfirst_chunk_bytes = 2000\nmax_chunk_bytes = 1000\n",
    )
    .expect("write an invalid warm-up config");
    let error = ZakuradConfig::load(Some(path)).expect_err("reject an invalid size range");
    assert!(error
        .to_string()
        .contains("first_chunk_bytes must not exceed max_chunk_bytes"));
}

#[test]
fn config_zakura_tracing_log_file_env() {
    let env = EnvGuard::new();

    env.set_var("ZAKURA_TRACING__LOG_FILE", "/test/zakura.log");

    let config = ZakuradConfig::load(None).expect("load config with ZAKURA_TRACING__LOG_FILE");
    assert_eq!(
        config.tracing.log_file.as_ref().unwrap(),
        &PathBuf::from("/test/zakura.log")
    );
}

#[test]
fn config_legacy_zebra_env_is_supported() {
    let env = EnvGuard::new();

    env.set_var("ZEBRA_RPC__LISTEN_ADDR", "127.0.0.1:18232");

    let config = ZakuradConfig::load(None).expect("load config with legacy ZEBRA_ env var");
    assert_eq!(
        config.rpc.listen_addr.unwrap().to_string(),
        "127.0.0.1:18232"
    );
}

#[test]
fn config_zakura_mining_miner_address_from_toml() {
    let _env = EnvGuard::new();

    let miner_address = "u1cymdny2u2vllkx7t5jnelp0kde0dgnwu0jzmggzguxvxj6fe7gpuqehywejndlrjwgk9snr6g69azs8jfet78s9zy60uepx6tltk7ee57jlax49dezkhkgvjy2puuue6dvaevt53nah7t2cc2k4p0h0jxmlu9sx58m2xdm5f9sy2n89jdf8llflvtml2ll43e334avu2fwytuna404a";
    let toml_string = format!(
        r#"[network]
        network = "Testnet"
        
        [mining]
        miner_address = "{miner_address}""#,
    );

    let mut file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .expect("create temp file");
    file.write_all(toml_string.as_bytes())
        .expect("write temp file");

    let config = ZakuradConfig::load(Some(file.path().to_path_buf()))
        .expect("load config with miner_address");

    assert_eq!(
        config.mining.miner_address.as_ref().unwrap().to_string(),
        miner_address
    );
}

// --- Sensitive env deny-list behaviour ---

#[test]
fn config_env_unknown_non_sensitive_key_errors() {
    let env = EnvGuard::new();

    // Unknown field without sensitive suffix should cause an error
    env.set_var("ZAKURA_MINING__FOO", "bar");

    ZakuradConfig::load(None)
        .expect_err("Unknown non-sensitive env key should error (deny_unknown_fields)");
}

#[test]
fn config_env_unknown_sensitive_key_errors() {
    let env = EnvGuard::new();

    // Unknown field with sensitive suffix should cause an error
    env.set_var("ZAKURA_MINING__TOKEN", "secret-token");

    let result = ZakuradConfig::load(None);
    assert!(result.is_err(), "Sensitive env key should cause an error");
    let msg = result.unwrap_err().to_string();
    assert!(msg.contains("sensitive key"), "error message: {}", msg);
}

#[test]
fn config_preserves_legacy_scalar_conversions() {
    let env = EnvGuard::new();
    for (value, expected) in [
        ("TRUE", true),
        ("yes", true),
        ("ON", true),
        ("2.5", true),
        ("false", false),
        ("off", false),
        ("NO", false),
        ("0", false),
    ] {
        env.set_var("ZAKURA_TRACING__USE_COLOR", value);
        let config = ZakuradConfig::load(None).expect("load legacy boolean");
        assert_eq!(config.tracing.use_color, expected, "{value}");
    }
    for (value, expected) in [("23", 23), ("23.5", 24), ("-2.5", 0), ("yes", 1)] {
        env.set_var("ZAKURA_TRACING__BUFFER_LIMIT", value);
        let config = ZakuradConfig::load(None).expect("load legacy integer");
        assert_eq!(config.tracing.buffer_limit, expected, "{value}");
    }
    for (value, expected) in [("123", "123"), ("TRUE", "true"), ("1.0", "1")] {
        env.set_var("ZAKURA_RPC__COOKIE_FILE_NAME", value);
        let config = ZakuradConfig::load(None).expect("load legacy string");
        assert_eq!(config.rpc.cookie_file_name, expected);
    }
}

#[test]
fn config_preserves_file_scalar_conversions_and_bom() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(&path, "\u{feff}[tracing]\nuse_color = \"yes\"\nbuffer_limit = \"23\"\n[rpc]\ncookie_file_name = 123\n")
        .expect("write config");
    let config = ZakuradConfig::load(Some(path)).expect("load legacy file");
    assert!(config.tracing.use_color);
    assert_eq!(config.tracing.buffer_limit, 23);
    assert_eq!(config.rpc.cookie_file_name, "123");
}

/// A v1.8.5 generated config sets `advert_delay_max`. Overriding the delay through the
/// environment's new name must apply instead of failing as a duplicate field.
#[test]
fn config_env_advert_delay_overrides_previous_file_name() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        "[network]\nadvert_delay_min = \"0s\"\nadvert_delay_max = \"0s\"\n",
    )
    .expect("write config");
    env.set_var("ZAKURA_NETWORK__ADVERT_DELAY", "250ms");
    let config = ZakuradConfig::load(Some(path)).expect("load merged config");
    assert_eq!(
        config.network.advert_delay,
        std::time::Duration::from_millis(250)
    );
}

/// The settings the loader knows by a previous name, as `(section, previous, current)`, followed
/// by two different values that are each valid and differ from the defaults.
const RENAMED_SETTINGS: [(&str, &str, &str, &str, &str); 7] = [
    ("network", "enable_p2p_v2", "v2_p2p", "true", "false"),
    (
        "network",
        "new_peer_interval",
        "crawl_new_peer_interval",
        "20s",
        "30s",
    ),
    (
        "network",
        "advert_window_min",
        "advert_window_full_block",
        "3",
        "5",
    ),
    (
        "network",
        "advert_window_max",
        "advert_window_small_block",
        "70",
        "80",
    ),
    (
        "network",
        "advert_delay_max",
        "advert_delay",
        "200ms",
        "400ms",
    ),
    (
        "sync",
        "max_concurrent_block_requests",
        "download_concurrency_limit",
        "7",
        "9",
    ),
    (
        "sync",
        "lookahead_limit",
        "checkpoint_verify_concurrency_limit",
        "300",
        "500",
    ),
];

/// Returns the environment variable that sets `section.name` under `prefix`.
fn env_name(prefix: &str, section: &str, name: &str) -> String {
    format!("{prefix}_{section}__{name}").to_uppercase()
}

/// Writes `value` as a TOML integer or boolean when it parses as one, otherwise as a string.
fn toml_value(value: &str) -> String {
    if value.parse::<i64>().is_ok() || value.parse::<bool>().is_ok() {
        value.to_owned()
    } else {
        format!("\"{value}\"")
    }
}

/// A higher-precedence source replaces a renamed setting from every lower-precedence source,
/// whichever name each source uses, and the replaced value is never parsed.
#[test]
fn config_renamed_settings_follow_source_precedence() {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    let mut cases = 0;
    let mut failures = Vec::new();

    for (section, previous, current, lower_value, higher_value) in RENAMED_SETTINGS {
        for (lower_name, higher_name) in [
            (previous, current),
            (current, previous),
            (previous, previous),
            (current, current),
        ] {
            for lower_value in [lower_value, "not-a-value"] {
                for (lower_prefix, higher_prefix) in
                    [(None, "ZEBRA"), (None, "ZAKURA"), (Some("ZEBRA"), "ZAKURA")]
                {
                    cases += 1;
                    let lower_source = lower_prefix.unwrap_or("file");
                    let case = format!(
                        "{lower_source} {section}.{lower_name} = {lower_value:?}, \
                         {higher_prefix} {section}.{higher_name} = {higher_value:?}"
                    );
                    let env = EnvGuard::new();
                    env.set_var(&env_name(higher_prefix, section, higher_name), higher_value);
                    let expected = ZakuradConfig::load(None)
                        .unwrap_or_else(|error| panic!("{case}: load the higher source: {error}"));

                    let config_path = if let Some(lower_prefix) = lower_prefix {
                        env.set_var(&env_name(lower_prefix, section, lower_name), lower_value);
                        None
                    } else {
                        let file =
                            format!("[{section}]\n{lower_name} = {}\n", toml_value(lower_value));
                        fs::write(&path, file).expect("write config");
                        Some(path.clone())
                    };
                    match ZakuradConfig::load(config_path) {
                        Ok(config) if config == expected => {}
                        Ok(_) => failures.push(format!("{case}: the higher source did not win")),
                        Err(error) => failures.push(format!("{case}: {error}")),
                    }
                }
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{} of {cases} cases failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A source that sets both names of a renamed setting is handled as before: both names of a
/// serde alias are a duplicate field, and `advert_delay` wins over `advert_delay_max`.
#[test]
fn config_renamed_settings_keep_same_source_rules() {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");

    for (section, previous, current, value, other_value) in RENAMED_SETTINGS {
        if current == "advert_delay" {
            continue;
        }
        let env = EnvGuard::new();
        let file = format!(
            "[{section}]\n{previous} = {}\n{current} = {}\n",
            toml_value(value),
            toml_value(other_value)
        );
        fs::write(&path, file).expect("write config");
        let error = ZakuradConfig::load(Some(path.clone()))
            .expect_err("reject both names in one file")
            .to_string();
        assert!(
            error.contains("duplicate field"),
            "{section}.{current}: {error}"
        );

        env.set_var(&env_name("ZAKURA", section, previous), value);
        env.set_var(&env_name("ZAKURA", section, current), other_value);
        let error = ZakuradConfig::load(None)
            .expect_err("reject both names in one environment prefix")
            .to_string();
        assert!(
            error.contains("duplicate field"),
            "{section}.{current}: {error}"
        );
    }

    let env = EnvGuard::new();
    fs::write(
        &path,
        "[network]\nadvert_delay = \"250ms\"\nadvert_delay_max = \"10s\"\n",
    )
    .expect("write config");
    let config = ZakuradConfig::load(Some(path.clone())).expect("load both delay names");
    assert_eq!(
        config.network.advert_delay,
        std::time::Duration::from_millis(250)
    );
    fs::write(
        &path,
        "[network]\nadvert_delay = \"250ms\"\nadvert_delay_max = \"bad\"\n",
    )
    .expect("write config");
    ZakuradConfig::load(Some(path)).expect_err("reject an invalid advert_delay_max");

    env.set_var("ZAKURA_NETWORK__ADVERT_DELAY", "250ms");
    env.set_var("ZAKURA_NETWORK__ADVERT_DELAY_MAX", "10s");
    let config = ZakuradConfig::load(None).expect("load both delay names from one prefix");
    assert_eq!(
        config.network.advert_delay,
        std::time::Duration::from_millis(250)
    );
}

/// Renamed settings are matched by their whole key: a nested key with the same last name removes
/// nothing, quoted and dotted spellings of a renamed key count, and `p2p_stack`, which replaces
/// two deprecated settings, still can't be combined with them across sources.
#[test]
fn config_renamed_settings_match_whole_keys() {
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");

    {
        let env = EnvGuard::new();
        fs::write(&path, "[network]\nadvert_delay_max = \"200ms\"\n").expect("write config");
        env.set_var("ZAKURA_NETWORK__ZAKURA__TX_RELAY__ADVERT_DELAY", "0s");
        let config = ZakuradConfig::load(Some(path.clone())).expect("load nested advert_delay");
        assert_eq!(
            config.network.advert_delay,
            std::time::Duration::from_millis(200)
        );
        assert_eq!(
            config.network.zakura.tx_relay.advert_delay,
            std::time::Duration::ZERO
        );
    }

    {
        let env = EnvGuard::new();
        fs::write(&path, "\"network.new_peer_interval\" = \"20s\"\n").expect("write config");
        env.set_var("ZAKURA_NETWORK.CRAWL_NEW_PEER_INTERVAL", "30s");
        let config = ZakuradConfig::load(Some(path.clone())).expect("load dotted keys");
        assert_eq!(
            config.network.crawl_new_peer_interval,
            std::time::Duration::from_secs(30)
        );
    }

    let env = EnvGuard::new();
    fs::write(&path, "[network]\nv2_p2p = false\n").expect("write config");
    env.set_var("ZAKURA_NETWORK__P2P_STACK", "dual");
    let error = ZakuradConfig::load(Some(path))
        .expect_err("reject p2p_stack with a deprecated stack setting")
        .to_string();
    assert!(error.contains("p2p_stack"), "{error}");
}

#[test]
fn config_env_preserves_file_siblings() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        "[rpc]\nlisten_addr = \"127.0.0.1:8232\"\ncookie_file_name = \"custom-cookie\"\n",
    )
    .expect("write config");
    env.set_var("ZAKURA_RPC__ENABLE_COOKIE_AUTH", "false");
    let config = ZakuradConfig::load(Some(path)).expect("load merged config");
    assert_eq!(config.rpc.listen_addr.unwrap().port(), 8232);
    assert_eq!(config.rpc.cookie_file_name, "custom-cookie");
    assert!(!config.rpc.enable_cookie_auth);
}

#[test]
fn config_loads_path_without_extension() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(&path, "[tracing]\nuse_color = false\n").expect("write config");
    let config = ZakuradConfig::load(Some(path.with_extension("")))
        .expect("load config with inferred TOML extension");
    assert!(!config.tracing.use_color);
}

#[test]
fn config_rejects_negative_integer_and_narrow_overflow() {
    let env = EnvGuard::new();
    env.set_var("ZAKURA_TRACING__BUFFER_LIMIT", "-1");
    assert!(ZakuradConfig::load(None).is_err());
    env.set_var("ZAKURA_TRACING__BUFFER_LIMIT", "23");
    env.set_var("ZAKURA_TRACING__OPENTELEMETRY_SAMPLE_PERCENT", "256");
    assert!(ZakuradConfig::load(None).is_err());
}

#[test]
fn config_env_array_index_and_dotted_path_override_file() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        "[network]\ninitial_mainnet_peers = [\"first.example:8233\", \"last.example:8233\"]\n",
    )
    .expect("write config");
    env.set_var(
        "ZAKURA_NETWORK__INITIAL_MAINNET_PEERS[-1]",
        "changed.example:8233",
    );
    env.set_var("ZAKURA_RPC.COOKIE_FILE_NAME", "dotted-cookie");
    let config = ZakuradConfig::load(Some(path)).expect("load indexed environment override");
    assert_eq!(
        config
            .network
            .initial_mainnet_peers
            .into_iter()
            .collect::<Vec<_>>(),
        ["first.example:8233", "changed.example:8233"]
    );
    assert_eq!(config.rpc.cookie_file_name, "dotted-cookie");
}

#[test]
fn config_generated_file_roundtrip() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("generated.toml");
    let expected = ZakuradConfig::default();
    fs::write(&path, toml::to_string(&expected).expect("serialize config")).expect("write config");
    assert_eq!(
        ZakuradConfig::load(Some(path)).expect("reload config"),
        expected
    );
}

#[test]
fn config_rejects_sections_written_as_arrays() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(&path, "rpc = []\n").expect("write config");
    let error = ZakuradConfig::load(Some(path))
        .expect_err("reject a section written as an array")
        .to_string();
    assert!(error.contains("rpc"), "{error}");
    assert!(error.contains("sequence"), "{error}");
}

#[test]
fn config_invalid_values_report_the_field_path() {
    let env = EnvGuard::new();
    env.set_var("ZAKURA_RPC__LISTEN_ADDR", "invalid-address");
    let error = ZakuradConfig::load(None)
        .expect_err("reject invalid address")
        .to_string();
    assert!(error.contains("rpc"), "{error}");
    assert!(error.contains("listen_addr"), "{error}");
}

#[test]
fn config_preserves_top_level_dotted_file_keys() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(
        &path,
        "\"rpc.listen_addr\" = \"127.0.0.1:8232\"\n[rpc]\ncookie_file_name = \"custom-cookie\"\n",
    )
    .expect("write config");
    let config = ZakuradConfig::load(Some(path)).expect("load dotted file key");
    assert_eq!(config.rpc.listen_addr.unwrap().port(), 8232);
    assert_eq!(config.rpc.cookie_file_name, "custom-cookie");
}

#[test]
fn config_preserves_legacy_enum_acceptance() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("config.toml");
    fs::write(&path, "[tracing.progress_bar]\nsummary = 123\n").expect("write config");
    let config = ZakuradConfig::load(Some(path.clone())).expect("load unit enum table");
    assert_eq!(config.tracing.progress_bar, Some(ProgressConfig::Summary));
    for text in [
        "[tracing]\nprogress_bar = \"typo\"\n",
        "[tracing.progress_bar]\nsummary = 123\ndetailed = 123\n",
    ] {
        fs::write(&path, text).expect("write invalid config");
        assert!(ZakuradConfig::load(Some(path.clone())).is_err());
    }
}

#[test]
fn config_env_preserves_os_path_strings() {
    let env = EnvGuard::new();
    for value in [
        "",
        "C:\\Users\\Alice\\Node",
        "\\\\server\\share\\zakura",
        "C:\\数据\\zakura",
        "/home/alice/résumé/東京",
        "~/zakura",
        "$HOME/zakura",
        "%APPDATA%\\zakura",
        "\"C:\\Program Files\\zakura\"",
        " /var/lib/zakura \r\n",
    ] {
        env.set_var("ZAKURA_STATE__CACHE_DIR", value);
        let config = ZakuradConfig::load(None).expect("load literal environment path");
        assert_eq!(config.state.cache_dir, PathBuf::from(value), "{value:?}");
    }
}

#[test]
fn config_env_preserves_field_casing() {
    let env = EnvGuard::new();
    for key in [
        "ZAKURA_NETWORK__NETWORK",
        "ZAKURA_network__network",
        "ZAKURA_NetWork__NetWork",
        "ZAKURA_NETWORK__NETWORK",
    ] {
        env.set_var(key, "Testnet");
        let config = ZakuradConfig::load(None).expect("lowercase environment field names");
        assert_eq!(config.network.network.to_string(), "Testnet", "{key}");
        env::remove_var(key);
    }
    // Unix permits distinct names that differ only in case. Windows does not.
    #[cfg(unix)]
    for key in ["zakura_NETWORK__NETWORK", "Zakura_NETWORK__NETWORK"] {
        env.set_var(key, "Testnet");
        let config = ZakuradConfig::load(None).expect("ignore nonmatching prefix case");
        env::remove_var(key);
        assert_eq!(config.network.network.to_string(), "Mainnet", "{key}");
    }
}

#[test]
fn config_env_rejects_shell_quotes_whitespace_and_lists() {
    let env = EnvGuard::new();
    for (key, value) in [
        ("ZAKURA_TRACING__USE_COLOR", ""),
        ("ZAKURA_TRACING__USE_COLOR", " true"),
        ("ZAKURA_TRACING__USE_COLOR", "true\r\n"),
        ("ZAKURA_TRACING__USE_COLOR", "\"true\""),
        ("ZAKURA_RPC__LISTEN_ADDR", ""),
        ("ZAKURA_RPC__LISTEN_ADDR", "\"127.0.0.1:8232\""),
        (
            "ZAKURA_NETWORK__INITIAL_MAINNET_PEERS",
            "first.example:8233,second.example:8233",
        ),
    ] {
        env.set_var(key, value);
        let result = ZakuradConfig::load(None);
        env::remove_var(key);
        assert!(result.is_err(), "{key}={value:?}");
    }
}

#[test]
fn config_preserves_directory_path_extension_lookup() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    fs::create_dir(dir.path().join("node")).expect("create config-name directory");
    fs::write(
        dir.path().join("node.toml"),
        "[tracing]\nuse_color = false\n",
    )
    .expect("write sibling config");
    for name in ["node", "node/", "node/."] {
        let config = ZakuradConfig::load(Some(dir.path().join(name)))
            .expect("infer extension using the path's file name");
        assert!(!config.tracing.use_color, "{name}");
    }
}

#[cfg(any(unix, windows))]
#[test]
fn config_env_handles_non_unicode_os_strings() {
    use std::{
        ffi::OsString,
        process::{Command, Stdio},
        time::Duration,
    };
    use zakura_test::command::CommandExt;

    const CHILD_MODE: &str = "CONFIG_OS_STRING_TEST_CHILD";
    if let Ok(mode) = env::var(CHILD_MODE) {
        let result = ZakuradConfig::load(None);
        if mode == "invalid-value" {
            let error = result.expect_err("reject a non-Unicode config value");
            let message = error.to_string();
            assert!(
                message.contains("ZAKURA_RPC__COOKIE_FILE_NAME"),
                "{message}"
            );
            assert!(message.contains("non-Unicode"), "{message}");
        } else {
            result.expect("ignore unrelated or non-Unicode environment names");
        }
        return;
    }

    let _env = EnvGuard::new();
    // Use a child process so invalid OS strings cannot poison other tests or
    // the parent's Unicode-only environment guard.
    #[cfg(unix)]
    let invalid = {
        use std::os::unix::ffi::OsStringExt;
        OsString::from_vec(vec![0xff])
    };
    #[cfg(windows)]
    let invalid = {
        use std::os::windows::ffi::OsStringExt;
        OsString::from_wide(&[0xd800])
    };
    let mut invalid_key = OsString::from("ZAKURA_");
    invalid_key.push(&invalid);
    for (key, value, mode) in [
        (
            OsString::from("UNRELATED_OS_STRING_TEST"),
            invalid.clone(),
            "unrelated",
        ),
        (
            OsString::from("ZAKURA_RPC__COOKIE_FILE_NAME"),
            invalid.clone(),
            "invalid-value",
        ),
        (invalid_key, OsString::from("ignored"), "invalid-name"),
    ] {
        let mut command = Command::new(env::current_exe().expect("find config test executable"));
        command.args([
            "--exact",
            "config_env_handles_non_unicode_os_strings",
            "--nocapture",
        ]);
        for (existing, _) in env::vars_os() {
            if existing.to_str().is_some_and(|key| {
                CONFIG_ENV_PREFIXES
                    .iter()
                    .any(|prefix| key.starts_with(prefix))
            }) {
                command.env_remove(existing);
            }
        }
        command
            .env(CHILD_MODE, mode)
            .env(key, value)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let output = command
            .spawn2((), "config test")
            .expect("run isolated config test");
        output
            .wait_with_output_or_timeout(Duration::from_secs(30))
            .expect("isolated config loading completes within its timeout")
            .assert_success()
            .expect("isolated config handles the non-Unicode environment");
    }
}

/// `consensus.shielded_pool_freeze_heights` sets a freeze height for each pool, in TOML or in a
/// three-level environment variable. An unknown pool is a config error.
#[test]
fn config_consensus_shielded_pool_freeze_heights() {
    let env = EnvGuard::new();
    let mut file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .expect("create temp file");
    file.write_all(
        b"[consensus.shielded_pool_freeze_heights]\nsapling = 3000000\nironwood = 3100000\n",
    )
    .expect("write");
    let load = || ZakuradConfig::load(Some(file.path().to_path_buf()));
    let heights = load()
        .expect("the freeze heights are valid")
        .consensus
        .shielded_pool_freeze_heights;
    assert_eq!(heights.sapling, Some(Height(3_000_000)));
    assert_eq!(heights.orchard, None);
    assert_eq!(heights.ironwood, Some(Height(3_100_000)));

    // No environment variable is set yet, so only the unknown pool can make this load fail.
    let mut typo_file = Builder::new()
        .suffix(".toml")
        .tempfile()
        .expect("create temp file");
    typo_file
        .write_all(b"[consensus.shielded_pool_freeze_heights]\nsaplnig = 3000000\n")
        .expect("write");
    let error = ZakuradConfig::load(Some(typo_file.path().to_path_buf()))
        .expect_err("an unknown pool is a config error");
    assert!(error.to_string().contains("saplnig"), "{error}");

    env.set_var(
        "ZAKURA_CONSENSUS__SHIELDED_POOL_FREEZE_HEIGHTS__ORCHARD",
        "3200000",
    );
    let heights = load()
        .expect("the freeze heights are valid")
        .consensus
        .shielded_pool_freeze_heights;
    assert_eq!(heights.sapling, Some(Height(3_000_000)));
    assert_eq!(heights.orchard, Some(Height(3_200_000)));

    env.set_var(
        "ZAKURA_CONSENSUS__SHIELDED_POOL_FREEZE_HEIGHTS__ORCHARD",
        "not a height",
    );
    load().expect_err("an invalid height is a config error");
}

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
use zakurad::config::{ConfigDiagnosticKind, ZakuradConfig};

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

// --- Provenance, migration, and stale-default diagnostics ---

/// Returns the `(kind, setting)` summary of a loaded configuration's diagnostics.
fn diagnostic_summary(
    loaded: &zakurad::config::LoadedConfig,
) -> Vec<(ConfigDiagnosticKind, Option<String>)> {
    loaded
        .diagnostics
        .iter()
        .map(|d| (d.kind, d.setting.clone()))
        .collect()
}

/// Classify a `v*.toml` or custom fixture directory into stamped (`config_version`
/// present) and unstamped files, verifying every stamped `v*.toml` file's version
/// matches its filename and loads cleanly.
fn classify_config_fixtures(dir: &std::path::Path) -> (Vec<String>, Vec<String>) {
    let mut stamped = Vec::new();
    let mut unstamped = Vec::new();

    for entry in fs::read_dir(dir).expect("configs directory is readable") {
        let path = entry.expect("dir entry is readable").path();
        let file_name = path
            .file_name()
            .expect("fixture has filename")
            .to_string_lossy()
            .into_owned();
        if !file_name.ends_with(".toml") {
            continue;
        }
        let text = fs::read_to_string(&path).expect("fixture is readable");
        let table: toml::Table = toml::from_str(&text)
            .unwrap_or_else(|error| panic!("{file_name} must be valid TOML: {error}"));
        if table.contains_key("config_version") {
            stamped.push(file_name);
        } else {
            unstamped.push(file_name);
        }
    }

    stamped.sort();
    unstamped.sort();
    (stamped, unstamped)
}

/// Assert that a stamped `v<version>.toml` sparse fixture loads with zero
/// diagnostics, `config == ZakuradConfig::default()`, and `config_version`
/// matching its filename.
fn assert_stamped_fixture_loads_cleanly(path: &std::path::Path) {
    let file_name = path
        .file_name()
        .expect("fixture has filename")
        .to_string_lossy();
    let version_str = file_name
        .strip_prefix('v')
        .and_then(|rest| rest.strip_suffix(".toml"))
        .unwrap_or_else(|| panic!("stamped fixture {file_name} must be named v<version>.toml"));
    let expected_version = semver::Version::parse(version_str)
        .unwrap_or_else(|error| panic!("stamped fixture {file_name} has invalid SemVer: {error}"));

    let loaded = ZakuradConfig::load_with_diagnostics(Some(path.to_path_buf()))
        .unwrap_or_else(|error| panic!("{file_name} must load cleanly: {error}"));
    assert_eq!(
        loaded.config_version,
        Some(expected_version),
        "unexpected config_version for {file_name}"
    );
    assert!(
        loaded.diagnostics.is_empty(),
        "stamped fixture {file_name} must produce zero diagnostics: {:#?}",
        loaded.diagnostics
    );
    assert_eq!(
        loaded.config,
        ZakuradConfig::default(),
        "stamped fixture {file_name} must parse to ZakuradConfig::default()"
    );
}

/// Every stored historical and current fixture in `tests/common/configs/` loads
/// cleanly, preserves its effective values, and emits the exact expected set of
/// diagnostics with zero false positives.
///
/// Stamped `v*.toml` fixtures are classified dynamically by `config_version` so
/// adding future release fixtures never breaks this test; the closed unstamped
/// historical corpus and `custom-conf.toml` are checked exhaustively.
#[test]
fn stored_configs_diagnostics_and_effective_values_matrix() {
    let _env = EnvGuard::new();
    let configs_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/common/configs");
    let current_fixture = format!("v{}.toml", env!("CARGO_PKG_VERSION"));

    let (stamped_files, unstamped_files) = classify_config_fixtures(&configs_dir);
    assert!(
        stamped_files.contains(&current_fixture),
        "expected current version fixture {current_fixture} among stamped fixtures: {stamped_files:?}"
    );
    for file_name in &stamped_files {
        assert_stamped_fixture_loads_cleanly(&configs_dir.join(file_name));
    }

    let mut expected_unstamped = vec![
        "custom-conf.toml".to_owned(),
        "v1.0.0.toml".to_owned(),
        "v1.0.2.toml".to_owned(),
        "v1.7.0.toml".to_owned(),
        "v1.8.1.toml".to_owned(),
        "v1.8.4.toml".to_owned(),
        "v1.8.5.toml".to_owned(),
        "v1.8.6.toml".to_owned(),
        "v1.8.7.toml".to_owned(),
        "v1.9.0-rc2-released.toml".to_owned(),
        "v1.10.2.toml".to_owned(),
    ];
    expected_unstamped.sort();
    assert_eq!(
        unstamped_files, expected_unstamped,
        "update this matrix test if the closed unstamped historical fixture set changes"
    );

    struct ExpectedFixtureCase {
        file_name: &'static str,
        diagnostics: Vec<(ConfigDiagnosticKind, &'static str)>,
    }

    use ConfigDiagnosticKind::*;
    let expected_matrix = vec![
        ExpectedFixtureCase {
            file_name: "custom-conf.toml",
            diagnostics: vec![(IgnoredSetting, "tracing.use_journald")],
        },
        ExpectedFixtureCase {
            file_name: "v1.0.0.toml",
            diagnostics: vec![
                (
                    IgnoredSetting,
                    "state.repair_zakura_header_store_on_startup",
                ),
                (IgnoredSetting, "tracing.use_journald"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.0.2.toml",
            diagnostics: vec![
                (
                    IgnoredSetting,
                    "state.repair_zakura_header_store_on_startup",
                ),
                (IgnoredSetting, "tracing.use_journald"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (StaleDefault, "mempool.max_transaction_bytes"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.7.0.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.8.1.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (RenamedSetting, "network.advert_window_max"),
                (RenamedSetting, "network.advert_window_min"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.8.4.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.advert_window_max"),
                (StaleDefault, "network.advert_window_min"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.8.5.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.advert_delay_min"),
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (RenamedSetting, "network.advert_window_max"),
                (RenamedSetting, "network.advert_window_min"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.advert_delay_max"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.8.6.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.8.7.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.bootstrap_peers"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.tcp_warmup.first_chunk_bytes"),
                (StaleDefault, "network.tcp_warmup.max_chunk_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.9.0-rc2-released.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "mempool.max_transaction_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
        ExpectedFixtureCase {
            file_name: "v1.10.2.toml",
            diagnostics: vec![
                (IgnoredSetting, "network.zakura.peer_memory_budget_bytes"),
                (BehaviorChange, "network.zakura.quic.receive_window_bytes"),
                (StaleDefault, "network.zakura.max_connections"),
            ],
        },
    ];

    for ExpectedFixtureCase {
        file_name,
        diagnostics: expected_diags,
    } in expected_matrix
    {
        let path = configs_dir.join(file_name);
        let loaded = ZakuradConfig::load_with_diagnostics(Some(path))
            .unwrap_or_else(|error| panic!("{file_name} must load cleanly: {error}"));

        assert_eq!(
            loaded.config_version, None,
            "unstamped fixture {file_name} must have config_version = None"
        );
        let expected_pairs: Vec<(ConfigDiagnosticKind, Option<String>)> = expected_diags
            .into_iter()
            .map(|(kind, setting)| (kind, Some(setting.to_owned())))
            .collect();
        assert_eq!(
            diagnostic_summary(&loaded),
            expected_pairs,
            "unexpected diagnostics for {file_name}: {:#?}",
            loaded.diagnostics
        );

        // Verify preserved effective values and compatibility coercions per epoch.
        assert_eq!(
            loaded.config.network.zakura.quic.receive_window_bytes, None,
            "{file_name}: receive_window_bytes = 33554432 must coerce to None"
        );
        match file_name {
            "custom-conf.toml" => {
                assert_eq!(loaded.config.network.peerset_initial_target_size, 25);
                assert_eq!(loaded.config.sync.download_concurrency_limit, 50);
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 320_000);
            }
            "v1.0.0.toml" => {
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 320_000);
                assert_eq!(loaded.config.network.zakura.max_connections, Some(256));
            }
            "v1.0.2.toml" => {
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 250_000);
                assert_eq!(loaded.config.network.zakura.max_connections, Some(256));
            }
            "v1.8.4.toml" => {
                assert_eq!(loaded.config.network.advert_window_full_block, 1000);
                assert_eq!(loaded.config.network.advert_window_small_block, 1000);
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 250_000);
                assert_eq!(loaded.config.network.zakura.max_connections, Some(92));
            }
            "v1.8.5.toml" => {
                assert_eq!(
                    loaded.config.network.advert_delay,
                    std::time::Duration::ZERO
                );
                assert_eq!(loaded.config.network.advert_window_full_block, 32);
                assert_eq!(loaded.config.network.advert_window_small_block, 64);
                let advert_delay_diag = loaded
                    .diagnostics
                    .iter()
                    .find(|d| d.setting.as_deref() == Some("network.advert_delay_max"))
                    .expect("v1.8.5 must diagnose network.advert_delay_max");
                assert_eq!(advert_delay_diag.kind, StaleDefault);
                assert!(advert_delay_diag.message.contains("v1.8.5"));
                assert!(advert_delay_diag.message.contains("\"0s\""));
                assert!(advert_delay_diag.message.contains("\"500ms\""));
                assert!(advert_delay_diag.message.contains("advert_delay"));
            }
            "v1.8.7.toml" => {
                assert_eq!(loaded.config.network.tcp_warmup.first_chunk_bytes, 14_000);
                assert_eq!(loaded.config.network.tcp_warmup.max_chunk_bytes, 2_097_144);
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 250_000);
                assert_eq!(loaded.config.network.zakura.max_connections, Some(92));
                // Coupled tcp_warmup settings must tell operators to remove both together.
                for key in [
                    "network.tcp_warmup.first_chunk_bytes",
                    "network.tcp_warmup.max_chunk_bytes",
                ] {
                    let diag = loaded
                        .diagnostics
                        .iter()
                        .find(|d| d.setting.as_deref() == Some(key))
                        .unwrap_or_else(|| panic!("v1.8.7 must diagnose {key}"));
                    assert!(
                        diag.message
                            .contains("Remove both first_chunk_bytes and max_chunk_bytes"),
                        "expected coupled removal note in {key}: {}",
                        diag.message
                    );
                }
            }
            "v1.10.2.toml" => {
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 320_000);
                assert_eq!(loaded.config.network.zakura.max_connections, Some(92));
                let budget_diag = loaded
                    .diagnostics
                    .iter()
                    .find(|d| {
                        d.setting.as_deref() == Some("network.zakura.peer_memory_budget_bytes")
                    })
                    .expect("v1.10.2 must diagnose peer_memory_budget_bytes");
                assert!(budget_diag.message.contains("[memory] budget"));
                assert!(budget_diag.message.contains("\"auto\""));
                let rw_diag = loaded
                    .diagnostics
                    .iter()
                    .find(|d| {
                        d.setting.as_deref() == Some("network.zakura.quic.receive_window_bytes")
                    })
                    .expect("v1.10.2 must diagnose receive_window_bytes");
                assert!(rw_diag.message.contains("64 KiB"));
            }
            _ => {
                assert_eq!(loaded.config.network.zakura.max_connections, Some(92));
                assert_eq!(loaded.config.mempool.max_transaction_bytes, 250_000);
            }
        }
    }
}

/// Preserving multiple released stamped `v*.toml` fixtures alongside unstamped
/// historical fixtures classifies cleanly without breaking fixture verification.
#[test]
fn multiple_stamped_v_fixtures_classify_cleanly() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let current = env!("CARGO_PKG_VERSION");

    fs::write(
        dir.path().join(format!("v{current}.toml")),
        format!("config_version = \"{current}\"\n[consensus]\n"),
    )
    .expect("write first stamped fixture");
    fs::write(
        dir.path().join(format!("v{current}+rel2.toml")),
        format!("config_version = \"{current}+rel2\"\n[consensus]\n"),
    )
    .expect("write second stamped fixture");
    fs::write(
        dir.path().join("v1.10.2.toml"),
        "[mempool]\nmax_transaction_bytes = 250000\n",
    )
    .expect("write unstamped fixture");

    let (stamped, unstamped) = classify_config_fixtures(dir.path());
    assert_eq!(
        stamped,
        vec![format!("v{current}+rel2.toml"), format!("v{current}.toml")]
    );
    assert_eq!(unstamped, vec!["v1.10.2.toml".to_owned()]);
    for file_name in &stamped {
        assert_stamped_fixture_loads_cleanly(&dir.path().join(file_name));
    }
}

#[test]
fn config_intent_preservation_and_stamped_semantics() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");

    // Unstamped custom non-default operator values emit zero warnings and are preserved.
    let custom_path = dir.path().join("custom.toml");
    fs::write(
        &custom_path,
        r#"
[mempool]
max_transaction_bytes = 275000

[network.tcp_warmup]
first_chunk_bytes = 250000
max_chunk_bytes = 500000

[network.zakura]
max_connections = 64

[network.zakura.quic]
receive_window_bytes = 1048576
"#,
    )
    .expect("write custom unstamped config");

    let custom = ZakuradConfig::load_with_diagnostics(Some(custom_path)).expect("load custom");
    assert!(
        custom.diagnostics.is_empty(),
        "custom non-default values must not trigger stale-default warnings: {:#?}",
        custom.diagnostics
    );
    assert_eq!(custom.config.mempool.max_transaction_bytes, 275_000);
    assert_eq!(custom.config.network.zakura.max_connections, Some(64));
    assert_eq!(
        custom.config.network.zakura.quic.receive_window_bytes,
        Some(1_048_576)
    );

    // Stamped file with explicit historical-default values emits zero stale-default warnings.
    let stamped_path = dir.path().join("stamped.toml");
    fs::write(
        &stamped_path,
        format!(
            r#"
config_version = "{}"

[mempool]
max_transaction_bytes = 250000

[network.tcp_warmup]
first_chunk_bytes = 14000
max_chunk_bytes = 2097144

[network.zakura]
max_connections = 92
"#,
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write stamped config");

    let stamped = ZakuradConfig::load_with_diagnostics(Some(stamped_path)).expect("load stamped");
    assert!(
        stamped.diagnostics.is_empty(),
        "stamped config must suppress stale-default warnings: {:#?}",
        stamped.diagnostics
    );
    assert_eq!(stamped.config.mempool.max_transaction_bytes, 250_000);
    assert_eq!(stamped.config.network.zakura.max_connections, Some(92));

    // Stamped file with ignored, renamed, and behavior-changed settings STILL warns on Rules 2-4.
    let stamped_legacy_path = dir.path().join("stamped_legacy.toml");
    fs::write(
        &stamped_legacy_path,
        format!(
            r#"
config_version = "{}"

[consensus]
debug_skip_parameter_preload = true

[network]
advert_delay_max = "0s"
new_peer_interval = "2m"
legacy_p2p = true
v2_p2p = false

[network.zakura]
bootstrap_peers = [
    "1398f62c6d1a457c51ba6a4b5f3dbd2f69fca93216218dc8997e416bd17d93ca@165.22.54.66:8234",
]
peer_memory_budget_bytes = 8589934592

[network.zakura.block_sync]
replace_legacy_syncer = true
max_blocks_per_response = 4

[network.zakura.quic]
receive_window_bytes = 33554432

[sync]
max_concurrent_block_requests = 80
lookahead_limit = 1200

[tracing]
flamegraph = "/tmp/flame.svg"
opentelemetry_endpoint = "http://localhost:4318"
opentelemetry_service_name = "zakura"
opentelemetry_sample_percent = 10
use_journald = true

[tracing.progress_bar]
summary = 123
"#,
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write stamped legacy config");

    let stamped_legacy = ZakuradConfig::load_with_diagnostics(Some(stamped_legacy_path))
        .expect("load stamped legacy config");
    use ConfigDiagnosticKind::*;
    assert_eq!(
        diagnostic_summary(&stamped_legacy),
        vec![
            (
                IgnoredSetting,
                Some("consensus.debug_skip_parameter_preload".to_owned())
            ),
            (
                IgnoredSetting,
                Some("network.zakura.block_sync.max_blocks_per_response".to_owned())
            ),
            (
                IgnoredSetting,
                Some("network.zakura.block_sync.replace_legacy_syncer".to_owned())
            ),
            (
                IgnoredSetting,
                Some("network.zakura.peer_memory_budget_bytes".to_owned())
            ),
            (IgnoredSetting, Some("tracing.flamegraph".to_owned())),
            (
                IgnoredSetting,
                Some("tracing.opentelemetry_endpoint".to_owned())
            ),
            (
                IgnoredSetting,
                Some("tracing.opentelemetry_sample_percent".to_owned())
            ),
            (
                IgnoredSetting,
                Some("tracing.opentelemetry_service_name".to_owned())
            ),
            (IgnoredSetting, Some("tracing.progress_bar".to_owned())),
            (IgnoredSetting, Some("tracing.use_journald".to_owned())),
            (RenamedSetting, Some("network.advert_delay_max".to_owned())),
            (RenamedSetting, Some("network.legacy_p2p".to_owned())),
            (RenamedSetting, Some("network.new_peer_interval".to_owned())),
            (RenamedSetting, Some("network.v2_p2p".to_owned())),
            (RenamedSetting, Some("sync.lookahead_limit".to_owned())),
            (
                RenamedSetting,
                Some("sync.max_concurrent_block_requests".to_owned())
            ),
            (
                BehaviorChange,
                Some("network.zakura.bootstrap_peers".to_owned())
            ),
            (
                BehaviorChange,
                Some("network.zakura.quic.receive_window_bytes".to_owned())
            ),
        ]
    );

    let legacy_p2p_diag = stamped_legacy
        .diagnostics
        .iter()
        .find(|d| d.setting.as_deref() == Some("network.legacy_p2p"))
        .expect("stamped legacy config must diagnose network.legacy_p2p");
    assert!(
        legacy_p2p_diag
            .message
            .contains("Replace all legacy P2P stack keys"),
        "simultaneous legacy_p2p + v2_p2p must instruct replacing all legacy P2P keys: {}",
        legacy_p2p_diag.message
    );
}

#[test]
fn config_diagnostics_handle_dotted_keys_and_duration_equivalence() {
    let _env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");

    // Quoted top-level dotted key + equivalent duration spelling ("0ms" == "0s").
    let path = dir.path().join("dotted.toml");
    fs::write(
        &path,
        "\"mempool.max_transaction_bytes\" = 250000\n\"network.advert_delay_max\" = \"0ms\"\n",
    )
    .expect("write dotted config");

    let loaded = ZakuradConfig::load_with_diagnostics(Some(path)).expect("load dotted config");
    assert_eq!(loaded.config.mempool.max_transaction_bytes, 250_000);
    assert_eq!(
        loaded.config.network.advert_delay,
        std::time::Duration::ZERO
    );
    assert_eq!(
        diagnostic_summary(&loaded),
        vec![
            (
                ConfigDiagnosticKind::StaleDefault,
                Some("mempool.max_transaction_bytes".to_owned())
            ),
            (
                ConfigDiagnosticKind::StaleDefault,
                Some("network.advert_delay_max".to_owned())
            ),
        ]
    );

    // "0.5s" equals current default "500ms" -> RenamedSetting only, NOT StaleDefault.
    let eq_path = dir.path().join("equiv.toml");
    fs::write(&eq_path, "[network]\nadvert_delay_max = \"0.5s\"\n").expect("write equiv config");
    let loaded_eq = ZakuradConfig::load_with_diagnostics(Some(eq_path)).expect("load equiv config");
    assert_eq!(
        loaded_eq.config.network.advert_delay,
        std::time::Duration::from_millis(500)
    );
    assert_eq!(
        diagnostic_summary(&loaded_eq),
        vec![(
            ConfigDiagnosticKind::RenamedSetting,
            Some("network.advert_delay_max".to_owned())
        )]
    );
}

#[test]
fn config_version_validation_env_rejection_and_downgrade_warning() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("version.toml");

    // Invalid SemVer strings and non-strings are rejected by both toml::from_str and loader.
    for invalid in [
        "config_version = \"\"\n",
        "config_version = \"1.10\"\n",
        "config_version = \"not-semver\"\n",
        "config_version = 123\n",
        "config_version = 1.10\n",
        "config_version = true\n",
        "config_version = 2026-01-01\n",
        "config_version = [\"1.10.3\"]\n",
        "[config_version]\nmajor = 1\n",
    ] {
        assert!(
            toml::from_str::<ZakuradConfig>(invalid).is_err(),
            "toml::from_str must reject {invalid:?}"
        );
        fs::write(&path, invalid).expect("write invalid config_version");
        assert!(
            ZakuradConfig::load_with_diagnostics(Some(path.clone())).is_err(),
            "loader must reject {invalid:?}"
        );
    }

    // *_CONFIG_VERSION env overrides (including nested/indexed forms) are always rejected.
    for var in [
        "ZAKURA_CONFIG_VERSION",
        "ZEBRA_CONFIG_VERSION",
        "ZAKURA_CONFIG_VERSION__SUB",
        "ZAKURA_CONFIG_VERSION[0]",
    ] {
        env.set_var(var, env!("CARGO_PKG_VERSION"));
        let err = ZakuradConfig::load_with_diagnostics(None)
            .expect_err("env config_version must be rejected")
            .to_string();
        env::remove_var(var);
        assert!(err.contains("config_version"), "{var}: {err}");
        assert!(err.contains("file-only"), "{var}: {err}");
    }

    // Newer config_version (both stable and pre-release above current) warns about downgrade hazard.
    for newer_ver in ["99.0.0", "1.10.4-rc0"] {
        fs::write(&path, format!("config_version = \"{newer_ver}\"\n"))
            .expect("write newer config_version");
        let newer = ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load newer");
        assert_eq!(
            newer.config_version,
            Some(semver::Version::parse(newer_ver).expect("valid semver"))
        );
        assert_eq!(
            diagnostic_summary(&newer),
            vec![(
                ConfigDiagnosticKind::NewerConfigVersion,
                Some("config_version".to_owned())
            )]
        );
        assert!(newer.diagnostics[0].message.contains(newer_ver));
    }

    // Build metadata with equal precedence does not trigger NewerConfigVersion.
    fs::write(
        &path,
        format!(
            "config_version = \"{}+gabcdef\"\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write build-metadata config_version");
    let same_prec =
        ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load same precedence");
    assert!(
        same_prec.diagnostics.is_empty(),
        "{:#?}",
        same_prec.diagnostics
    );

    // Pre-sparse stamps (< 1.10.3, including pre-releases such as 1.10.3-rc0 and old releases
    // such as 1.8.5) still scan for stale historical defaults without triggering NewerConfigVersion.
    for pre_sparse_ver in ["1.8.5", "1.10.3-rc0"] {
        fs::write(
            &path,
            format!(
                "config_version = \"{pre_sparse_ver}\"\n[mempool]\nmax_transaction_bytes = 250000\n"
            ),
        )
        .expect("write pre-sparse stamped config");
        let pre_sparse =
            ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load pre-sparse");
        assert_eq!(
            pre_sparse.config_version,
            Some(semver::Version::parse(pre_sparse_ver).expect("valid semver"))
        );
        assert_eq!(
            diagnostic_summary(&pre_sparse),
            vec![(
                ConfigDiagnosticKind::StaleDefault,
                Some("mempool.max_transaction_bytes".to_owned())
            )],
            "pre-sparse stamp {pre_sparse_ver} must still warn on stale defaults"
        );
    }

    // Sparse-era stamp (>= 1.10.3) suppresses stale-default warnings.
    fs::write(
        &path,
        "config_version = \"1.10.3\"\n[mempool]\nmax_transaction_bytes = 250000\n",
    )
    .expect("write sparse-era stamped config");
    let sparse_stamped =
        ZakuradConfig::load_with_diagnostics(Some(path)).expect("load sparse stamped");
    assert_eq!(
        sparse_stamped.config_version,
        Some(semver::Version::new(1, 10, 3))
    );
    assert!(
        sparse_stamped.diagnostics.is_empty(),
        "{:#?}",
        sparse_stamped.diagnostics
    );
}

#[test]
fn config_diagnostics_precedence_and_shadowing() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("shadow.toml");

    // Same-file advert_delay + advert_delay_max: advert_delay wins; advert_delay_max is
    // reported as overridden (RenamedSetting, NOT StaleDefault) with real effective "250ms".
    fs::write(
        &path,
        "[network]\nadvert_delay = \"250ms\"\nadvert_delay_max = \"0s\"\n",
    )
    .expect("write same-file shadow config");
    let same_file = ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load");
    assert_eq!(
        same_file.config.network.advert_delay,
        std::time::Duration::from_millis(250)
    );
    assert_eq!(
        diagnostic_summary(&same_file),
        vec![(
            ConfigDiagnosticKind::RenamedSetting,
            Some("network.advert_delay_max".to_owned())
        )]
    );
    assert!(same_file.diagnostics[0].message.contains("overridden by"));
    assert!(same_file.diagnostics[0].message.contains("\"250ms\""));

    // File advert_delay_max overridden by ZAKURA_NETWORK__ADVERT_DELAY env var.
    fs::write(&path, "[network]\nadvert_delay_max = \"0s\"\n").expect("write legacy delay");
    env.set_var("ZAKURA_NETWORK__ADVERT_DELAY", "250ms");
    let env_shadow = ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load");
    env::remove_var("ZAKURA_NETWORK__ADVERT_DELAY");
    assert_eq!(
        env_shadow.config.network.advert_delay,
        std::time::Duration::from_millis(250)
    );
    assert_eq!(
        diagnostic_summary(&env_shadow),
        vec![(
            ConfigDiagnosticKind::RenamedSetting,
            Some("network.advert_delay_max".to_owned())
        )]
    );
    assert!(env_shadow.diagnostics[0]
        .message
        .contains("ZAKURA_NETWORK__ADVERT_DELAY"));
    assert!(env_shadow.diagnostics[0].message.contains("\"250ms\""));

    // Ignored peer_memory_budget_bytes reports the effective custom [memory] budget.
    fs::write(
        &path,
        "[memory]\nbudget = \"32 GiB\"\n[network.zakura]\npeer_memory_budget_bytes = 8589934592\n",
    )
    .expect("write custom memory budget");
    let budget = ZakuradConfig::load_with_diagnostics(Some(path)).expect("load");
    assert_eq!(
        diagnostic_summary(&budget),
        vec![(
            ConfigDiagnosticKind::IgnoredSetting,
            Some("network.zakura.peer_memory_budget_bytes".to_owned())
        )]
    );
    assert!(budget.diagnostics[0].message.contains("\"32 GiB\""));
}

#[test]
fn config_diagnostics_mixed_file_and_env_overrides() {
    let env = EnvGuard::new();
    let dir = TempDir::new().expect("create temp dir");
    let path = dir.path().join("mixed.toml");

    // Env overrides both a stale default and the coerced receive_window_bytes = 33554432 ->
    // zero warnings!
    fs::write(
        &path,
        "[mempool]\nmax_transaction_bytes = 250000\n\
         [network.zakura.quic]\nreceive_window_bytes = 33554432\n",
    )
    .expect("write mixed file");
    env.set_var("ZAKURA_MEMPOOL__MAX_TRANSACTION_BYTES", "320000");
    env.set_var(
        "ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
        "65536",
    );
    let overridden = ZakuradConfig::load_with_diagnostics(Some(path.clone())).expect("load");
    assert_eq!(overridden.config.mempool.max_transaction_bytes, 320_000);
    assert_eq!(
        overridden.config.network.zakura.quic.receive_window_bytes,
        Some(65_536)
    );
    assert!(
        overridden.diagnostics.is_empty(),
        "env overrides must suppress stale-default and coerced-window warnings: {:#?}",
        overridden.diagnostics
    );
    env::remove_var("ZAKURA_MEMPOOL__MAX_TRANSACTION_BYTES");
    env::remove_var("ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES");

    // File has custom receive_window_bytes = 1048576, but env overrides to coerced 33554432 ->
    // diagnostic must blame ONLY the env var, not the file.
    fs::write(
        &path,
        "[network.zakura.quic]\nreceive_window_bytes = 1048576\n",
    )
    .expect("write custom receive window");
    env.set_var(
        "ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
        "33554432",
    );
    let env_coerced = ZakuradConfig::load_with_diagnostics(Some(path)).expect("load");
    env::remove_var("ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES");
    assert_eq!(
        env_coerced.config.network.zakura.quic.receive_window_bytes,
        None
    );
    assert_eq!(
        diagnostic_summary(&env_coerced),
        vec![(
            ConfigDiagnosticKind::BehaviorChange,
            Some("network.zakura.quic.receive_window_bytes".to_owned())
        )]
    );
    assert!(env_coerced.diagnostics[0]
        .message
        .contains("ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES"));
    assert!(!env_coerced.diagnostics[0].message.contains("config file"));

    // Legacy ZEBRA_* env vars emit DeprecatedSource alongside setting diagnostics.
    env.set_var("ZEBRA_NETWORK__ADVERT_WINDOW_MIN", "16");
    env.set_var("ZEBRA_TRACING__USE_JOURNALD", "true");
    env.set_var("ZAKURA_NETWORK__ENABLE_P2P_V2", "true");
    let env_only = ZakuradConfig::load_with_diagnostics(None).expect("load env-only");
    assert_eq!(env_only.config.network.advert_window_full_block, 16);
    assert_eq!(
        env_only.config.network.p2p_stack,
        zakura_network::P2pStack::Dual
    );
    assert_eq!(
        diagnostic_summary(&env_only),
        vec![
            (ConfigDiagnosticKind::DeprecatedSource, None),
            (
                ConfigDiagnosticKind::IgnoredSetting,
                Some("tracing.use_journald".to_owned())
            ),
            (
                ConfigDiagnosticKind::RenamedSetting,
                Some("network.advert_window_min".to_owned())
            ),
            (
                ConfigDiagnosticKind::RenamedSetting,
                Some("network.enable_p2p_v2".to_owned())
            ),
        ]
    );
    assert!(env_only.diagnostics[1]
        .message
        .contains("ZEBRA_TRACING__USE_JOURNALD"));
    assert!(env_only.diagnostics[2]
        .message
        .contains("ZEBRA_NETWORK__ADVERT_WINDOW_MIN"));
    assert!(env_only.diagnostics[3]
        .message
        .contains("ZAKURA_NETWORK__ENABLE_P2P_V2"));
    assert!(env_only.diagnostics[3].message.contains("\"dual\""));
    // Env-var suggestion must be unquoted so operators can copy-paste it directly.
    assert!(
        env_only.diagnostics[3]
            .message
            .contains("ZAKURA_NETWORK__P2P_STACK=dual"),
        "expected unquoted env suggestion: {}",
        env_only.diagnostics[3].message
    );
    assert!(
        !env_only.diagnostics[3]
            .message
            .contains("ZAKURA_NETWORK__P2P_STACK=\"dual\""),
        "env suggestion must not quote value: {}",
        env_only.diagnostics[3].message
    );
    env::remove_var("ZEBRA_NETWORK__ADVERT_WINDOW_MIN");
    env::remove_var("ZEBRA_TRACING__USE_JOURNALD");
    env::remove_var("ZAKURA_NETWORK__ENABLE_P2P_V2");

    // Both ZEBRA_* and ZAKURA_* setting the same ignored/renamed/coerced keys must report
    // BOTH env var names, and float coercion for receive_window_bytes must be detected.
    env.set_var("ZEBRA_TRACING__USE_JOURNALD", "true");
    env.set_var("ZAKURA_TRACING__USE_JOURNALD", "true");
    env.set_var("ZEBRA_NETWORK__ADVERT_WINDOW_MIN", "16");
    env.set_var("ZAKURA_NETWORK__ADVERT_WINDOW_MIN", "20");
    env.set_var(
        "ZEBRA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
        "33554432",
    );
    env.set_var(
        "ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
        "33554432.0",
    );
    let dual_env = ZakuradConfig::load_with_diagnostics(None).expect("load dual env");
    for var in [
        "ZEBRA_TRACING__USE_JOURNALD",
        "ZAKURA_TRACING__USE_JOURNALD",
        "ZEBRA_NETWORK__ADVERT_WINDOW_MIN",
        "ZAKURA_NETWORK__ADVERT_WINDOW_MIN",
        "ZEBRA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
        "ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
    ] {
        env::remove_var(var);
    }
    let ignored = dual_env
        .diagnostics
        .iter()
        .find(|d| d.setting.as_deref() == Some("tracing.use_journald"))
        .expect("ignored journald diagnostic");
    assert!(ignored.message.contains("ZEBRA_TRACING__USE_JOURNALD"));
    assert!(ignored.message.contains("ZAKURA_TRACING__USE_JOURNALD"));
    let renamed = dual_env
        .diagnostics
        .iter()
        .find(|d| d.setting.as_deref() == Some("network.advert_window_min"))
        .expect("renamed advert_window_min diagnostic");
    assert!(renamed.message.contains("ZEBRA_NETWORK__ADVERT_WINDOW_MIN"));
    assert!(renamed
        .message
        .contains("ZAKURA_NETWORK__ADVERT_WINDOW_MIN"));
    let coerced = dual_env
        .diagnostics
        .iter()
        .find(|d| d.setting.as_deref() == Some("network.zakura.quic.receive_window_bytes"))
        .expect("coerced receive_window_bytes diagnostic");
    assert!(coerced
        .message
        .contains("ZEBRA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES"));
    assert!(coerced
        .message
        .contains("ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES"));

    // Simultaneous legacy_p2p + v2_p2p env vars instruct unsetting all legacy P2P vars.
    env.set_var("ZAKURA_NETWORK__LEGACY_P2P", "true");
    env.set_var("ZAKURA_NETWORK__V2_P2P", "false");
    let both_p2p = ZakuradConfig::load_with_diagnostics(None).expect("load both legacy p2p");
    env::remove_var("ZAKURA_NETWORK__LEGACY_P2P");
    env::remove_var("ZAKURA_NETWORK__V2_P2P");
    for key in ["network.legacy_p2p", "network.v2_p2p"] {
        let diag = both_p2p
            .diagnostics
            .iter()
            .find(|d| d.setting.as_deref() == Some(key))
            .unwrap_or_else(|| panic!("expected diagnostic for {key}"));
        assert!(
            diag.message.contains("ZAKURA_NETWORK__P2P_STACK=legacy"),
            "expected unquoted env suggestion for {key}: {}",
            diag.message
        );
        assert!(
            diag.message
                .contains("all other legacy P2P stack variables"),
            "expected simultaneous removal warning for {key}: {}",
            diag.message
        );
    }

    // bootstrap_peers source attribution:
    // 1. Clean file + retired env override -> blames ONLY the env var, not the file.
    let current_seed = zakura_network::zakura::DEFAULT_MAINNET_ZAKURA_BOOTSTRAP_PEERS[0];
    let retired_seed_0 =
        "1398f62c6d1a457c51ba6a4b5f3dbd2f69fca93216218dc8997e416bd17d93ca@165.22.54.66:8234";
    let retired_seed_1 =
        "fd1724385aa0c75b64fb78cd602fa1d991fdebf76b13c58ed702eac835e9f618@104.131.184.123:8234";
    let bp_path = dir.path().join("bootstrap_peers.toml");
    fs::write(
        &bp_path,
        format!(
            "config_version = \"{}\"\n[network.zakura]\nbootstrap_peers = [\"{current_seed}\"]\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write clean bootstrap_peers");
    env.set_var("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]", retired_seed_0);
    let clean_file_retired_env =
        ZakuradConfig::load_with_diagnostics(Some(bp_path.clone())).expect("load");
    env::remove_var("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]");
    assert_eq!(
        diagnostic_summary(&clean_file_retired_env),
        vec![(
            ConfigDiagnosticKind::BehaviorChange,
            Some("network.zakura.bootstrap_peers".to_owned())
        )]
    );
    assert!(
        clean_file_retired_env.diagnostics[0]
            .message
            .contains("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]"),
        "{}",
        clean_file_retired_env.diagnostics[0].message
    );
    assert!(
        !clean_file_retired_env.diagnostics[0]
            .message
            .contains("config file"),
        "clean config file must not be blamed when only env has retired seed: {}",
        clean_file_retired_env.diagnostics[0].message
    );

    // 2. Retired file + clean env override on index 0 (index 1 still retired from file) ->
    //    blames ONLY the config file, not the clean env var.
    fs::write(
        &bp_path,
        format!(
            "config_version = \"{}\"\n[network.zakura]\nbootstrap_peers = [\"{retired_seed_0}\", \"{retired_seed_1}\"]\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write retired bootstrap_peers");
    env.set_var("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]", current_seed);
    let retired_file_clean_env = ZakuradConfig::load_with_diagnostics(Some(bp_path)).expect("load");
    env::remove_var("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]");
    assert_eq!(
        diagnostic_summary(&retired_file_clean_env),
        vec![(
            ConfigDiagnosticKind::BehaviorChange,
            Some("network.zakura.bootstrap_peers".to_owned())
        )]
    );
    assert!(
        retired_file_clean_env.diagnostics[0]
            .message
            .contains("config file"),
        "{}",
        retired_file_clean_env.diagnostics[0].message
    );
    assert!(
        !retired_file_clean_env.diagnostics[0]
            .message
            .contains("ZAKURA_NETWORK__ZAKURA__BOOTSTRAP_PEERS[0]"),
        "clean env var must not be blamed when only file has retired seed: {}",
        retired_file_clean_env.diagnostics[0].message
    );
}

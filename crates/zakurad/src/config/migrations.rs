//! Configuration provenance, deprecation, and stale-default diagnostics.
//!
//! When `zakurad` loads configuration, this module inspects the effective
//! [`ZakuradConfig`] alongside the raw normalized file and environment inputs
//! and produces non-fatal [`ConfigDiagnostic`] warnings across five composed
//! rules:
//!
//! 1. **Newer `config_version`**: warn when a file's `config_version` exceeds
//!    this binary's SemVer precedence (downgrade hazard).
//! 2. **Ignored settings**: warn when removed/ignored compatibility keys are
//!    present in the file or environment, naming the effective replacement.
//! 3. **Renamed settings (and combined stale defaults)**: warn when legacy key
//!    aliases are used, reporting the true effective value from `&ZakuradConfig`
//!    (including when shadowed by the canonical key), or emitting a single
//!    combined `StaleDefault` when an unstamped file carries a historical
//!    default under a renamed key that differs from the current default.
//! 4. **Behavior changes**: warn when explicit values trigger compatibility
//!    coercions (`network.zakura.quic.receive_window_bytes = 33554432` or
//!    retired p2p-v2/3 seed node IDs in `network.zakura.bootstrap_peers`).
//! 5. **Stale defaults (unstamped files only)**: compare every remaining leaf
//!    in an unstamped file against the historical default catalog and current
//!    defaults; warn only when the value matches a historical default that has
//!    since changed, while preserving explicit operator values untouched.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
    time::Duration,
};

use semver::Version;
use serde::Serialize;

use crate::{
    commands::generate::{toml_basic_string, DEFAULT_CONFIG_TEMPLATE},
    config::{ConfigDiagnostic, ConfigDiagnosticKind, ZakuradConfig},
};

/// Inputs required to run configuration migration and deprecation diagnostics.
pub(super) struct DiagnosticInput<'a> {
    /// The fully deserialized effective configuration.
    pub(super) config: &'a ZakuradConfig,
    /// The parsed `config_version` from the configuration file, if present.
    pub(super) file_config_version: Option<&'a Version>,
    /// Flattened leaf entries from the normalized configuration file table
    /// (before environment overrides were merged), if a file was loaded.
    pub(super) file_entries: Option<&'a BTreeMap<String, toml::Value>>,
    /// Normalized environment override keys mapped to the winning env variable name.
    pub(super) env_entries: &'a BTreeMap<String, String>,
}

/// Host-specific path keys whose template placeholders differ per machine and
/// therefore never participate in stale-default matching.
const HOST_SPECIFIC_PATH_KEYS: [&str; 3] =
    ["state.cache_dir", "rpc.cookie_dir", "network.identity_dir"];

/// A historical unstamped generated config fixture committed under
/// `crates/zakurad/tests/common/configs/`.
struct HistoricalFixture {
    /// Filename under `crates/zakurad/tests/common/configs/`.
    file_name: &'static str,
    /// Human-readable release label cited in operator diagnostics.
    release: &'static str,
    /// Verbatim TOML fixture contents embedded at compile time.
    contents: &'static str,
}

/// The closed set of pre-sparse unstamped `v*.toml` fixtures in chronological
/// release order.
///
/// Parsed lazily into [`DEFAULT_CATALOG`] only when an unstamped configuration
/// file is loaded. A unit test (`all_unstamped_v_fixtures_are_cataloged`)
/// enforces that every unstamped `v*.toml` fixture on disk appears here and no
/// stamped fixture does.
const HISTORICAL_UNSTAMPED_FIXTURES: &[HistoricalFixture] = &[
    HistoricalFixture {
        file_name: "v1.0.0.toml",
        release: "v1.0.0",
        contents: include_str!("../../tests/common/configs/v1.0.0.toml"),
    },
    HistoricalFixture {
        file_name: "v1.0.2.toml",
        release: "v1.0.2",
        contents: include_str!("../../tests/common/configs/v1.0.2.toml"),
    },
    HistoricalFixture {
        file_name: "v1.7.0.toml",
        release: "v1.7.0",
        contents: include_str!("../../tests/common/configs/v1.7.0.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.1.toml",
        release: "v1.8.1",
        contents: include_str!("../../tests/common/configs/v1.8.1.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.4.toml",
        release: "v1.8.4",
        contents: include_str!("../../tests/common/configs/v1.8.4.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.5.toml",
        release: "v1.8.5",
        contents: include_str!("../../tests/common/configs/v1.8.5.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.6.toml",
        release: "v1.8.6",
        contents: include_str!("../../tests/common/configs/v1.8.6.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.7.toml",
        release: "v1.8.7",
        contents: include_str!("../../tests/common/configs/v1.8.7.toml"),
    },
    HistoricalFixture {
        file_name: "v1.9.0-rc2-released.toml",
        release: "v1.9.0-rc2",
        contents: include_str!("../../tests/common/configs/v1.9.0-rc2-released.toml"),
    },
    HistoricalFixture {
        file_name: "v1.10.2.toml",
        release: "v1.10.2",
        contents: include_str!("../../tests/common/configs/v1.10.2.toml"),
    },
];

/// Declarative specification for a removed setting kept only for backwards-compatible parsing.
struct IgnoredSettingSpec {
    /// Flattened configuration key path.
    key: &'static str,
    /// Explains why the key is ignored and reports the effective replacement from `config`.
    reason: fn(&ZakuradConfig) -> String,
}

const IGNORED_SETTINGS: &[IgnoredSettingSpec] = &[
    IgnoredSettingSpec {
        key: "consensus.debug_skip_parameter_preload",
        reason: |_| "Zcash parameter preloading has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "network.advert_delay_min",
        reason: |config| {
            format!(
                "[network] advert_delay (effective: {}) now sets the single announcement delay",
                format_duration_toml(config.network.advert_delay)
            )
        },
    },
    IgnoredSettingSpec {
        key: "network.zakura.block_sync.max_blocks_per_response",
        reason: |_| {
            "block sync always requests and serves 1 block per GetBlocks message".to_owned()
        },
    },
    IgnoredSettingSpec {
        key: "network.zakura.block_sync.replace_legacy_syncer",
        reason: |config| {
            let configured = format_p2p_stack(config.network.p2p_stack);
            let resolved =
                format_p2p_stack(config.network.p2p_stack.resolve(&config.network.network));
            format!(
                "[network] p2p_stack (effective: {configured}, resolved: {resolved}) now selects \
                 the Zakura P2P v2 stack"
            )
        },
    },
    IgnoredSettingSpec {
        key: "network.zakura.peer_memory_budget_bytes",
        reason: |config| {
            format!(
                "[memory] budget (effective: {}) now sizes the v2 P2P stack",
                toml_basic_string(&config.memory.budget.to_string())
            )
        },
    },
    IgnoredSettingSpec {
        key: "state.repair_zakura_header_store_on_startup",
        reason: |_| {
            "the native header store now audits and repairs automatically on startup".to_owned()
        },
    },
    IgnoredSettingSpec {
        key: "tracing.flamegraph",
        reason: |_| "the built-in flamegraph collector has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "tracing.opentelemetry_endpoint",
        reason: |_| "OpenTelemetry trace export has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "tracing.opentelemetry_sample_percent",
        reason: |_| "OpenTelemetry trace export has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "tracing.opentelemetry_service_name",
        reason: |_| "OpenTelemetry trace export has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "tracing.progress_bar",
        reason: |_| "the terminal progress display has been removed".to_owned(),
    },
    IgnoredSettingSpec {
        key: "tracing.use_journald",
        reason: |_| "journald logging has been removed".to_owned(),
    },
];

/// Declarative specification for a renamed or aliased configuration key.
struct RenamedSettingSpec {
    /// Legacy flattened configuration key path.
    old_key: &'static str,
    /// Canonical replacement flattened configuration key path.
    canonical_key: &'static str,
    /// Formats the true effective value of `canonical_key` from the loaded config.
    effective_value: fn(&ZakuradConfig) -> String,
    /// Whether the legacy key and canonical key share the same value domain
    /// (allowing direct stale-default comparison against `canonical_key`'s current default).
    same_value_type: bool,
}

const RENAMED_SETTINGS: &[RenamedSettingSpec] = &[
    RenamedSettingSpec {
        old_key: "network.advert_delay_max",
        canonical_key: "network.advert_delay",
        effective_value: |config| format_duration_toml(config.network.advert_delay),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.advert_window_max",
        canonical_key: "network.advert_window_small_block",
        effective_value: |config| config.network.advert_window_small_block.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.advert_window_min",
        canonical_key: "network.advert_window_full_block",
        effective_value: |config| config.network.advert_window_full_block.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.enable_p2p_v2",
        canonical_key: "network.p2p_stack",
        effective_value: |config| format_p2p_stack(config.network.p2p_stack),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "network.legacy_p2p",
        canonical_key: "network.p2p_stack",
        effective_value: |config| format_p2p_stack(config.network.p2p_stack),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "network.new_peer_interval",
        canonical_key: "network.crawl_new_peer_interval",
        effective_value: |config| format_duration_toml(config.network.crawl_new_peer_interval),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.v2_p2p",
        canonical_key: "network.p2p_stack",
        effective_value: |config| format_p2p_stack(config.network.p2p_stack),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "sync.lookahead_limit",
        canonical_key: "sync.checkpoint_verify_concurrency_limit",
        effective_value: |config| config.sync.checkpoint_verify_concurrency_limit.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "sync.max_concurrent_block_requests",
        canonical_key: "sync.download_concurrency_limit",
        effective_value: |config| config.sync.download_concurrency_limit.to_string(),
        same_value_type: true,
    },
];

/// A single historical default value and the fixture indices where it appeared.
struct HistoricalDefault {
    value: toml::Value,
    fixture_indices: Vec<usize>,
}

/// Catalog of current and historical defaults, initialized lazily when an
/// unstamped configuration file is loaded.
struct DefaultCatalog {
    current_defaults: BTreeMap<String, toml::Value>,
    historical_defaults: BTreeMap<String, Vec<HistoricalDefault>>,
}

static DEFAULT_CATALOG: OnceLock<DefaultCatalog> = OnceLock::new();

fn default_catalog() -> &'static DefaultCatalog {
    DEFAULT_CATALOG.get_or_init(DefaultCatalog::build)
}

impl DefaultCatalog {
    fn build() -> Self {
        let template_table: toml::Table = toml::from_str(DEFAULT_CONFIG_TEMPLATE)
            .expect("embedded default_config.toml must be valid TOML");
        let mut current_defaults = flatten_toml_table(&template_table);
        for path_key in HOST_SPECIFIC_PATH_KEYS {
            current_defaults.remove(path_key);
        }
        // `Option` fields whose `None` default resolves to a concrete effective value
        // that older generated configs wrote explicitly.
        current_defaults.insert(
            "network.zakura.max_connections".to_owned(),
            toml::Value::Integer(
                i64::try_from(zakura_network::zakura::DEFAULT_SERVICE_MAX_PEERS)
                    .expect("DEFAULT_SERVICE_MAX_PEERS fits in i64"),
            ),
        );

        let mut historical_defaults: BTreeMap<String, Vec<HistoricalDefault>> = BTreeMap::new();
        for (fixture_idx, fixture) in HISTORICAL_UNSTAMPED_FIXTURES.iter().enumerate() {
            let table: toml::Table = toml::from_str(fixture.contents).unwrap_or_else(|error| {
                panic!(
                    "embedded fixture {} must be valid TOML: {error}",
                    fixture.file_name
                )
            });
            for (key, value) in flatten_toml_table(&table) {
                if HOST_SPECIFIC_PATH_KEYS.contains(&key.as_str()) {
                    continue;
                }
                let entry = historical_defaults.entry(key).or_default();
                if let Some(existing) = entry
                    .iter_mut()
                    .find(|item| values_semantically_equal(&item.value, &value))
                {
                    existing.fixture_indices.push(fixture_idx);
                } else {
                    entry.push(HistoricalDefault {
                        value,
                        fixture_indices: vec![fixture_idx],
                    });
                }
            }
        }

        Self {
            current_defaults,
            historical_defaults,
        }
    }

    /// Returns the formatted release range/list if `value` matches a historical
    /// default for `key`, or `None` if `value` was never a historical default.
    fn historical_releases(&self, key: &str, value: &toml::Value) -> Option<String> {
        let matches = self
            .historical_defaults
            .get(key)?
            .iter()
            .find(|item| values_semantically_equal(&item.value, value))?;
        Some(format_release_list(&matches.fixture_indices))
    }

    /// Returns the current default value for `key`, if one exists in the template
    /// or effective optional defaults.
    fn current_default(&self, key: &str) -> Option<&toml::Value> {
        self.current_defaults.get(key)
    }
}

/// Run all five configuration diagnostic rules and return deterministically
/// ordered non-fatal diagnostics.
pub(super) fn diagnose(input: &DiagnosticInput<'_>) -> Vec<ConfigDiagnostic> {
    let mut diagnostics = Vec::new();
    let mut handled_keys: BTreeSet<&'static str> = BTreeSet::new();

    check_newer_config_version(input, &mut diagnostics);
    check_ignored_settings(input, &mut diagnostics, &mut handled_keys);
    check_renamed_settings(input, &mut diagnostics, &mut handled_keys);
    check_behavior_changes(input, &mut diagnostics, &mut handled_keys);
    check_stale_defaults(input, &mut diagnostics, &handled_keys);

    sort_diagnostics(&mut diagnostics);
    diagnostics
}

/// Sort diagnostics deterministically by `(kind, setting, message)`.
pub(super) fn sort_diagnostics(diagnostics: &mut [ConfigDiagnostic]) {
    diagnostics.sort_by(|a, b| {
        a.kind
            .cmp(&b.kind)
            .then_with(|| a.setting.as_deref().cmp(&b.setting.as_deref()))
            .then_with(|| a.message.cmp(&b.message))
    });
}

/// Rule 1: Warn when the file's `config_version` is newer than this binary.
fn check_newer_config_version(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
) {
    let Some(file_version) = input.file_config_version else {
        return;
    };
    let current_version = current_pkg_version();
    if file_version.cmp_precedence(&current_version).is_gt() {
        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::NewerConfigVersion,
            setting: Some("config_version".to_owned()),
            message: format!(
                "config_version = \"{file_version}\" was generated by a newer zakurad than this \
                 binary (v{current_version}); this older binary may interpret some defaults or \
                 settings differently. Verify your configuration against v{current_version} or \
                 upgrade zakurad."
            ),
        });
    }
}

/// Rule 2: Warn on removed/ignored compatibility settings in file or environment.
fn check_ignored_settings(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    for spec in IGNORED_SETTINGS {
        handled_keys.insert(spec.key);

        let in_file = file_has_key(input.file_entries, spec.key);
        let env_vars = matching_env_vars(input.env_entries, spec.key);
        if !in_file && env_vars.is_empty() {
            continue;
        }

        let (section, leaf) = split_section_and_leaf(spec.key);
        let reason = (spec.reason)(input.config);
        let message = match (in_file, env_vars.is_empty()) {
            (true, true) => format!(
                "[{section}] {leaf} in the config file is deprecated and ignored; {reason}. \
                 Remove {leaf} from [{section}]."
            ),
            (false, false) => {
                let vars = env_vars.join(", ");
                format!(
                    "Environment variable {vars} sets {}, which is deprecated and ignored; \
                     {reason}. Unset {vars}.",
                    spec.key
                )
            }
            (true, false) => {
                let vars = env_vars.join(", ");
                format!(
                    "[{section}] {leaf} (set in both the config file and {vars}) is deprecated \
                     and ignored; {reason}. Remove {leaf} from [{section}] and unset {vars}.",
                )
            }
            (false, true) => unreachable!("checked above that at least one source is present"),
        };

        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::IgnoredSetting,
            setting: Some(spec.key.to_owned()),
            message,
        });
    }
}

/// Rule 3: Warn on renamed/aliased settings, reporting the true effective value
/// (including when shadowed by the canonical key) or combining with `StaleDefault`
/// when an unstamped file carries a changed historical default under the old name.
fn check_renamed_settings(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    for spec in RENAMED_SETTINGS {
        handled_keys.insert(spec.old_key);

        let old_file_val = input
            .file_entries
            .and_then(|entries| entries.get(spec.old_key));
        let old_env_vars = matching_env_vars(input.env_entries, spec.old_key);
        if old_file_val.is_none() && old_env_vars.is_empty() {
            continue;
        }

        let canonical_file_present = file_has_key(input.file_entries, spec.canonical_key);
        let canonical_env_vars = matching_env_vars(input.env_entries, spec.canonical_key);
        let effective = (spec.effective_value)(input.config);

        let (old_section, old_leaf) = split_section_and_leaf(spec.old_key);
        let (new_section, new_leaf) = split_section_and_leaf(spec.canonical_key);

        // If the canonical key is present in the environment or the config file, it
        // shadows the legacy key (for example `advert_delay` always wins over
        // `advert_delay_max`). Report the shadowing accurately rather than claiming
        // the legacy value took effect.
        if !canonical_env_vars.is_empty() || canonical_file_present {
            let shadow_source = if !canonical_env_vars.is_empty() {
                canonical_env_vars.join(", ")
            } else {
                format!("[{new_section}] {new_leaf} in the config file")
            };
            let message = match (old_file_val.is_some(), old_env_vars.is_empty()) {
                (true, true) => format!(
                    "[{old_section}] {old_leaf} in the config file was renamed to \
                     [{new_section}] {new_leaf} and is overridden by {shadow_source} \
                     (effective {} = {effective}). Remove {old_leaf} from [{old_section}].",
                    spec.canonical_key
                ),
                (false, false) => {
                    let vars = old_env_vars.join(", ");
                    format!(
                        "Environment variable {vars} sets deprecated key {} (renamed to {}) and \
                         is overridden by {shadow_source} (effective {} = {effective}). \
                         Unset {vars}.",
                        spec.old_key, spec.canonical_key, spec.canonical_key
                    )
                }
                (true, false) => {
                    let vars = old_env_vars.join(", ");
                    format!(
                        "[{old_section}] {old_leaf} (set in both the config file and {vars}) was \
                         renamed to [{new_section}] {new_leaf} and is overridden by \
                         {shadow_source} (effective {} = {effective}). Remove {old_leaf} from \
                         [{old_section}] and unset {vars}.",
                        spec.canonical_key
                    )
                }
                (false, true) => unreachable!("checked above that at least one source is present"),
            };

            diagnostics.push(ConfigDiagnostic {
                kind: ConfigDiagnosticKind::RenamedSetting,
                setting: Some(spec.old_key.to_owned()),
                message,
            });
            continue;
        }

        // Combined `StaleDefault` for unstamped files: the legacy key came solely
        // from the file, matches a historical default for the legacy key, and
        // differs from the current default for the canonical key.
        if input.file_config_version.is_none() && old_env_vars.is_empty() && spec.same_value_type {
            if let Some(file_val) = old_file_val {
                let catalog = default_catalog();
                if let (Some(releases), Some(current_default)) = (
                    catalog.historical_releases(spec.old_key, file_val),
                    catalog.current_default(spec.canonical_key),
                ) {
                    if !values_semantically_equal(file_val, current_default) {
                        let file_display = format_toml_value(file_val);
                        let current_display = format_toml_value(current_default);
                        let pkg_version = env!("CARGO_PKG_VERSION");
                        diagnostics.push(ConfigDiagnostic {
                            kind: ConfigDiagnosticKind::StaleDefault,
                            setting: Some(spec.old_key.to_owned()),
                            message: format!(
                                "[{old_section}] {old_leaf} = {file_display} was renamed to \
                                 [{new_section}] {new_leaf} and matches the historical default \
                                 from {releases}, while the current default is {current_display} \
                                 (preserved effective {} = {effective}). Remove {old_leaf} from \
                                 [{old_section}] to adopt the new default, or rename it to \
                                 {new_leaf} = {effective} in [{new_section}] if you set this \
                                 value intentionally (and add config_version = \"{pkg_version}\" \
                                 at the top of the file after reviewing the rest of your config).",
                                spec.canonical_key
                            ),
                        });
                        continue;
                    }
                }
            }
        }

        let canonical_env = env_var_name_for_key(spec.canonical_key);
        let file_action = if spec.same_value_type {
            format!(
                "Rename {old_leaf} to {new_leaf} in [{new_section}], or remove it to use the \
                 default."
            )
        } else {
            format!(
                "Replace {old_leaf} with {new_leaf} = {effective} in [{new_section}], or remove \
                 it to use the default."
            )
        };
        let env_action = |vars: &str| {
            if spec.same_value_type {
                format!("Use {canonical_env} instead of {vars}.")
            } else {
                format!("Unset {vars} and set {canonical_env}={effective} if needed.")
            }
        };

        let message = match (old_file_val.is_some(), old_env_vars.is_empty()) {
            (true, true) => format!(
                "[{old_section}] {old_leaf} in the config file was renamed to [{new_section}] \
                 {new_leaf} (effective {} = {effective}). {file_action}",
                spec.canonical_key
            ),
            (false, false) => {
                let vars = old_env_vars.join(", ");
                format!(
                    "Environment variable {vars} uses deprecated key {}, which was renamed to {} \
                     (effective {} = {effective}). {}",
                    spec.old_key,
                    spec.canonical_key,
                    spec.canonical_key,
                    env_action(&vars)
                )
            }
            (true, false) => {
                let vars = old_env_vars.join(", ");
                format!(
                    "[{old_section}] {old_leaf} (set in both the config file and {vars}) was \
                     renamed to [{new_section}] {new_leaf} (effective {} = {effective}). \
                     {file_action} {}",
                    spec.canonical_key,
                    env_action(&vars)
                )
            }
            (false, true) => unreachable!("checked above that at least one source is present"),
        };

        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::RenamedSetting,
            setting: Some(spec.old_key.to_owned()),
            message,
        });
    }
}

/// Rule 4: Warn on explicit settings whose runtime behavior changed in newer releases.
fn check_behavior_changes(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    check_coerced_receive_window(input, diagnostics, handled_keys);
    check_retired_bootstrap_peers(input, diagnostics, handled_keys);
}

/// Detect when `network.zakura.quic.receive_window_bytes` was explicitly set to
/// the retired `33554432` (32 MiB) value that `zakura-quic` now coerces to unset
/// (`64 KiB` handshake receive window).
fn check_coerced_receive_window(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    const KEY: &str = "network.zakura.quic.receive_window_bytes";
    if input
        .config
        .network
        .zakura
        .quic
        .receive_window_bytes
        .is_some()
    {
        return;
    }

    let file_val = input.file_entries.and_then(|entries| entries.get(KEY));
    let env_var = input.env_entries.get(KEY);
    if file_val.is_none() && env_var.is_none() {
        return;
    }

    handled_keys.insert(KEY);
    let retired = zakura_network::zakura::DEFAULT_ZAKURA_RECEIVE_WINDOW;
    let handshake_kib = zakura_network::zakura::CONTROL_RECEIVE_BYTES / 1024;
    let file_also_retired = file_val.is_some_and(is_retired_receive_window_value);

    let message = match (env_var, file_also_retired) {
        (Some(env_var), true) => format!(
            "[network.zakura.quic] receive_window_bytes = {retired} (set in both the config file \
             and {env_var}) is now treated as unset, so the effective handshake receive window is \
             {handshake_kib} KiB (unset) rather than 32 MiB. Remove receive_window_bytes from \
             [network.zakura.quic] and unset {env_var}."
        ),
        (Some(env_var), false) => format!(
            "Environment variable {env_var} sets network.zakura.quic.receive_window_bytes = \
             {retired}, which is now treated as unset, so the effective handshake receive window \
             is {handshake_kib} KiB (unset) rather than 32 MiB. Unset {env_var}."
        ),
        (None, _) => format!(
            "[network.zakura.quic] receive_window_bytes = {retired} in the config file is now \
             treated as unset, so the effective handshake receive window is {handshake_kib} KiB \
             (unset) rather than 32 MiB. Remove receive_window_bytes from [network.zakura.quic]."
        ),
    };

    diagnostics.push(ConfigDiagnostic {
        kind: ConfigDiagnosticKind::BehaviorChange,
        setting: Some(KEY.to_owned()),
        message,
    });
}

/// Detect when the effective `network.zakura.bootstrap_peers` still names one
/// or more default seeds by their retired p2p-v2/3 node IDs.
fn check_retired_bootstrap_peers(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    const KEY: &str = "network.zakura.bootstrap_peers";
    let entries: Vec<&str> = input
        .config
        .network
        .zakura
        .bootstrap_peers
        .iter()
        .map(String::as_str)
        .collect();
    let retired_count = zakura_network::zakura::retired_seed_replacements(&entries)
        .into_iter()
        .flatten()
        .count();
    if retired_count == 0 {
        return;
    }

    handled_keys.insert(KEY);
    let in_file = file_has_key(input.file_entries, KEY);
    let env_vars = matching_env_vars(input.env_entries, KEY);
    let noun = if retired_count == 1 {
        "1 default seed entry"
    } else {
        "default seed entries"
    };
    let count_prefix = if retired_count == 1 {
        noun.to_owned()
    } else {
        format!("{retired_count} {noun}")
    };

    let message = match (in_file, env_vars.is_empty()) {
        (true, true) => format!(
            "[network.zakura] bootstrap_peers in the config file lists {count_prefix} by retired \
             p2p-v2/3 node IDs; zakurad start dials the current p2p-v2/5 seed IDs and updates \
             writable config files in place. Remove bootstrap_peers from [network.zakura] to \
             follow default seeds automatically."
        ),
        (false, false) => {
            let vars = env_vars.join(", ");
            format!(
                "Environment variable {vars} lists {count_prefix} in \
                 network.zakura.bootstrap_peers by retired p2p-v2/3 node IDs; zakurad start dials \
                 the current p2p-v2/5 seed IDs. Unset {vars} to follow default seeds \
                 automatically, or update it to the current p2p-v2/5 IDs."
            )
        }
        (true, false) => {
            let vars = env_vars.join(", ");
            format!(
                "[network.zakura] bootstrap_peers (configured via the config file and {vars}) \
                 lists {count_prefix} by retired p2p-v2/3 node IDs; zakurad start dials the \
                 current p2p-v2/5 seed IDs (and updates writable config files in place). Remove \
                 bootstrap_peers from [network.zakura] and unset {vars} to follow default seeds \
                 automatically."
            )
        }
        (false, true) => format!(
            "[network.zakura] bootstrap_peers lists {count_prefix} by retired p2p-v2/3 node IDs; \
             zakurad start dials the current p2p-v2/5 seed IDs. Remove bootstrap_peers from \
             [network.zakura] to follow default seeds automatically."
        ),
    };

    diagnostics.push(ConfigDiagnostic {
        kind: ConfigDiagnosticKind::BehaviorChange,
        setting: Some(KEY.to_owned()),
        message,
    });
}

/// Rule 5: For unstamped configuration files only, warn on any remaining leaf
/// setting that matches a historical default and differs from the current
/// default, without mutating the effective value.
fn check_stale_defaults(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &BTreeSet<&'static str>,
) {
    if input.file_config_version.is_some() {
        return;
    }
    let Some(file_entries) = input.file_entries else {
        return;
    };

    let catalog = default_catalog();
    let pkg_version = env!("CARGO_PKG_VERSION");

    for (key, file_val) in file_entries {
        if key == "config_version" || HOST_SPECIFIC_PATH_KEYS.contains(&key.as_str()) {
            continue;
        }
        if handled_keys.iter().any(|handled| key_matches(key, handled)) {
            continue;
        }
        if env_overrides_key(input.env_entries, key) {
            continue;
        }

        let Some(current_default) = catalog.current_default(key) else {
            continue;
        };
        if values_semantically_equal(file_val, current_default) {
            continue;
        }
        let Some(releases) = catalog.historical_releases(key, file_val) else {
            continue;
        };

        let (section, leaf) = split_section_and_leaf(key);
        let file_display = format_toml_value(file_val);
        let current_display = format_toml_value(current_default);
        let location = if section.is_empty() {
            leaf.to_owned()
        } else {
            format!("[{section}] {leaf}")
        };
        let remove_action = if section.is_empty() {
            format!("Remove {leaf}")
        } else {
            format!("Remove {leaf} from [{section}]")
        };

        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::StaleDefault,
            setting: Some(key.clone()),
            message: format!(
                "{location} = {file_display} matches the historical default from {releases}, \
                 while the current default is {current_display} (preserved effective value: \
                 {file_display}). {remove_action} to adopt the new default, or — if you set this \
                 value intentionally and have reviewed the rest of the file — add \
                 config_version = \"{pkg_version}\" at the top of the file."
            ),
        });
    }
}

/// Returns this crate's package version parsed as SemVer 2.0.
fn current_pkg_version() -> Version {
    Version::parse(env!("CARGO_PKG_VERSION")).expect("CARGO_PKG_VERSION is valid SemVer")
}

/// Flatten a [`toml::Table`] into dotted leaf paths, matching the loader's
/// normalized representation.
fn flatten_toml_table(table: &toml::Table) -> BTreeMap<String, toml::Value> {
    fn visit(table: &toml::Table, prefix: &str, out: &mut BTreeMap<String, toml::Value>) {
        if table.is_empty() {
            if !prefix.is_empty() {
                out.insert(prefix.to_owned(), toml::Value::Table(toml::Table::new()));
            }
            return;
        }
        for (key, value) in table {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            match value {
                toml::Value::Table(nested) => visit(nested, &path, out),
                leaf => {
                    out.insert(path, leaf.clone());
                }
            }
        }
    }

    let mut out = BTreeMap::new();
    visit(table, "", &mut out);
    out
}

/// Returns whether `candidate` equals `target` or addresses a nested field or
/// array element underneath `target`.
fn key_matches(candidate: &str, target: &str) -> bool {
    candidate == target
        || candidate
            .strip_prefix(target)
            .is_some_and(|rest| rest.starts_with('.') || rest.starts_with('['))
}

/// Returns whether the configuration file set `target` (either as a scalar/array
/// leaf or as a nested table under `target`).
fn file_has_key(file_entries: Option<&BTreeMap<String, toml::Value>>, target: &str) -> bool {
    file_entries.is_some_and(|entries| entries.keys().any(|key| key_matches(key, target)))
}

/// Returns all environment variable names targeting `target` (exact match,
/// nested field, or array index), in deterministic sorted order.
fn matching_env_vars(env_entries: &BTreeMap<String, String>, target: &str) -> Vec<String> {
    let mut vars: Vec<String> = env_entries
        .iter()
        .filter(|(key, _)| key_matches(key, target))
        .map(|(_, env_var)| env_var.clone())
        .collect();
    vars.sort();
    vars.dedup();
    vars
}

/// Returns whether any environment override targets `key`, a child/index under
/// `key`, or a parent path containing `key`.
fn env_overrides_key(env_entries: &BTreeMap<String, String>, key: &str) -> bool {
    env_entries
        .keys()
        .any(|env_key| key_matches(env_key, key) || key_matches(key, env_key))
}

/// Compare two TOML values semantically, treating equivalent human-readable
/// duration strings (such as `"0ms"` and `"0s"`, or `"0.5s"` and `"500ms"`)
/// as equal.
fn values_semantically_equal(a: &toml::Value, b: &toml::Value) -> bool {
    if a == b {
        return true;
    }
    match (a, b) {
        (toml::Value::String(sa), toml::Value::String(sb)) => {
            if let (Some(da), Some(db)) = (parse_human_duration(sa), parse_human_duration(sb)) {
                return da == db;
            }
            false
        }
        (toml::Value::Array(aa), toml::Value::Array(ab)) => {
            aa.len() == ab.len()
                && aa
                    .iter()
                    .zip(ab.iter())
                    .all(|(x, y)| values_semantically_equal(x, y))
        }
        (toml::Value::Table(ta), toml::Value::Table(tb)) => {
            ta.len() == tb.len()
                && ta.iter().all(|(k, vx)| {
                    tb.get(k)
                        .is_some_and(|vy| values_semantically_equal(vx, vy))
                })
        }
        _ => false,
    }
}

/// Parse a human-readable duration string using the same adapter Zakura's config
/// structs use.
fn parse_human_duration(value: &str) -> Option<Duration> {
    let deserializer = serde::de::value::StrDeserializer::<serde::de::value::Error>::new(value);
    zakura_chain::serialization::serde_adapters::duration::deserialize(deserializer).ok()
}

/// Format a [`Duration`] as a TOML string matching Zakura's canonical duration
/// serializer (for example `"500ms"` or `"1m 1s"`).
fn format_duration_toml(duration: Duration) -> String {
    #[derive(Serialize)]
    struct DurationWrapper(
        #[serde(with = "zakura_chain::serialization::serde_adapters::duration")] Duration,
    );

    let encoded = serde_json::to_value(DurationWrapper(duration))
        .expect("human duration always serializes to a JSON string");
    let text = encoded
        .as_str()
        .expect("human duration serializer emits a string");
    toml_basic_string(text)
}

/// Format a [`zakura_network::P2pStack`] as its TOML string literal.
fn format_p2p_stack(stack: zakura_network::P2pStack) -> String {
    let label = match stack {
        zakura_network::P2pStack::Default => "default",
        zakura_network::P2pStack::Legacy => "legacy",
        zakura_network::P2pStack::Zakura => "zakura",
        zakura_network::P2pStack::Dual => "dual",
    };
    toml_basic_string(label)
}

/// Returns whether a raw TOML value matches the retired 32 MiB
/// `receive_window_bytes` value (`33554432`).
fn is_retired_receive_window_value(value: &toml::Value) -> bool {
    let retired = i64::from(zakura_network::zakura::DEFAULT_ZAKURA_RECEIVE_WINDOW);
    match value {
        toml::Value::Integer(n) => *n == retired,
        toml::Value::String(s) => s.parse::<i64>().ok() == Some(retired),
        _ => false,
    }
}

/// Format a [`toml::Value`] concisely for operator warnings without requiring
/// `toml`'s `display` feature in production dependencies.
fn format_toml_value(value: &toml::Value) -> String {
    match value {
        toml::Value::Boolean(b) => b.to_string(),
        toml::Value::Integer(i) => i.to_string(),
        toml::Value::Float(f) => f.to_string(),
        toml::Value::String(s) => toml_basic_string(s),
        toml::Value::Datetime(dt) => dt.to_string(),
        toml::Value::Array(items) => {
            if items.is_empty() {
                return "[]".to_owned();
            }
            if items.len() <= 3 {
                let rendered: Vec<String> = items.iter().map(format_toml_value).collect();
                let joined = format!("[{}]", rendered.join(", "));
                if joined.len() <= 80 {
                    return joined;
                }
            }
            format!("[{} entries]", items.len())
        }
        toml::Value::Table(entries) => {
            if entries.is_empty() {
                "{}".to_owned()
            } else {
                format!("{{{} entries}}", entries.len())
            }
        }
    }
}

/// Split `"a.b.c"` into `("a.b", "c")`, or `("", "c")` for top-level keys.
fn split_section_and_leaf(key: &str) -> (&str, &str) {
    key.rsplit_once('.').unwrap_or(("", key))
}

/// Convert a flattened config key (for example `"network.advert_delay"`) into
/// its canonical `ZAKURA_*` environment variable name.
fn env_var_name_for_key(key: &str) -> String {
    format!("ZAKURA_{}", key.replace('.', "__").to_ascii_uppercase())
}

/// Format a non-empty sorted list of indices into [`HISTORICAL_UNSTAMPED_FIXTURES`]
/// concisely: single release (`"v1.8.5"`), pair (`"v1.8.4 and v1.8.5"`),
/// contiguous range (`"v1.0.2 through v1.9.0-rc2"`), or comma-separated list.
fn format_release_list(indices: &[usize]) -> String {
    match indices {
        [] => String::new(),
        [only] => HISTORICAL_UNSTAMPED_FIXTURES[*only].release.to_owned(),
        [first, second] => format!(
            "{} and {}",
            HISTORICAL_UNSTAMPED_FIXTURES[*first].release,
            HISTORICAL_UNSTAMPED_FIXTURES[*second].release
        ),
        many => {
            let is_contiguous = many.windows(2).all(|pair| pair[1] == pair[0] + 1);
            if is_contiguous {
                format!(
                    "{} through {}",
                    HISTORICAL_UNSTAMPED_FIXTURES[many[0]].release,
                    HISTORICAL_UNSTAMPED_FIXTURES[many[many.len() - 1]].release
                )
            } else {
                many.iter()
                    .map(|&idx| HISTORICAL_UNSTAMPED_FIXTURES[idx].release)
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use super::*;

    /// Every unstamped `v*.toml` fixture on disk must be listed in
    /// `HISTORICAL_UNSTAMPED_FIXTURES`, and no stamped `v*.toml` fixture may be.
    #[test]
    fn all_unstamped_v_fixtures_are_cataloged() {
        let configs_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/common/configs");
        let mut unstamped_on_disk = BTreeSet::new();
        let mut stamped_on_disk = BTreeSet::new();

        for entry in fs::read_dir(&configs_dir).expect("config fixture directory is readable") {
            let path = entry.expect("fixture entry is readable").path();
            let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if !file_name.starts_with('v') || !file_name.ends_with(".toml") {
                continue;
            }
            let text = fs::read_to_string(&path).expect("fixture file is readable");
            let table: toml::Table = toml::from_str(&text)
                .unwrap_or_else(|error| panic!("{file_name} must be valid TOML: {error}"));
            if table.contains_key("config_version") {
                stamped_on_disk.insert(file_name.to_owned());
            } else {
                unstamped_on_disk.insert(file_name.to_owned());
            }
        }

        let cataloged: BTreeSet<String> = HISTORICAL_UNSTAMPED_FIXTURES
            .iter()
            .map(|fixture| fixture.file_name.to_owned())
            .collect();

        assert_eq!(
            cataloged.len(),
            HISTORICAL_UNSTAMPED_FIXTURES.len(),
            "HISTORICAL_UNSTAMPED_FIXTURES must not contain duplicate filenames"
        );
        assert_eq!(
            cataloged, unstamped_on_disk,
            "HISTORICAL_UNSTAMPED_FIXTURES must match all unstamped v*.toml fixtures on disk"
        );
        for stamped in &stamped_on_disk {
            assert!(
                !cataloged.contains(stamped),
                "stamped fixture {stamped} must not appear in HISTORICAL_UNSTAMPED_FIXTURES"
            );
        }
        assert!(
            !stamped_on_disk.is_empty(),
            "expected at least the current version's stamped v*.toml fixture on disk"
        );
    }

    #[test]
    fn duration_semantic_equality_handles_equivalent_spellings() {
        assert!(values_semantically_equal(
            &toml::Value::String("0ms".to_owned()),
            &toml::Value::String("0s".to_owned()),
        ));
        assert!(values_semantically_equal(
            &toml::Value::String("0.5s".to_owned()),
            &toml::Value::String("500ms".to_owned()),
        ));
        assert!(values_semantically_equal(
            &toml::Value::String("60s".to_owned()),
            &toml::Value::String("1m".to_owned()),
        ));
        assert!(!values_semantically_equal(
            &toml::Value::String("0s".to_owned()),
            &toml::Value::String("500ms".to_owned()),
        ));
        assert!(!values_semantically_equal(
            &toml::Value::String("Mainnet".to_owned()),
            &toml::Value::String("Testnet".to_owned()),
        ));
    }

    #[test]
    fn format_toml_value_formats_scalars_and_summarizes_long_arrays() {
        assert_eq!(format_toml_value(&toml::Value::Boolean(true)), "true");
        assert_eq!(format_toml_value(&toml::Value::Integer(250_000)), "250000");
        assert_eq!(
            format_toml_value(&toml::Value::String("500ms".to_owned())),
            "\"500ms\""
        );
        assert_eq!(format_toml_value(&toml::Value::Array(vec![])), "[]");
        assert_eq!(
            format_toml_value(&toml::Value::Array(vec![
                toml::Value::Integer(1),
                toml::Value::Integer(2),
            ])),
            "[1, 2]"
        );
        assert_eq!(
            format_toml_value(&toml::Value::Array(vec![
                toml::Value::Integer(1),
                toml::Value::Integer(2),
                toml::Value::Integer(3),
                toml::Value::Integer(4),
            ])),
            "[4 entries]"
        );
        assert_eq!(
            format_toml_value(&toml::Value::Table(toml::Table::new())),
            "{}"
        );
    }

    #[test]
    fn format_release_list_formats_single_pair_range_and_non_contiguous() {
        assert_eq!(format_release_list(&[5]), "v1.8.5");
        assert_eq!(format_release_list(&[4, 5]), "v1.8.4 and v1.8.5");
        assert_eq!(format_release_list(&[1, 2, 3, 4]), "v1.0.2 through v1.8.4");
        assert_eq!(format_release_list(&[0, 2, 5]), "v1.0.0, v1.7.0, v1.8.5");
    }
}

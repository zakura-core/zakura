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
//!    (including precedence-accurate shadowing by a higher- or equal-rank
//!    canonical/replacement key), or emitting a single combined `StaleDefault`
//!    when a pre-sparse file carries a historical default under a renamed key
//!    that differs from the current default.
//! 4. **Behavior changes**: warn when explicit values trigger compatibility
//!    coercions (`network.zakura.quic.receive_window_bytes = 33554432` or
//!    retired p2p-v2/3 seed node IDs in `network.zakura.bootstrap_peers`).
//! 5. **Stale defaults (pre-sparse files only)**: compare every remaining leaf
//!    in an unstamped file (or a file stamped below `1.10.3`) against the
//!    historical default catalog and current defaults; warn only when the value
//!    matches a historical default that has since changed, while preserving
//!    explicit operator values untouched.

use std::collections::{BTreeMap, BTreeSet};

use semver::Version;

use crate::config::{
    template::toml_basic_string, ConfigDiagnostic, ConfigDiagnosticKind, ZakuradConfig,
};

mod catalog;

use catalog::{
    default_catalog, format_duration_toml, format_p2p_stack_toml, format_toml_value,
    is_pre_sparse_config, p2p_stack_str, values_semantically_equal, HOST_SPECIFIC_PATH_KEYS,
};

/// One environment variable override recorded by the config loader.
#[derive(Clone, Debug)]
pub(super) struct EnvEntry {
    /// Precedence rank (`1` for the first env prefix, `2` for the second, etc.;
    /// configuration file entries carry rank `0`).
    pub(super) prefix_rank: usize,
    /// Exact environment variable name (for example `ZAKURA_NETWORK__ADVERT_DELAY`).
    pub(super) raw_name: String,
    /// Parsed environment value before Serde deserialization.
    pub(super) value: toml::Value,
}

/// Inputs required to run configuration migration and deprecation diagnostics.
pub(super) struct DiagnosticInput<'a> {
    /// The fully deserialized effective configuration.
    pub(super) config: &'a ZakuradConfig,
    /// The parsed `config_version` from the configuration file, if present.
    pub(super) file_config_version: Option<&'a Version>,
    /// Flattened leaf entries from the normalized configuration file table
    /// (before environment overrides were merged), if a file was loaded.
    pub(super) file_entries: Option<&'a BTreeMap<String, toml::Value>>,
    /// Normalized environment override keys mapped to every matched env entry.
    pub(super) env_entries: &'a BTreeMap<String, Vec<EnvEntry>>,
}

/// Legacy boolean P2P stack keys that cannot be combined with `network.p2p_stack`.
const LEGACY_P2P_STACK_KEYS: [&str; 3] = [
    "network.legacy_p2p",
    "network.v2_p2p",
    "network.enable_p2p_v2",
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
            let configured = format_p2p_stack_toml(config.network.p2p_stack);
            let resolved =
                format_p2p_stack_toml(config.network.p2p_stack.resolve(&config.network.network));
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
    /// Additional non-canonical keys that also shadow `old_key` at equal or
    /// higher precedence (for example `network.v2_p2p` shadowing `network.enable_p2p_v2`).
    extra_shadow_keys: &'static [&'static str],
    /// Formats the true effective value of `canonical_key` as a TOML value literal.
    effective_toml_value: fn(&ZakuradConfig) -> String,
    /// Formats the true effective value of `canonical_key` for unquoted environment
    /// variable suggestions.
    effective_env_value: fn(&ZakuradConfig) -> String,
    /// Whether the legacy key and canonical key share the same value domain
    /// (allowing direct stale-default comparison against `canonical_key`'s current default).
    same_value_type: bool,
}

const RENAMED_SETTINGS: &[RenamedSettingSpec] = &[
    RenamedSettingSpec {
        old_key: "network.advert_delay_max",
        canonical_key: "network.advert_delay",
        extra_shadow_keys: &[],
        effective_toml_value: |config| format_duration_toml(config.network.advert_delay),
        effective_env_value: |config| catalog::format_duration_str(config.network.advert_delay),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.advert_window_max",
        canonical_key: "network.advert_window_small_block",
        extra_shadow_keys: &[],
        effective_toml_value: |config| config.network.advert_window_small_block.to_string(),
        effective_env_value: |config| config.network.advert_window_small_block.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.advert_window_min",
        canonical_key: "network.advert_window_full_block",
        extra_shadow_keys: &[],
        effective_toml_value: |config| config.network.advert_window_full_block.to_string(),
        effective_env_value: |config| config.network.advert_window_full_block.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.enable_p2p_v2",
        canonical_key: "network.p2p_stack",
        extra_shadow_keys: &["network.v2_p2p"],
        effective_toml_value: |config| format_p2p_stack_toml(config.network.p2p_stack),
        effective_env_value: |config| p2p_stack_str(config.network.p2p_stack).to_owned(),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "network.legacy_p2p",
        canonical_key: "network.p2p_stack",
        extra_shadow_keys: &[],
        effective_toml_value: |config| format_p2p_stack_toml(config.network.p2p_stack),
        effective_env_value: |config| p2p_stack_str(config.network.p2p_stack).to_owned(),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "network.new_peer_interval",
        canonical_key: "network.crawl_new_peer_interval",
        extra_shadow_keys: &[],
        effective_toml_value: |config| format_duration_toml(config.network.crawl_new_peer_interval),
        effective_env_value: |config| {
            catalog::format_duration_str(config.network.crawl_new_peer_interval)
        },
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "network.v2_p2p",
        canonical_key: "network.p2p_stack",
        extra_shadow_keys: &[],
        effective_toml_value: |config| format_p2p_stack_toml(config.network.p2p_stack),
        effective_env_value: |config| p2p_stack_str(config.network.p2p_stack).to_owned(),
        same_value_type: false,
    },
    RenamedSettingSpec {
        old_key: "sync.lookahead_limit",
        canonical_key: "sync.checkpoint_verify_concurrency_limit",
        extra_shadow_keys: &[],
        effective_toml_value: |config| config.sync.checkpoint_verify_concurrency_limit.to_string(),
        effective_env_value: |config| config.sync.checkpoint_verify_concurrency_limit.to_string(),
        same_value_type: true,
    },
    RenamedSettingSpec {
        old_key: "sync.max_concurrent_block_requests",
        canonical_key: "sync.download_concurrency_limit",
        extra_shadow_keys: &[],
        effective_toml_value: |config| config.sync.download_concurrency_limit.to_string(),
        effective_env_value: |config| config.sync.download_concurrency_limit.to_string(),
        same_value_type: true,
    },
];

/// Where a diagnosed configuration setting was supplied.
enum SourceAttribution {
    FileOnly,
    EnvOnly(Vec<String>),
    FileAndEnv(Vec<String>),
}

impl SourceAttribution {
    fn new(in_file: bool, env_vars: Vec<String>) -> Option<Self> {
        match (in_file, env_vars.is_empty()) {
            (true, true) => Some(Self::FileOnly),
            (false, false) => Some(Self::EnvOnly(env_vars)),
            (true, false) => Some(Self::FileAndEnv(env_vars)),
            (false, true) => None,
        }
    }

    /// Format a sentence lead naming `key` and its source(s), for example:
    /// - `"[tracing] use_journald in the config file"`
    /// - `"Environment variable ZEBRA_TRACING__USE_JOURNALD sets tracing.use_journald"`
    /// - `"[tracing] use_journald (set in both the config file and ZAKURA_TRACING__USE_JOURNALD)"`
    fn subject(&self, key: &str, value_suffix: &str) -> String {
        let (section, leaf) = split_section_and_leaf(key);
        let file_label = format_section_leaf(section, leaf);
        match self {
            Self::FileOnly => format!("{file_label}{value_suffix} in the config file"),
            Self::EnvOnly(vars) => {
                let (noun, verb) = env_var_phrase(vars.len());
                format!("{noun} {} {verb} {key}{value_suffix}", vars.join(", "))
            }
            Self::FileAndEnv(vars) => format!(
                "{file_label}{value_suffix} (set in both the config file and {})",
                vars.join(", ")
            ),
        }
    }

    /// Format a removal instruction naming the exact file key and/or env var(s).
    fn remove_action(&self, key: &str) -> String {
        let (section, leaf) = split_section_and_leaf(key);
        let file_remove = if section.is_empty() {
            format!("Remove {leaf}")
        } else {
            format!("Remove {leaf} from [{section}]")
        };
        match self {
            Self::FileOnly => format!("{file_remove}."),
            Self::EnvOnly(vars) => format!("Unset {}.", vars.join(", ")),
            Self::FileAndEnv(vars) => format!("{file_remove} and unset {}.", vars.join(", ")),
        }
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
        let Some(source) = SourceAttribution::new(in_file, env_vars) else {
            continue;
        };

        let reason = (spec.reason)(input.config);
        let subject = source.subject(spec.key, "");
        let remove = source.remove_action(spec.key);
        let clause = match source {
            SourceAttribution::EnvOnly(_) => "which is deprecated and ignored",
            SourceAttribution::FileOnly | SourceAttribution::FileAndEnv(_) => {
                "is deprecated and ignored"
            }
        };
        let sep = match source {
            SourceAttribution::EnvOnly(_) => ", ",
            SourceAttribution::FileOnly | SourceAttribution::FileAndEnv(_) => " ",
        };

        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::IgnoredSetting,
            setting: Some(spec.key.to_owned()),
            message: format!("{subject}{sep}{clause}; {reason}. {remove}"),
        });
    }
}

/// Rule 3: Warn on renamed/aliased settings, reporting the true effective value
/// (including precedence-accurate shadowing) or combining with `StaleDefault`
/// when a pre-sparse file carries a changed historical default under the old name.
fn check_renamed_settings(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &mut BTreeSet<&'static str>,
) {
    let multiple_legacy_p2p = LEGACY_P2P_STACK_KEYS
        .iter()
        .filter(|&&key| {
            file_has_key(input.file_entries, key)
                || !matching_env_vars(input.env_entries, key).is_empty()
        })
        .count()
        > 1;

    for spec in RENAMED_SETTINGS {
        handled_keys.insert(spec.old_key);

        let old_file_val = input
            .file_entries
            .and_then(|entries| entries.get(spec.old_key));
        let old_env_vars = matching_env_vars(input.env_entries, spec.old_key);
        let Some(source) = SourceAttribution::new(old_file_val.is_some(), old_env_vars) else {
            continue;
        };

        let old_rank = max_rank_for_key(input, spec.old_key)
            .expect("source is present so old_key has a precedence rank");
        let effective_toml = (spec.effective_toml_value)(input.config);
        let effective_env = (spec.effective_env_value)(input.config);

        let (old_section, old_leaf) = split_section_and_leaf(spec.old_key);
        let (new_section, new_leaf) = split_section_and_leaf(spec.canonical_key);

        // Compare actual source precedence: a shadower (canonical key or higher-level
        // alias such as `network.v2_p2p` for `network.enable_p2p_v2`) overrides
        // `old_key` when its precedence rank is greater than or equal to `old_key`'s.
        if let Some((shadow_rank, shadow_source)) = highest_shadower(input, spec) {
            if shadow_rank >= old_rank {
                let subject = source.subject(spec.old_key, "");
                let remove = source.remove_action(spec.old_key);
                let rename_clause = match source {
                    SourceAttribution::EnvOnly(_) => format!(
                        "(renamed to {}) and is overridden by {shadow_source}",
                        spec.canonical_key
                    ),
                    SourceAttribution::FileOnly | SourceAttribution::FileAndEnv(_) => format!(
                        "was renamed to [{new_section}] {new_leaf} and is overridden by \
                         {shadow_source}"
                    ),
                };

                diagnostics.push(ConfigDiagnostic {
                    kind: ConfigDiagnosticKind::RenamedSetting,
                    setting: Some(spec.old_key.to_owned()),
                    message: format!(
                        "{subject} {rename_clause} (effective {} = {effective_toml}). {remove}",
                        spec.canonical_key
                    ),
                });
                continue;
            }
        }

        // Combined `StaleDefault` for pre-sparse files: the legacy key came solely
        // from the file, matches a historical default for the legacy key, and
        // differs from the current default for the canonical key.
        if matches!(source, SourceAttribution::FileOnly)
            && is_pre_sparse_config(input.file_config_version)
            && spec.same_value_type
        {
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
                                 (preserved effective {} = {effective_toml}). Remove {old_leaf} \
                                 from [{old_section}] to adopt the new default, or rename it to \
                                 {new_leaf} = {effective_toml} in [{new_section}] if you set this \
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
        let is_p2p_stack_migration = spec.canonical_key == "network.p2p_stack";
        let file_action = if spec.same_value_type {
            format!(
                "Rename {old_leaf} to {new_leaf} in [{new_section}], or remove it to use the \
                 default."
            )
        } else if is_p2p_stack_migration && multiple_legacy_p2p {
            format!(
                "Replace all legacy P2P stack keys (legacy_p2p, v2_p2p, enable_p2p_v2) with \
                 {new_leaf} = {effective_toml} in [{new_section}], or remove them to use the \
                 default (zakurad rejects combining p2p_stack with any legacy key)."
            )
        } else {
            format!(
                "Replace {old_leaf} with {new_leaf} = {effective_toml} in [{new_section}], or \
                 remove it to use the default."
            )
        };
        let env_action = |vars: &str| {
            if spec.same_value_type {
                format!("Use {canonical_env} instead of {vars}.")
            } else if is_p2p_stack_migration && multiple_legacy_p2p {
                format!(
                    "Unset {vars} (and all other legacy P2P stack variables) and set \
                     {canonical_env}={effective_env} if needed (zakurad rejects combining \
                     p2p_stack with any legacy key)."
                )
            } else {
                format!("Unset {vars} and set {canonical_env}={effective_env} if needed.")
            }
        };

        let message = match &source {
            SourceAttribution::FileOnly => format!(
                "{} was renamed to [{new_section}] {new_leaf} (effective {} = {effective_toml}). \
                 {file_action}",
                source.subject(spec.old_key, ""),
                spec.canonical_key
            ),
            SourceAttribution::EnvOnly(vars) => {
                let joined = vars.join(", ");
                format!(
                    "{}, which was renamed to {} (effective {} = {effective_toml}). {}",
                    source.subject(spec.old_key, ""),
                    spec.canonical_key,
                    spec.canonical_key,
                    env_action(&joined)
                )
            }
            SourceAttribution::FileAndEnv(vars) => {
                let joined = vars.join(", ");
                format!(
                    "{} was renamed to [{new_section}] {new_leaf} \
                     (effective {} = {effective_toml}). {file_action} {}",
                    source.subject(spec.old_key, ""),
                    spec.canonical_key,
                    env_action(&joined)
                )
            }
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

    let file_is_retired = input
        .file_entries
        .and_then(|entries| entries.get(KEY))
        .is_some_and(is_retired_receive_window_value);
    let retired_env_vars = matching_env_vars_where(input.env_entries, KEY, |entry| {
        is_retired_receive_window_value(&entry.value)
    });
    let Some(source) = SourceAttribution::new(file_is_retired, retired_env_vars) else {
        return;
    };

    handled_keys.insert(KEY);
    let retired = zakura_network::zakura::DEFAULT_ZAKURA_RECEIVE_WINDOW;
    let handshake_kib = zakura_network::zakura::CONTROL_RECEIVE_BYTES / 1024;
    let value_suffix = format!(" = {retired}");
    let subject = source.subject(KEY, &value_suffix);
    let remove = source.remove_action(KEY);
    let clause = match source {
        SourceAttribution::EnvOnly(_) => {
            format!(
                ", which is now treated as unset, so the effective handshake receive window is \
                 {handshake_kib} KiB (unset) rather than 32 MiB."
            )
        }
        SourceAttribution::FileOnly | SourceAttribution::FileAndEnv(_) => {
            format!(
                " is now treated as unset, so the effective handshake receive window is \
                 {handshake_kib} KiB (unset) rather than 32 MiB."
            )
        }
    };

    diagnostics.push(ConfigDiagnostic {
        kind: ConfigDiagnosticKind::BehaviorChange,
        setting: Some(KEY.to_owned()),
        message: format!("{subject}{clause} {remove}"),
    });
}

/// Detect when the effective `network.zakura.bootstrap_peers` still names one
/// or more default seeds by their retired p2p-v2/3 node IDs, attributing the
/// warning only to sources that actually contain retired seed IDs.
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
    let file_has_retired = input
        .file_entries
        .and_then(|entries| entries.get(KEY))
        .is_some_and(toml_value_has_retired_seed);
    let retired_env_vars = matching_env_vars_where(input.env_entries, KEY, |entry| {
        toml_value_has_retired_seed(&entry.value)
    });
    let count_phrase = if retired_count == 1 {
        "1 default seed entry".to_owned()
    } else {
        format!("{retired_count} default seed entries")
    };

    let message = match SourceAttribution::new(file_has_retired, retired_env_vars) {
        Some(SourceAttribution::FileOnly) => format!(
            "[network.zakura] bootstrap_peers in the config file lists {count_phrase} by retired \
             p2p-v2/3 node IDs; zakurad start dials the current p2p-v2/5 seed IDs and updates \
             writable config files in place. Remove bootstrap_peers from [network.zakura] to \
             follow default seeds automatically."
        ),
        Some(SourceAttribution::EnvOnly(vars)) => {
            let joined = vars.join(", ");
            let (noun, _) = env_var_phrase(vars.len());
            let list_verb = if vars.len() == 1 { "lists" } else { "list" };
            format!(
                "{noun} {joined} {list_verb} {count_phrase} in network.zakura.bootstrap_peers by \
                 retired p2p-v2/3 node IDs; zakurad start dials the current p2p-v2/5 seed IDs. \
                 Unset {joined} to follow default seeds automatically, or update to the current \
                 p2p-v2/5 IDs."
            )
        }
        Some(SourceAttribution::FileAndEnv(vars)) => {
            let joined = vars.join(", ");
            format!(
                "[network.zakura] bootstrap_peers (set in both the config file and {joined}) \
                 lists {count_phrase} by retired p2p-v2/3 node IDs; zakurad start dials the \
                 current p2p-v2/5 seed IDs (and updates writable config files in place). Remove \
                 bootstrap_peers from [network.zakura] and unset {joined} to follow default seeds \
                 automatically."
            )
        }
        None => format!(
            "[network.zakura] bootstrap_peers lists {count_phrase} by retired p2p-v2/3 node IDs; \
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

/// Rule 5: For pre-sparse configuration files (unstamped or `config_version`
/// below `1.10.3`), warn on any remaining leaf setting that matches a historical
/// default and differs from the current default, without mutating the effective
/// value.
fn check_stale_defaults(
    input: &DiagnosticInput<'_>,
    diagnostics: &mut Vec<ConfigDiagnostic>,
    handled_keys: &BTreeSet<&'static str>,
) {
    if !is_pre_sparse_config(input.file_config_version) {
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
        let location = format_section_leaf(section, leaf);

        let remove_clause = if matches!(
            key.as_str(),
            "network.tcp_warmup.first_chunk_bytes" | "network.tcp_warmup.max_chunk_bytes"
        ) {
            "Remove both first_chunk_bytes and max_chunk_bytes from [network.tcp_warmup] together \
             to adopt the new defaults (800000 and 1600000; leaving only one falls back to the \
             legacy pair 14000 and 2097144)"
                .to_owned()
        } else if section.is_empty() {
            format!("Remove {leaf} to adopt the new default")
        } else {
            format!("Remove {leaf} from [{section}] to adopt the new default")
        };

        diagnostics.push(ConfigDiagnostic {
            kind: ConfigDiagnosticKind::StaleDefault,
            setting: Some(key.clone()),
            message: format!(
                "{location} = {file_display} matches the historical default from {releases}, \
                 while the current default is {current_display} (preserved effective value: \
                 {file_display}). {remove_clause}, or — if you set this value intentionally and \
                 have reviewed the rest of the file — add config_version = \"{pkg_version}\" at \
                 the top of the file."
            ),
        });
    }
}

/// Returns this crate's package version parsed as SemVer 2.0.
fn current_pkg_version() -> Version {
    Version::parse(env!("CARGO_PKG_VERSION")).expect("CARGO_PKG_VERSION is valid SemVer")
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
fn matching_env_vars(env_entries: &BTreeMap<String, Vec<EnvEntry>>, target: &str) -> Vec<String> {
    matching_env_vars_where(env_entries, target, |_| true)
}

/// Returns all environment variable names targeting `target` whose [`EnvEntry`]
/// satisfies `predicate`, in deterministic sorted order.
fn matching_env_vars_where(
    env_entries: &BTreeMap<String, Vec<EnvEntry>>,
    target: &str,
    predicate: impl Fn(&EnvEntry) -> bool,
) -> Vec<String> {
    let mut vars: Vec<String> = env_entries
        .iter()
        .filter(|(key, _)| key_matches(key, target))
        .flat_map(|(_, entries)| entries.iter())
        .filter(|entry| predicate(entry))
        .map(|entry| entry.raw_name.clone())
        .collect();
    vars.sort();
    vars.dedup();
    vars
}

/// Returns the highest precedence rank (`0` for file, `>= 1` for env prefixes)
/// at which `target` is present, or `None` if absent everywhere.
fn max_rank_for_key(input: &DiagnosticInput<'_>, target: &str) -> Option<usize> {
    let mut rank = file_has_key(input.file_entries, target).then_some(0);
    for (key, entries) in input.env_entries {
        if key_matches(key, target) {
            for entry in entries {
                rank =
                    Some(rank.map_or(entry.prefix_rank, |current| current.max(entry.prefix_rank)));
            }
        }
    }
    rank
}

/// Find the highest-precedence key among `spec.canonical_key` and
/// `spec.extra_shadow_keys` that is present, returning `(rank, source_description)`.
fn highest_shadower(
    input: &DiagnosticInput<'_>,
    spec: &RenamedSettingSpec,
) -> Option<(usize, String)> {
    let mut best: Option<(usize, String)> = None;
    for shadow_key in
        std::iter::once(spec.canonical_key).chain(spec.extra_shadow_keys.iter().copied())
    {
        let Some(rank) = max_rank_for_key(input, shadow_key) else {
            continue;
        };
        let is_higher = best.as_ref().is_none_or(|&(best_rank, _)| rank > best_rank);
        if is_higher {
            let source_desc = if rank > 0 {
                matching_env_vars_where(input.env_entries, shadow_key, |entry| {
                    entry.prefix_rank == rank
                })
                .join(", ")
            } else {
                let (section, leaf) = split_section_and_leaf(shadow_key);
                format!("{} in the config file", format_section_leaf(section, leaf))
            };
            best = Some((rank, source_desc));
        }
    }
    best
}

/// Returns whether any environment override targets `key`, a child/index under
/// `key`, or a parent path containing `key`.
fn env_overrides_key(env_entries: &BTreeMap<String, Vec<EnvEntry>>, key: &str) -> bool {
    env_entries
        .keys()
        .any(|env_key| key_matches(env_key, key) || key_matches(key, env_key))
}

/// Returns whether a raw TOML value matches the retired 32 MiB
/// `receive_window_bytes` value (`33554432`), including legacy string and float
/// scalar coercions supported by the config loader.
fn is_retired_receive_window_value(value: &toml::Value) -> bool {
    let retired_u32 = zakura_network::zakura::DEFAULT_ZAKURA_RECEIVE_WINDOW;
    let retired_i64 = i64::from(retired_u32);
    let retired_f64 = f64::from(retired_u32);
    match value {
        toml::Value::Integer(n) => *n == retired_i64,
        toml::Value::Float(f) => f.is_finite() && f.round() == retired_f64,
        toml::Value::String(s) => {
            s.parse::<i64>().ok() == Some(retired_i64)
                || s.parse::<f64>()
                    .ok()
                    .is_some_and(|f| f.is_finite() && f.round() == retired_f64)
        }
        _ => false,
    }
}

/// Returns whether `value` (either a single `bootstrap_peers` string or an
/// array of strings) contains at least one retired p2p-v2/3 seed node ID.
fn toml_value_has_retired_seed(value: &toml::Value) -> bool {
    match value {
        toml::Value::String(entry) => {
            zakura_network::zakura::retired_seed_replacements(&[entry.as_str()])
                .into_iter()
                .any(|replacement| replacement.is_some())
        }
        toml::Value::Array(items) => {
            let entries: Vec<&str> = items.iter().filter_map(toml::Value::as_str).collect();
            zakura_network::zakura::retired_seed_replacements(&entries)
                .into_iter()
                .any(|replacement| replacement.is_some())
        }
        _ => false,
    }
}

/// Split `"a.b.c"` into `("a.b", "c")`, or `("", "c")` for top-level keys.
fn split_section_and_leaf(key: &str) -> (&str, &str) {
    key.rsplit_once('.').unwrap_or(("", key))
}

/// Format `("[section] leaf")` or `"leaf"` for top-level keys.
fn format_section_leaf(section: &str, leaf: &str) -> String {
    if section.is_empty() {
        leaf.to_owned()
    } else {
        format!("[{section}] {leaf}")
    }
}

/// Singular/plural noun and verb for environment variable count.
fn env_var_phrase(count: usize) -> (&'static str, &'static str) {
    if count == 1 {
        ("Environment variable", "sets")
    } else {
        ("Environment variables", "set")
    }
}

/// Convert a flattened config key (for example `"network.advert_delay"`) into
/// its canonical `ZAKURA_*` environment variable name.
fn env_var_name_for_key(key: &str) -> String {
    format!("ZAKURA_{}", key.replace('.', "__").to_ascii_uppercase())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn env_entry(prefix_rank: usize, raw_name: &str, value: toml::Value) -> EnvEntry {
        EnvEntry {
            prefix_rank,
            raw_name: raw_name.to_owned(),
            value,
        }
    }

    /// Higher-rank `ZAKURA_*` legacy override beats lower-rank file canonical key
    /// and lower-rank `ZEBRA_*` canonical key, so `diagnose` must NOT falsely
    /// report the legacy key as shadowed by the lower-rank source.
    #[test]
    fn renamed_shadowing_respects_cross_source_precedence_rank() {
        let mut config = ZakuradConfig::default();
        config.network.advert_delay = Duration::ZERO;

        // Direction 1: ZAKURA_* legacy (rank 2) overrides file canonical (rank 0).
        let mut file_entries = BTreeMap::new();
        file_entries.insert(
            "network.advert_delay".to_owned(),
            toml::Value::String("250ms".to_owned()),
        );
        let mut env_entries = BTreeMap::new();
        env_entries.insert(
            "network.advert_delay_max".to_owned(),
            vec![env_entry(
                2,
                "ZAKURA_NETWORK__ADVERT_DELAY_MAX",
                toml::Value::String("0s".to_owned()),
            )],
        );
        let diags = diagnose(&DiagnosticInput {
            config: &config,
            file_config_version: None,
            file_entries: Some(&file_entries),
            env_entries: &env_entries,
        });
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].kind, ConfigDiagnosticKind::RenamedSetting);
        assert!(
            !diags[0].message.contains("overridden by"),
            "higher-rank env legacy key must not be called overridden by lower-rank file: {}",
            diags[0].message
        );
        assert!(diags[0]
            .message
            .contains("ZAKURA_NETWORK__ADVERT_DELAY_MAX"));
        assert!(diags[0].message.contains("\"0s\""));

        // Direction 2: ZAKURA_* legacy (rank 2) overrides ZEBRA_* canonical (rank 1).
        let mut env_entries = BTreeMap::new();
        env_entries.insert(
            "network.advert_delay".to_owned(),
            vec![env_entry(
                1,
                "ZEBRA_NETWORK__ADVERT_DELAY",
                toml::Value::String("250ms".to_owned()),
            )],
        );
        env_entries.insert(
            "network.advert_delay_max".to_owned(),
            vec![env_entry(
                2,
                "ZAKURA_NETWORK__ADVERT_DELAY_MAX",
                toml::Value::String("0s".to_owned()),
            )],
        );
        let diags = diagnose(&DiagnosticInput {
            config: &config,
            file_config_version: None,
            file_entries: None,
            env_entries: &env_entries,
        });
        assert_eq!(diags.len(), 1);
        assert_eq!(diags[0].kind, ConfigDiagnosticKind::RenamedSetting);
        assert!(
            !diags[0].message.contains("overridden by"),
            "ZAKURA_* legacy key must not be called overridden by ZEBRA_* canonical: {}",
            diags[0].message
        );

        // Direction 3: ZAKURA_NETWORK__V2_P2P (rank 2) shadows ZEBRA_NETWORK__ENABLE_P2P_V2 (rank 1).
        let mut p2p_config = ZakuradConfig::default();
        p2p_config.network.p2p_stack = zakura_network::P2pStack::Dual;
        let mut env_entries = BTreeMap::new();
        env_entries.insert(
            "network.enable_p2p_v2".to_owned(),
            vec![env_entry(
                1,
                "ZEBRA_NETWORK__ENABLE_P2P_V2",
                toml::Value::Boolean(false),
            )],
        );
        env_entries.insert(
            "network.v2_p2p".to_owned(),
            vec![env_entry(
                2,
                "ZAKURA_NETWORK__V2_P2P",
                toml::Value::Boolean(true),
            )],
        );
        let diags = diagnose(&DiagnosticInput {
            config: &p2p_config,
            file_config_version: None,
            file_entries: None,
            env_entries: &env_entries,
        });
        let enable_diag = diags
            .iter()
            .find(|d| d.setting.as_deref() == Some("network.enable_p2p_v2"))
            .expect("enable_p2p_v2 is diagnosed");
        assert!(
            enable_diag
                .message
                .contains("overridden by ZAKURA_NETWORK__V2_P2P"),
            "expected v2_p2p shadowing: {}",
            enable_diag.message
        );
    }

    /// When both `ZEBRA_*` and `ZAKURA_*` set the same ignored, renamed, or
    /// coerced key, every matched env var name is reported.
    #[test]
    fn dual_zebra_and_zakura_env_vars_are_both_reported() {
        let mut config = ZakuradConfig::default();
        config.network.advert_window_full_block = 20;
        config.network.zakura.quic.receive_window_bytes = None;

        let mut env_entries = BTreeMap::new();
        env_entries.insert(
            "tracing.use_journald".to_owned(),
            vec![
                env_entry(1, "ZEBRA_TRACING__USE_JOURNALD", toml::Value::Boolean(true)),
                env_entry(
                    2,
                    "ZAKURA_TRACING__USE_JOURNALD",
                    toml::Value::Boolean(true),
                ),
            ],
        );
        env_entries.insert(
            "network.advert_window_min".to_owned(),
            vec![
                env_entry(
                    1,
                    "ZEBRA_NETWORK__ADVERT_WINDOW_MIN",
                    toml::Value::Integer(16),
                ),
                env_entry(
                    2,
                    "ZAKURA_NETWORK__ADVERT_WINDOW_MIN",
                    toml::Value::Integer(20),
                ),
            ],
        );
        env_entries.insert(
            "network.zakura.quic.receive_window_bytes".to_owned(),
            vec![
                env_entry(
                    1,
                    "ZEBRA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
                    toml::Value::Integer(33_554_432),
                ),
                env_entry(
                    2,
                    "ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES",
                    toml::Value::Float(33_554_432.0),
                ),
            ],
        );

        let diags = diagnose(&DiagnosticInput {
            config: &config,
            file_config_version: None,
            file_entries: None,
            env_entries: &env_entries,
        });
        assert_eq!(diags.len(), 3, "{diags:#?}");

        let ignored = diags
            .iter()
            .find(|d| d.setting.as_deref() == Some("tracing.use_journald"))
            .unwrap();
        assert!(ignored.message.contains("ZEBRA_TRACING__USE_JOURNALD"));
        assert!(ignored.message.contains("ZAKURA_TRACING__USE_JOURNALD"));

        let renamed = diags
            .iter()
            .find(|d| d.setting.as_deref() == Some("network.advert_window_min"))
            .unwrap();
        assert!(renamed.message.contains("ZEBRA_NETWORK__ADVERT_WINDOW_MIN"));
        assert!(renamed
            .message
            .contains("ZAKURA_NETWORK__ADVERT_WINDOW_MIN"));

        let coerced = diags
            .iter()
            .find(|d| d.setting.as_deref() == Some("network.zakura.quic.receive_window_bytes"))
            .unwrap();
        assert!(coerced
            .message
            .contains("ZEBRA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES"));
        assert!(coerced
            .message
            .contains("ZAKURA_NETWORK__ZAKURA__QUIC__RECEIVE_WINDOW_BYTES"));
    }

    #[test]
    fn float_coercion_is_detected_for_retired_receive_window() {
        assert!(is_retired_receive_window_value(&toml::Value::Float(
            33_554_432.0
        )));
        assert!(is_retired_receive_window_value(&toml::Value::String(
            "33554432.0".to_owned()
        )));
        assert!(!is_retired_receive_window_value(&toml::Value::Float(
            65_536.0
        )));
        assert!(!is_retired_receive_window_value(&toml::Value::Float(
            f64::NAN
        )));
    }
}

//! Historical default catalog, semantic value comparison, and TOML display
//! formatting for configuration migration diagnostics.

use std::{collections::BTreeMap, sync::OnceLock, time::Duration};

use semver::Version;
use serde::Serialize;

use crate::config::template::{toml_basic_string, DEFAULT_CONFIG_TEMPLATE};

/// Host-specific path keys whose template placeholders differ per machine and
/// therefore never participate in stale-default matching.
pub(super) const HOST_SPECIFIC_PATH_KEYS: [&str; 3] =
    ["state.cache_dir", "rpc.cookie_dir", "network.identity_dir"];

/// Returns the first `zakurad` release whose `generate` output comments out
/// defaults and stamps `config_version`.
///
/// Any file without `config_version` or with a `config_version` strictly below
/// this threshold (in SemVer precedence) is treated as pre-sparse and scanned
/// for stale historical defaults.
pub(super) fn first_sparse_config_version() -> Version {
    Version::new(1, 10, 3)
}

/// Returns whether a configuration file should be scanned for stale historical
/// defaults: true when `config_version` is absent or strictly precedes
/// [`first_sparse_config_version`].
pub(super) fn is_pre_sparse_config(file_config_version: Option<&Version>) -> bool {
    file_config_version.is_none_or(|version| {
        version
            .cmp_precedence(&first_sparse_config_version())
            .is_lt()
    })
}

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
/// Parsed lazily into [`DEFAULT_CATALOG`] only when a pre-sparse configuration
/// file is loaded. A unit test (`all_unstamped_v_fixtures_are_cataloged`)
/// enforces that every unstamped `v*.toml` fixture on disk appears here and no
/// stamped fixture does.
const HISTORICAL_UNSTAMPED_FIXTURES: &[HistoricalFixture] = &[
    HistoricalFixture {
        file_name: "v1.0.0.toml",
        release: "v1.0.0",
        contents: include_str!("../../../tests/common/configs/v1.0.0.toml"),
    },
    HistoricalFixture {
        file_name: "v1.0.2.toml",
        release: "v1.0.2",
        contents: include_str!("../../../tests/common/configs/v1.0.2.toml"),
    },
    HistoricalFixture {
        file_name: "v1.7.0.toml",
        release: "v1.7.0",
        contents: include_str!("../../../tests/common/configs/v1.7.0.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.1.toml",
        release: "v1.8.1",
        contents: include_str!("../../../tests/common/configs/v1.8.1.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.4.toml",
        release: "v1.8.4",
        contents: include_str!("../../../tests/common/configs/v1.8.4.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.5.toml",
        release: "v1.8.5",
        contents: include_str!("../../../tests/common/configs/v1.8.5.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.6.toml",
        release: "v1.8.6",
        contents: include_str!("../../../tests/common/configs/v1.8.6.toml"),
    },
    HistoricalFixture {
        file_name: "v1.8.7.toml",
        release: "v1.8.7",
        contents: include_str!("../../../tests/common/configs/v1.8.7.toml"),
    },
    HistoricalFixture {
        file_name: "v1.9.0-rc2-released.toml",
        release: "v1.9.0-rc2",
        contents: include_str!("../../../tests/common/configs/v1.9.0-rc2-released.toml"),
    },
    HistoricalFixture {
        file_name: "v1.10.2.toml",
        release: "v1.10.2",
        contents: include_str!("../../../tests/common/configs/v1.10.2.toml"),
    },
];

/// A single historical default value and the fixture indices where it appeared.
struct HistoricalDefault {
    value: toml::Value,
    fixture_indices: Vec<usize>,
}

/// Catalog of current and historical defaults, initialized lazily when a
/// pre-sparse configuration file is loaded.
pub(super) struct DefaultCatalog {
    current_defaults: BTreeMap<String, toml::Value>,
    historical_defaults: BTreeMap<String, Vec<HistoricalDefault>>,
}

static DEFAULT_CATALOG: OnceLock<DefaultCatalog> = OnceLock::new();

pub(super) fn default_catalog() -> &'static DefaultCatalog {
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
    pub(super) fn historical_releases(&self, key: &str, value: &toml::Value) -> Option<String> {
        let matches = self
            .historical_defaults
            .get(key)?
            .iter()
            .find(|item| values_semantically_equal(&item.value, value))?;
        Some(format_release_list(&matches.fixture_indices))
    }

    /// Returns the current default value for `key`, if one exists in the template
    /// or effective optional defaults.
    pub(super) fn current_default(&self, key: &str) -> Option<&toml::Value> {
        self.current_defaults.get(key)
    }
}

/// Flatten a [`toml::Table`] into dotted leaf paths, matching the loader's
/// normalized representation.
pub(super) fn flatten_toml_table(table: &toml::Table) -> BTreeMap<String, toml::Value> {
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

/// Compare two TOML values semantically, treating equivalent human-readable
/// duration strings (such as `"0ms"` and `"0s"`, or `"0.5s"` and `"500ms"`)
/// as equal.
pub(super) fn values_semantically_equal(a: &toml::Value, b: &toml::Value) -> bool {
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

/// Format a [`Duration`] as its unquoted human-readable string (for example
/// `500ms` or `1m 1s`), matching Zakura's canonical duration serializer.
pub(super) fn format_duration_str(duration: Duration) -> String {
    #[derive(Serialize)]
    struct DurationWrapper(
        #[serde(with = "zakura_chain::serialization::serde_adapters::duration")] Duration,
    );

    let encoded = serde_json::to_value(DurationWrapper(duration))
        .expect("human duration always serializes to a JSON string");
    encoded
        .as_str()
        .expect("human duration serializer emits a string")
        .to_owned()
}

/// Format a [`Duration`] as a TOML string literal (for example `"500ms"`).
pub(super) fn format_duration_toml(duration: Duration) -> String {
    toml_basic_string(&format_duration_str(duration))
}

/// Return the unquoted string label for a [`zakura_network::P2pStack`].
pub(super) fn p2p_stack_str(stack: zakura_network::P2pStack) -> &'static str {
    match stack {
        zakura_network::P2pStack::Default => "default",
        zakura_network::P2pStack::Legacy => "legacy",
        zakura_network::P2pStack::Zakura => "zakura",
        zakura_network::P2pStack::Dual => "dual",
    }
}

/// Format a [`zakura_network::P2pStack`] as its TOML string literal.
pub(super) fn format_p2p_stack_toml(stack: zakura_network::P2pStack) -> String {
    toml_basic_string(p2p_stack_str(stack))
}

/// Format a [`toml::Value`] concisely for operator warnings without requiring
/// `toml`'s `display` feature in production dependencies.
pub(super) fn format_toml_value(value: &toml::Value) -> String {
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
    use std::{collections::BTreeSet, fs, path::PathBuf};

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

    #[test]
    fn pre_sparse_threshold_uses_semver_precedence() {
        assert!(is_pre_sparse_config(None));
        assert!(is_pre_sparse_config(Some(&Version::new(1, 8, 5))));
        assert!(is_pre_sparse_config(Some(
            &Version::parse("1.10.3-rc0").expect("valid semver")
        )));
        assert!(!is_pre_sparse_config(Some(&Version::new(1, 10, 3))));
        assert!(!is_pre_sparse_config(Some(
            &Version::parse("1.10.3+gabcdef").expect("valid semver")
        )));
        assert!(!is_pre_sparse_config(Some(
            &Version::parse("1.10.4-rc0").expect("valid semver")
        )));
    }
}

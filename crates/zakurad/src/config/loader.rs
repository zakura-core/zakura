//! Load the node's TOML file and environment overrides.

use std::{
    collections::{btree_map, BTreeMap},
    fs,
    path::PathBuf,
};

use serde::{
    de::{self, value::Error, IntoDeserializer, Visitor},
    Deserialize, Deserializer,
};

use super::{
    is_sensitive_leaf_key, migrations, ConfigDiagnostic, ConfigDiagnosticKind, LoadedConfig,
    ZakuradConfig,
};
use crate::BoxError;

enum Value {
    Nil,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    String(String),
    Array(Vec<Value>),
    Table(BTreeMap<String, Value>),
}

impl From<toml::Value> for Value {
    fn from(value: toml::Value) -> Self {
        match value {
            toml::Value::Boolean(value) => Self::Boolean(value),
            toml::Value::Integer(value) => Self::Integer(value),
            toml::Value::Float(value) => Self::Float(value),
            toml::Value::String(value) => Self::String(value),
            toml::Value::Datetime(value) => Self::String(value.to_string()),
            toml::Value::Array(values) => Self::Array(values.into_iter().map(Self::from).collect()),
            toml::Value::Table(values) => Self::Table(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Self::from(value)))
                    .collect(),
            ),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum LoadError {
    #[error("could not read configuration file {path:?}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("could not parse configuration file {path:?}: {source}")]
    Parse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("invalid configuration file {path:?}: {message}")]
    InvalidConfigVersion { path: PathBuf, message: String },
    #[error("{0}")]
    Environment(String),
}

/// Returns the file that [`load`] reads for `path`: relative to the current directory,
/// with `.toml` added when `path` names no existing file.
pub(super) fn resolve_config_file(path: PathBuf) -> std::io::Result<PathBuf> {
    let mut path = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()?.join(path)
    };
    if !path.is_file() {
        // Match legacy extension inference, including trailing separators.
        // Preserve an existing extension-like part of the file stem.
        if path.extension().is_some() {
            path.as_mut_os_string().push(".placeholder");
        }
        path.set_extension("toml");
    }
    Ok(path)
}

/// Returns whether `normalized_key` targets the file-only top-level `config_version` field.
fn is_config_version_key(normalized_key: &str) -> bool {
    normalized_key == "config_version"
        || normalized_key.starts_with("config_version.")
        || normalized_key.starts_with("config_version[")
}

/// Convert an internal loader [`Value`] to a [`toml::Value`], dropping internal
/// [`Value::Nil`] padding entries.
fn value_to_toml(value: &Value) -> Option<toml::Value> {
    match value {
        Value::Nil => None,
        Value::Boolean(value) => Some(toml::Value::Boolean(*value)),
        Value::Integer(value) => Some(toml::Value::Integer(*value)),
        Value::Float(value) => Some(toml::Value::Float(*value)),
        Value::String(value) => Some(toml::Value::String(value.clone())),
        Value::Array(items) => Some(toml::Value::Array(
            items.iter().filter_map(value_to_toml).collect(),
        )),
        Value::Table(entries) => Some(toml::Value::Table(
            entries
                .iter()
                .filter_map(|(key, value)| Some((key.clone(), value_to_toml(value)?)))
                .collect(),
        )),
    }
}

/// Flatten a normalized loader [`Value::Table`] into dotted leaf paths so migration
/// diagnostics see standard `[section]` tables, inline tables, and top-level dotted
/// keys uniformly.
fn flatten_value(value: &Value, prefix: &str, out: &mut BTreeMap<String, toml::Value>) {
    match value {
        Value::Table(entries) => {
            if entries.is_empty() {
                if !prefix.is_empty() {
                    out.insert(prefix.to_owned(), toml::Value::Table(toml::Table::new()));
                }
                return;
            }
            for (key, nested) in entries {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                flatten_value(nested, &path, out);
            }
        }
        leaf => {
            if !prefix.is_empty() {
                if let Some(toml_value) = value_to_toml(leaf) {
                    out.insert(prefix.to_owned(), toml_value);
                }
            }
        }
    }
}

/// Load the file, then apply prefixes from lowest to highest precedence,
/// returning the effective configuration alongside provenance metadata and
/// non-fatal diagnostics.
pub(super) fn load_with_diagnostics(
    path: Option<PathBuf>,
    env_prefixes: &[&str],
) -> Result<LoadedConfig, BoxError> {
    let mut values = Value::Table(BTreeMap::new());
    let mut file_entries = None;
    let mut file_config_version = None;
    if let Some(path) = path {
        let path = resolve_config_file(path)?;
        let bytes = fs::read(&path).map_err(|source| LoadError::Read {
            path: path.clone(),
            source,
        })?;
        // Match the previous loader's BOM handling and UTF-8 replacement.
        let text = String::from_utf8_lossy(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes));
        let table = toml::from_str::<toml::Table>(&text).map_err(|source| LoadError::Parse {
            path: path.clone(),
            source,
        })?;
        if let Some(raw_version) = table.get("config_version") {
            if !raw_version.is_str() {
                return Err(LoadError::InvalidConfigVersion {
                    path,
                    message: "config_version must be a SemVer string".to_owned(),
                }
                .into());
            }
        }
        for (key, value) in table {
            insert_override(&mut values, &key, Value::from(value))?;
        }
        if let Value::Table(root) = &values {
            if let Some(version_value) = root.get("config_version") {
                match version_value {
                    Value::String(raw) => {
                        let parsed = semver::Version::parse(raw).map_err(|error| {
                            LoadError::InvalidConfigVersion {
                                path: path.clone(),
                                message: format!("invalid config_version {raw:?}: {error}"),
                            }
                        })?;
                        file_config_version = Some(parsed);
                    }
                    _ => {
                        return Err(LoadError::InvalidConfigVersion {
                            path,
                            message: "config_version must be a SemVer string".to_owned(),
                        }
                        .into());
                    }
                }
            }
        }
        let mut entries = BTreeMap::new();
        flatten_value(&values, "", &mut entries);
        file_entries = Some(entries);
    }

    let mut env_entries: BTreeMap<String, Vec<migrations::EnvEntry>> = BTreeMap::new();
    let mut diagnostics = Vec::new();
    for (prefix_index, prefix) in env_prefixes.iter().enumerate() {
        // File entries carry rank 0; env prefixes carry 1-based precedence ranks
        // matching their application order.
        let prefix_rank = prefix_index + 1;
        let prefix_pattern = format!("{prefix}_");
        let mut matched_vars = Vec::new();
        for (key, value) in std::env::vars_os() {
            // Such names cannot identify our configuration fields. Inspect
            // values only after prefix filtering, so unrelated OS strings are
            // harmless even when they are not Unicode.
            let Ok(raw_name) = key.into_string() else {
                continue;
            };
            if let Some(stripped) = raw_name.strip_prefix(&prefix_pattern) {
                let normalized_key = stripped.to_lowercase().replace("__", ".");
                if is_config_version_key(&normalized_key) {
                    return Err(LoadError::Environment(format!(
                        "Environment variable '{raw_name}' cannot set 'config_version': \
                         config_version is file-only provenance metadata recording which \
                         zakurad release generated a configuration file."
                    ))
                    .into());
                }
                let leaf = stripped.rsplit("__").next().unwrap_or(stripped);
                if is_sensitive_leaf_key(leaf) {
                    return Err(LoadError::Environment(format!(
                        "Environment variable '{raw_name}' contains sensitive key \
                         '{leaf}' which cannot be overridden via environment variables. \
                         Use the configuration file instead to prevent process table exposure."
                    ))
                    .into());
                }
                let value = value.into_string().map_err(|_| {
                    LoadError::Environment(format!(
                        "Environment variable '{raw_name}' contains non-Unicode data"
                    ))
                })?;
                matched_vars.push((raw_name, normalized_key, value));
            }
        }
        matched_vars.sort_by(|a, b| a.0.cmp(&b.0));

        let mut overrides = BTreeMap::new();
        for (raw_name, normalized_key, raw_value) in matched_vars {
            let parsed = parse_environment(raw_value);
            if let Some(toml_value) = value_to_toml(&parsed) {
                env_entries
                    .entry(normalized_key.clone())
                    .or_default()
                    .push(migrations::EnvEntry {
                        prefix_rank,
                        raw_name,
                        value: toml_value,
                    });
            }
            overrides.insert(normalized_key, parsed);
        }
        if prefix.starts_with("ZEBRA") && !overrides.is_empty() {
            diagnostics.push(ConfigDiagnostic {
                kind: ConfigDiagnosticKind::DeprecatedSource,
                setting: None,
                message:
                    "ZEBRA_* config environment variables are deprecated; use ZAKURA_* instead"
                        .to_owned(),
            });
        }
        for (key, value) in overrides {
            insert_override(&mut values, &key, value)?;
        }
    }

    let config = ZakuradConfig::deserialize(ConfigValue(values))?;
    diagnostics.extend(migrations::diagnose(&migrations::DiagnosticInput {
        config: &config,
        file_config_version: file_config_version.as_ref(),
        file_entries: file_entries.as_ref(),
        env_entries: &env_entries,
    }));
    migrations::sort_diagnostics(&mut diagnostics);

    Ok(LoadedConfig {
        config,
        config_version: file_config_version,
        diagnostics,
    })
}

/// Insert a legacy source path, including dotted keys and array indexes.
fn insert_override(root: &mut Value, path: &str, value: Value) -> Result<(), BoxError> {
    let invalid_path = || LoadError::Environment(format!("invalid configuration key: {path}"));
    let mut remaining = path;
    let mut current = root;
    loop {
        let key_len = remaining
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
            .count();
        if key_len == 0 {
            return Err(invalid_path().into());
        }
        let (key, rest) = remaining.split_at(key_len);
        if !matches!(current, Value::Table(_)) {
            *current = Value::Table(BTreeMap::new());
        }
        let Value::Table(table) = current else {
            unreachable!()
        };
        current = table.entry(key.to_owned()).or_insert(Value::Nil);
        remaining = rest;
        while let Some(index_text) = remaining.strip_prefix('[') {
            let (index_text, rest) = index_text.split_once(']').ok_or_else(invalid_path)?;
            let index_text = index_text.trim_matches([' ', '\t']);
            let digits = index_text.strip_prefix('-').unwrap_or(index_text);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(invalid_path().into());
            }
            let index: isize = index_text.parse().map_err(|_| invalid_path())?;
            if !matches!(current, Value::Array(_)) {
                *current = Value::Array(Vec::new());
            }
            let Value::Array(array) = current else {
                unreachable!()
            };
            let index = if index >= 0 {
                usize::try_from(index)?
            } else if let Some(index) = array.len().checked_sub(index.unsigned_abs()) {
                index
            } else {
                let padding = index.unsigned_abs() - array.len();
                array.try_reserve(padding)?;
                array.splice(0..0, std::iter::repeat_with(|| Value::Nil).take(padding));
                0
            };
            let length = index.checked_add(1).ok_or_else(invalid_path)?;
            if length > array.len() {
                array.try_reserve(length - array.len())?;
                array.resize_with(length, || Value::Nil);
            }
            current = &mut array[index];
            remaining = rest;
        }
        if remaining.is_empty() {
            merge_value(current, value);
            return Ok(());
        }
        remaining = remaining.strip_prefix('.').ok_or_else(invalid_path)?;
    }
}

/// Deep-merge source tables; scalar values and arrays replace the previous value.
fn merge_value(current: &mut Value, value: Value) {
    if let Value::Table(incoming) = value {
        if !matches!(current, Value::Table(_)) {
            *current = Value::Table(BTreeMap::new());
        }
        let Value::Table(table) = current else {
            unreachable!()
        };
        for (key, value) in incoming {
            merge_value(table.entry(key).or_insert(Value::Nil), value);
        }
    } else {
        *current = value;
    }
}

fn parse_environment(value: String) -> Value {
    if let Ok(value) = value.to_lowercase().parse::<bool>() {
        Value::Boolean(value)
    } else if let Ok(value) = value.parse::<i64>() {
        Value::Integer(value)
    } else if let Ok(value) = value.parse::<f64>() {
        Value::Float(value)
    } else {
        Value::String(value)
    }
}

impl Value {
    /// The error a derived struct visitor reports for a non-table value.
    #[cold]
    #[inline(never)]
    fn invalid_type(&self, expected: &dyn de::Expected) -> Error {
        let unexpected = match self {
            Self::Nil => de::Unexpected::Unit,
            Self::Boolean(value) => de::Unexpected::Bool(*value),
            Self::Integer(value) => de::Unexpected::Signed(*value),
            Self::Float(value) => de::Unexpected::Float(*value),
            Self::String(value) => de::Unexpected::Str(value),
            Self::Array(_) => de::Unexpected::Seq,
            Self::Table(_) => de::Unexpected::Map,
        };
        de::Error::invalid_type(unexpected, expected)
    }
}

/// Preserve the former loader's scalar conversions while using Serde's map
/// and sequence adapters for the configuration structure.
struct ConfigValue(Value);

impl<'de> IntoDeserializer<'de, Error> for ConfigValue {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

fn boolean_alias(value: &str) -> Option<bool> {
    match value.to_lowercase().as_str() {
        "true" | "on" | "yes" | "1" => Some(true),
        "false" | "off" | "no" | "0" => Some(false),
        _ => None,
    }
}

impl ConfigValue {
    fn signed(self) -> Result<i64, Error> {
        match self.0 {
            Value::Integer(value) => Ok(value),
            Value::Boolean(value) => Ok(i64::from(value)),
            // Rust's float casts saturate; rounding matches legacy config-rs.
            Value::Float(value) => Ok(value.round() as i64),
            Value::String(value) => boolean_alias(&value)
                .map(i64::from)
                .map(Ok)
                .unwrap_or_else(|| value.parse().map_err(de::Error::custom)),
            _ => Err(de::Error::custom("expected an integer")),
        }
    }

    fn unsigned(self) -> Result<u64, Error> {
        match self.0 {
            Value::Float(value) => {
                // Preserve legacy rounding and saturating float conversion.
                Ok(value.round() as u64)
            }
            Value::String(value) => boolean_alias(&value)
                .map(u64::from)
                .map(Ok)
                .unwrap_or_else(|| value.parse().map_err(de::Error::custom)),
            _ => self.signed()?.try_into().map_err(de::Error::custom),
        }
    }

    fn float(self) -> Result<f64, Error> {
        match self.0 {
            Value::Float(value) => Ok(value),
            // Integer-to-float rounding is retained for legacy compatibility.
            Value::Integer(value) => Ok(value as f64),
            Value::Boolean(value) => Ok(f64::from(u8::from(value))),
            Value::String(value) => boolean_alias(&value)
                .map(u8::from)
                .map(f64::from)
                .map(Ok)
                .unwrap_or_else(|| value.parse().map_err(de::Error::custom)),
            _ => Err(de::Error::custom("expected a number")),
        }
    }
}

macro_rules! deserialize_integer {
    ($method:ident, $visit:ident, $convert:ident) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
            visitor.$visit(self.$convert()?.try_into().map_err(de::Error::custom)?)
        }
    };
}

impl<'de> Deserializer<'de> for ConfigValue {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            Value::Boolean(value) => visitor.visit_bool(value),
            Value::Integer(value) => visitor.visit_i64(value),
            Value::Float(value) => visitor.visit_f64(value),
            Value::String(value) => visitor.visit_string(value),
            Value::Nil => visitor.visit_unit(),
            Value::Array(values) => {
                visitor.visit_seq(ConfigSequence(values.into_iter().enumerate()))
            }
            Value::Table(values) => visitor.visit_map(ConfigMap::new(values)),
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let value = match self.0 {
            Value::Boolean(value) => value,
            Value::Integer(value) => value != 0,
            Value::Float(value) => value != 0.0,
            Value::String(value) => boolean_alias(&value)
                .ok_or_else(|| <Error as de::Error>::custom("expected a boolean"))?,
            _ => return Err(de::Error::custom("expected a boolean")),
        };
        visitor.visit_bool(value)
    }

    deserialize_integer!(deserialize_i8, visit_i8, signed);
    deserialize_integer!(deserialize_i16, visit_i16, signed);
    deserialize_integer!(deserialize_i32, visit_i32, signed);
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_i64(self.signed()?)
    }
    deserialize_integer!(deserialize_u8, visit_u8, unsigned);
    deserialize_integer!(deserialize_u16, visit_u16, unsigned);
    deserialize_integer!(deserialize_u32, visit_u32, unsigned);
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_u64(self.unsigned()?)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        // Preserve legacy IEEE-754 narrowing, including overflow to infinity.
        visitor.visit_f32(self.float()? as f32)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_f64(self.float()?)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let value = match self.0 {
            Value::String(value) => value,
            Value::Boolean(value) => value.to_string(),
            Value::Integer(value) => value.to_string(),
            Value::Float(value) => value.to_string(),
            _ => return Err(de::Error::custom("expected a string")),
        };
        visitor.visit_string(value)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        match self.0 {
            Value::Nil => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let (variant, payload) = match self.0 {
            Value::String(value) => (value, None),
            Value::Table(mut values) if values.len() == 1 => {
                let (variant, payload) = values.pop_first().expect("checked the single enum key");
                (variant, Some(payload))
            }
            _ => {
                return Err(de::Error::custom(format!(
                    "enum {name} requires a string or a table with exactly one key"
                )))
            }
        };
        if !variants.contains(&variant.as_str()) {
            return Err(de::Error::unknown_variant(&variant, variants));
        }
        visitor.visit_enum(ConfigEnum { variant, payload })
    }

    /// Reject arrays here instead of forwarding to `deserialize_any`, so derived
    /// struct visitors never instantiate `visit_seq` for the loader.
    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        match self.0 {
            Value::Table(values) => visitor.visit_map(ConfigMap::new(values)),
            value => Err(value.invalid_type(&visitor)),
        }
    }

    serde::forward_to_deserialize_any! {
        char bytes byte_buf seq map unit identifier ignored_any
        unit_struct tuple_struct tuple i128 u128
    }
}

/// Match config-rs's variant validation and unit-variant payload handling.
struct ConfigEnum {
    variant: String,
    payload: Option<Value>,
}

impl<'de> de::EnumAccess<'de> for ConfigEnum {
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V: de::DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self), Error> {
        let variant = seed.deserialize(de::value::StrDeserializer::new(&self.variant))?;
        Ok((variant, self))
    }
}

impl ConfigEnum {
    fn payload(self) -> Result<ConfigValue, Error> {
        self.payload
            .map(ConfigValue)
            .ok_or_else(|| de::Error::custom("expected an enum payload"))
    }
}

impl<'de> de::VariantAccess<'de> for ConfigEnum {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Error> {
        // Legacy config-rs accepts unit variants without inspecting the payload.
        Ok(())
    }

    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value, Error> {
        seed.deserialize(self.payload()?)
    }

    fn tuple_variant<V: Visitor<'de>>(self, _len: usize, visitor: V) -> Result<V::Value, Error> {
        self.payload()?.deserialize_seq(visitor)
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        self.payload()?.deserialize_struct("", fields, visitor)
    }
}

/// Add the field path to deserialization errors without another dependency.
struct ConfigMap {
    entries: btree_map::IntoIter<String, Value>,
    key: String,
    next_value: Option<Value>,
}

impl ConfigMap {
    fn new(values: BTreeMap<String, Value>) -> Self {
        Self {
            entries: values.into_iter(),
            key: String::new(),
            next_value: None,
        }
    }
}

impl<'de> de::MapAccess<'de> for ConfigMap {
    type Error = Error;

    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        match self.entries.next() {
            Some((key, value)) => {
                let result = seed.deserialize(de::value::StrDeserializer::new(&key))?;
                self.key = key;
                self.next_value = Some(value);
                Ok(Some(result))
            }
            None => Ok(None),
        }
    }

    fn next_value_seed<V: de::DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        let value = self
            .next_value
            .take()
            .expect("a value follows a successfully read key");
        seed.deserialize(ConfigValue(value))
            .map_err(|error| prefix_error(&self.key, error))
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.entries.len())
    }
}

struct ConfigSequence(std::iter::Enumerate<std::vec::IntoIter<Value>>);

impl<'de> de::SeqAccess<'de> for ConfigSequence {
    type Error = Error;

    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        self.0
            .next()
            .map(|(index, value)| {
                seed.deserialize(ConfigValue(value))
                    .map_err(|error| prefix_error(&format_args!("[{index}]"), error))
            })
            .transpose()
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.0.len())
    }
}

/// Prefix a nested deserialization error with its field path.
#[cold]
#[inline(never)]
fn prefix_error(path: &dyn std::fmt::Display, error: Error) -> Error {
    de::Error::custom(format!("{path}: {error}"))
}

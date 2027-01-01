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

use super::{is_sensitive_leaf_key, ZakuradConfig};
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

/// Load the file, then apply prefixes from lowest to highest precedence.
pub(super) fn load(
    path: Option<PathBuf>,
    env_prefixes: &[&str],
) -> Result<ZakuradConfig, BoxError> {
    let mut values = Value::Table(BTreeMap::new());
    if let Some(path) = path {
        let path = resolve_config_file(path)?;
        let bytes = fs::read(&path).map_err(|source| LoadError::Read {
            path: path.clone(),
            source,
        })?;
        // Match the previous loader's BOM handling and UTF-8 replacement.
        let text = String::from_utf8_lossy(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes));
        let table = toml::from_str::<toml::Table>(&text)
            .map_err(|source| LoadError::Parse { path, source })?;
        for (key, value) in table {
            insert_override(&mut values, &key, Value::from(value))?;
        }
    }

    for prefix in env_prefixes {
        let prefix_pattern = format!("{prefix}_");
        let mut overrides = BTreeMap::new();
        for (key, value) in std::env::vars_os() {
            // Such names cannot identify our configuration fields. Inspect
            // values only after prefix filtering, so unrelated OS strings are
            // harmless even when they are not Unicode.
            let Ok(key) = key.into_string() else {
                continue;
            };
            if let Some(key) = key.strip_prefix(&prefix_pattern) {
                let leaf = key.rsplit("__").next().unwrap_or(key);
                if is_sensitive_leaf_key(leaf) {
                    return Err(LoadError::Environment(format!(
                        "Environment variable '{prefix_pattern}{key}' contains sensitive key \
                         '{leaf}' which cannot be overridden via environment variables. \
                         Use the configuration file instead to prevent process table exposure."
                    ))
                    .into());
                }
                let value = value.into_string().map_err(|_| {
                    LoadError::Environment(format!(
                        "Environment variable '{prefix_pattern}{key}' contains non-Unicode data"
                    ))
                })?;
                overrides.insert(
                    key.to_lowercase().replace("__", "."),
                    parse_environment(value),
                );
            }
        }
        if prefix.starts_with("ZEBRA") && !overrides.is_empty() {
            tracing::warn!(
                "ZEBRA_* config environment variables are deprecated; use ZAKURA_* instead"
            );
        }
        remove_shadowed_renamed_settings(&mut values, &overrides);
        for (key, value) in overrides {
            insert_override(&mut values, &key, value)?;
        }
    }
    Ok(ZakuradConfig::deserialize(ConfigValue(values))?)
}

/// Settings that still load under a previous name, as `(section, previous, current)`.
///
/// Both names fill one field, through `#[serde(alias)]` or, for `advert_delay`, a fallback
/// field. Sources are merged by key name before deserialization, so a source that sets either
/// name must remove the other name from lower-precedence sources.
const RENAMED_SETTINGS: [(&str, &str, &str); 7] = [
    ("network", "enable_p2p_v2", "v2_p2p"),
    ("network", "new_peer_interval", "crawl_new_peer_interval"),
    ("network", "advert_window_min", "advert_window_full_block"),
    ("network", "advert_window_max", "advert_window_small_block"),
    ("network", "advert_delay_max", "advert_delay"),
    (
        "sync",
        "max_concurrent_block_requests",
        "download_concurrency_limit",
    ),
    (
        "sync",
        "lookahead_limit",
        "checkpoint_verify_concurrency_limit",
    ),
];

/// Removes the other name of each renamed setting that `overrides` sets from `values`, which
/// holds the merged lower-precedence sources.
///
/// When `overrides` sets both names of a setting, both stay, and deserialization handles them
/// as it handles both names in one file.
fn remove_shadowed_renamed_settings(values: &mut Value, overrides: &BTreeMap<String, Value>) {
    let Value::Table(sections) = values else {
        return;
    };
    for key in overrides.keys() {
        let Some((section, name)) = key.split_once('.') else {
            continue;
        };
        let Some(Value::Table(settings)) = sections.get_mut(section) else {
            continue;
        };
        for (renamed_section, previous, current) in RENAMED_SETTINGS {
            if section != renamed_section {
                continue;
            }
            if name == current {
                settings.remove(previous);
            } else if name == previous {
                settings.remove(current);
            }
        }
    }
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

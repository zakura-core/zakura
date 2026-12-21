//! Authoritative default configuration template and TOML string escaping.
//!
//! Keeping the template and escaping helpers under `config` ensures module
//! dependencies flow strictly one way: both `commands::generate` and
//! `config::migrations` depend on `config::template` without creating a
//! `config <-> commands` cycle.

/// The authoritative default config template, written by hand so `zakurad` does
/// not carry a TOML serializer for `generate`.
///
/// A unit test in `commands::generate` verifies it against
/// `ZakuradConfig::default()`, and `config::migrations` derives current
/// defaults directly from it.
pub(crate) const DEFAULT_CONFIG_TEMPLATE: &str = include_str!("default_config.toml");

/// Quote `value` as a TOML basic string.
pub(crate) fn toml_basic_string(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    for character in value.chars() {
        match character {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            '\u{0}'..='\u{1f}' | '\u{7f}' => {
                quoted.push_str(&format!("\\u{:04X}", u32::from(character)))
            }
            character => quoted.push(character),
        }
    }
    quoted.push('"');
    quoted
}

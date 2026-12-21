//! `generate` subcommand - generates a default `zakura.toml` config.

use crate::config::{
    template::{toml_basic_string, DEFAULT_CONFIG_TEMPLATE},
    ZakuradConfig,
};
use clap::Parser;
use eyre::Report;

/// Generate a default `zakura.toml` configuration
#[derive(Debug, Default, Parser)]
pub struct GenerateCmd {
    /// The file to write the generated config to.
    //
    // TODO: use PathBuf here instead, to support non-UTF-8 paths
    #[clap(
        long,
        short,
        help = "The file to write the generated config to (stdout if unspecified)"
    )]
    output_file: Option<String>,
}

impl GenerateCmd {
    /// `generate` sub-command entrypoint.
    ///
    /// # Panics
    ///
    /// If the output file can't be created or written.
    //
    // A file error panics, as it always has: the panic report names the failed step and
    // exits with status 101. Returning it would only exit with status 1, because the
    // caller turns errors into statuses without printing them.
    #[allow(clippy::print_stdout, clippy::unwrap_in_result)]
    pub(crate) fn run(&self) -> Result<(), Report> {
        let output = default_config_toml(&ZakuradConfig::default());
        match self.output_file {
            Some(ref output_file) => {
                use std::{fs::File, io::Write};
                File::create(output_file)
                    .expect("must be able to open output file")
                    .write_all(output.as_bytes())
                    .expect("must be able to write output");
            }
            None => {
                println!("{output}");
            }
        }

        Ok(())
    }
}

/// Fill the template's platform-dependent default paths, leaving every setting
/// uncommented.
fn uncommented_default_config_toml(config: &ZakuradConfig) -> String {
    [
        ("\"@NETWORK_IDENTITY_DIR@\"", &config.network.identity_dir),
        ("\"@RPC_COOKIE_DIR@\"", &config.rpc.cookie_dir),
        ("\"@STATE_CACHE_DIR@\"", &config.state.cache_dir),
    ]
    .into_iter()
    .fold(
        DEFAULT_CONFIG_TEMPLATE.to_owned(),
        |toml, (placeholder, path)| {
            toml.replace(placeholder, &toml_basic_string(&path.to_string_lossy()))
        },
    )
}

/// Render the sparse config emitted by `zakurad generate`: header comments,
/// an active top-level `config_version`, uncommented `[section]` headers, and
/// every default setting line (including multi-line array continuations)
/// commented out with `# `.
fn default_config_toml(config: &ZakuradConfig) -> String {
    render_sparse_config(
        &uncommented_default_config_toml(config),
        env!("CARGO_PKG_VERSION"),
    )
}

/// Render `uncommented` as a sparse config stamped with `config_version`.
///
/// Tracks open TOML array brackets across lines so multi-line array values are
/// never mistaken for `[section]` headers, and preserves `[section]` headers
/// even when they carry a trailing `# comment`.
fn render_sparse_config(uncommented: &str, config_version: &str) -> String {
    let mut output = String::with_capacity(uncommented.len() + 512);
    let mut emitted_version = false;
    let mut open_brackets: usize = 0;

    for line in uncommented.lines() {
        let trimmed = line.trim();
        if open_brackets == 0 && (trimmed.is_empty() || trimmed.starts_with('#')) {
            output.push_str(line);
        } else if open_brackets == 0 && is_table_header(line) {
            if !emitted_version {
                output.push_str("config_version = ");
                output.push_str(&toml_basic_string(config_version));
                output.push_str("\n\n");
                emitted_version = true;
            }
            output.push_str(line);
        } else {
            update_bracket_depth(line, &mut open_brackets);
            output.push_str("# ");
            output.push_str(line);
        }
        output.push('\n');
    }

    if !emitted_version {
        output.push_str("config_version = ");
        output.push_str(&toml_basic_string(config_version));
        output.push('\n');
    }

    output
}

/// Returns whether `line` is a TOML `[section]` or `[[array.of.tables]]` header
/// (optionally followed by a trailing `# comment`).
fn is_table_header(line: &str) -> bool {
    if !line.starts_with('[') {
        return false;
    }
    let code = strip_toml_line_comment(line).trim_end();
    code.ends_with(']') && !has_unquoted_char(code, '=')
}

/// Strip a trailing `# ...` TOML comment outside quoted strings.
fn strip_toml_line_comment(line: &str) -> &str {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escaped = false;

    for (idx, ch) in line.char_indices() {
        if in_basic {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else {
            match ch {
                '"' => in_basic = true,
                '\'' => in_literal = true,
                '#' => return &line[..idx],
                _ => {}
            }
        }
    }
    line
}

/// Returns whether `code` contains `needle` outside quoted strings.
fn has_unquoted_char(code: &str, needle: char) -> bool {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escaped = false;

    for ch in code.chars() {
        if in_basic {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else {
            match ch {
                '"' => in_basic = true,
                '\'' => in_literal = true,
                c if c == needle => return true,
                _ => {}
            }
        }
    }
    false
}

/// Update `open_brackets` with unquoted `[` and `]` tokens in `line`, ignoring
/// any trailing `#` comment.
fn update_bracket_depth(line: &str, open_brackets: &mut usize) {
    let code = strip_toml_line_comment(line);
    let mut in_basic = false;
    let mut in_literal = false;
    let mut escaped = false;

    for ch in code.chars() {
        if in_basic {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_basic = false;
            }
        } else if in_literal {
            if ch == '\'' {
                in_literal = false;
            }
        } else {
            match ch {
                '"' => in_basic = true,
                '\'' => in_literal = true,
                '[' => *open_brackets = open_brackets.saturating_add(1),
                ']' => *open_brackets = open_brackets.saturating_sub(1),
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    /// Native sync tuning and the `tx-relay` and BPv1 switches stay
    /// out of the generated skeleton; absent sections use their defaults from code.
    fn expected_default_config(config: &ZakuradConfig) -> toml::Value {
        let mut expected = toml::Value::try_from(config).expect("the default config serializes");
        let zakura = expected
            .get_mut("network")
            .and_then(|network| network.get_mut("zakura"))
            .and_then(toml::Value::as_table_mut)
            .expect("the default config has a native Zakura section");
        zakura.remove("block_sync");
        zakura.remove("header_sync");
        zakura.remove("tx_relay");
        zakura.remove("bpv1");
        expected
    }

    /// Collect all non-table leaf key paths in `table`.
    fn collect_non_table_keys(table: &toml::Table, prefix: &str, out: &mut Vec<String>) {
        for (key, value) in table {
            let full_key = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            match value {
                toml::Value::Table(nested) => collect_non_table_keys(nested, &full_key, out),
                _ => out.push(full_key),
            }
        }
    }

    /// Verify that a dotted section path (for example `"network.zakura.quic"`)
    /// exists as a table in `root`.
    fn has_table_path(root: &toml::Table, path: &str) -> bool {
        let mut current = root;
        for segment in path.split('.') {
            match current.get(segment) {
                Some(toml::Value::Table(table)) => current = table,
                _ => return false,
            }
        }
        true
    }

    #[test]
    fn template_matches_default_config() {
        let default_config = ZakuradConfig::default();
        let uncommented = uncommented_default_config_toml(&default_config);
        let uncommented_value: toml::Value =
            toml::from_str(&uncommented).expect("the uncommented template is valid TOML");
        let expected = expected_default_config(&default_config);

        assert!(
            uncommented_value == expected,
            "crates/zakurad/src/config/default_config.toml is out of date with \
             ZakuradConfig::default(). Update the changed values to match:\n{}",
            toml::to_string_pretty(&expected).expect("the expected config serializes"),
        );

        let parsed: ZakuradConfig =
            toml::from_str(&uncommented).expect("zakurad accepts the uncommented template");
        assert_eq!(
            parsed.network.zakura.block_sync,
            default_config.network.zakura.block_sync
        );
        assert_eq!(
            parsed.network.zakura.header_sync,
            default_config.network.zakura.header_sync
        );
        assert_eq!(
            parsed.network.zakura.tx_relay,
            default_config.network.zakura.tx_relay
        );
        assert_eq!(
            parsed.network.zakura.bpv1,
            default_config.network.zakura.bpv1
        );
    }

    #[test]
    fn generated_config_comments_out_defaults_and_stamps_version() {
        let default_config = ZakuradConfig::default();
        let generated = default_config_toml(&default_config);

        let parsed: ZakuradConfig =
            toml::from_str(&generated).expect("zakurad accepts the sparse generated config");
        assert_eq!(parsed, default_config);

        let table: toml::Table =
            toml::from_str(&generated).expect("the sparse generated config is valid TOML");
        assert_eq!(
            table.get("config_version").and_then(toml::Value::as_str),
            Some(env!("CARGO_PKG_VERSION")),
        );

        let mut active_keys = Vec::new();
        collect_non_table_keys(&table, "", &mut active_keys);
        assert_eq!(
            active_keys,
            vec!["config_version".to_owned()],
            "config_version must be the only active non-table key in generated output"
        );

        let uncommented = uncommented_default_config_toml(&default_config);
        let section_headers: Vec<&str> = uncommented
            .lines()
            .filter_map(|line| {
                line.strip_prefix('[')
                    .and_then(|rest| rest.strip_suffix(']'))
            })
            .collect();
        assert!(!section_headers.is_empty());
        for section in section_headers {
            assert!(
                has_table_path(&table, section),
                "section [{section}] must remain uncommented in generated output"
            );
        }
    }

    #[test]
    fn uncommenting_any_single_setting_parses_cleanly() {
        let default_config = ZakuradConfig::default();
        let generated = default_config_toml(&default_config);
        let lines: Vec<&str> = generated.lines().collect();

        // Collect (start_idx, end_idx_exclusive) for each commented-out setting block,
        // including multi-line arrays (`# key = [` ... `# ]`).
        let mut blocks = Vec::new();
        let mut i = 0;
        while i < lines.len() {
            if let Some(body) = lines[i].strip_prefix("# ") {
                let is_setting = body.split_once(" = ").is_some_and(|(key, _)| {
                    !key.is_empty()
                        && key
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                });
                if is_setting {
                    let start = i;
                    if body.trim_end().ends_with('[') {
                        i += 1;
                        while i < lines.len() && lines[i] != "# ]" {
                            i += 1;
                        }
                        assert!(
                            i < lines.len(),
                            "multi-line array block starting at line {start} must close with `# ]`"
                        );
                    }
                    blocks.push((start, i + 1));
                }
            }
            i += 1;
        }

        assert!(
            blocks.len() > 80,
            "expected all commented-out settings to be discovered, found {}",
            blocks.len()
        );
        assert!(
            blocks.iter().any(|&(start, end)| end - start > 1),
            "expected at least one multi-line array setting block"
        );

        for (start, end) in blocks {
            let mut modified = String::with_capacity(generated.len());
            for (idx, line) in lines.iter().enumerate() {
                if (start..end).contains(&idx) {
                    modified.push_str(
                        line.strip_prefix("# ")
                            .expect("every line in a commented setting block starts with `# `"),
                    );
                } else {
                    modified.push_str(line);
                }
                modified.push('\n');
            }

            let parsed: ZakuradConfig = toml::from_str(&modified).unwrap_or_else(|error| {
                panic!(
                    "uncommenting setting block {:?} failed to parse: {error}",
                    &lines[start..end]
                )
            });

            match lines[start] {
                "# max_connections = 256" => {
                    assert_eq!(parsed.network.zakura.max_connections, Some(256));
                }
                // Setting only one TCP warm-up chunk size intentionally falls back to
                // the historical default for the omitted sibling (`TcpWarmupConfig`).
                "# first_chunk_bytes = 800000" => {
                    assert_eq!(parsed.network.tcp_warmup.first_chunk_bytes, 800_000);
                    assert_eq!(parsed.network.tcp_warmup.max_chunk_bytes, 2_097_144);
                }
                "# max_chunk_bytes = 1600000" => {
                    assert_eq!(parsed.network.tcp_warmup.first_chunk_bytes, 14_000);
                    assert_eq!(parsed.network.tcp_warmup.max_chunk_bytes, 1_600_000);
                }
                _ => {
                    assert_eq!(
                        parsed,
                        default_config,
                        "uncommenting default block {:?} should match ZakuradConfig::default()",
                        &lines[start..end]
                    );
                }
            }
        }
    }

    #[test]
    fn template_paths_are_toml_escaped() {
        let mut config = ZakuradConfig::default();
        let path = PathBuf::from("C:\\Users\\\"Alice\"\n\u{7f}");
        config.network.identity_dir = path.clone();
        config.rpc.cookie_dir = path.clone();
        config.state.cache_dir = path.clone();

        let parsed: ZakuradConfig = toml::from_str(&uncommented_default_config_toml(&config))
            .expect("escaped paths are valid TOML strings in uncommented template");

        assert_eq!(parsed.network.identity_dir, path);
        assert_eq!(parsed.rpc.cookie_dir, path);
        assert_eq!(parsed.state.cache_dir, path);

        // Uncommenting only the three escaped path lines in the sparse generated output
        // must also parse cleanly and round-trip the exact path.
        let sparse = default_config_toml(&config);
        let with_paths_uncommented: String = sparse
            .lines()
            .map(|line| {
                for prefix in ["# identity_dir = ", "# cookie_dir = ", "# cache_dir = "] {
                    if line.starts_with(prefix) {
                        return line
                            .strip_prefix("# ")
                            .expect("matched prefix starts with `# `");
                    }
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n");

        let parsed_sparse: ZakuradConfig = toml::from_str(&with_paths_uncommented)
            .expect("uncommenting escaped paths in generated output parses cleanly");
        assert_eq!(parsed_sparse.network.identity_dir, path);
        assert_eq!(parsed_sparse.rpc.cookie_dir, path);
        assert_eq!(parsed_sparse.state.cache_dir, path);
    }

    #[test]
    fn sparse_renderer_handles_commented_headers_and_nested_brackets() {
        let input = "\
# Header

[network] # trailing comment
nested = [
[1, 2],
]
value = \"[not-a-header]\"
";
        let rendered = render_sparse_config(input, "1.10.3");
        assert_eq!(
            rendered,
            "\
# Header

config_version = \"1.10.3\"

[network] # trailing comment
# nested = [
# [1, 2],
# ]
# value = \"[not-a-header]\"
"
        );
    }
}

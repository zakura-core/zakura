//! Zakurad EntryPoint

use clap::Parser;
use eyre::Report;
use std::{ffi::OsString, path::PathBuf};

use crate::config::{ConfigDiagnostic, ZakuradConfig};

use super::ZakuradCmd;

/// Toplevel entrypoint command.
///
/// Handles obtaining toplevel help as well as verbosity settings.
#[derive(Debug, clap::Parser)]
#[clap(
    name = "zakurad",
    version = crate::application::clap_build_version(),
    author = "Valar Group",
    help_template = "\
{name} {version}\n
{author}\n
{usage-heading} {usage}\n
{all-args}\
"
)]
pub struct EntryPoint {
    /// Subcommand to execute.
    ///
    /// The `command` option will delegate option parsing to the command type,
    /// starting at the first free argument. Defaults to start.
    #[clap(subcommand)]
    pub cmd: Option<ZakuradCmd>,

    /// Path to the configuration file
    #[clap(long, short, help = "path to configuration file")]
    pub config: Option<PathBuf>,

    /// Increase verbosity setting
    #[clap(long, short, help = "be verbose")]
    pub verbose: bool,

    /// Filter strings which override the config file and defaults
    // This can be applied to the default start command if no subcommand is provided.
    #[clap(long, help = "tracing filters which override the zakura.toml config")]
    filters: Vec<String>,
}

impl EntryPoint {
    /// Borrow the command in the option
    ///
    /// # Panics
    ///
    /// If `cmd` is None
    pub fn cmd(&self) -> &ZakuradCmd {
        self.cmd
            .as_ref()
            .expect("should default to start if not provided")
    }

    /// Returns a string that parses to the default subcommand
    pub fn default_cmd_as_str() -> &'static str {
        "start"
    }

    /// Checks if the provided arguments include a subcommand
    fn should_add_default_subcommand(&self) -> bool {
        self.cmd.is_none()
    }

    /// Process command arguments and insert the default subcommand
    /// if no subcommand is provided.
    pub fn process_cli_args(mut args: Vec<OsString>) -> clap::error::Result<Vec<OsString>> {
        let entry_point = EntryPoint::try_parse_from(&args)?;

        // Add the default subcommand to args after the top-level args if cmd is None
        if entry_point.should_add_default_subcommand() {
            args.push(EntryPoint::default_cmd_as_str().into());
            // This duplicates the top-level filters args, but the tracing component only checks `StartCmd.filters`.
            for filter in entry_point.filters {
                args.push(filter.into())
            }
        }

        Ok(args)
    }
}

impl EntryPoint {
    /// Path to the command's configuration file, together with any deprecation
    /// diagnostic emitted while locating it.
    pub(crate) fn resolve_config_path(&self) -> (Option<PathBuf>, Option<ConfigDiagnostic>) {
        match &self.config {
            // Use explicit `-c`/`--config` argument if passed
            Some(cfg) => (Some(cfg.clone()), None),

            // Otherwise defer to the toplevel command's config path logic
            None => self.cmd().resolve_config_path(),
        }
    }

    /// Path to the command's configuration file
    pub fn config_path(&self) -> Option<PathBuf> {
        self.resolve_config_path().0
    }

    /// Process the configuration after it has been loaded, potentially
    /// modifying it or returning an error if options are incompatible
    pub fn process_config(&self, config: ZakuradConfig) -> Result<ZakuradConfig, Report> {
        self.cmd().process_config(config)
    }
}

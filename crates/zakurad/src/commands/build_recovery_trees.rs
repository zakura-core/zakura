//! `build-recovery-trees` subcommand - builds post-quantum recovery trees from stored blocks.
//!
//! See `docs/design/pq-recovery-trees.md` for what the trees are for. The command opens the state
//! database read-only, so it can run next to a node. It prints its results as JSON, and then the
//! values that a release can hardcode, as Rust constants on stderr. It can also write the section roots
//! file that wallets read.

use std::{
    fs, io,
    num::NonZeroU32,
    path::{Path, PathBuf},
    time::Instant,
};

use clap::Parser;
use eyre::{eyre, Result, WrapErr};
use serde::Serialize;

use zakura_chain::{
    block::Height,
    common::atomic_write,
    parameters::{HardcodedRecoveryTrees, Network, NetworkUpgrade, ShieldedPoolFreezes},
    shielded_pool::ShieldedPool,
};
use zakura_state::{
    PruningConfig, RecoveryPathReport, RecoverySectionLevel, RecoveryTreeBuildError,
    RecoveryTreeBuilder, RecoveryTreeReport, StorageMode, ZakuraDb,
};

use crate::config::ZakuradConfig;

mod constants;

/// Build the post-quantum recovery trees from the blocks in an existing state database
///
/// Prints the trees as JSON on stdout. Prints the values that a release can hardcode on stderr: the final
/// Sapling root, and the Orchard and Ironwood frontiers, as Rust constants for
/// crates/zakura-chain/src/parameters/recovery_trees.rs.
#[derive(Debug, Parser)]
pub struct BuildRecoveryTreesCmd {
    /// Path to Zakura's cached state. Defaults to the path in the config file.
    #[clap(long, short, help = "path to directory with the Zakura chain state")]
    cache_dir: Option<PathBuf>,

    /// The network of the chain to read. Defaults to the network in the config file, which is the
    /// only way to select a Regtest or custom Testnet with its own activation heights.
    #[clap(long, short, help = "the network of the chain to load")]
    network: Option<Network>,

    /// The pools to build a tree for. Defaults to every pool, or to the pools in the snapshot.
    #[clap(
        long,
        value_delimiter = ',',
        help = "pools to build: sapling, orchard, ironwood"
    )]
    pools: Vec<ShieldedPool>,

    /// The last block to add. Defaults to the finalized tip. The Sapling tree ends before that if the
    /// pool is frozen, and the Orchard tree if recovery activates.
    #[clap(long, help = "last block height to add")]
    to: Option<u32>,

    /// A file to continue from, if it exists, and to save progress to.
    #[clap(
        long,
        help = "trusted file to resume from and save progress to, including the followed note and its path"
    )]
    snapshot: Option<PathBuf>,

    /// How many blocks to add between saves.
    #[clap(
        long,
        default_value = "100000",
        help = "number of blocks between progress reports and saves"
    )]
    save_every: NonZeroU32,

    /// The file to write the root of every section of 65,536 notes to, for wallets. A snapshot that was
    /// made without this option can't be continued with it.
    #[clap(
        long,
        value_name = "FILE",
        help = "also write the root of every 65,536-note section to this file"
    )]
    section_roots: Option<PathBuf>,

    /// The note whose leaf and Merkle path to print.
    #[clap(
        long,
        value_name = "POOL:POSITION",
        value_parser = parse_note,
        help = "also print the leaf and Merkle path of this note (repeat it on resume to print them)"
    )]
    witness: Option<(ShieldedPool, u64)>,
}

/// Parses `pool:position`.
fn parse_note(note: &str) -> Result<(ShieldedPool, u64), String> {
    let (pool, position) = note
        .split_once(':')
        .ok_or_else(|| "expected a pool and a position, like ironwood:0".to_string())?;
    let position = position
        .parse()
        .map_err(|error| format!("invalid position {position:?}: {error}"))?;

    Ok((pool.parse()?, position))
}

/// What the command prints.
#[derive(Debug, Serialize)]
struct Output {
    network: String,
    /// The last block in the trees.
    height: Height,
    /// The hash of that block, in the byte order that block explorers show.
    hash: String,
    /// The number of blocks that this run added.
    blocks_added: u32,
    /// The time that this run took, including reading and decoding blocks.
    elapsed_seconds: f64,
    trees: Vec<TreeOutput>,
    #[serde(skip_serializing_if = "Option::is_none")]
    witness: Option<RecoveryPathReport>,
}

/// The printed result for one pool.
#[derive(Debug, Serialize)]
struct TreeOutput {
    #[serde(flatten)]
    report: RecoveryTreeReport,
    /// The notes hashed per second, without the time to read and decode blocks.
    notes_per_second: Option<f64>,
}

impl From<RecoveryTreeReport> for TreeOutput {
    fn from(report: RecoveryTreeReport) -> Self {
        let seconds = report.hashing_time.as_secs_f64();
        // The cast can round above 2^53 notes, which is more than any tree holds.
        let notes_per_second = (seconds > 0.0).then(|| report.notes_added as f64 / seconds);

        Self {
            report,
            notes_per_second,
        }
    }
}

impl BuildRecoveryTreesCmd {
    /// `build-recovery-trees` sub-command entrypoint.
    #[allow(clippy::print_stdout, clippy::print_stderr)]
    pub(crate) fn run(&self, config: &ZakuradConfig) -> Result<()> {
        let network = self.network.as_ref().unwrap_or(&config.network.network);
        self.open_state(config.mirrored_state_config(), network)
            .and_then(|db| self.build(db, sapling_freeze(config, network)?))
            .and_then(|(output, values)| {
                println!("{}", serde_json::to_string_pretty(&output)?);
                eprintln!("constants:\n{}", constants::rust_source(&values));
                Ok(())
            })
            .inspect_err(|error| eprintln!("Failed to build recovery trees: {error:#}"))
    }

    /// Opens the state database read-only.
    fn open_state(
        &self,
        mut state_config: zakura_state::Config,
        network: &Network,
    ) -> Result<ZakuraDb> {
        if let Some(cache_dir) = self.cache_dir.clone() {
            state_config.cache_dir = cache_dir;
            // Read-only pruned mode opens both archive and pruned databases, and never prunes.
            if matches!(state_config.storage_mode, StorageMode::Archive) {
                state_config.storage_mode = StorageMode::Pruned(PruningConfig::default());
            }
        }
        state_config
            .validate_storage_mode(network)
            .map_err(|error| eyre!("{error}"))?;

        let (_read_state, db, _non_finalized_sender) =
            zakura_state::init_read_only(state_config, network)?;
        Ok(db)
    }

    /// Builds the trees, saving progress on the way.
    #[allow(clippy::print_stderr)]
    fn build(
        &self,
        db: ZakuraDb,
        sapling_freeze: Option<Height>,
    ) -> Result<(Output, HardcodedRecoveryTrees)> {
        let start = Instant::now();
        let tip = db
            .finalized_tip_height()
            .ok_or(RecoveryTreeBuildError::EmptyDatabase)?;
        let to = self.to.map_or(tip, Height);
        // A build can take hours, so refuse a bad path before it.
        let section_roots = self.section_roots_path()?;

        let network = db.network();
        let mut builder = self.start(db, sapling_freeze)?;
        let first = builder.next_height();
        if let Some((pool, position)) = self.witness {
            builder.follow_note(pool, position)?;
        }
        if section_roots.is_some() {
            builder
                .record_section_roots(RecoverySectionLevel::PRODUCTION)
                .wrap_err("can't write section roots for this build")?;
        }

        let builder = builder.build_with_saves(to, self.save_every, |builder| {
            self.save(builder)?;
            eprintln!(
                "added blocks up to {} of {}",
                builder.next_height().0 - 1,
                to.0
            );
            Ok::<_, eyre::Report>(())
        })?;

        let trees = builder.reports()?;
        let witness = self.witness.and_then(|_| builder.path());
        if let (Some((pool, position)), None) = (self.witness, &witness) {
            return Err(eyre!(
                "there is no {pool} note at position {position} up to height {}",
                to.0
            ));
        }
        let snapshot = builder
            .snapshot()?
            .ok_or_else(|| eyre!("the block at height {} is not in the database", to.0))?;
        if let (Some(path), Some(file)) = (section_roots, builder.section_roots_file()?) {
            replace_file(path, &file).wrap_err("can't write the section roots")?;
        }

        let output = Output {
            network: snapshot.network,
            height: snapshot.height,
            hash: snapshot.hash.to_string(),
            blocks_added: builder.next_height().0 - first.0,
            elapsed_seconds: start.elapsed().as_secs_f64(),
            trees: trees.into_iter().map(TreeOutput::from).collect(),
            witness,
        };
        let mut values = builder.hardcoded_values()?;
        let freeze_problem = sapling_freeze
            .filter(|_| values.sapling.is_some())
            .and_then(|freeze| constants::freeze_problem(&builder, freeze, tip));
        if freeze_problem.is_some() {
            values.sapling = None;
        }
        let pools = builder.pools();
        let sapling_note = NetworkUpgrade::Sapling
            .activation_height(&network)
            .filter(|_| pools.contains(&ShieldedPool::Sapling))
            .and_then(|activation| {
                constants::sapling_note(
                    &values,
                    activation,
                    sapling_freeze,
                    to,
                    tip,
                    freeze_problem,
                )
            });
        let ironwood_note = pools
            .contains(&ShieldedPool::Ironwood)
            .then(|| constants::ironwood_note(&network, to))
            .flatten();
        for note in sapling_note.into_iter().chain(ironwood_note) {
            eprintln!("{note}");
        }
        Ok((output, values))
    }

    /// Continues from the snapshot file if there is one, or starts empty trees.
    fn start(&self, db: ZakuraDb, sapling_freeze: Option<Height>) -> Result<RecoveryTreeBuilder> {
        let saved = match &self.snapshot {
            Some(path) => read_if_exists(path)?,
            None => None,
        };
        let Some(saved) = saved else {
            let pools = if self.pools.is_empty() {
                &ShieldedPool::ALL[..]
            } else {
                &self.pools
            };
            return Ok(RecoveryTreeBuilder::new(db, pools, sapling_freeze)?);
        };

        let snapshot = serde_json::from_slice(&saved).wrap_err("the snapshot file is malformed")?;
        let builder = RecoveryTreeBuilder::resume(db, &snapshot, sapling_freeze)?;
        let built = builder.pools();
        let same_pools = built.iter().all(|pool| self.pools.contains(pool))
            && self.pools.iter().all(|pool| built.contains(pool));
        if !self.pools.is_empty() && !same_pools {
            return Err(eyre!(
                "the snapshot has the pools {built:?}, but --pools asks for {:?}",
                self.pools
            ));
        }
        Ok(builder)
    }

    /// Saves a snapshot, if there is a file for it.
    fn save(&self, builder: &RecoveryTreeBuilder) -> Result<()> {
        let (Some(path), Some(snapshot)) = (&self.snapshot, builder.snapshot()?) else {
            return Ok(());
        };
        // A bare file name has an empty parent, which can't be created as a directory.
        let path = std::path::absolute(path).wrap_err("the snapshot path is invalid")?;
        replace_file(path, &serde_json::to_vec_pretty(&snapshot)?)
            .wrap_err("can't save the snapshot")
    }

    /// Returns the absolute path of the section roots file, if one was asked for.
    fn section_roots_path(&self) -> Result<Option<PathBuf>> {
        let Some(path) = &self.section_roots else {
            return Ok(None);
        };
        let path = std::path::absolute(path).wrap_err("the --section-roots path is invalid")?;
        if path.is_dir() || path.file_name().is_none() {
            return Err(eyre!("--section-roots needs a file, not a directory"));
        }
        let snapshot = self.snapshot.as_ref().map(std::path::absolute);
        if snapshot.is_some_and(|snapshot| snapshot.is_ok_and(|snapshot| snapshot == path)) {
            return Err(eyre!("--section-roots and --snapshot need different files"));
        }
        Ok(Some(path))
    }
}

/// Writes `contents` to the file at this absolute path. An interrupted write leaves the old file.
fn replace_file(path: PathBuf, contents: &[u8]) -> Result<()> {
    atomic_write(path, contents).and_then(|moved| moved)?;
    Ok(())
}

/// Returns the height at which the Sapling pool is frozen on `network`, if there is one.
fn sapling_freeze(config: &ZakuradConfig, network: &Network) -> Result<Option<Height>> {
    // The heights in the config are for the network in the config.
    let freezes = if *network == config.network.network {
        config.consensus.shielded_pool_freezes(network)?
    } else {
        ShieldedPoolFreezes::builtin(network)
    };

    Ok(freezes
        .get(ShieldedPool::Sapling)
        .map(|freeze| freeze.height))
}

/// Reads a file, or returns `None` if it does not exist.
fn read_if_exists(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).wrap_err("can't read the snapshot"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The configured freeze heights are only for the configured network.
    #[test]
    fn another_network_does_not_use_the_configured_freeze_heights() {
        let _init_guard = zakura_test::init();
        let testnet = Network::new_default_testnet();
        let freeze = Height(testnet.checkpoint_list().max_height().0 + 1_000);
        let mut config = ZakuradConfig::default();
        config.network.network = testnet.clone();
        config.consensus.shielded_pool_freeze_heights.sapling = Some(freeze);

        for (network, expected) in [(testnet, Some(freeze)), (Network::Mainnet, None)] {
            let found = sapling_freeze(&config, &network).expect("the heights are valid");
            assert_eq!(found, expected, "{network}");
        }
    }
}

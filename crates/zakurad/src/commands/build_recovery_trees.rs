//! `build-recovery-trees` subcommand - builds post-quantum recovery trees from stored blocks.
//!
//! See `docs/design/pq-recovery-trees.md` for what the trees are for. The command opens the state
//! database read-only, so it can run next to a node, and prints its results as JSON.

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
    block::Height, common::atomic_write, parameters::Network, shielded_pool::ShieldedPool,
};
use zakura_state::{
    PruningConfig, RecoveryPathReport, RecoveryTreeBuildError, RecoveryTreeBuilder,
    RecoveryTreeReport, StorageMode, ZakuraDb,
};

use crate::config::ZakuradConfig;

/// Build the post-quantum recovery trees from the blocks in an existing state database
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

    /// The last block to add. Defaults to the finalized tip.
    #[clap(long, help = "last block height to add")]
    to: Option<u32>,

    /// A file to continue from, if it exists, and to save progress to.
    #[clap(
        long,
        help = "file to continue from if it exists, and to save progress to"
    )]
    snapshot: Option<PathBuf>,

    /// How many blocks to add between saves.
    #[clap(
        long,
        default_value = "100000",
        help = "number of blocks between progress reports and saves"
    )]
    save_every: NonZeroU32,

    /// The note whose leaf and Merkle path to print.
    #[clap(
        long,
        value_name = "POOL:POSITION",
        value_parser = parse_note,
        help = "also print the leaf and Merkle path of this note"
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
            .and_then(|db| self.build(db))
            .and_then(|output| {
                println!("{}", serde_json::to_string_pretty(&output)?);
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
    fn build(&self, db: ZakuraDb) -> Result<Output> {
        let start = Instant::now();
        let to = match self.to {
            Some(height) => Height(height),
            None => db
                .finalized_tip_height()
                .ok_or(RecoveryTreeBuildError::EmptyDatabase)?,
        };

        let mut builder = self.start(db)?;
        // Without this, a target above the tip only fails after every stored block was added.
        builder.check_target(to)?;
        let first = builder.next_height();
        if let Some((pool, position)) = self.witness {
            builder.follow_note(pool, position)?;
        }

        loop {
            let stop = Height(
                builder
                    .next_height()
                    .0
                    .saturating_add(self.save_every.get() - 1)
                    .min(to.0),
            );
            builder = builder.build_to(stop)?;
            self.save(&builder)?;
            eprintln!("added blocks up to {} of {}", stop.0, to.0);
            if stop == to {
                break;
            }
        }

        let trees = builder.reports()?;
        let witness = builder.path();
        if let (Some((pool, position)), None) = (self.witness, &witness) {
            return Err(eyre!(
                "there is no {pool} note at position {position} up to height {}",
                to.0
            ));
        }
        let snapshot = builder
            .snapshot()
            .ok_or_else(|| eyre!("the block at height {} is not in the database", to.0))?;

        Ok(Output {
            network: snapshot.network,
            height: snapshot.height,
            hash: snapshot.hash.to_string(),
            blocks_added: builder.next_height().0 - first.0,
            elapsed_seconds: start.elapsed().as_secs_f64(),
            trees: trees.into_iter().map(TreeOutput::from).collect(),
            witness,
        })
    }

    /// Continues from the snapshot file if there is one, or starts empty trees.
    fn start(&self, db: ZakuraDb) -> Result<RecoveryTreeBuilder> {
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
            return Ok(RecoveryTreeBuilder::new(db, pools)?);
        };

        let snapshot = serde_json::from_slice(&saved).wrap_err("the snapshot file is malformed")?;
        let builder = RecoveryTreeBuilder::resume(db, &snapshot)?;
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
        let (Some(path), Some(snapshot)) = (&self.snapshot, builder.snapshot()) else {
            return Ok(());
        };
        // A bare file name has an empty parent, which can't be created as a directory.
        let path = std::path::absolute(path).wrap_err("the snapshot path is invalid")?;
        atomic_write(path, &serde_json::to_vec_pretty(&snapshot)?)
            .and_then(|moved| moved)
            .wrap_err("can't save the snapshot")?;
        Ok(())
    }
}

/// Reads a file, or returns `None` if it does not exist.
fn read_if_exists(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).wrap_err("can't read the snapshot"),
    }
}

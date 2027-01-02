//! Cached state configuration for Zebra.

use std::{
    fmt,
    fs::{self, canonicalize, remove_dir_all, DirEntry, ReadDir},
    io::ErrorKind,
    num::{NonZeroU16, NonZeroU64},
    path::{Path, PathBuf},
    time::Duration,
};

use semver::Version;
use serde::{
    de::{self, MapAccess, Visitor},
    Deserialize, Deserializer, Serialize,
};
use tokio::task::{spawn_blocking, JoinHandle};
use tracing::Span;

use zakura_chain::{block::MAX_BLOCK_BYTES, common::default_cache_dir, parameters::Network};

use crate::{
    constants::{
        min_pruning_retention, DATABASE_FORMAT_VERSION_FILE_NAME, MIN_PRUNING_RETENTION,
        STATE_DATABASE_KIND,
    },
    service::finalized_state::restorable_db_versions,
    state_database_format_version_in_code, BoxError,
};

/// Configuration for the state service.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    /// Maximum decoded bytes retained by disk-read blocks, transactions, headers, and
    /// serialized blocks until each result's final holder drops it.
    ///
    /// Database clones share this limit. A read reserves an upper bound before it reads
    /// its result, then settles to the measured bytes. Exhaustion returns a capacity
    /// error. One reader can exceed this limit by one result when no other result is
    /// retained, so one legal block always remains readable. This limit excludes the
    /// transient parser memory that [`Self::read_worker_count`] bounds, and all
    /// disk usage.
    ///
    /// When unset, `zakurad` derives the limit. The legacy stack uses its inbound peer
    /// limit with [`Self::read_result_byte_limit_for_peers`]. The v2 stack derives it
    /// from read concurrency, and in `dual` mode legacy peers' reads hold at most
    /// the limit less the other readers' terms. Other database users assume
    /// [`DEFAULT_READ_RESULT_PEERS`] peers and [`DEFAULT_READ_RESULT_CEILING_BYTES`].
    pub read_result_byte_limit: Option<NonZeroU64>,

    /// Data-read slots per database. The stock default of 64 covers 36 general
    /// reads, 24 serving reads and four verification reads. Control queries use
    /// four additional slots. Small limits always retain four verification
    /// slots and at least one general slot and one serving slot.
    ///
    /// Clones share the pools. Excess reads wait before entering Tokio's blocking
    /// queue. A cancelled caller holds its slot until the job finishes.
    pub read_concurrency_limit: NonZeroU16,

    /// The root directory for storing cached block data.
    ///
    /// If you change this directory, you might also want to change `network.cache_dir`.
    ///
    /// This cache stores permanent blockchain state that can be replicated from
    /// the network, including the best chain, blocks, the UTXO set, and other indexes.
    /// Any state that can be rolled back is only stored in memory.
    ///
    /// The `zakura-state` cache does *not* include any private data, such as wallet data.
    ///
    /// You can delete the entire cached state directory, but it will impact your node's
    /// readiness and network usage. If you do, Zebra will re-sync from genesis the next
    /// time it is launched.
    ///
    /// Storage mode is controlled separately by [`storage_mode`](Config::storage_mode).
    ///
    /// The default directory is platform dependent, based on
    /// [`default_cache_dir`]:
    ///
    /// |Platform | Value                                           | Example                              |
    /// | ------- | ----------------------------------------------- | ------------------------------------ |
    /// | Linux   | `$XDG_CACHE_HOME/zakura` or `$HOME/.cache/zakura` | `/home/alice/.cache/zakura`           |
    /// | macOS   | `$HOME/Library/Caches/zakura`                    | `/Users/Alice/Library/Caches/zakura`  |
    /// | Windows | `{FOLDERID_LocalAppData}\zakura`                 | `C:\Users\Alice\AppData\Local\zakura` |
    /// | Other   | `std::env::current_dir()/cache/zakura`           | `/cache/zakura`                       |
    ///
    /// # Security
    ///
    /// If you are running Zebra with elevated permissions ("root"), create the
    /// directory for this file before running Zebra, and make sure the Zebra user
    /// account has exclusive access to that directory, and other users can't modify
    /// its parent directories.
    ///
    /// # Implementation Details
    ///
    /// Each state format version and network has a separate state.
    /// These states are stored in `state/vN/mainnet` and `state/vN/testnet` subdirectories,
    /// underneath the `cache_dir` path, where `N` is the state format version.
    ///
    /// When Zebra's state format changes, it creates a new state subdirectory for that version,
    /// and re-syncs from genesis.
    ///
    /// Old state versions are automatically deleted at startup. You can also manually delete old
    /// state versions.
    pub cache_dir: PathBuf,

    /// Whether to use an ephemeral database.
    ///
    /// Ephemeral databases are stored in a new temporary directory.
    /// They are deleted when Zebra exits successfully.
    /// (If Zebra panics or crashes, the ephemeral database won't be deleted.)
    ///
    /// Set to `false` by default. If this is set to `true`, [`cache_dir`] is ignored.
    ///
    /// Ephemeral directories are created in the [`std::env::temp_dir()`].
    /// Zebra names each directory after the state version and network, for example: `zebra-state-v21-mainnet-12345.678901234.0`.
    ///
    /// [`cache_dir`]: struct.Config.html#structfield.cache_dir
    pub ephemeral: bool,

    /// Whether to cache non-finalized blocks on disk to be restored when Zebra restarts.
    ///
    /// Set to `true` by default. If this is set to `false`, Zebra will irrecoverably drop
    /// non-finalized blocks when the process exits and will have to re-download them from
    /// the network when it restarts, if those blocks are still available in the network.
    ///
    /// Note: The non-finalized state will be written to a backup cache once per 5 seconds at most.
    ///       If blocks are added to the non-finalized state more frequently, the backup may not reflect
    ///       Zebra's last non-finalized state before it shut down.
    pub should_backup_non_finalized_state: bool,

    /// Legacy compatibility switch for the retired opt-in header-store repair.
    ///
    /// Native header-runtime attachment always performs its required startup audit.
    /// Attachment also always performs reconstruction.
    /// Earlier Zakura releases wrote this field to configuration files.
    /// State keeps deserializing the field for compatibility.
    /// State no longer serializes the field.
    #[serde(skip_serializing)]
    pub repair_zakura_header_store_on_startup: bool,

    /// Whether this process runs the native Zakura header runtime.
    ///
    /// `zakurad` enables this only when the selected P2P stack includes Zakura v2.
    /// `network.p2p_stack` owns this choice.
    /// State does not expose a separate user-facing option.
    #[serde(skip)]
    pub enable_zakura_header_seed_from_committed_blocks: bool,

    /// Mirror of `consensus.checkpoint_sync`, set by zakurad at startup.
    ///
    /// When `true` (the default), a node syncing under checkpoint trust uses the fast
    /// verified-commitment-trees path below the last checkpoint: per-block Sapling/Orchard
    /// roots are verified against the committed headers and folded into the anchor set and
    /// history tree, skipping the per-block frontier recompute. The
    /// `consensus.vct_fast_sync` setting is mirrored into state to keep checkpoint sync
    /// enabled while forcing the legacy per-block recompute.
    ///
    /// Skipped in serde because it is not an independent state setting — it tracks the
    /// consensus option, so the generic Zebra state config does not expose a duplicate.
    #[serde(skip)]
    pub checkpoint_sync: bool,

    /// Mirror of `consensus.vct_fast_sync`, set by zakurad at startup.
    ///
    /// When `true` (the default), checkpoint sync uses the verified-commitment-trees fast path on
    /// networks with embedded handoff frontiers. Set to `false` to keep `consensus.checkpoint_sync`
    /// enabled while forcing the legacy per-block Sapling/Orchard tree recompute in both Archive
    /// and Pruned storage modes.
    ///
    /// Skipped in serde because users configure this alongside `consensus.checkpoint_sync`, not
    /// as an independent state setting.
    #[serde(skip)]
    pub vct_fast_sync: bool,

    /// Mirror of `network.zakura.trace_dir`, set by zakurad at startup.
    ///
    /// When set, the block writer appends a `tip_published` row to `chain_tip.jsonl` in this
    /// directory each time a committed block becomes the best tip.
    ///
    /// Skipped in serde because users configure tracing under `[network.zakura]`.
    #[serde(skip)]
    pub trace_dir: Option<PathBuf>,

    /// Optional path to a frontier artifact used to anchor historical tree derivation.
    ///
    /// Mainnet's reviewed frontier grid is embedded in the binary, so the default `None` uses that
    /// grid without deployment-time configuration. Setting a path overrides the embedded grid,
    /// primarily for tests and custom networks. The artifact holds note commitment frontiers at a
    /// sparse height grid, so a cold request replays from the nearest grid entry rather than from
    /// genesis. Every entry is checked against the authenticated root this node already stores
    /// before it is used, so a corrupt or hostile artifact is rejected rather than absorbed.
    ///
    /// Completed subtree roots need no equivalent setting: they ship embedded in the binary and
    /// are loaded without operator configuration.
    pub historical_frontier_artifact: Option<PathBuf>,

    /// Whether to delete the old database directories when present.
    ///
    /// Set to `true` by default. If this is set to `false`,
    /// no check for old database versions will be made and nothing will be
    /// deleted.
    pub delete_old_database: bool,

    /// Selects whether Zebra keeps all historical block data, or stores only the
    /// data required to validate future blocks.
    ///
    /// Set to [`StorageMode::Archive`] by default, which preserves all data and
    /// is required to answer historical RPC queries.
    ///
    /// [`StorageMode::Pruned`] deletes historical raw transaction bytes outside a
    /// retention window to reduce disk usage, while keeping all consensus-critical
    /// state (the UTXO set, nullifiers, anchors, note commitment trees, history
    /// tree, and value pools) as well as the transaction location indexes needed
    /// to validate future spends. This is a one-way mode: once data has been
    /// pruned, the database cannot be reopened in [`StorageMode::Archive`] without
    /// re-syncing from genesis.
    ///
    /// With checkpoint sync enabled, pruned storage stops maintaining transparent address
    /// balances, address UTXO and transaction lists, and transparent spender indexes in the
    /// existing database. Existing rows are retained but never served as complete results.
    /// The first skipped block records this permanently, including across restart and rollback.
    /// Restoring complete address queries requires syncing a fresh indexed database.
    pub storage_mode: StorageMode,

    /// Whether to build the post-quantum recovery trees.
    ///
    /// Set to `false` by default. Nodes that can admit recovery payments must enable
    /// these trees. Their prototype format can change. They are second Merkle trees over the notes of the shielded
    /// pools, which would let their owners recover them if today's note commitment trees could be
    /// forged. See `docs/design/pq-recovery-trees.md`.
    ///
    /// The Ironwood tree never ends. The Orchard tree ends with the last block before recovery
    /// activates. If this release has a hardcoded frontier of a tree for the network, the node starts
    /// from it and adds every later block, so it needs no blocks before it. Otherwise the tree starts
    /// when its pool activates, and the Orchard tree is only built if recovery activates. No release
    /// has a frontier yet. For Sapling the node uses the pinned root or replays blocks through
    /// the last height before ordinary Sapling closes.
    /// Replay requires archive storage.
    ///
    /// On networks that schedule both NU9 and recovery, a writable node restores both trees from
    /// stored blocks at startup. If it cannot read a required block, startup fails.
    ///
    /// On other networks, if this is set late, the node adds some of its stored blocks to
    /// the trees with each block that it finalizes, until they have caught up. That can take days.
    /// Until then a node with pruned storage does not delete the blocks that a tree still needs, so its
    /// disk use grows. An archive node that is switched to pruned storage during checkpoint sync can't
    /// switch back, even if it has not deleted a block yet. `zakurad prune-state` does not wait for the
    /// trees: run it after they have caught up.
    ///
    /// The node can't add a stored block if its transactions were pruned. Then it logs an error, and goes
    /// on without that tree. The metric `state.finalized.ironwood_recovery_tree.ready` is 1 when the tree
    /// has reached the finalized tip. The same metric for `orchard` stays 1 once the tree holds every
    /// block before recovery activates.
    ///
    /// A network that activates recovery and NU9 needs this: the node checks each recovery
    /// payment against these trees, and does not start without them.
    pub recovery_trees: bool,

    /// Whether to compute the recovery trees again from every stored block, to check the values that
    /// are hardcoded in this release.
    ///
    /// Set to `false` by default. This is only for archive nodes: the node does not start if
    /// `storage_mode` is `pruned`. It does not need `recovery_trees`.
    ///
    /// For each pool with a hardcoded value, the node waits until it has the block of that value.
    /// Then it reads the blocks from the activation of the pool to that one in the background. This can
    /// take long, decodes on up to eight threads, and continues after a restart. At the end, the node logs
    /// whether the root and the number of notes match. If they don't, it logs an error and does not use the
    /// hardcoded value, even if this is turned off later.
    pub recompute_recovery_trees: bool,

    // Debug configs
    //
    /// Commit blocks to the finalized state up to this height, then exit Zebra.
    ///
    /// Set to `None` by default: Zebra continues syncing indefinitely.
    pub debug_stop_at_height: Option<u32>,

    /// While Zebra is running, check state validity this often.
    ///
    /// Set to `None` by default: Zebra only checks state format validity on startup and shutdown.
    #[serde(with = "zakura_chain::serialization::serde_adapters::optional_duration")]
    pub debug_validity_check_interval: Option<Duration>,

    /// If true, skip spawning the non-finalized state backup task and instead write
    /// the non-finalized state to the backup directory synchronously before each update
    /// to the latest chain tip or non-finalized state channels.
    ///
    /// Set to `false` by default. When `true`, the non-finalized state is still restored
    /// from the backup directory on startup, but updates are written synchronously on every
    /// block commit rather than asynchronously every 5 seconds.
    ///
    /// This is intended for testing scenarios where blocks are committed rapidly and the
    /// async backup task may not flush all blocks before shutdown.
    pub debug_skip_non_finalized_state_backup_task: bool,
}

impl Config {
    /// Reserve a private directory until the open database takes over cleanup.
    pub(crate) fn temporary_db_dir(
        db_kind: &str,
        major_version: u64,
        network: &Network,
    ) -> zakura_chain::common::TempDir {
        let net_dir = network.lowercase_name();
        zakura_chain::common::TempDir::new_in(
            std::env::temp_dir(),
            format!("zebra-{db_kind}-v{major_version}-{net_dir}-"),
        )
        .expect("temporary directory is created successfully")
    }

    /// Whether this configuration stops optional transparent index updates.
    pub(crate) fn skips_transparent_indexes(&self) -> bool {
        self.pruning_config().is_some() && self.checkpoint_sync
    }

    /// Returns the path for the database, based on the kind, major version and network.
    /// Each incompatible database format or network gets its own unique path.
    /// For ephemeral configs each call creates a new directory owned by the caller.
    /// Use the open database's path to access an existing temporary database.
    pub fn db_path(
        &self,
        db_kind: impl AsRef<str>,
        major_version: u64,
        network: &Network,
    ) -> PathBuf {
        let db_kind = db_kind.as_ref();
        if self.ephemeral {
            Self::temporary_db_dir(db_kind, major_version, network).keep()
        } else {
            self.cache_dir
                .join(db_kind)
                .join(format!("v{major_version}"))
                .join(network.lowercase_name())
        }
    }

    /// Returns the path for the non-finalized state backup directory, based on the network.
    /// Non-finalized state backup files are encoded in the network protocol format and remain
    /// valid across db format upgrades.
    pub fn non_finalized_state_backup_dir(&self, network: &Network) -> Option<PathBuf> {
        if self.ephemeral || !self.should_backup_non_finalized_state {
            // Ephemeral databases are intended to be irrecoverable across restarts and don't
            // require a backup for the non-finalized state.
            return None;
        }

        let net_dir = network.lowercase_name();
        Some(self.cache_dir.join("non_finalized_state").join(net_dir))
    }

    /// Returns the path for the database format minor/patch version file,
    /// based on the kind, major version and network.
    pub fn version_file_path(
        &self,
        db_kind: impl AsRef<str>,
        major_version: u64,
        network: &Network,
    ) -> PathBuf {
        let mut version_path = self.db_path(db_kind, major_version, network);

        version_path.push(DATABASE_FORMAT_VERSION_FILE_NAME);

        version_path
    }

    /// Returns a config for a temporary database that is deleted when it is dropped.
    pub fn ephemeral() -> Config {
        Config {
            ephemeral: true,
            ..Config::default()
        }
    }

    /// Returns the [`PruningConfig`] if this config selects pruned storage mode.
    pub fn pruning_config(&self) -> Option<&PruningConfig> {
        match &self.storage_mode {
            StorageMode::Archive => None,
            StorageMode::Pruned(pruning) => Some(pruning),
        }
    }

    /// Validates the configured [`StorageMode`].
    ///
    /// This must be called before opening the database, so that a misconfigured
    /// retention window fails fast at startup rather than mid-run.
    ///
    /// # Errors
    ///
    /// Returns an error if pruned mode is selected with a `tx_retention` below
    /// the network-specific floor ([`min_pruning_retention`]). A retention window
    /// at or below the reorg depth could let pruning delete data that a rollback
    /// needs to read.
    ///
    /// Also returns an error if pruned mode is selected with
    /// [`recompute_recovery_trees`](Self::recompute_recovery_trees), which needs every block.
    ///
    /// Also returns an error if recovery payments can become valid on `network` and
    /// [`recovery_trees`](Self::recovery_trees) is off. The node checks each payment against the
    /// recovery trees, so without them it could neither accept nor reject a block that has one.
    /// Without a pinned Sapling root the node also needs the full block history for replay.
    pub fn validate_storage_mode(&self, network: &Network) -> Result<(), BoxError> {
        if !self.recovery_trees && network.recovery_can_activate() {
            return Err(
                "invalid state configuration: this network activates post-quantum recovery, so \
                 the node needs recovery_trees = true to check recovery payments"
                    .into(),
            );
        }

        if let Some(pruning) = self.pruning_config() {
            if network.recovery_can_activate() && network.recovery_trees().sapling.is_none() {
                return Err(
                    "invalid state configuration: Sapling recovery replays historical blocks, so \
                     it requires archive storage without a pinned Sapling root"
                        .into(),
                );
            }
            let floor = min_pruning_retention(network);
            if pruning.tx_retention < floor {
                return Err(format!(
                    "invalid pruning configuration: tx_retention ({}) must be at least {floor} \
                     on {network} so pruning cannot delete data within the reorg/rollback window",
                    pruning.tx_retention,
                )
                .into());
            }
            if self.recompute_recovery_trees {
                return Err(
                    "invalid state configuration: recompute_recovery_trees reads every block, so \
                     it needs storage_mode = \"archive\""
                        .into(),
                );
            }
        }

        Ok(())
    }

    /// Whether this node rebuilds historical note commitment trees on demand for RPC queries.
    ///
    /// True when an archive node either currently uses the verified-commitment-trees fast path or
    /// has a durable marker showing that its database previously completed a VCT fast sync. The
    /// marker keeps an existing absent tree band serviceable after sync settings change. A legacy
    /// database has no marker, so disabling either setting keeps derivation off.
    ///
    /// This is derived rather than configured because it grants no capability an operator needs to
    /// weigh: a derived frontier is served only when it reproduces the authenticated root this node
    /// already stores, so the answer is verified rather than trusted, and a node that can answer a
    /// treestate query correctly has no reason to refuse it. What an operator does choose is the
    /// cost bound: derivation anchors on the embedded Mainnet grid or the
    /// [`Self::historical_frontier_artifact`] override, and
    /// [`crate::MAX_HISTORICAL_TREE_REPLAY_BLOCKS`] bounds it from both ends, refusing a grid whose
    /// gaps are too wide at startup and a request that would replay too far at serving time.
    pub fn derive_historical_trees(&self, database_was_vct_fast_synced: bool) -> bool {
        self.pruning_config().is_none()
            && ((self.checkpoint_sync && self.vct_fast_sync) || database_was_vct_fast_synced)
    }
}

/// Selects whether Zebra keeps all historical block data, or stores only the data
/// required to validate future blocks.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageMode {
    /// Keep all historical data, including raw transactions and lookup indexes.
    ///
    /// This is the default and is required to answer historical RPC queries such
    /// as `getrawtransaction` for old transactions.
    #[default]
    Archive,

    /// Prune historical raw transaction bytes outside the retention window.
    ///
    /// Consensus-critical state and transaction location indexes are always
    /// retained. This is a one-way mode: a pruned database cannot be reopened in
    /// [`StorageMode::Archive`].
    Pruned(PruningConfig),
}

impl<'de> Deserialize<'de> for StorageMode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        if deserializer.is_human_readable() {
            deserializer.deserialize_any(StorageModeVisitor)
        } else {
            StorageModeSerde::deserialize(deserializer).map(Into::into)
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StorageModeSerde {
    Archive,
    Pruned(PruningConfig),
}

impl From<StorageModeSerde> for StorageMode {
    fn from(storage_mode: StorageModeSerde) -> Self {
        match storage_mode {
            StorageModeSerde::Archive => StorageMode::Archive,
            StorageModeSerde::Pruned(pruning) => StorageMode::Pruned(pruning),
        }
    }
}

struct StorageModeVisitor;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArchiveConfig {}

impl<'de> Visitor<'de> for StorageModeVisitor {
    type Value = StorageMode;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(r#"`"archive"`, `"pruned"`, or a storage mode table"#)
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        match value {
            "archive" => Ok(StorageMode::Archive),
            "pruned" => Ok(StorageMode::Pruned(PruningConfig::default())),
            _ => Err(de::Error::unknown_variant(value, &["archive", "pruned"])),
        }
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where
        M: MapAccess<'de>,
    {
        let Some(key) = map.next_key::<String>()? else {
            return Err(de::Error::invalid_length(0, &self));
        };

        let storage_mode = match key.as_str() {
            "archive" => {
                let _ = map.next_value::<EmptyArchiveConfig>()?;
                StorageMode::Archive
            }
            "pruned" => StorageMode::Pruned(map.next_value()?),
            _ => return Err(de::Error::unknown_variant(&key, &["archive", "pruned"])),
        };

        if let Some(key) = map.next_key::<String>()? {
            return Err(de::Error::custom(format!(
                "multiple storage mode variants configured, including `{key}`"
            )));
        }

        Ok(storage_mode)
    }
}

/// Configuration for [`StorageMode::Pruned`].
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields, default)]
pub struct PruningConfig {
    /// Number of recent finalized blocks below the tip whose raw transaction data
    /// is retained.
    ///
    /// Blocks older than this window have their raw transaction bytes (`tx_by_loc`)
    /// deleted. Transaction lookup indexes (`tx_loc_by_hash`, `hash_by_tx_loc`) are
    /// retained, because they are needed to resolve spends of UTXOs created in old
    /// blocks. Must be at least [`MIN_PRUNING_RETENTION`]; this is enforced by
    /// [`Config::validate_storage_mode`].
    pub tx_retention: u32,
}

impl Default for PruningConfig {
    fn default() -> Self {
        Self {
            tx_retention: MIN_PRUNING_RETENTION,
        }
    }
}

/// The largest serialized block a reader can load, as bytes of parser memory.
const MAX_BLOCK_PARSER_BYTES: u64 = 2 * MAX_BLOCK_BYTES;

use zakura_node_services::block_memory::MAX_DECODED_BLOCK_BYTES;
pub(crate) use zakura_node_services::block_memory::MAX_DECODED_BYTES_PER_WIRE_BYTE;
pub use zakura_node_services::block_memory::READ_RESULT_BLOCKS_PER_PEER;

/// Inbound peers that [`Config::read_result_byte_limit`] serves when no peer limit is known:
/// `zakura-network`'s default inbound limit, 100 initial target peers × 3.
pub const DEFAULT_READ_RESULT_PEERS: usize = 300;

/// The ceiling on the derived retained read limit: 8 GiB, the 2026-11-02 choice. The
/// honest derivation for 300 peers is about 115 GB, which would never bind. It stays
/// fixed, so raising `zakura-network`'s peer memory budget does not raise it.
pub const DEFAULT_READ_RESULT_CEILING_BYTES: u64 = 8 * 1024 * 1024 * 1024;

/// Why a configuration cannot fund its read workers and one legal result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ReadCapacityError {
    /// The retained limit cannot hold one decoded maximum-size block.
    #[error("read_result_byte_limit {limit} is below the {required} bytes of one block")]
    ResultLimitTooSmall {
        /// Configured limit.
        limit: u64,
        /// Bytes of one decoded maximum-size block.
        required: u64,
    },
    /// The sum of the partitions does not fit a byte count.
    #[error("read capacity partitions overflow")]
    Overflow,
}

impl Config {
    /// The retained read limit for `inbound_peers` peers, clamped to `ceiling_bytes`.
    ///
    /// The derivation serves each peer's largest block request:
    /// [`READ_RESULT_BLOCKS_PER_PEER`] decoded maximum-size blocks. With 300 peers this
    /// is 300 × 16 × 24 MB = 115.2 GB. The decoded bound is 12 times the 2 MB serialized
    /// size, so typical blocks retain far less.
    ///
    /// The derived bound exceeds the memory a node can spend on peers, so the limit is
    /// clamped to the peer memory budget, 8 GiB by default. A refusal under the clamp is
    /// a retryable capacity error: legacy `getdata` answers it with `notfound`, and no
    /// path treats it as an invalid block or transaction. The clamp never goes below one
    /// decoded maximum-size block, so one legal block always remains readable. A per-peer
    /// memory budget will replace this derivation.
    pub fn read_result_byte_limit_for_peers(
        inbound_peers: usize,
        ceiling_bytes: u64,
    ) -> NonZeroU64 {
        let peers = u64::try_from(inbound_peers).unwrap_or(u64::MAX).max(1);
        let derived = peers
            .saturating_mul(READ_RESULT_BLOCKS_PER_PEER)
            .saturating_mul(MAX_DECODED_BLOCK_BYTES);
        NonZeroU64::new(derived.min(ceiling_bytes.max(MAX_DECODED_BLOCK_BYTES)))
            .expect("a decoded maximum-size block has a nonzero size")
    }

    /// The configured retained read limit, or the limit for [`DEFAULT_READ_RESULT_PEERS`]
    /// clamped to [`DEFAULT_READ_RESULT_CEILING_BYTES`].
    pub fn read_result_byte_limit(&self) -> NonZeroU64 {
        self.read_result_byte_limit.unwrap_or_else(|| {
            Self::read_result_byte_limit_for_peers(
                DEFAULT_READ_RESULT_PEERS,
                DEFAULT_READ_RESULT_CEILING_BYTES,
            )
        })
    }

    /// Reserve one general slot even when the dedicated pools exceed the limit.
    pub(crate) fn general_read_worker_count(&self) -> usize {
        usize::from(self.read_concurrency_limit.get())
            .saturating_sub(
                self.serving_read_worker_count() + crate::constants::CONTROL_READ_CONCURRENCY,
            )
            .max(1)
    }

    /// Scale serving reads with the configured budget. Leave room for six
    /// parent reads and two other queries whenever nine slots remain.
    pub(crate) fn serving_read_worker_count(&self) -> usize {
        use zakura_node_services::block_memory::{DEFAULT_DATA_READ_WORKERS, SERVING_READ_WORKERS};

        let available = usize::from(self.read_concurrency_limit.get())
            .saturating_sub(crate::constants::CONTROL_READ_CONCURRENCY);
        let share = available * SERVING_READ_WORKERS
            / (usize::from(DEFAULT_DATA_READ_WORKERS) + SERVING_READ_WORKERS);
        share
            .min(SERVING_READ_WORKERS)
            .min(available.saturating_sub(8))
            .max(1)
    }

    /// The runtime reserves a blocking thread for each worker across all four pools.
    pub fn read_worker_count(&self) -> usize {
        self.general_read_worker_count()
            + 2 * crate::constants::CONTROL_READ_CONCURRENCY
            + self.serving_read_worker_count()
    }

    /// Check that the read limits fund their workers and one legal result, then
    /// return the bytes that bound read memory. Opening a database requires this check.
    ///
    /// Each partition in the sum has its own owner. Durable disk limits are not part of it.
    pub fn read_memory_bound(&self) -> Result<u64, ReadCapacityError> {
        let result_bytes = self.read_result_byte_limit().get();
        if result_bytes < MAX_DECODED_BLOCK_BYTES {
            return Err(ReadCapacityError::ResultLimitTooSmall {
                limit: result_bytes,
                required: MAX_DECODED_BLOCK_BYTES,
            });
        }

        // Retained results, under one shared budget, plus the parser partitions.
        result_bytes
            .checked_add(self.read_parser_bytes()?)
            .ok_or(ReadCapacityError::Overflow)
    }

    /// The bytes that read memory holds outside retained results: the parser
    /// allowance (`02 §4`). Each worker parses one block at a time, its raw rows
    /// and its decoded result, and the chain tip keeps a fixed count of blocks
    /// with their parsers.
    pub fn read_parser_bytes(&self) -> Result<u64, ReadCapacityError> {
        let workers =
            u64::try_from(self.read_worker_count()).map_err(|_| ReadCapacityError::Overflow)?;
        let parser_bytes = workers
            .checked_mul(MAX_BLOCK_PARSER_BYTES + MAX_DECODED_BLOCK_BYTES)
            .ok_or(ReadCapacityError::Overflow)?;
        let chain_tip_bytes = crate::constants::CHAIN_TIP_BLOCK_RETENTION
            .checked_mul(MAX_DECODED_BLOCK_BYTES + MAX_BLOCK_PARSER_BYTES)
            .ok_or(ReadCapacityError::Overflow)?;
        parser_bytes
            .checked_add(chain_tip_bytes)
            .ok_or(ReadCapacityError::Overflow)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            read_result_byte_limit: None,
            read_concurrency_limit: NonZeroU16::new(
                zakura_node_services::block_memory::DEFAULT_DATA_READ_WORKERS
                    + zakura_node_services::block_memory::SERVING_READ_WORKERS as u16
                    + crate::constants::CONTROL_READ_CONCURRENCY as u16,
            )
            .expect("the default limit is nonzero"),
            cache_dir: default_cache_dir(),
            ephemeral: false,
            should_backup_non_finalized_state: true,
            repair_zakura_header_store_on_startup: false,
            enable_zakura_header_seed_from_committed_blocks: false,
            checkpoint_sync: true,
            vct_fast_sync: true,
            trace_dir: None,
            historical_frontier_artifact: None,
            delete_old_database: true,
            storage_mode: StorageMode::default(),
            recovery_trees: false,
            recompute_recovery_trees: false,
            debug_stop_at_height: None,
            debug_validity_check_interval: None,
            debug_skip_non_finalized_state_backup_task: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_read_memory_bound_sums_every_partition() {
        let decoded_block = MAX_BLOCK_BYTES * MAX_DECODED_BYTES_PER_WIRE_BYTE;
        assert_eq!(
            Config::default().read_memory_bound(),
            Ok(DEFAULT_READ_RESULT_CEILING_BYTES
                + Config::default().read_worker_count() as u64
                    * (MAX_BLOCK_PARSER_BYTES + decoded_block)
                + crate::constants::CHAIN_TIP_BLOCK_RETENTION
                    * (decoded_block + MAX_BLOCK_PARSER_BYTES))
        );
    }

    #[test]
    fn read_result_limit_serves_every_peer_request() {
        let decoded_block = MAX_BLOCK_BYTES * MAX_DECODED_BYTES_PER_WIRE_BYTE;
        assert_eq!(
            Config::read_result_byte_limit_for_peers(1000, u64::MAX).get(),
            1000 * READ_RESULT_BLOCKS_PER_PEER * decoded_block
        );
        assert_eq!(
            Config::read_result_byte_limit_for_peers(0, u64::MAX).get(),
            READ_RESULT_BLOCKS_PER_PEER * decoded_block,
            "a node without inbound peers can still serve one request"
        );
        assert_eq!(
            Config::read_result_byte_limit_for_peers(
                DEFAULT_READ_RESULT_PEERS,
                DEFAULT_READ_RESULT_CEILING_BYTES
            )
            .get(),
            DEFAULT_READ_RESULT_CEILING_BYTES,
            "the peer memory budget clamps the 115.2 GB derivation"
        );
        assert_eq!(
            Config::read_result_byte_limit_for_peers(1, DEFAULT_READ_RESULT_CEILING_BYTES).get(),
            READ_RESULT_BLOCKS_PER_PEER * decoded_block,
            "a derivation below the ceiling is kept"
        );
        assert_eq!(
            Config::read_result_byte_limit_for_peers(300, 0).get(),
            decoded_block,
            "the clamp keeps one maximum-size block readable"
        );
        let configured = Config {
            read_result_byte_limit: NonZeroU64::new(decoded_block),
            ..Config::default()
        };
        assert_eq!(configured.read_result_byte_limit().get(), decoded_block);
    }

    #[test]
    fn read_memory_bound_rejects_limits_that_cannot_fund_progress() {
        // The runtime adds read threads to Tokio's pool, so the worker count has no
        // thread ceiling: the largest limit only grows the parser term.
        let decoded_block = MAX_BLOCK_BYTES * MAX_DECODED_BYTES_PER_WIRE_BYTE;
        let workers = Config {
            read_concurrency_limit: NonZeroU16::MAX,
            ..Config::default()
        };
        assert_eq!(workers.read_worker_count(), usize::from(u16::MAX) + 4);
        assert_eq!(
            workers.read_memory_bound(),
            Ok(DEFAULT_READ_RESULT_CEILING_BYTES
                + workers.read_worker_count() as u64 * (MAX_BLOCK_PARSER_BYTES + decoded_block)
                + crate::constants::CHAIN_TIP_BLOCK_RETENTION
                    * (decoded_block + MAX_BLOCK_PARSER_BYTES))
        );
        let result = Config {
            read_result_byte_limit: Some(NonZeroU64::MIN),
            ..Config::default()
        };
        assert!(matches!(
            result.read_memory_bound(),
            Err(ReadCapacityError::ResultLimitTooSmall { limit: 1, .. })
        ));
        let overflow = Config {
            read_result_byte_limit: Some(NonZeroU64::MAX),
            ..Config::default()
        };
        assert_eq!(
            overflow.read_memory_bound(),
            Err(ReadCapacityError::Overflow)
        );
    }

    #[test]
    fn read_limits_preserve_general_capacity() {
        for limit in 1..=64 {
            let config = Config {
                read_concurrency_limit: NonZeroU16::new(limit).unwrap(),
                ..Config::default()
            };
            let general = config.general_read_worker_count();
            let serving = config.serving_read_worker_count();
            assert_eq!(general + serving + 4, usize::from(limit.max(6)));
            assert!(serving >= 1);
            assert!(general >= usize::from(limit.saturating_sub(5)).clamp(1, 8));
            if MAX_BLOCK_BYTES == 2_000_000 && limit == 32 {
                assert_eq!((general, serving), (17, 11));
            }
        }
    }

    #[test]
    fn read_limits_have_their_documented_defaults() {
        let config = toml::from_str::<Config>("").unwrap();
        let data = match MAX_BLOCK_BYTES {
            2_000_000 | 8_000_000 => 36,
            32_000_000 => 16,
            _ => 8,
        };
        assert_eq!(config.general_read_worker_count(), data);
        let serving = match MAX_BLOCK_BYTES {
            2_000_000 | 8_000_000 => 24,
            32_000_000 => 8,
            128_000_000 => 2,
            256_000_000 => 1,
            _ => panic!("unknown block profile"),
        };
        assert_eq!(config.serving_read_worker_count(), serving);
        assert_eq!(config.read_worker_count(), data + 8 + serving);
        // The stock parser budget covers 64 general, serving and block reads,
        // four control reads and four retained chain-tip blocks.
        if MAX_BLOCK_BYTES == 2_000_000 {
            assert_eq!(config.read_concurrency_limit.get(), 64);
            assert_eq!(config.read_parser_bytes(), Ok(2_016_000_000));
        }
        assert_eq!(config.read_result_byte_limit, None);
        assert_eq!(
            config.read_result_byte_limit(),
            Config::read_result_byte_limit_for_peers(
                DEFAULT_READ_RESULT_PEERS,
                DEFAULT_READ_RESULT_CEILING_BYTES
            )
        );
        assert_eq!(
            config.read_result_byte_limit().get(),
            DEFAULT_READ_RESULT_CEILING_BYTES
        );
    }

    #[test]
    fn optional_duration_preserves_config_toml() {
        let config: Config =
            toml::from_str(r#"debug_validity_check_interval = "15 seconds""#).unwrap();
        assert_eq!(
            config.debug_validity_check_interval,
            Some(Duration::from_secs(15))
        );
        assert!(toml::to_string(&config)
            .unwrap()
            .contains(r#"debug_validity_check_interval = "15s""#));
        assert_eq!(
            toml::from_str::<Config>("")
                .unwrap()
                .debug_validity_check_interval,
            None
        );
        assert!(!toml::to_string(&Config::default())
            .unwrap()
            .contains("debug_validity_check_interval"));
        assert!(toml::from_str::<Config>("debug_validity_check_interval = 15").is_err());
    }

    #[test]
    fn storage_mode_deserializes_from_documented_toml() {
        assert!(
            Config::default().vct_fast_sync,
            "VCT fast sync is enabled by default when checkpoint sync and embedded frontiers are available"
        );
        assert!(!Config::default().repair_zakura_header_store_on_startup);

        let legacy_repair: Config =
            toml::from_str(r#"repair_zakura_header_store_on_startup = true"#)
                .expect("legacy startup repair config remains parseable");
        assert!(legacy_repair.repair_zakura_header_store_on_startup);
        assert!(
            !toml::to_string(&legacy_repair)
                .expect("state config serializes")
                .contains("repair_zakura_header_store_on_startup"),
            "retired startup repair config is not emitted in new configs"
        );

        let archive: Config = toml::from_str(r#"storage_mode = "archive""#)
            .expect("archive storage mode deserializes from a string");
        assert_eq!(archive.storage_mode, StorageMode::Archive);
        assert!(
            archive.checkpoint_sync && archive.vct_fast_sync,
            "serde defaults preserve the internal checkpoint/VCT mirrors until zakurad overwrites them"
        );

        let archive_table: Config = toml::from_str("[storage_mode.archive]")
            .expect("an empty archive storage mode table deserializes");
        assert_eq!(archive_table.storage_mode, StorageMode::Archive);

        assert!(
            toml::from_str::<Config>(
                r#"
                [storage_mode.archive]
                tx_retention = 6000
                "#,
            )
            .is_err(),
            "archive mode must not silently ignore pruned-only or misspelled settings"
        );

        let pruned: Config = toml::from_str(r#"storage_mode = "pruned""#)
            .expect("pruned storage mode deserializes from a string");
        assert_eq!(
            pruned.storage_mode,
            StorageMode::Pruned(PruningConfig::default())
        );

        let pruned_with_retention: Config = toml::from_str(
            r#"
            [storage_mode.pruned]
            tx_retention = 6000
            "#,
        )
        .expect("pruned storage mode deserializes from a table");
        assert_eq!(
            pruned_with_retention.storage_mode,
            StorageMode::Pruned(PruningConfig { tx_retention: 6000 })
        );

        let serialized = toml::to_string(&Config::default()).expect("state config serializes");
        assert!(
            !serialized.contains("vct_fast_sync"),
            "vct_fast_sync is configured under [consensus], not [state]"
        );
    }

    #[test]
    fn historical_tree_derivation_follows_storage_mode_and_vct() {
        assert!(
            Config::default().derive_historical_trees(false),
            "an archive node on the VCT fast path can rebuild the trees it skipped storing"
        );

        let legacy_recompute = Config {
            vct_fast_sync: false,
            ..Config::default()
        };
        assert!(
            !legacy_recompute.derive_historical_trees(false),
            "a node that recomputes every per-height tree has no absent band to derive"
        );
        assert!(
            legacy_recompute.derive_historical_trees(true),
            "a durable VCT marker preserves derivation after the fast path is disabled"
        );

        let full_verification = Config {
            checkpoint_sync: false,
            ..Config::default()
        };
        assert!(
            !full_verification.derive_historical_trees(false),
            "without checkpoint sync the VCT mirror is inert, so no band is skipped"
        );
        assert!(
            full_verification.derive_historical_trees(true),
            "a durable VCT marker preserves derivation after checkpoint sync is disabled"
        );

        let pruned = Config {
            storage_mode: StorageMode::Pruned(PruningConfig::default()),
            ..Config::default()
        };
        assert!(
            !pruned.derive_historical_trees(false),
            "replay reads block bodies that pruned mode deletes"
        );
        assert!(
            !pruned.derive_historical_trees(true),
            "a durable VCT marker cannot make pruned block bodies available"
        );
    }

    #[test]
    fn retired_historical_tree_settings_are_rejected() {
        // Both keys were only ever available in pre-release builds, so a config carrying one is a
        // preview config that must be updated. Silently ignoring it would leave an operator
        // believing they had turned derivation off, or capped its replay.
        for retired in [
            "derive_historical_trees = true",
            "max_historical_tree_replay_blocks = 100",
        ] {
            assert!(
                toml::from_str::<Config>(retired).is_err(),
                "{retired} is no longer a state setting and must not parse"
            );
        }
    }
}

// Cleaning up old database versions
// TODO: put this in a different module?

/// Spawns a task that checks if there are old state database folders,
/// and deletes them from the filesystem.
///
/// See `check_and_delete_old_databases()` for details.
pub fn check_and_delete_old_state_databases(config: &Config, network: &Network) -> JoinHandle<()> {
    check_and_delete_old_databases(
        config,
        STATE_DATABASE_KIND,
        state_database_format_version_in_code().major,
        network,
    )
}

/// Spawns a task that checks if there are old database folders,
/// and deletes them from the filesystem.
///
/// Iterate over the files and directories in the databases folder and delete if:
/// - The `db_kind` directory exists.
/// - The entry in `db_kind` is a directory.
/// - The directory name has a prefix `v`.
/// - The directory name without the prefix can be parsed as an unsigned number.
/// - The parsed number is lower than the `major_version`.
///
/// The network is used to generate the path, then ignored.
/// If `config` is an ephemeral database, no databases are deleted.
///
/// # Panics
///
/// If the path doesn't match the expected `db_kind/major_version/network` format.
pub fn check_and_delete_old_databases(
    config: &Config,
    db_kind: impl AsRef<str>,
    major_version: u64,
    network: &Network,
) -> JoinHandle<()> {
    let current_span = Span::current();
    let config = config.clone();
    let db_kind = db_kind.as_ref().to_string();
    let network = network.clone();

    spawn_blocking(move || {
        current_span.in_scope(|| {
            delete_old_databases(config, db_kind, major_version, &network);
            info!("finished old database version cleanup task");
        })
    })
}

/// Check if there are old database folders and delete them from the filesystem.
///
/// See [`check_and_delete_old_databases`] for details.
fn delete_old_databases(config: Config, db_kind: String, major_version: u64, network: &Network) {
    if config.ephemeral || !config.delete_old_database {
        return;
    }

    info!(db_kind, "checking for old database versions");

    let restorable_db_versions = restorable_db_versions();

    let mut db_path = config.db_path(&db_kind, major_version, network);
    // Check and remove the network path.
    assert_eq!(
        db_path.file_name(),
        Some(network.lowercase_name().as_ref()),
        "unexpected database network path structure"
    );
    assert!(db_path.pop());

    // Check and remove the major version path, we'll iterate over them all below.
    assert_eq!(
        db_path.file_name(),
        Some(format!("v{major_version}").as_ref()),
        "unexpected database version path structure"
    );
    assert!(db_path.pop());

    // Check for the correct database kind to iterate within.
    assert_eq!(
        db_path.file_name(),
        Some(db_kind.as_ref()),
        "unexpected database kind path structure"
    );

    if let Some(db_kind_dir) = read_dir(&db_path) {
        for entry in db_kind_dir.flatten() {
            let deleted_db =
                check_and_delete_database(&config, major_version, &restorable_db_versions, &entry);

            if let Some(deleted_db) = deleted_db {
                info!(?deleted_db, "deleted outdated {db_kind} database directory");
            }
        }
    }
}

/// Return a `ReadDir` for `dir`, after checking that `dir` exists and can be read.
///
/// Returns `None` if any operation fails.
fn read_dir(dir: &Path) -> Option<ReadDir> {
    if dir.exists() {
        if let Ok(read_dir) = dir.read_dir() {
            return Some(read_dir);
        }
    }
    None
}

/// Check if `entry` is an old database directory, and delete it from the filesystem.
/// See [`check_and_delete_old_databases`] for details.
///
/// If the directory was deleted, returns its path.
fn check_and_delete_database(
    config: &Config,
    major_version: u64,
    restorable_db_versions: &[u64],
    entry: &DirEntry,
) -> Option<PathBuf> {
    let dir_name = parse_dir_name(entry)?;
    let dir_major_version = parse_major_version(&dir_name)?;

    if dir_major_version >= major_version {
        return None;
    }

    // Don't delete databases that can be reused.
    if restorable_db_versions
        .iter()
        .map(|v| v - 1)
        .any(|v| v == dir_major_version)
    {
        return None;
    }

    let outdated_path = entry.path();

    // # Correctness
    //
    // Check that the path we're about to delete is inside the cache directory.
    // If the user has symlinked the outdated state directory to a non-cache directory,
    // we don't want to delete it, because it might contain other files.
    //
    // We don't attempt to guard against malicious symlinks created by attackers
    // (TOCTOU attacks). Zebra should not be run with elevated privileges.
    let cache_path = canonicalize(&config.cache_dir).ok()?;
    let outdated_path = canonicalize(outdated_path).ok()?;

    if !outdated_path.starts_with(&cache_path) {
        info!(
            skipped_path = ?outdated_path,
            ?cache_path,
            "skipped cleanup of outdated state directory: state is outside cache directory",
        );

        return None;
    }

    remove_dir_all(&outdated_path).ok().map(|()| outdated_path)
}

/// Check if `entry` is a directory with a valid UTF-8 name.
/// (State directory names are guaranteed to be UTF-8.)
///
/// Returns `None` if any operation fails.
fn parse_dir_name(entry: &DirEntry) -> Option<String> {
    if let Ok(file_type) = entry.file_type() {
        if file_type.is_dir() {
            if let Ok(dir_name) = entry.file_name().into_string() {
                return Some(dir_name);
            }
        }
    }
    None
}

/// Parse the database major version number from `dir_name`.
///
/// Returns `None` if parsing fails, or the directory name is not in the expected format.
fn parse_major_version(dir_name: &str) -> Option<u64> {
    dir_name
        .strip_prefix('v')
        .and_then(|version| version.parse().ok())
}

// TODO: move these to the format upgrade module

/// Returns the full semantic version of the on-disk state database, based on its config and network.
pub fn state_database_format_version_on_disk(
    config: &Config,
    network: &Network,
) -> Result<Option<Version>, BoxError> {
    database_format_version_on_disk(
        config,
        STATE_DATABASE_KIND,
        state_database_format_version_in_code().major,
        network,
    )
}

/// Returns the full semantic version of the on-disk database, based on its config, kind, major version,
/// and network.
///
/// Typically, the version is read from a version text file.
///
/// If there is an existing on-disk database, but no version file,
/// returns `Ok(Some(major_version.0.0))`.
/// (This happens even if the database directory was just newly created.)
///
/// If there is no existing on-disk database, returns `Ok(None)`.
///
/// This is the format of the data on disk, the version
/// implemented by the running Zebra code can be different.
pub fn database_format_version_on_disk(
    config: &Config,
    db_kind: impl AsRef<str>,
    major_version: u64,
    network: &Network,
) -> Result<Option<Version>, BoxError> {
    // Each ephemeral open starts fresh. Only the open handle knows its directory.
    if config.ephemeral {
        return Ok(None);
    }
    let db_path = config.db_path(db_kind, major_version, network);
    let version_path = db_path.join(DATABASE_FORMAT_VERSION_FILE_NAME);

    database_format_version_at_path(&version_path, &db_path, major_version)
}

/// Returns the full semantic version of the on-disk database at `version_path`.
///
/// See [`database_format_version_on_disk()`] for details.
pub(crate) fn database_format_version_at_path(
    version_path: &Path,
    db_path: &Path,
    major_version: u64,
) -> Result<Option<Version>, BoxError> {
    let disk_version_file = match fs::read_to_string(version_path) {
        Ok(version) => Some(version),
        Err(e) if e.kind() == ErrorKind::NotFound => {
            // If the version file doesn't exist, don't guess the version yet.
            None
        }
        Err(e) => Err(e)?,
    };

    // The database has a version file on disk
    if let Some(version) = disk_version_file {
        return Ok(Some(
            version
                .parse()
                // Try to parse the previous format of the disk version file if it cannot be parsed as a `Version` directly.
                .or_else(|err| {
                    format!("{major_version}.{version}")
                        .parse()
                        .map_err(|err2| format!("failed to parse format version: {err}, {err2}"))
                })?,
        ));
    }

    // There's no version file on disk, so we need to guess the version
    // based on the database content
    match fs::metadata(db_path) {
        // But there is a database on disk, so it has the current major version with no upgrades.
        // If the database directory was just newly created, we also return this version.
        Ok(_metadata) => Ok(Some(Version::new(major_version, 0, 0))),

        // There's no version file and no database on disk, so it's a new database.
        // It will be created with the current version,
        // but temporarily return the default version above until the version file is written.
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),

        Err(e) => Err(e)?,
    }
}

// Hide this destructive method from the public API, except in tests.
#[allow(unused_imports)]
pub(crate) use hidden::{
    write_database_format_version_to_disk, write_state_database_format_version_to_disk,
};

pub(crate) mod hidden {
    #![allow(dead_code)]

    use zakura_chain::common::atomic_write;

    use super::*;

    /// Writes `changed_version` to the on-disk state database after the format is changed.
    /// (Or a new database is created.)
    ///
    /// See `write_database_format_version_to_disk()` for details.
    pub fn write_state_database_format_version_to_disk(
        config: &Config,
        changed_version: &Version,
        network: &Network,
    ) -> Result<(), BoxError> {
        write_database_format_version_to_disk(
            config,
            STATE_DATABASE_KIND,
            state_database_format_version_in_code().major,
            changed_version,
            network,
        )
    }

    /// Writes `changed_version` to the on-disk database after the format is changed.
    /// (Or a new database is created.)
    ///
    /// The database path is based on its kind, `major_version_in_code`, and network.
    ///
    /// # Correctness
    ///
    /// This should only be called:
    /// - after each format upgrade is complete,
    /// - when creating a new database, or
    /// - when an older Zebra version opens a newer database.
    ///
    /// # Concurrency
    ///
    /// This must only be called while RocksDB has an open database for `config`.
    /// Otherwise, multiple Zebra processes could write the version at the same time,
    /// corrupting the file.
    pub fn write_database_format_version_to_disk(
        config: &Config,
        db_kind: impl AsRef<str>,
        major_version_in_code: u64,
        changed_version: &Version,
        network: &Network,
    ) -> Result<(), BoxError> {
        if config.ephemeral {
            return Err(
                "a temporary database version must be written through its open handle".into(),
            );
        }
        write_database_format_version_at_path(
            &config.version_file_path(db_kind, major_version_in_code, network),
            changed_version,
        )
    }

    pub(crate) fn write_database_format_version_at_path(
        version_path: &Path,
        changed_version: &Version,
    ) -> Result<(), BoxError> {
        // Write the version file atomically so the cache is not corrupted if Zebra shuts down or
        // crashes.
        atomic_write(
            version_path.to_owned(),
            changed_version.to_string().as_bytes(),
        )??;

        Ok(())
    }
}

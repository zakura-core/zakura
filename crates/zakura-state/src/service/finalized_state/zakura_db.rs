//! Provides high-level access to the database using [`zakura_chain`] types.
//!
//! This module makes sure that:
//! - all disk writes happen inside a RocksDB transaction, and
//! - format-specific invariants are maintained.
//!
//! # Correctness
//!
//! [`crate::constants::state_database_format_version_in_code()`] must be incremented
//! each time the database format (column, serialization, etc) changes.

use std::{
    collections::{BTreeSet, HashSet},
    mem::Discriminant,
    path::Path,
    sync::{Arc, Mutex},
};

use self::recovery_tree::hardcoded::HardcodedRecoveryTreeError;
use crate::service::finalized_state::disk_format::upgrade::cancel_channel;
use semver::Version;

use zakura_chain::{
    diagnostic::task::WaitForPanics, parameters::Network, shielded_pool::ShieldedPool,
};
use zakura_node_services::block_memory::{DecodedBlockPool, ReadMemoryBudget};

use crate::{
    config::{
        database_format_version_at_path, database_format_version_on_disk,
        hidden::write_database_format_version_at_path,
    },
    constants::DATABASE_FORMAT_VERSION_FILE_NAME,
    service::finalized_state::{
        disk_db::DiskDb,
        disk_format::{
            block::MAX_ON_DISK_HEIGHT,
            upgrade::{DbFormatChange, DbFormatChangeThreadHandle},
        },
        static_file::{blocks_per_file, StaticFiles, STATIC_FILE_DIR},
    },
    BoxError, Config, StateInitError,
};

use super::disk_format::upgrade::restorable_db_versions;

pub mod block;
pub mod chain;
pub(crate) mod commitment_roots_db;
#[allow(dead_code)]
pub mod highest_completed_checkpoint;
pub mod metrics;

/// Minimum number of transactions in a block before the per-transaction batch
/// preparation work (raw-transaction serialization and block-size summation) is
/// run on the rayon pool instead of sequentially.
///
/// Below this, the rayon fork-join cost (waking workers, distributing the items,
/// and joining) outweighs the work itself. The parallel path is a clear win for
/// the large blocks in the heavy shielded region; for the small blocks of the
/// early chain it is pure overhead, so those run sequentially.
pub(crate) const PARALLEL_BLOCK_TX_THRESHOLD: usize = 16;

/// Minimum number of per-input/per-address database reads a block triggers before
/// the committer's UTXO and address-balance lookups are spread across the rayon
/// pool instead of run sequentially on the writer thread.
///
/// In the transparent-heavy ranges these point lookups are cache-served but
/// serial, and dominate the per-block write time while most cores sit idle. Above
/// this count the fan-out pays for the multithreading overhead.
pub(crate) const PARALLEL_BLOCK_READ_THRESHOLD: usize = 16;

pub mod prune;
pub mod recovery_tree;
pub mod rollback;
pub mod shielded;
pub(crate) mod static_file;
pub mod transparent;

#[cfg(any(test, feature = "proptest-impl"))]
// TODO: when the database is split out of zakura-state, always expose these methods.
pub mod arbitrary;

/// Wrapper struct to ensure high-level `zakura-state` database access goes through the correct API.
///
/// Admission and memory limits for reads. Clones share every limit.
///
/// Worker slots bound transient parser memory: each worker reads one result at a time.
/// One retained-byte budget bounds every result that leaves its worker.
#[derive(Clone, Debug)]
struct ReadCapacity {
    /// Shared admission for blocking read-service jobs, including cancelled waiters' jobs.
    workers: crate::request::ReadWorkerPool,

    /// Admission reserved for bounded chain-tip and depth queries.
    control_workers: crate::request::ReadWorkerPool,

    /// Admission for block verification's parent input checks.
    block_workers: crate::request::ReadWorkerPool,
    serving_workers: crate::request::ReadWorkerPool,

    /// Retained bytes of disk results until their final holders drop them.
    memory: ReadMemoryBudget,

    /// Disk blocks' final-holder ownership. Its count never refuses: `memory` bounds it.
    blocks: DecodedBlockPool,

    /// Chain-tip publication cannot spend ordinary callers' result capacity.
    chain_tip_blocks: DecodedBlockPool,
}

impl ReadCapacity {
    fn new(config: &Config) -> Self {
        Self {
            workers: crate::request::ReadWorkerPool::new(config.general_read_worker_count()),
            control_workers: crate::request::ReadWorkerPool::new(
                crate::constants::CONTROL_READ_CONCURRENCY,
            ),
            serving_workers: crate::request::ReadWorkerPool::new(
                config.serving_read_worker_count(),
            ),
            block_workers: crate::request::ReadWorkerPool::new(
                crate::constants::CONTROL_READ_CONCURRENCY,
            ),
            memory: ReadMemoryBudget::new(config.read_result_byte_limit()),
            blocks: DecodedBlockPool::for_block_count(std::num::NonZeroU64::MAX),
            chain_tip_blocks: DecodedBlockPool::for_block_count(
                std::num::NonZeroU64::new(crate::constants::CHAIN_TIP_BLOCK_RETENTION)
                    .expect("chain-tip retention has a nonzero fixed allowance"),
            ),
        }
    }
}

/// `rocksdb` allows concurrent writes through a shared reference,
/// so database instances are cloneable. When the final clone is dropped,
/// the database is closed.
#[derive(Clone, Debug)]
pub struct ZakuraDb {
    // Configuration
    //
    // This configuration cannot be modified after the database is initialized,
    // because some clones would have different values.
    //
    /// The configuration for the database.
    //
    // TODO: move the config to DiskDb
    config: Arc<Config>,

    /// Should format upgrades and format checks be skipped for this instance?
    /// Only used in test code.
    //
    // TODO: move this to DiskDb
    debug_skip_format_upgrades: bool,

    // Owned State
    //
    // Everything contained in this state must be shared by all clones, or read-only.
    //
    /// A handle to a running format change task, which cancels the task when dropped.
    ///
    /// # Concurrency
    ///
    /// This field should be dropped before the database field, so the format upgrade task is
    /// cancelled before the database is dropped. This helps avoid some kinds of deadlocks.
    //
    // TODO: move the generic upgrade code and fields to DiskDb
    format_change_handle: Option<DbFormatChangeThreadHandle>,

    /// Admission and memory limits for reads, shared by database clones.
    read_capacity: ReadCapacity,

    /// The inner low-level database wrapper for the RocksDB database.
    db: DiskDb,

    /// Finalized transaction bodies moved out of `tx_by_loc`, see [`static_file`].
    static_files: Arc<StaticFiles>,

    /// The pools whose recovery tree can't follow the chain, until the node restarts.
    stopped_recovery_trees: Arc<Mutex<BTreeSet<ShieldedPool>>>,

    /// The last replayed Sapling tree, keyed by the hash of its closing block.
    pub(in crate::service) replayed_sapling:
        Arc<Mutex<Option<zakura_chain::parameters::RecoveryRoot>>>,

    /// Log each kind of Sapling root failure once across all readers of this database.
    logged_sapling_errors: Arc<Mutex<HashSet<Discriminant<HardcodedRecoveryTreeError>>>>,
}

impl ZakuraDb {
    /// Clone the shared low-level database for the atomic header-chain migration.
    pub(in crate::service) fn header_chain_disk_db(&self) -> DiskDb {
        self.db.clone()
    }

    /// Opens or creates the database at a path based on the kind, major version and network,
    /// with the supplied column families, preserving any existing column families,
    /// and returns a shared high-level typed database wrapper.
    ///
    /// If `debug_skip_format_upgrades` is true, don't do any format upgrades or format checks.
    ///
    /// This is used by tests and offline tools that have already checked the exact database
    /// format version before opening the database.
    //
    // TODO: rename to StateDb and remove the db_kind and column_families_in_code arguments
    #[allow(clippy::unwrap_in_result)]
    pub fn new(
        config: &Config,
        db_kind: impl AsRef<str>,
        format_version_in_code: &Version,
        network: &Network,
        debug_skip_format_upgrades: bool,
        column_families_in_code: impl IntoIterator<Item = String>,
        read_only: bool,
    ) -> Result<ZakuraDb, StateInitError> {
        // A read-only secondary follows another process's primary database and must never delete
        // it, whereas an ephemeral database deletes its files on drop, so the two modes are
        // mutually exclusive. Reject the combination up front, before the read-only branch below
        // probes the (irrelevant) cache directory, so this configuration error surfaces as
        // `ReadOnlyEphemeralConflict` regardless of whether that directory happens to exist.
        // `DiskDb::new` re-checks the same invariant for callers that don't open through here.
        if read_only && config.ephemeral {
            return Err(StateInitError::ReadOnlyEphemeralConflict);
        }

        // A read-only secondary instance must never modify the primary's cache directory, so it
        // skips the post-major-upgrade DB reuse (which can create directories and rename the
        // on-disk database) and reads the on-disk format version directly. The cache directory is
        // checked for readability first, so a missing or unreadable directory returns a typed
        // `ReadOnlyCacheDirUnreadable` error here instead of panicking on the version-file read.
        let read_disk_version = || {
            database_format_version_on_disk(config, &db_kind, format_version_in_code.major, network)
                .map_err(|source| StateInitError::DatabaseFormatVersion {
                    path: config.version_file_path(&db_kind, format_version_in_code.major, network),
                    source,
                })
        };
        let disk_version = if read_only {
            DiskDb::check_cache_dir_readable(&config.cache_dir)?;

            read_disk_version()?
        } else {
            match DiskDb::try_reusing_previous_db_after_major_upgrade(
                &restorable_db_versions(),
                format_version_in_code,
                config,
                &db_kind,
                network,
            ) {
                Some(version) => Some(version),
                None => read_disk_version()?,
            }
        };
        let disk_version_before_open = disk_version.clone();

        // Log any format changes before opening the database, in case opening fails.
        let format_change = DbFormatChange::open_database(format_version_in_code, disk_version);

        // A read-only secondary instance cannot create a database. If there's no database on
        // disk, fail with a clear, actionable error instead of silently "creating" one.
        //
        // The read-write path is unaffected: creating a new database is the correct behavior there.
        if read_only && format_change.is_newly_created() {
            let db_path = config.db_path(&db_kind, format_version_in_code.major, network);
            return Err(StateInitError::ReadOnlyDatabaseNotFound { path: db_path });
        }

        // Reject read limits that cannot fund their workers before touching the disk.
        let read_memory_bound = config.read_memory_bound()?;
        tracing::info!(read_memory_bound, "checked the read memory bound");

        // Format upgrades try to write to the database, so we always skip them
        // if `read_only` is `true`.
        //
        // Offline tools can also skip them after checking the exact database format version.
        let debug_skip_format_upgrades = read_only || debug_skip_format_upgrades;

        // Open the low-level database and do initial checks.
        //
        // After the database directory is created, a newly created database temporarily
        // changes to the default database version. Then we set the correct version in the
        // upgrade thread. We need to do the version change in this order, because the version
        // file can only be changed while we hold the RocksDB database lock.
        let disk_db = DiskDb::new(
            config,
            db_kind,
            format_version_in_code,
            network,
            column_families_in_code,
            read_only,
        )?;

        let static_file_dir = disk_db.path().join(STATIC_FILE_DIR);
        let static_files = StaticFiles::open(
            static_file_dir.clone(),
            !read_only,
            blocks_per_file(config.pruning_config().map(|pruning| pruning.tx_retention)),
        )
        .map_err(|source| StateInitError::StaticFiles {
            path: static_file_dir,
            source: Box::new(source),
        })?;

        let mut db = ZakuraDb {
            config: Arc::new(config.clone()),
            read_capacity: ReadCapacity::new(config),
            debug_skip_format_upgrades,
            format_change_handle: None,
            db: disk_db,
            static_files: Arc::new(static_files),
            stopped_recovery_trees: Arc::default(),
            replayed_sapling: Arc::default(),
            logged_sapling_errors: Arc::default(),
        };

        // Like reth, check the static files against the database before anything
        // reads them. A read-only secondary leaves that to the primary.
        if !read_only {
            db.heal_static_files()?;
        }

        // Reject stale address-query state before any upgrade can modify it. This also
        // applies to read-only and offline utility opens, which skip format upgrades.
        if config.pruning_config().is_none() && db.transparent_indexes_skipped_from().is_some() {
            return Err(StateInitError::TransparentIndexesMissingInArchiveMode {
                path: db.path().to_owned(),
            });
        }

        // The original Mainnet VCT fast path did not persist historical Sprout frontiers, so an
        // affected database silently rejects JoinSplits that spend a historical Sprout anchor.
        // The repair that used to fix this in place has been removed, so such a database can no
        // longer be made safe: refuse to expose it at all, in every open mode.
        if is_unrepairable_vct_database(&db, disk_version_before_open.as_ref()) {
            return Err(StateInitError::VctSproutHistoryUnrepairable);
        }

        // A build without the `sprout` feature may have stopped maintaining the Sprout tree. A
        // build with it would check pre-NU7 JoinSplits against that incomplete tree, so it
        // refuses the database until nothing reads the Sprout tree again.
        if shielded::MAINTAINS_SPROUT_TREE {
            if let Some(skipped_from) = db.sprout_tree_skipped_from() {
                if !db.sprout_tree_is_no_longer_read(network) {
                    return Err(StateInitError::SproutTreeNotMaintained {
                        path: db.path().to_owned(),
                        skipped_from,
                    });
                }
            }
        }

        // A test build can persist NU7 history snapshots that this build cannot read.
        // Reject that local incompatibility before format checks or state reads.
        if let Err(
            source @ super::disk_format::chain::HistoryTreeDecodeError::HistoryTree(
                zakura_chain::history_tree::HistoryTreeError::MissingBranchId { .. },
            ),
        ) = db.try_history_tree()
        {
            return Err(StateInitError::DatabaseFormatUpgrade {
                path: db.path().to_owned(),
                source: Box::new(source),
            });
        }

        db.run_startup_format_change(format_change)?;

        Ok(db)
    }

    /// The method completes the startup format change before exposing the database.
    ///
    /// The method then launches configured periodic current-format checks.
    pub(crate) fn run_startup_format_change(
        &mut self,
        format_change: DbFormatChange,
    ) -> Result<(), StateInitError> {
        if self.debug_skip_format_upgrades {
            return Ok(());
        }

        // No state service can commit while this synchronous startup operation is running.
        let initial_finalized_tip_height = self.finalized_tip_height();
        let (_never_cancel_handle, never_cancel_receiver) = cancel_channel();
        format_change
            .run_format_change_or_check(self, initial_finalized_tip_height, &never_cancel_receiver)
            .map_err(|source| StateInitError::DatabaseFormatUpgrade {
                path: self.path().to_owned(),
                source: Box::new(source),
            })?;

        let format_change_handle = DbFormatChange::spawn_periodic_format_checks(
            self.clone(),
            initial_finalized_tip_height,
        );

        self.format_change_handle = Some(format_change_handle);

        Ok(())
    }

    /// Sets `finished_format_upgrades` to true on the inner [`DiskDb`] to indicate that Zebra has
    /// finished applying any required db format upgrades.
    pub fn mark_finished_format_upgrades(&self) {
        self.db.mark_finished_format_upgrades();
    }

    /// Returns true if the `finished_format_upgrades` flag has been set to true on the inner [`DiskDb`] to
    /// indicate that Zebra has finished applying any required db format upgrades.
    pub fn finished_format_upgrades(&self) -> bool {
        self.db.finished_format_upgrades()
    }

    /// Return the shared admission pool for blocking read-service jobs.
    pub(crate) fn read_worker_capacity(&self) -> crate::request::ReadWorkerPool {
        self.read_capacity.workers.clone()
    }

    /// Return the admission pool that bulk reads cannot occupy.
    pub(crate) fn control_read_worker_capacity(&self) -> crate::request::ReadWorkerPool {
        self.read_capacity.control_workers.clone()
    }

    /// Keep peer range reads separate from validation and mempool reads.
    pub(crate) fn serving_read_worker_capacity(&self) -> crate::request::ReadWorkerPool {
        self.read_capacity.serving_workers.clone()
    }

    /// Reserve workers for block verification.
    pub(crate) fn block_read_worker_capacity(&self) -> crate::request::ReadWorkerPool {
        self.read_capacity.block_workers.clone()
    }

    /// Publish the read memory budget's retained bytes and refused reservations,
    /// so operators can see whether the read limit binds (`02 §4`).
    pub(crate) fn publish_read_memory_metrics(&self) {
        let memory = &self.read_capacity.memory;
        // A gauge is an `f64`; the byte count loses precision only above 2^53.
        ::metrics::gauge!("state.read.memory.retained_bytes").set(memory.retained_bytes() as f64);
        ::metrics::counter!("state.read.memory.refused_reservations")
            .absolute(memory.refused_reservations());
    }

    /// Returns a clone whose read results charge a view of the read memory budget
    /// capped at `cap` bytes ([`ReadMemoryBudget::capped`]).
    pub(crate) fn with_capped_read_memory(&self, cap: std::num::NonZeroU64) -> Self {
        let mut db = self.clone();
        db.read_capacity.memory = self.read_capacity.memory.capped(cap);
        db
    }

    /// Charge `bytes` serialized from a non-finalized block to the read memory
    /// budget, so they share its limit with serialized disk results.
    ///
    /// The bytes already exist, like a read worker's transient parser memory, so
    /// a refusal drops them and returns an error.
    pub(crate) fn retain_serialized_bytes(
        &self,
        bytes: Vec<u8>,
    ) -> Result<
        zakura_node_services::block_memory::OwnedPayload<Vec<u8>>,
        zakura_node_services::block_memory::ReadMemoryExhausted,
    > {
        let charge = u64::try_from(bytes.capacity()).unwrap_or(u64::MAX);
        self.read_capacity.memory.try_reserve(charge)?.retain(bytes)
    }

    /// Returns config for this database.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Returns the configured database kind for this database.
    pub fn db_kind(&self) -> String {
        self.db.db_kind()
    }

    /// Returns the format version of the running code that created this `ZakuraDb` instance in memory.
    pub fn format_version_in_code(&self) -> Version {
        self.db.format_version_in_code()
    }

    /// Returns the fixed major version for this database.
    pub fn major_version(&self) -> u64 {
        self.db.major_version()
    }

    /// Returns the format version of this database on disk.
    ///
    /// See `database_format_version_on_disk()` for details.
    pub fn format_version_on_disk(&self) -> Result<Option<Version>, BoxError> {
        database_format_version_at_path(
            &self.path().join(DATABASE_FORMAT_VERSION_FILE_NAME),
            self.path(),
            self.major_version(),
        )
    }

    /// Updates the format of this database on disk to the suppled version.
    ///
    /// See `write_database_format_version_to_disk()` for details.
    pub(crate) fn update_format_version_on_disk(
        &self,
        new_version: &Version,
    ) -> Result<(), BoxError> {
        write_database_format_version_at_path(
            &self.path().join(DATABASE_FORMAT_VERSION_FILE_NAME),
            new_version,
        )
    }

    /// Returns the configured network for this database.
    pub fn network(&self) -> Network {
        self.db.network()
    }

    /// Returns the `Path` where the files used by this database are located.
    pub fn path(&self) -> &Path {
        self.db.path()
    }

    /// Returns the temporary RocksDB secondary workspace in tests.
    #[cfg(test)]
    pub(crate) fn secondary_path(&self) -> Option<&Path> {
        self.db.secondary_path()
    }

    /// Check for panics in code running in spawned threads.
    /// If a thread exited with a panic, resume that panic.
    ///
    /// This method should be called regularly, so that panics are detected as soon as possible.
    pub fn check_for_panics(&mut self) {
        if let Some(format_change_handle) = self.format_change_handle.as_mut() {
            format_change_handle.check_for_panics();
        }
    }

    /// When called with a secondary DB instance, tries to catch up with the primary DB instance
    pub fn try_catch_up_with_primary(&self) -> Result<(), rocksdb::Error> {
        self.db.try_catch_up_with_primary()
    }

    /// Spawns a blocking task to try catching up with the primary DB instance.
    pub async fn spawn_try_catch_up_with_primary(&self) -> Result<(), rocksdb::Error> {
        let db = self.clone();
        tokio::task::spawn_blocking(move || {
            let result = db.try_catch_up_with_primary();
            if let Err(catch_up_error) = &result {
                tracing::warn!(?catch_up_error, "failed to catch up to primary");
            }
            result
        })
        .wait_for_panics()
        .await
    }

    /// Shut down the database, cleaning up background tasks and ephemeral data.
    ///
    /// If `force` is true, clean up regardless of any shared references.
    /// `force` can cause errors accessing the database from other shared references.
    /// It should only be used in debugging or test code, immediately before a manual shutdown.
    ///
    /// See [`DiskDb::shutdown`] for details.
    pub fn shutdown(&mut self, force: bool) {
        // Are we shutting down the underlying database instance?
        let is_shutdown = force || self.db.shared_database_owners() <= 1;

        // # Concurrency
        //
        // The format upgrade task should be cancelled before the database is flushed or shut down.
        // This helps avoid some kinds of deadlocks.
        //
        // See also the correctness note in `DiskDb::shutdown()`.
        if !self.debug_skip_format_upgrades && is_shutdown {
            if let Some(format_change_handle) = self.format_change_handle.as_mut() {
                format_change_handle.force_cancel();
            }

            // # Correctness
            //
            // Check that the database format is correct before shutting down.
            // This lets users know to delete and re-sync their database immediately,
            // rather than surprising them next time Zebra starts up.
            //
            // # Testinng
            //
            // In Zebra's CI, panicking here stops us writing invalid cached states,
            // which would then make unrelated PRs fail when Zebra starts up.

            // If the upgrade has completed, or we've done a downgrade, check the state is valid.
            let disk_version = self
                .format_version_on_disk()
                .expect("unexpected invalid or unreadable database version file");

            if let Some(disk_version) = disk_version {
                // We need to keep the cancel handle until the format check has finished,
                // because dropping it cancels the format check.
                let (_never_cancel_handle, never_cancel_receiver) = cancel_channel();

                // We block here because the checks are quick and database validity is
                // consensus-critical.
                // Several instances shut the database down. The block write task shuts it down
                // after its last commit, and the read service waits for that task first, so the
                // first instance to claim the check sees the final database.
                if disk_version >= self.db.format_version_in_code()
                    && self.db.claim_shutdown_format_check()
                {
                    DbFormatChange::check_new_blocks(self)
                        .run_format_change_or_check(
                            self,
                            // The initial tip height is not used by the new blocks format check.
                            None,
                            &never_cancel_receiver,
                        )
                        .expect("cancel handle is never used");
                }
            }
        }

        self.check_for_panics();

        self.db.shutdown(force);
    }

    /// Check that the on-disk height is well below the maximum supported database height.
    ///
    /// Zebra only supports on-disk heights up to 3 bytes.
    ///
    /// # Logs an Error
    ///
    /// If Zebra is storing block heights that are close to [`MAX_ON_DISK_HEIGHT`].
    pub(crate) fn check_max_on_disk_tip_height(&self) -> Result<(), String> {
        if let Some((tip_height, tip_hash)) = self.tip() {
            if tip_height.0 > MAX_ON_DISK_HEIGHT.0 / 2 {
                let err = Err(format!(
                    "unexpectedly large tip height, database format upgrade required: \
                     tip height: {tip_height:?}, tip hash: {tip_hash:?}, \
                     max height: {MAX_ON_DISK_HEIGHT:?}"
                ));
                error!(?err);
                return err;
            }
        }

        Ok(())
    }

    /// Logs metrics related to the underlying RocksDB instance.
    ///
    /// This function prints various metrics and statistics about the RocksDB database,
    /// such as disk usage, memory usage, and other performance-related metrics.
    pub fn print_db_metrics(&self) {
        self.db.print_db_metrics();
    }

    /// Exports RocksDB metrics to Prometheus.
    ///
    /// This function collects database statistics and exposes them as Prometheus metrics.
    /// Call this periodically (e.g., every 30 seconds) from a background task.
    pub(crate) fn export_metrics(&self) {
        self.db.export_metrics();
        // Static file sizes stay far below `f64`'s exact integer range of 2^53 bytes.
        ::metrics::gauge!("zakura.state.static_files.total_disk_size_bytes")
            .set(self.static_files.committed_bytes() as f64);
    }

    /// Returns the estimated total disk space usage of the database and its
    /// transaction static files.
    pub fn size(&self) -> u64 {
        self.db.size() + self.static_files.committed_bytes()
    }

    /// Returns the most recently cached disk space estimate, including static files.
    pub(crate) fn cached_size(&self) -> u64 {
        self.db.cached_size() + self.static_files.committed_bytes()
    }
}

#[cfg(test)]
impl ZakuraDb {
    /// Appends `blocks` to the static files without recording them, like a move
    /// whose database write failed.
    pub(crate) fn append_static_file_blocks_for_test(
        &self,
        blocks: &[(
            zakura_chain::block::Height,
            Vec<super::disk_format::RawBytes>,
        )],
    ) {
        self.static_files
            .append_blocks(blocks)
            .expect("test blocks append above the static file tip");
    }

    /// Returns the bytes of the current SST files of the column family named `cf_name`.
    pub(crate) fn live_sst_bytes_for_test(&self, cf_name: &str) -> u64 {
        self.db.live_sst_bytes_for_test(cf_name)
    }

    /// Returns the paths of the current SST files of the column family named `cf_name`.
    pub(crate) fn live_sst_paths_for_test(&self, cf_name: &str) -> Vec<std::path::PathBuf> {
        self.db.live_sst_paths_for_test(cf_name)
    }

    /// Returns every raw key and value in the column family named `cf_name`, in key order.
    pub(crate) fn raw_column_family_entries_for_test(
        &self,
        cf_name: &str,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let cf = self
            .db
            .cf_handle(cf_name)
            .expect("tests only read column families opened from the running schema");

        self.db
            .raw_range_cf(&cf, &[], None)
            .expect("reading a test database succeeds")
    }

    /// Writes a raw key and value to the column family named `cf_name`, bypassing every format
    /// invariant. Tests use this to plant stale or corrupt entries.
    pub(crate) fn insert_raw_entry_for_test(&self, cf_name: &str, key: &[u8], value: &[u8]) {
        use super::disk_db::WriteDisk;
        use super::RawBytes;

        let cf = self
            .db
            .cf_handle(cf_name)
            .expect("tests only write column families opened from the running schema");
        let mut batch = super::DiskWriteBatch::new();
        batch.zs_insert(
            &cf,
            RawBytes::new_raw_bytes(key.to_vec()),
            RawBytes::new_raw_bytes(value.to_vec()),
        );
        self.write_batch(batch)
            .expect("writing a test database succeeds");
    }
}

/// The first database format version whose Mainnet VCT databases are guaranteed to hold the
/// historical Sprout anchors that JoinSplit verification needs.
///
/// Databases below this version that were written by the VCT fast path are missing those anchors.
const VCT_SPROUT_HISTORY_VERSION: Version = Version::new(28, 0, 1);

/// Returns true if `db` was written by the original Mainnet VCT fast path, before it persisted
/// historical Sprout frontiers.
///
/// Such a database cannot verify a JoinSplit that spends a historical Sprout anchor, and there is
/// no longer any in-place repair for it, so it must never be used.
fn is_unrepairable_vct_database(db: &ZakuraDb, disk_version: Option<&Version>) -> bool {
    db.network() == Network::Mainnet
        && db.is_vct_synced()
        && disk_version.is_some_and(|version| version < &VCT_SPROUT_HISTORY_VERSION)
}

impl Drop for ZakuraDb {
    fn drop(&mut self) {
        self.shutdown(false);
    }
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use zakura_chain::block::Height;

    use crate::{
        constants::{state_database_format_version_in_code, STATE_DATABASE_KIND},
        service::finalized_state::{DiskWriteBatch, STATE_COLUMN_FAMILIES_IN_CODE},
    };

    use super::*;

    fn persistent_config() -> (TempDir, Config) {
        let cache = tempfile::tempdir().expect("temporary cache directory is created");
        let config = Config {
            cache_dir: cache.path().to_path_buf(),
            ephemeral: false,
            ..Config::default()
        };
        (cache, config)
    }

    fn open(
        config: &Config,
        network: &Network,
        read_only: bool,
    ) -> Result<ZakuraDb, StateInitError> {
        ZakuraDb::new(
            config,
            STATE_DATABASE_KIND,
            &state_database_format_version_in_code(),
            network,
            false,
            STATE_COLUMN_FAMILIES_IN_CODE
                .iter()
                .map(ToString::to_string),
            read_only,
        )
    }

    #[test]
    fn ephemeral_versions_belong_to_the_open_database() {
        let _init_guard = zakura_test::init();
        let config = Config::ephemeral();
        let network = Network::Mainnet;
        let version = state_database_format_version_in_code();
        assert_eq!(
            database_format_version_on_disk(&config, STATE_DATABASE_KIND, version.major, &network)
                .expect("checking for a prior database succeeds"),
            None
        );
        let db = ZakuraDb::new(
            &config,
            STATE_DATABASE_KIND,
            &version,
            &network,
            true,
            STATE_COLUMN_FAMILIES_IN_CODE
                .iter()
                .map(ToString::to_string),
            false,
        )
        .expect("a fresh temporary database opens");
        let path = db.path().to_owned();
        let mut marker = version;
        marker.patch += 1;
        db.update_format_version_on_disk(&marker)
            .expect("write the temporary database version");
        let other = db.clone();
        drop(db);
        assert_eq!(
            other
                .format_version_on_disk()
                .expect("read the same version"),
            Some(marker)
        );
        drop(other);
        assert!(
            !path.exists(),
            "the last owner removes the temporary database"
        );
    }

    /// Creates a database at `disk_version`, optionally marked as built by the VCT fast path.
    fn seed_db(config: &Config, network: &Network, disk_version: Version, vct_synced: bool) {
        let db = ZakuraDb::new(
            config,
            STATE_DATABASE_KIND,
            &state_database_format_version_in_code(),
            network,
            // Skip format upgrades so the seeded version survives until the guard runs.
            true,
            STATE_COLUMN_FAMILIES_IN_CODE
                .iter()
                .map(ToString::to_string),
            false,
        )
        .expect("fixture database opens");

        if vct_synced {
            let mut batch = DiskWriteBatch::new();
            batch.update_vct_sync_marker(&db, Height(1));
            db.write_batch(batch).expect("VCT marker write succeeds");
        }

        db.update_format_version_on_disk(&disk_version)
            .expect("fixture version write succeeds");
    }

    /// Every instance that shuts the database down used to rerun the full format check,
    /// so a node shutdown ran it up to three times. Only the first shutdown runs it now.
    #[test]
    fn shutdown_format_check_runs_once_per_database() {
        let _init_guard = zakura_test::init();
        let (_cache, config) = persistent_config();
        let network = Network::Mainnet;
        let db = open(&config, &network, false).expect("a new database opens");
        let mut first_owner = db.clone();

        first_owner.shutdown(true);

        assert!(
            !db.db.claim_shutdown_format_check(),
            "the first shutdown claims the format check for every clone of the database"
        );
    }

    /// A Mainnet database written by the original VCT fast path is missing historical Sprout
    /// anchors and can no longer be repaired, so it must be refused in every open mode.
    #[test]
    fn unrepairable_vct_database_is_rejected_in_every_open_mode() {
        let network = Network::Mainnet;
        let old = Version::new(28, 0, 0);

        for read_only in [false, true] {
            let (_cache, config) = persistent_config();
            seed_db(&config, &network, old.clone(), true);

            assert!(
                matches!(
                    open(&config, &network, read_only),
                    Err(StateInitError::VctSproutHistoryUnrepairable)
                ),
                "read_only = {read_only} startup must refuse an unrepairable VCT database"
            );
        }
    }

    /// A database still waiting for a format upgrade is not checked at shutdown, so its
    /// shutdown must not stop a later shutdown in the current format from running the check.
    #[test]
    fn shutdown_of_an_older_format_does_not_claim_the_format_check() {
        let _init_guard = zakura_test::init();
        let (_cache, config) = persistent_config();
        let network = Network::Mainnet;
        let db = open(&config, &network, false).expect("a new database opens");
        let mut first_owner = db.clone();
        // Any version below the code version means the upgrade has not finished.
        let older = Version::new(state_database_format_version_in_code().major - 1, 0, 0);
        db.update_format_version_on_disk(&older)
            .expect("the test can write the version file");

        first_owner.shutdown(true);

        assert!(
            db.db.claim_shutdown_format_check(),
            "a skipped check leaves the claim for a later shutdown"
        );
    }

    /// The guard is narrow: it must not reject databases that are not missing Sprout history.
    #[test]
    fn databases_without_missing_sprout_history_open_normally() {
        let old = Version::new(28, 0, 0);
        let repaired = Version::new(28, 0, 1);

        // Mainnet, old format, but never built by the VCT fast path.
        let (_cache, config) = persistent_config();
        seed_db(&config, &Network::Mainnet, old.clone(), false);
        assert!(open(&config, &Network::Mainnet, false).is_ok());

        // Mainnet, VCT-synced, but already at or above the version that persists Sprout history.
        let (_cache, config) = persistent_config();
        seed_db(&config, &Network::Mainnet, repaired, true);
        assert!(open(&config, &Network::Mainnet, false).is_ok());

        // A non-Mainnet network is never affected: the fast path is Mainnet-only.
        let regtest = Network::new_regtest(Default::default());
        let (_cache, config) = persistent_config();
        seed_db(&config, &regtest, old, true);
        assert!(open(&config, &regtest, false).is_ok());
    }
}

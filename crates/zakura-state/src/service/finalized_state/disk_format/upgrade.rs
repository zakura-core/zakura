//! In-place format upgrades and format validity checks for the Zebra state database.

use std::{
    cmp::Ordering,
    sync::{
        mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TryRecvError},
        Arc, Mutex, MutexGuard, PoisonError,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

#[cfg(test)]
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::LazyLock,
};

use semver::Version;
use thiserror::Error;
use tracing::Span;

use zakura_chain::{
    block::Height,
    diagnostic::{
        task::{CheckForPanics, WaitForPanics},
        CodeTimer,
    },
};

use DbFormatChange::*;

use crate::service::finalized_state::ZakuraDb;

pub(crate) mod add_ironwood_tree;
pub(crate) mod add_subtrees;
pub(crate) mod block_info_and_address_received;
pub(crate) mod cache_genesis_roots;
pub(crate) mod drop_header_root_auth_frontier;
pub(crate) mod fix_tree_key_type;
pub(crate) mod no_migration;
pub(crate) mod nsm_value_balance_pool;
pub(crate) mod prune_trees;
pub(crate) mod unauthenticated_commitment_roots;

#[cfg(not(feature = "indexer"))]
pub(crate) mod drop_tx_locs_by_spends;

#[cfg(feature = "indexer")]
pub(crate) mod track_tx_locs_by_spends;

/// Defines one ordered state database format upgrade.
///
/// The upgrade coordinator calls [`DiskFormatUpgrade::prepare`],
/// [`DiskFormatUpgrade::run`], and [`DiskFormatUpgrade::validate`] before it writes the new format
/// version. Implementations must support a retry after cancellation or failure.
pub trait DiskFormatUpgrade {
    /// Returns the database format version that this upgrade establishes.
    fn version(&self) -> Version;

    /// Returns a short operation description for logs and timing metrics.
    fn description(&self) -> &'static str;

    /// Applies the format upgrade to `state_database`.
    ///
    /// `initial_finalized_tip_height` reports the tip that startup observed before any upgrade.
    /// An empty database supplies `None`. The coordinator does not update the format version when
    /// this method returns an error.
    fn run(
        &self,
        initial_finalized_tip_height: Option<Height>,
        state_database: &ZakuraDb,
        cancel_receiver: &CancelReceiver,
    ) -> Result<(), FormatChangeError>;

    /// Validates the postconditions that this upgrade establishes.
    ///
    /// The outer result reports cancellation or an operational error. The inner result reports an
    /// invalid postcondition without discarding its diagnostic message.
    fn validate(
        &self,
        _state_database: &ZakuraDb,
        _cancel_receiver: &CancelReceiver,
    ) -> Result<Result<(), String>, FormatChangeError> {
        Ok(Ok(()))
    }

    /// Prepares temporary or derived data that [`DiskFormatUpgrade::run`] consumes.
    fn prepare(
        &self,
        _initial_finalized_tip_height: Option<Height>,
        _state_database: &ZakuraDb,
        _cancel_receiver: &CancelReceiver,
        _older_disk_version: &Version,
    ) -> Result<(), FormatChangeError> {
        Ok(())
    }

    /// Returns whether this upgrade mutates existing database rows.
    fn needs_migration(&self) -> bool {
        true
    }

    /// Returns whether a major upgrade can reuse the previous major version's cache.
    fn is_reusable_major_upgrade(&self) -> bool {
        let version = self.version();
        version.minor == 0 && version.patch == 0
    }
}

fn format_upgrades(
    min_version: Option<Version>,
) -> impl DoubleEndedIterator<Item = Box<dyn DiskFormatUpgrade>> {
    let min_version = move || min_version.clone().unwrap_or(Version::new(0, 0, 0));

    // Note: Disk format upgrades must be run in order of database version.
    ([
        Box::new(block_info_and_address_received::Upgrade),
        Box::new(no_migration::NoMigration::new(
            "add pruning metadata column family",
            Version::new(27, 1, 0),
        )),
        Box::new(no_migration::NoMigration::new(
            "add Zakura header body size hints",
            Version::new(27, 2, 0),
        )),
        Box::new(no_migration::NoMigration::new(
            "add verified-commitment-trees metadata, serving index, and history tree repair",
            Version::new(27, 3, 0),
        )),
        Box::new(add_ironwood_tree::Upgrade),
        // The Sprout-history repair this version once performed has been removed. Databases that
        // still need it are rejected at startup instead; see `ZakuraDb::new_with_vct_guard`.
        Box::new(no_migration::NoMigration::new(
            "repair VCT Sprout history",
            Version::new(28, 0, 1),
        )),
        // Version 28.0.2 previously removed the header-root authentication frontier.
        // The registry keeps this version reserved to preserve append-only history.
        Box::new(no_migration::NoMigration::new(
            "reserve historical header-root authentication migration version",
            Version::new(28, 0, 2),
        )),
        Box::new(no_migration::NoMigration::new(
            "add fork-aware header-chain column families and codecs",
            Version::new(28, 1, 3),
        )),
        Box::new(drop_header_root_auth_frontier::Upgrade),
        Box::new(unauthenticated_commitment_roots::Upgrade),
        Box::new(nsm_value_balance_pool::Upgrade),
        Box::new(no_migration::NoMigration::new(
            "add Zakura header auxiliary body size corrections",
            Version::new(29, 1, 0),
        )),
        // Reuse the existing cache, but keep binaries that do not understand incomplete
        // transparent indexes from opening it through their older version directory.
        Box::new(no_migration::NoMigration::new(
            "allow transparent index updates to stop in place",
            Version::new(30, 0, 0),
        )),
        // Reuse the existing cache, but keep binaries that always verify Sprout JoinSplits, and
        // do not understand an incomplete Sprout tree, from opening it through their older
        // version directory.
        Box::new(no_migration::NoMigration::new(
            "allow Sprout note commitment tree updates to stop in place",
            Version::new(31, 0, 0),
        )),
        // Reuse the existing cache. Finalized transaction bodies move from `tx_by_loc`
        // into static files as blocks commit, and older binaries can't read them there.
        Box::new(no_migration::NoMigration::new(
            "move finalized transaction bodies into static files",
            Version::new(32, 0, 0),
        )),
        // Reuse the existing cache: existing UTXO entries keep their encoding, and
        // post-quantum coins get an encoding of their own that no earlier entry can have,
        // so nothing needs rewriting. Format 32 binaries can't read a post-quantum coin, so
        // this is a major version, which keeps them from opening the database.
        Box::new(no_migration::NoMigration::new(
            "record post-quantum coins in the UTXO set",
            Version::new(33, 0, 0),
        )),
        // Only Regtest and configured Testnets could activate PQ before this index existed.
        // Cache selection doesn't reuse their format 33 databases, so their chains restart at
        // genesis and every PQ block they commit writes its index rows.
        Box::new(no_migration::NoMigration::new(
            "index post-quantum coins by key",
            Version::new(34, 0, 0),
        )),
        // Reuse the existing cache. Value pool records gain the FDLDF lockbox, which older
        // binaries can't read. Records without it hold a zero FDLDF balance, which is correct,
        // because no earlier version had an FDLDF stream.
        Box::new(no_migration::NoMigration::new(
            "add the FDLDF lockbox chain value pool",
            Version::new(35, 0, 0),
        )),
        // The column families are created on open. Nothing else needs them, and older binaries
        // keep them unchanged.
        Box::new(no_migration::NoMigration::new(
            "add the Ironwood recovery tree",
            Version::new(35, 1, 0),
        )),
    ] as [Box<dyn DiskFormatUpgrade>; 19])
        .into_iter()
        .filter(move |upgrade| upgrade.version() > min_version())
}

/// Returns a list of all the major db format versions that can restored from the
/// previous major database format.
pub fn restorable_db_versions() -> Vec<u64> {
    format_upgrades(None)
        .filter_map(|upgrade| {
            upgrade
                .is_reusable_major_upgrade()
                .then_some(upgrade.version().major)
        })
        .collect()
}

/// The kind of database format change or validity check we're performing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DbFormatChange {
    // Data Format Changes
    //
    /// Upgrade the format from `older_disk_version` to `newer_running_version`.
    ///
    /// Until this upgrade is complete, the format is a mixture of both versions.
    Upgrade {
        older_disk_version: Version,
        newer_running_version: Version,
    },

    // Format Version File Changes
    //
    /// Mark the format as newly created by `running_version`.
    ///
    /// Newly created databases are opened with no disk version.
    /// It is set to the running version by the format change code.
    NewlyCreated { running_version: Version },

    /// Mark the format as downgraded from `newer_disk_version` to `older_running_version`.
    ///
    /// Until the state is upgraded to `newer_disk_version` by a Zebra version with that state
    /// version (or greater), the format will be a mixture of both versions.
    Downgrade {
        newer_disk_version: Version,
        older_running_version: Version,
    },

    // Data Format Checks
    //
    /// Check that the database from a previous instance has the current `running_version` format.
    ///
    /// Current version databases have a disk version that matches the running version.
    /// No upgrades are needed, so we just run a format check on the database.
    /// The data in that database was created or updated by a previous Zebra instance.
    CheckOpenCurrent { running_version: Version },

    /// Check that the database from this instance has the current `running_version` format.
    ///
    /// The data in that database was created or updated by the currently running Zebra instance.
    /// So we periodically check for data bugs, which can happen if the upgrade and new block
    /// code produce different data. (They can also be caused by disk corruption.)
    CheckNewBlocksCurrent { running_version: Version },
}

/// A handle to a spawned format change thread.
///
/// Cloning this struct creates an additional handle to the same thread.
///
/// # Concurrency
///
/// Cancelling the thread on drop has a race condition, because two handles can be dropped at
/// the same time.
///
/// If cancelling the thread is required for correct operation or usability, the owner of the
/// handle must call force_cancel().
#[derive(Clone, Debug)]
pub struct DbFormatChangeThreadHandle {
    /// A handle to the format change/check thread.
    /// If configured, this thread continues running so it can perform periodic format checks.
    ///
    /// Panics from this thread are propagated into Zebra's state service.
    /// The task returns an error if the upgrade was cancelled by a shutdown.
    update_task: Option<Arc<JoinHandle<Result<(), FormatChangeError>>>>,

    /// A channel that tells the running format thread to finish early.
    cancel_handle: SyncSender<CancelFormatChange>,
}

/// Marker type that is sent to cancel a format upgrade, and returned as an error on cancellation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CancelFormatChange;

/// Returns a channel that cancels a format change.
///
/// Sending a [`CancelFormatChange`], or dropping the sender, cancels the format change.
pub fn cancel_channel() -> (SyncSender<CancelFormatChange>, CancelReceiver) {
    let (cancel_handle, receiver) = sync_channel(1);
    (cancel_handle, CancelReceiver(Mutex::new(receiver)))
}

/// The receiving end of a [`cancel_channel`].
///
/// Parallel format upgrade workers check it concurrently, so the receiver is behind a mutex.
#[derive(Debug)]
pub struct CancelReceiver(Mutex<Receiver<CancelFormatChange>>);

impl CancelReceiver {
    /// Returns the cancel signal without waiting, or why there isn't one.
    pub fn try_recv(&self) -> Result<CancelFormatChange, TryRecvError> {
        self.lock().try_recv()
    }

    /// Waits up to `timeout` for the cancel signal.
    pub fn recv_timeout(&self, timeout: Duration) -> Result<CancelFormatChange, RecvTimeoutError> {
        self.lock().recv_timeout(timeout)
    }

    fn lock(&self) -> MutexGuard<'_, Receiver<CancelFormatChange>> {
        // Receiving can't leave the receiver invalid, so a poisoned lock is still usable.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// An error that prevents the coordinator from updating the database format version.
#[derive(Debug, Error)]
pub enum FormatChangeError {
    /// Shutdown cancels the format change.
    #[error("database format change was cancelled")]
    Cancelled,
    /// RocksDB rejected a migration write.
    #[error("database format migration storage write failed: {0}")]
    MigrationStorage(String),
    /// A migration or final format check found an invalid postcondition.
    #[error("database format migration postcondition failed: {0}")]
    InvalidPostcondition(String),
    /// A migration cannot repair the existing records, so the state must be synced again.
    #[error("delete the state database and sync again: {0}")]
    ResyncRequired(String),
}

impl From<CancelFormatChange> for FormatChangeError {
    fn from(_: CancelFormatChange) -> Self {
        Self::Cancelled
    }
}

#[cfg(test)]
type StartupUpgradeHook = Arc<dyn Fn() + Send + Sync>;

#[cfg(test)]
static STARTUP_UPGRADE_HOOKS: LazyLock<Mutex<HashMap<PathBuf, StartupUpgradeHook>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[cfg(test)]
struct StartupUpgradeHookGuard {
    db_path: PathBuf,
}

#[cfg(test)]
impl Drop for StartupUpgradeHookGuard {
    fn drop(&mut self) {
        STARTUP_UPGRADE_HOOKS
            .lock()
            .expect("startup upgrade test hook mutex is not poisoned")
            .remove(&self.db_path);
    }
}

#[cfg(test)]
fn register_startup_upgrade_hook(
    db_path: impl Into<PathBuf>,
    hook: StartupUpgradeHook,
) -> StartupUpgradeHookGuard {
    let db_path = db_path.into();
    let replaced = STARTUP_UPGRADE_HOOKS
        .lock()
        .expect("startup upgrade test hook mutex is not poisoned")
        .insert(db_path.clone(), hook);
    assert!(
        replaced.is_none(),
        "database already has an upgrade test hook"
    );

    StartupUpgradeHookGuard { db_path }
}

#[cfg(test)]
fn run_startup_upgrade_hook(db_path: &Path) {
    let hook = STARTUP_UPGRADE_HOOKS
        .lock()
        .expect("startup upgrade test hook mutex is not poisoned")
        .get(db_path)
        .cloned();

    if let Some(hook) = hook {
        hook();
    }
}

impl DbFormatChange {
    /// Returns the format change for `running_version` code loading a `disk_version` database.
    ///
    /// Also logs that change at info level.
    ///
    /// If `disk_version` is `None`, Zebra is creating a new database.
    pub fn open_database(running_version: &Version, disk_version: Option<Version>) -> Self {
        let running_version = running_version.clone();

        let Some(disk_version) = disk_version else {
            info!(
                %running_version,
                "creating new database with the current format"
            );

            return NewlyCreated { running_version };
        };

        match disk_version.cmp_precedence(&running_version) {
            Ordering::Less => {
                info!(
                    %running_version,
                    %disk_version,
                    "trying to open older database format: launching upgrade task"
                );

                Upgrade {
                    older_disk_version: disk_version,
                    newer_running_version: running_version,
                }
            }
            Ordering::Greater => {
                info!(
                    %running_version,
                    %disk_version,
                    "trying to open newer database format: data should be compatible"
                );

                Downgrade {
                    newer_disk_version: disk_version,
                    older_running_version: running_version,
                }
            }
            Ordering::Equal => {
                info!(%running_version, "trying to open current database format");

                CheckOpenCurrent { running_version }
            }
        }
    }

    /// Returns a format check for newly added blocks in the currently running Zebra version.
    /// This check makes sure the upgrade and new block code produce the same data.
    ///
    /// Also logs the check at info level.
    pub fn check_new_blocks(db: &ZakuraDb) -> Self {
        let running_version = db.format_version_in_code();

        info!(%running_version, "checking new blocks were written in current database format");
        CheckNewBlocksCurrent { running_version }
    }

    /// Returns true if this format change/check is an upgrade.
    pub fn is_upgrade(&self) -> bool {
        matches!(self, Upgrade { .. })
    }

    /// Returns true if this format change indicates a newly created database
    /// (no database was found on disk).
    pub fn is_newly_created(&self) -> bool {
        matches!(self, NewlyCreated { .. })
    }

    /// Returns the running version in this format change.
    pub fn running_version(&self) -> Version {
        match self {
            Upgrade {
                newer_running_version,
                ..
            } => newer_running_version,
            Downgrade {
                older_running_version,
                ..
            } => older_running_version,
            NewlyCreated { running_version }
            | CheckOpenCurrent { running_version }
            | CheckNewBlocksCurrent { running_version } => running_version,
        }
        .clone()
    }

    /// Returns the initial database version before this format change.
    ///
    /// Returns `None` if the database was newly created.
    pub fn initial_disk_version(&self) -> Option<Version> {
        match self {
            Upgrade {
                older_disk_version, ..
            } => Some(older_disk_version),
            Downgrade {
                newer_disk_version, ..
            } => Some(newer_disk_version),
            CheckOpenCurrent { running_version } | CheckNewBlocksCurrent { running_version } => {
                Some(running_version)
            }
            NewlyCreated { .. } => None,
        }
        .cloned()
    }

    /// Launch a `std::thread` that performs periodic current-format checks.
    ///
    /// The startup format change must already have completed synchronously.
    ///
    /// `initial_finalized_tip_height` is the database height when it was opened. `db` is the
    /// database instance to upgrade or check.
    pub fn spawn_periodic_format_checks(
        db: ZakuraDb,
        initial_finalized_tip_height: Option<Height>,
    ) -> DbFormatChangeThreadHandle {
        // # Correctness
        //
        // Cancel handles must use try_send() to avoid blocking waiting for the format change
        // thread to shut down.
        let (cancel_handle, cancel_receiver) = cancel_channel();

        let span = Span::current();
        let update_task = thread::spawn(move || {
            span.in_scope(move || {
                Self::periodic_format_check_loop(db, initial_finalized_tip_height, cancel_receiver)
            })
        });

        let mut handle = DbFormatChangeThreadHandle {
            update_task: Some(Arc::new(update_task)),
            cancel_handle,
        };

        handle.check_for_panics();

        handle
    }

    /// Periodically check that newly added blocks match the current format.
    fn periodic_format_check_loop(
        db: ZakuraDb,
        initial_finalized_tip_height: Option<Height>,
        cancel_receiver: CancelReceiver,
    ) -> Result<(), FormatChangeError> {
        let Some(debug_validity_check_interval) = db.config().debug_validity_check_interval else {
            return Ok(());
        };

        loop {
            // We've just run a format check, so sleep first, then run another one.
            // But return early if there is a cancel signal.
            if !matches!(
                cancel_receiver.recv_timeout(debug_validity_check_interval),
                Err(RecvTimeoutError::Timeout)
            ) {
                return Err(FormatChangeError::Cancelled);
            }

            Self::check_new_blocks(&db).run_format_change_or_check(
                &db,
                initial_finalized_tip_height,
                &cancel_receiver,
            )?;
        }
    }

    /// Run a format change in the database, or check the format of the database once.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn run_format_change_or_check(
        &self,
        db: &ZakuraDb,
        initial_finalized_tip_height: Option<Height>,
        cancel_receiver: &CancelReceiver,
    ) -> Result<(), FormatChangeError> {
        // Mark the database as having finished applying any format upgrades if there are no
        // format upgrades that need to be applied.
        if !self.is_upgrade() {
            db.mark_finished_format_upgrades();
        }

        match self {
            // Perform any required upgrades, then mark the state as upgraded.
            Upgrade { .. } => {
                self.apply_format_upgrade(db, initial_finalized_tip_height, cancel_receiver)?;
                db.mark_finished_format_upgrades();
            }

            NewlyCreated { .. } => {
                Self::mark_as_newly_created(db);
            }

            Downgrade { .. } => {
                // # Correctness
                //
                // At the start of a format downgrade, the database must be marked as partially or
                // fully downgraded. This lets newer Zebra versions know that some blocks with older
                // formats have been added to the database.
                Self::mark_as_downgraded(db);

                // Older supported versions just assume they can read newer formats,
                // because they can't predict all changes a newer Zebra version could make.
                //
                // The responsibility of staying backwards-compatible is on the newer version.
                // We do this on a best-effort basis for versions that are still supported.
            }

            CheckOpenCurrent { running_version } => {
                // If we're re-opening a previously upgraded or newly created database,
                // the database format should be valid. This check is done below.
                info!(
                    %running_version,
                    "checking database format produced by a previous Zakura instance \
                     is current and valid"
                );
            }

            CheckNewBlocksCurrent { running_version } => {
                // If we've added new blocks using the non-upgrade code,
                // the database format should be valid. This check is done below.
                //
                // TODO: should this check panic or just log an error?
                //       Currently, we panic to avoid consensus bugs, but this could cause a denial
                //       of service. We can make errors fail in CI using ZEBRA_FAILURE_MESSAGES.
                info!(
                    %running_version,
                    "checking database format produced by new blocks in this instance is valid"
                );
            }
        }

        #[cfg(feature = "indexer")]
        if let (
            Upgrade { .. } | CheckOpenCurrent { .. } | Downgrade { .. },
            Some(initial_finalized_tip_height),
        ) = (self, initial_finalized_tip_height)
        {
            // Indexing transaction locations by their spent outpoints and revealed nullifiers.
            let timer = CodeTimer::start();

            // Add build metadata to on-disk version file just before starting to add indexes
            let mut version = db
                .format_version_on_disk()
                .expect("unable to read database format version file")
                .expect("should write database format version file above");
            version.build = db.format_version_in_code().build;

            db.update_format_version_on_disk(&version)
                .expect("unable to write database format version file to disk");

            info!("started checking/adding indexes for spending tx ids");
            track_tx_locs_by_spends::run(initial_finalized_tip_height, db, cancel_receiver)?;
            info!("finished checking/adding indexes for spending tx ids");

            timer.finish_desc("indexing spending transaction ids");
        };

        #[cfg(not(feature = "indexer"))]
        if let (
            Upgrade { .. } | CheckOpenCurrent { .. } | Downgrade { .. },
            Some(initial_finalized_tip_height),
        ) = (self, initial_finalized_tip_height)
        {
            let mut version = db
                .format_version_on_disk()
                .expect("unable to read database format version file")
                .expect("should write database format version file above");

            if version.build.contains("indexer") {
                // Indexing transaction locations by their spent outpoints and revealed nullifiers.
                let timer = CodeTimer::start();

                info!("started removing indexes for spending tx ids");
                drop_tx_locs_by_spends::run(initial_finalized_tip_height, db, cancel_receiver)?;
                info!("finished removing indexes for spending tx ids");

                // Remove build metadata to on-disk version file after indexes have been dropped.
                version.build = db.format_version_in_code().build;
                db.update_format_version_on_disk(&version)
                    .expect("unable to write database format version file to disk");

                timer.finish_desc("removing spending transaction ids");
            }
        };

        // These checks should pass for all format changes:
        // - upgrades should produce a valid format (and they already do that check)
        // - an empty state should pass all the format checks
        // - since the running Zebra code knows how to upgrade the database to this format,
        //   downgrades using this running code still know how to create a valid database
        //   (unless a future upgrade breaks these format checks)
        // - re-opening the current version should be valid, regardless of whether the upgrade
        //   or new block code created the format (or any combination).
        if let Err(message) = Self::format_validity_checks_detailed(db, cancel_receiver)? {
            if self.is_upgrade() {
                return Err(FormatChangeError::InvalidPostcondition(message));
            }

            panic!(
                "unexpected invalid database format: delete and re-sync the database at '{:?}': {message}",
                db.path()
            );
        }

        let initial_disk_version = self
            .initial_disk_version()
            .map_or_else(|| "None".to_string(), |version| version.to_string());
        info!(
            running_version = %self.running_version(),
            %initial_disk_version,
            "database format is valid"
        );

        Ok(())
    }

    // TODO: Move state-specific upgrade code to a finalized_state/* module.

    /// Apply any required format updates to the database.
    /// Format changes should be launched in an independent `std::thread`.
    ///
    /// If `cancel_receiver` gets a message, or its sender is dropped,
    /// the format change stops running early, and returns an error.
    ///
    /// See the format upgrade design docs for more details:
    /// <https://github.com/ZcashFoundation/zebra/blob/main/book/src/dev/state-db-upgrades.md#design>
    //
    // New format upgrades must be added to the *end* of this method.
    #[allow(clippy::unwrap_in_result)]
    fn apply_format_upgrade(
        &self,
        db: &ZakuraDb,
        initial_finalized_tip_height: Option<Height>,
        cancel_receiver: &CancelReceiver,
    ) -> Result<(), FormatChangeError> {
        let Upgrade {
            newer_running_version,
            older_disk_version,
        } = self
        else {
            unreachable!("already checked for Upgrade")
        };

        #[cfg(test)]
        run_startup_upgrade_hook(db.path());

        // Apply or validate format upgrades
        for upgrade in format_upgrades(Some(older_disk_version.clone())) {
            if upgrade.needs_migration() {
                let timer = CodeTimer::start();

                upgrade.prepare(
                    initial_finalized_tip_height,
                    db,
                    cancel_receiver,
                    older_disk_version,
                )?;
                upgrade.run(initial_finalized_tip_height, db, cancel_receiver)?;

                // Before marking the state as upgraded, check that the upgrade completed successfully.
                upgrade
                    .validate(db, cancel_receiver)?
                    .map_err(FormatChangeError::InvalidPostcondition)?;

                timer.finish_desc(upgrade.description());
            }

            // Mark the database as upgraded. Zebra won't repeat the upgrade anymore once the
            // database is marked, so the upgrade MUST be complete at this point.
            info!(
                newer_running_version = ?upgrade.version(),
                "Zakura automatically upgraded the database format"
            );
            Self::mark_as_upgraded_to(db, &upgrade.version());
        }

        if initial_finalized_tip_height.is_none() {
            // An empty database has no spending indexes to build. The coordinator records the
            // running build metadata because the empty index is complete.
            db.update_format_version_on_disk(newer_running_version)
                .map_err(|error| FormatChangeError::MigrationStorage(error.to_string()))?;
        }

        // Every registered upgrade has run and been marked on disk. Operators and the
        // `update_state_format` acceptance test rely on this line to observe completion.
        info!(
            %newer_running_version,
            %older_disk_version,
            "database is fully upgraded"
        );

        Ok(())
    }

    /// Run quick checks that the current database format is valid.
    #[allow(clippy::vec_init_then_push)]
    pub fn format_validity_checks_quick(db: &ZakuraDb) -> Result<(), String> {
        let timer = CodeTimer::start();
        let mut results = Vec::new();

        // Check the entire format before returning any errors.
        results.push(db.check_max_on_disk_tip_height());

        // This check can be run before the upgrade, but the upgrade code is finished, so we don't
        // run it early any more. (If future code changes accidentally make it depend on the
        // upgrade, they would accidentally break compatibility with older Zebra cached states.)
        results.push(add_subtrees::subtree_format_calculation_pre_checks(db));

        results.push(cache_genesis_roots::quick_check(db));
        results.push(fix_tree_key_type::quick_check(db));

        // The work is done in the functions we just called.
        timer.finish_desc("format_validity_checks_quick()");

        if results.iter().any(Result::is_err) {
            let err = Err(format!("invalid quick check: {results:?}"));
            error!(?err);
            return err;
        }

        Ok(())
    }

    /// Run detailed checks that the current database format is valid.
    #[allow(clippy::vec_init_then_push)]
    pub fn format_validity_checks_detailed(
        db: &ZakuraDb,
        cancel_receiver: &CancelReceiver,
    ) -> Result<Result<(), String>, FormatChangeError> {
        let timer = CodeTimer::start();
        let mut results = Vec::new();

        // Check the entire format before returning any errors.
        //
        // Do the quick checks first, so we don't have to do this in every detailed check.
        results.push(Self::format_validity_checks_quick(db));
        results.push(prune_trees::detailed_check(db, cancel_receiver)?);
        results.push(add_subtrees::detailed_check(db, cancel_receiver)?);
        results.push(cache_genesis_roots::detailed_check(db, cancel_receiver)?);
        results.push(fix_tree_key_type::detailed_check(db, cancel_receiver)?);

        for upgrade in format_upgrades(None) {
            results.push(upgrade.validate(db, cancel_receiver)?);
        }

        // The work is done in the functions we just called.
        timer.finish_desc("format_validity_checks_detailed()");

        if results.iter().any(Result::is_err) {
            let err = Err(format!("invalid detailed check: {results:?}"));
            error!(?err);
            return Ok(err);
        }

        Ok(Ok(()))
    }

    /// Mark a newly created database with the current format version.
    ///
    /// This should be called when a newly created database is opened.
    ///
    /// # Concurrency
    ///
    /// The version must only be updated while RocksDB is holding the database
    /// directory lock. This prevents multiple Zebra instances corrupting the version
    /// file.
    ///
    /// # Panics
    ///
    /// If the format should not have been upgraded, because the database is not newly created.
    fn mark_as_newly_created(db: &ZakuraDb) {
        let running_version = db.format_version_in_code();
        let disk_version = db
            .format_version_on_disk()
            .expect("unable to read database format version file path");

        let default_new_version = Some(Version::new(running_version.major, 0, 0));

        // The database version isn't empty any more, because we've created the RocksDB database
        // and acquired its lock. (If it is empty, we have a database locking bug.)
        assert_eq!(
            disk_version, default_new_version,
            "can't overwrite the format version in an existing database:\n\
             disk: {disk_version:?}\n\
             running: {running_version}"
        );

        db.update_format_version_on_disk(&running_version)
            .expect("unable to write database format version file to disk");

        info!(
            %running_version,
            disk_version = %disk_version.map_or("None".to_string(), |version| version.to_string()),
            "marked database format as newly created"
        );
    }

    /// Mark the database as upgraded to `format_upgrade_version`.
    ///
    /// This should be called when an older database is opened by an older Zebra version,
    /// after each version upgrade is complete.
    ///
    /// # Concurrency
    ///
    /// The version must only be updated while RocksDB is holding the database
    /// directory lock. This prevents multiple Zebra instances corrupting the version
    /// file.
    ///
    /// # Panics
    ///
    /// If the format should not have been upgraded, because the running version is:
    /// - older than the disk version (that's a downgrade)
    /// - the same as to the disk version (no upgrade needed)
    ///
    /// If the format should not have been upgraded, because the format upgrade version is:
    /// - older or the same as the disk version
    ///   (multiple upgrades to the same version are not allowed)
    /// - greater than the running version (that's a logic bug)
    fn mark_as_upgraded_to(db: &ZakuraDb, format_upgrade_version: &Version) {
        let running_version = db.format_version_in_code();
        let disk_version = db
            .format_version_on_disk()
            .expect("unable to read database format version file")
            .expect("tried to upgrade a newly created database");

        assert!(
            running_version > disk_version,
            "can't upgrade a database that is being opened by an older or the same Zakura version:\n\
             disk: {disk_version}\n\
             upgrade: {format_upgrade_version}\n\
             running: {running_version}"
        );

        assert!(
            format_upgrade_version > &disk_version,
            "can't upgrade a database that has already been upgraded, or is newer:\n\
             disk: {disk_version}\n\
             upgrade: {format_upgrade_version}\n\
             running: {running_version}"
        );

        assert!(
            format_upgrade_version <= &running_version,
            "can't upgrade to a newer version than the running Zakura version:\n\
             disk: {disk_version}\n\
             upgrade: {format_upgrade_version}\n\
             running: {running_version}"
        );

        db.update_format_version_on_disk(format_upgrade_version)
            .expect("unable to write database format version file to disk");

        info!(
            %running_version,
            %disk_version,
            // wait_for_state_version_upgrade() needs this to be the last field,
            // so the regex matches correctly
            %format_upgrade_version,
            "marked database format as upgraded"
        );
    }

    /// Mark the database as downgraded to the running database version.
    /// This should be called after a newer database is opened by an older Zebra version.
    ///
    /// # Concurrency
    ///
    /// The version must only be updated while RocksDB is holding the database
    /// directory lock. This prevents multiple Zebra instances corrupting the version
    /// file.
    ///
    /// # Panics
    ///
    /// If the format should have been upgraded, because the running version is newer.
    /// If the state is newly created, because the running version should be the same.
    ///
    /// Multiple downgrades are allowed, because they all downgrade to the same running version.
    fn mark_as_downgraded(db: &ZakuraDb) {
        let running_version = db.format_version_in_code();
        let disk_version = db
            .format_version_on_disk()
            .expect("unable to read database format version file")
            .expect("can't downgrade a newly created database");

        assert!(
            disk_version >= running_version,
            "can't downgrade a database that is being opened by a newer Zakura version:\n\
             disk: {disk_version}\n\
             running: {running_version}"
        );

        db.update_format_version_on_disk(&running_version)
            .expect("unable to write database format version file to disk");

        info!(
            %running_version,
            %disk_version,
            "marked database format as downgraded"
        );
    }
}

impl DbFormatChangeThreadHandle {
    /// Cancel the running format change thread, if this is the last handle.
    /// Returns true if it was actually cancelled.
    pub fn cancel_if_needed(&self) -> bool {
        // # Correctness
        //
        // Checking the strong count has a race condition, because two handles can be dropped at
        // the same time.
        //
        // If cancelling the thread is important, the owner of the handle must call force_cancel().
        if let Some(update_task) = self.update_task.as_ref() {
            if Arc::strong_count(update_task) <= 1 {
                self.force_cancel();
                return true;
            }
        }

        false
    }

    /// Force the running format change thread to cancel, even if there are other handles.
    pub fn force_cancel(&self) {
        // There's nothing we can do about errors here.
        // If the channel is disconnected, the task has exited.
        // If it's full, it's already been cancelled.
        let _ = self.cancel_handle.try_send(CancelFormatChange);
    }

    /// Check for panics in the code running in the spawned thread.
    /// If the thread exited with a panic, resume that panic.
    ///
    /// This method should be called regularly, so that panics are detected as soon as possible.
    pub fn check_for_panics(&mut self) {
        self.update_task.panic_if_task_has_panicked();
    }

    /// Wait for the spawned thread to finish. If it exited with a panic, resume that panic.
    ///
    /// Exits early if the thread has other outstanding handles.
    ///
    /// This method should be called during shutdown.
    pub fn wait_for_panics(&mut self) {
        self.update_task.wait_for_panics();
    }
}

impl Drop for DbFormatChangeThreadHandle {
    fn drop(&mut self) {
        // Only cancel the format change if the state service is shutting down.
        if self.cancel_if_needed() {
            self.wait_for_panics();
        } else {
            self.check_for_panics();
        }
    }
}

#[test]
fn database_startup_waits_for_format_upgrade() {
    use std::time::Duration;

    use crate::{
        constants::{state_database_format_version_in_code, STATE_DATABASE_KIND},
        service::finalized_state::STATE_COLUMN_FAMILIES_IN_CODE,
        Config,
    };
    use zakura_chain::parameters::Network;

    let tempdir = tempfile::tempdir().expect("temporary cache directory is created");
    let config = Config {
        cache_dir: tempdir.path().to_owned(),
        ephemeral: false,
        debug_skip_non_finalized_state_backup_task: true,
        ..Config::default()
    };
    let network = Network::Mainnet;
    let running_version = state_database_format_version_in_code();

    let db = ZakuraDb::new(
        &config,
        STATE_DATABASE_KIND,
        &running_version,
        &network,
        false,
        STATE_COLUMN_FAMILIES_IN_CODE
            .iter()
            .map(ToString::to_string),
        false,
    )
    .expect("initial database creation succeeds");
    db.update_format_version_on_disk(&Version::new(27, 3, 0))
        .expect("test database version is set to an older format");
    let db_path = db.path().to_owned();
    drop(db);

    let (entered_tx, entered_rx) = sync_channel(1);
    let (release_tx, release_rx) = sync_channel(1);
    // The hook must be `Sync`, and a standard library receiver isn't.
    let release_rx = Mutex::new(release_rx);
    let _hook_guard = register_startup_upgrade_hook(
        db_path,
        Arc::new(move || {
            entered_tx
                .send(())
                .expect("startup test receiver remains open");
            release_rx
                .lock()
                .expect("the startup test hook runs once")
                .recv()
                .expect("startup test releases the format upgrade");
        }),
    );

    let (returned_tx, returned_rx) = sync_channel(1);
    let open_thread = thread::spawn(move || {
        let db = ZakuraDb::new(
            &config,
            STATE_DATABASE_KIND,
            &running_version,
            &network,
            false,
            STATE_COLUMN_FAMILIES_IN_CODE
                .iter()
                .map(ToString::to_string),
            false,
        )
        .expect("upgraded database startup succeeds");
        returned_tx
            .send(
                db.format_version_on_disk()
                    .expect("upgraded database version is readable"),
            )
            .expect("startup result receiver remains open");
    });

    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("startup reaches the blocking format upgrade hook");
    assert_eq!(
        returned_rx.recv_timeout(Duration::from_millis(100)),
        Err(RecvTimeoutError::Timeout),
        "ZakuraDb::new must not return while its format upgrade is incomplete"
    );

    release_tx.send(()).expect("blocked upgrade is released");
    assert_eq!(
        returned_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("startup returns after the format upgrade"),
        Some(state_database_format_version_in_code()),
    );
    open_thread.join().expect("startup thread does not panic");
}

#[test]
fn format_upgrades_are_in_version_order() {
    let mut last_version = Version::new(0, 0, 0);
    for upgrade in format_upgrades(None) {
        assert!(upgrade.version() > last_version);
        last_version = upgrade.version();
    }
}

#[test]
fn zakura_header_body_size_cf_upgrade_is_no_migration() {
    let upgrades: Vec<_> = format_upgrades(Some(Version::new(27, 1, 0))).collect();
    let upgrade = upgrades
        .iter()
        .find(|upgrade| upgrade.version() == Version::new(27, 2, 0))
        .expect("Zakura header body size upgrade should be present");

    assert!(!upgrade.needs_migration());
}

#[test]
fn fast_sync_metadata_cf_upgrade_is_no_migration() {
    let upgrades: Vec<_> = format_upgrades(Some(Version::new(27, 2, 0))).collect();
    let upgrade = upgrades
        .iter()
        .find(|upgrade| upgrade.version() == Version::new(27, 3, 0))
        .expect("verified-commitment-trees metadata upgrade should be present");

    assert!(!upgrade.needs_migration());
}

#[test]
fn vct_format_changes_include_root_auth_metadata_updates() {
    use crate::constants::state_database_format_version_in_code;

    let upgrades: Vec<_> = format_upgrades(Some(Version::new(27, 3, 0))).collect();

    assert_eq!(upgrades.len(), 15);
    assert_eq!(upgrades[0].version(), Version::new(28, 0, 0));
    assert_eq!(upgrades[1].version(), Version::new(28, 0, 1));
    assert_eq!(upgrades[2].version(), Version::new(28, 0, 2));
    assert_eq!(upgrades[3].version(), Version::new(28, 1, 3));
    assert_eq!(upgrades[4].version(), Version::new(28, 1, 4));
    assert_eq!(upgrades[5].version(), Version::new(28, 1, 5));
    assert_eq!(upgrades[6].version(), Version::new(29, 0, 0));
    assert_eq!(upgrades[7].version(), Version::new(29, 1, 0));
    assert_eq!(upgrades[8].version(), Version::new(30, 0, 0));
    assert!(upgrades[8].is_reusable_major_upgrade());
    assert_eq!(upgrades[9].version(), Version::new(31, 0, 0));
    assert!(upgrades[9].is_reusable_major_upgrade());
    assert_eq!(upgrades[10].version(), Version::new(32, 0, 0));
    assert!(upgrades[10].is_reusable_major_upgrade());
    assert!(!upgrades[10].needs_migration());
    assert_eq!(upgrades[11].version(), Version::new(33, 0, 0));
    assert!(upgrades[11].is_reusable_major_upgrade());
    assert!(!upgrades[11].needs_migration());
    assert_eq!(upgrades[12].version(), Version::new(34, 0, 0));
    assert_eq!(upgrades[13].version(), Version::new(35, 0, 0));
    assert!(upgrades[13].is_reusable_major_upgrade());
    assert!(!upgrades[13].needs_migration());
    assert_eq!(upgrades[14].version(), Version::new(35, 1, 0));
    assert!(!upgrades[14].needs_migration());
    assert!(
        !upgrades[3].needs_migration(),
        "the header-chain column families are created on open without rebasing authenticated roots"
    );
    assert!(
        !upgrades[7].needs_migration(),
        "the sparse body size correction column family is created on open"
    );
    let mut current_schema_version = state_database_format_version_in_code();
    current_schema_version.build = semver::BuildMetadata::EMPTY;
    assert_eq!(
        upgrades
            .last()
            .expect("latest format upgrade is registered")
            .version(),
        current_schema_version
    );
}

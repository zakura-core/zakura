//! Provides low-level access to RocksDB using some database-specific types.
//!
//! This module makes sure that:
//! - all disk writes happen inside a RocksDB transaction
//!   ([`rocksdb::WriteBatch`]), and
//! - format-specific invariants are maintained.
//!
//! # Correctness
//!
//! [`crate::constants::state_database_format_version_in_code()`] must be incremented
//! each time the database format (column, serialization, etc) changes.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::{Debug, Write},
    fs, io,
    ops::RangeBounds,
    path::Path,
    sync::{
        atomic::{self, AtomicBool, AtomicU64},
        Arc,
    },
};

use itertools::Itertools;

use rocksdb::{ColumnFamilyDescriptor, ErrorKind, Options, ReadOptions};

/// The readahead of [`DiskDb::raw_sequential_scan_cf`], large enough that a
/// scan of cold data reads at disk throughput rather than disk latency.
const SEQUENTIAL_SCAN_READAHEAD_BYTES: usize = 4 * 1024 * 1024;
use semver::Version;
use zakura_chain::{
    block::Height, parameters::Network, primitives::byte_array::increment_big_endian,
};

use crate::{
    database_format_version_on_disk,
    service::finalized_state::disk_format::{FromDisk, IntoDisk},
    write_database_format_version_to_disk, Config, StateInitError,
};

use super::zakura_db::transparent::{
    fetch_add_balance_and_received, BALANCE_BY_PQ_KEY, BALANCE_BY_TRANSPARENT_ADDR,
    BALANCE_BY_TRANSPARENT_ADDR_MERGE_OP,
};
// Doc-only imports
#[allow(unused_imports)]
use super::{TypedColumnFamily, WriteTypedBatch};

mod rlimit;
use self::rlimit::{current_nofile_limit, increase_nofile_limit};

// These helpers expose the raw RocksDB handle, so they must remain test-only.
#[cfg(test)]
mod tests;

/// Decimal byte units used by database size logs.
const DECIMAL_BYTE_UNITS: [&str; 7] = ["B", "KB", "MB", "GB", "TB", "PB", "EB"];

/// Formats an integer byte count with one optional decimal digit.
fn format_bytes(bytes: u64) -> String {
    const UNIT_SCALE: u64 = 1_000;

    let mut unit_index = 0;
    let mut unit_size = 1;
    while unit_index + 1 < DECIMAL_BYTE_UNITS.len() && bytes >= unit_size * UNIT_SCALE {
        unit_index += 1;
        unit_size *= UNIT_SCALE;
    }

    let rounded_tenths =
        (u128::from(bytes) * 10 + u128::from(unit_size) / 2) / u128::from(unit_size);
    let whole_units = rounded_tenths / 10;
    let fractional_tenth = rounded_tenths % 10;
    let unit = DECIMAL_BYTE_UNITS[unit_index];

    if fractional_tenth == 0 {
        format!("{whole_units} {unit}")
    } else {
        format!("{whole_units}.{fractional_tenth} {unit}")
    }
}

/// The [`rocksdb::ThreadMode`] used by the database.
pub type DBThreadMode = rocksdb::SingleThreaded;

/// The [`rocksdb`] database type, including thread mode.
///
/// Also the [`rocksdb::DBAccess`] used by database iterators.
pub type DB = rocksdb::DBWithThreadMode<DBThreadMode>;

/// Failure while visiting a raw column family without collecting its rows.
pub(crate) enum RawVisitError<E> {
    /// RocksDB failed while advancing the iterator.
    RocksDb(rocksdb::Error),
    /// The caller rejected the current key/value pair.
    Visitor(E),
}

/// Wrapper struct to ensure low-level database access goes through the correct API.
///
/// `rocksdb` allows concurrent writes through a shared reference,
/// so database instances are cloneable. When the final clone is dropped,
/// the database is closed.
///
/// # Correctness
///
/// Reading transactions from the database using RocksDB iterators causes hangs.
/// But creating iterators and reading the tip height works fine.
///
/// So these hangs are probably caused by holding column family locks to read:
/// - multiple values, or
/// - large values.
///
/// This bug might be fixed by moving database operations to blocking threads (#2188),
/// so that they don't block the tokio executor.
/// (Or it might be fixed by future RocksDB upgrades.)
#[derive(Clone, Debug)]
pub struct DiskDb {
    // Configuration
    //
    // This configuration cannot be modified after the database is initialized,
    // because some clones would have different values.
    //
    /// The configured database kind for this database.
    db_kind: String,

    /// The format version of the running Zebra code.
    format_version_in_code: Version,

    /// The configured network for this database.
    network: Network,

    /// How this database was opened: a read-write primary (persistent or ephemeral)
    /// or a read-only secondary. See [`DbMode`].
    mode: DbMode,

    /// A boolean flag indicating whether the db format change task has finished
    /// applying any format changes that may have been required.
    finished_format_upgrades: Arc<AtomicBool>,

    /// Set by the first instance that runs the shutdown format check.
    /// Every instance that shuts down the shared database would otherwise run it.
    shutdown_format_check_claimed: Arc<AtomicBool>,

    // Owned State
    //
    // Everything contained in this state must be shared by all clones, or read-only.
    //
    /// Database startup and each metrics export update this cached disk size.
    cached_size: Arc<AtomicU64>,

    /// Durable body floor, published before a successful write returns to its caller.
    retained_block_height: tokio::sync::watch::Sender<Height>,

    /// The shared inner RocksDB database.
    ///
    /// RocksDB allows reads and writes via a shared reference.
    ///
    /// In [`SingleThreaded`](rocksdb::SingleThreaded) mode,
    /// column family changes and [`Drop`] require exclusive access.
    ///
    /// In [`MultiThreaded`](rocksdb::MultiThreaded) mode,
    /// only [`Drop`] requires exclusive access.
    db: Arc<DB>,

    /// The temporary workspace RocksDB uses to follow a primary database.
    ///
    /// This must be declared after `db` so the RocksDB handle is dropped before the directory.
    _secondary_dir: Option<Arc<zakura_chain::common::TempDir>>,
}

/// Wrapper struct to ensure low-level database writes go through the correct API.
///
/// [`rocksdb::WriteBatch`] is a batched set of database updates,
/// which must be written to the database using `DiskDb::write(batch)`.
#[must_use = "batches must be written to the database"]
#[derive(Default)]
pub struct DiskWriteBatch {
    /// The inner RocksDB write batch.
    batch: rocksdb::WriteBatch,
}

impl Debug for DiskWriteBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskWriteBatch")
            .field("batch", &format!("{} bytes", self.batch.size_in_bytes()))
            .finish()
    }
}

impl PartialEq for DiskWriteBatch {
    fn eq(&self, other: &Self) -> bool {
        self.batch.data() == other.batch.data()
    }
}

impl Eq for DiskWriteBatch {}

/// Helper trait for inserting serialized typed (Key, Value) pairs into rocksdb.
///
/// # Deprecation
///
/// This trait should not be used in new code, use [`WriteTypedBatch`] instead.
//
// TODO: replace uses of this trait with WriteTypedBatch,
//       implement these methods directly on WriteTypedBatch, and delete the trait.
pub trait WriteDisk {
    /// Serialize and insert the given key and value into a rocksdb column family,
    /// overwriting any existing `value` for `key`.
    fn zs_insert<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk;

    /// Serialize and merge the given key and value into a rocksdb column family,
    /// merging with any existing `value` for `key`.
    fn zs_merge<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk;

    /// Remove the given key from a rocksdb column family, if it exists.
    fn zs_delete<C, K>(&mut self, cf: &C, key: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug;

    /// Delete the given key range from a rocksdb column family, if it exists, including `from`
    /// and excluding `until_strictly_before`.
    //
    // TODO: convert zs_delete_range() to take std::ops::RangeBounds
    //       see zs_range_iter() for an example of the edge cases
    fn zs_delete_range<C, K>(&mut self, cf: &C, from: K, until_strictly_before: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug;
}

/// # Deprecation
///
/// These impls should not be used in new code, use [`WriteTypedBatch`] instead.
//
// TODO: replace uses of these impls with WriteTypedBatch,
//       implement these methods directly on WriteTypedBatch, and delete the trait.
impl WriteDisk for DiskWriteBatch {
    fn zs_insert<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk,
    {
        let key_bytes = key.as_bytes();
        let value_bytes = value.as_bytes();
        self.batch.put_cf(cf, key_bytes, value_bytes);
    }

    fn zs_merge<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk,
    {
        let key_bytes = key.as_bytes();
        let value_bytes = value.as_bytes();
        self.batch.merge_cf(cf, key_bytes, value_bytes);
    }

    fn zs_delete<C, K>(&mut self, cf: &C, key: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
    {
        let key_bytes = key.as_bytes();
        self.batch.delete_cf(cf, key_bytes);
    }

    // TODO: convert zs_delete_range() to take std::ops::RangeBounds
    //       see zs_range_iter() for an example of the edge cases
    fn zs_delete_range<C, K>(&mut self, cf: &C, from: K, until_strictly_before: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
    {
        let from_bytes = from.as_bytes();
        let until_strictly_before_bytes = until_strictly_before.as_bytes();
        self.batch
            .delete_range_cf(cf, from_bytes, until_strictly_before_bytes);
    }
}

// Allow &mut DiskWriteBatch as well as owned DiskWriteBatch
impl<T> WriteDisk for &mut T
where
    T: WriteDisk,
{
    fn zs_insert<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk,
    {
        (*self).zs_insert(cf, key, value)
    }

    fn zs_merge<C, K, V>(&mut self, cf: &C, key: K, value: V)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
        V: IntoDisk,
    {
        (*self).zs_merge(cf, key, value)
    }

    fn zs_delete<C, K>(&mut self, cf: &C, key: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
    {
        (*self).zs_delete(cf, key)
    }

    fn zs_delete_range<C, K>(&mut self, cf: &C, from: K, until_strictly_before: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
    {
        (*self).zs_delete_range(cf, from, until_strictly_before)
    }
}

/// Helper trait for retrieving and deserializing values from rocksdb column families.
///
/// # Deprecation
///
/// This trait should not be used in new code, use [`TypedColumnFamily`] instead.
//
// TODO: replace uses of this trait with TypedColumnFamily,
//       implement these methods directly on DiskDb, and delete the trait.
pub trait ReadDisk {
    /// Returns true if a rocksdb column family `cf` does not contain any entries.
    fn zs_is_empty<C>(&self, cf: &C) -> bool
    where
        C: rocksdb::AsColumnFamilyRef;

    /// Returns the value for `key` in the rocksdb column family `cf`, if present.
    fn zs_get<C, K, V>(&self, cf: &C, key: &K) -> Option<V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk,
        V: FromDisk;

    /// Check if a rocksdb column family `cf` contains the serialized form of `key`.
    fn zs_contains<C, K>(&self, cf: &C, key: &K) -> bool
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk;

    /// Returns the lowest key in `cf`, and the corresponding value.
    ///
    /// Returns `None` if the column family is empty.
    fn zs_first_key_value<C, K, V>(&self, cf: &C) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the highest key in `cf`, and the corresponding value.
    ///
    /// Returns `None` if the column family is empty.
    fn zs_last_key_value<C, K, V>(&self, cf: &C) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the first key greater than or equal to `lower_bound` in `cf`,
    /// and the corresponding value.
    ///
    /// Returns `None` if there are no keys greater than or equal to `lower_bound`.
    fn zs_next_key_value_from<C, K, V>(&self, cf: &C, lower_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the first key strictly greater than `lower_bound` in `cf`,
    /// and the corresponding value.
    ///
    /// Returns `None` if there are no keys greater than `lower_bound`.
    fn zs_next_key_value_strictly_after<C, K, V>(&self, cf: &C, lower_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the first key less than or equal to `upper_bound` in `cf`,
    /// and the corresponding value.
    ///
    /// Returns `None` if there are no keys less than or equal to `upper_bound`.
    fn zs_prev_key_value_back_from<C, K, V>(&self, cf: &C, upper_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the first key strictly less than `upper_bound` in `cf`,
    /// and the corresponding value.
    ///
    /// Returns `None` if there are no keys less than `upper_bound`.
    fn zs_prev_key_value_strictly_before<C, K, V>(&self, cf: &C, upper_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk;

    /// Returns the keys and values in `cf` in `range`, in an ordered `BTreeMap`.
    ///
    /// Holding this iterator open might delay block commit transactions.
    fn zs_items_in_range_ordered<C, K, V, R>(&self, cf: &C, range: R) -> BTreeMap<K, V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk + Ord,
        V: FromDisk,
        R: RangeBounds<K>;

    /// Returns the keys and values in `cf` in `range`, in an unordered `HashMap`.
    ///
    /// Holding this iterator open might delay block commit transactions.
    fn zs_items_in_range_unordered<C, K, V, R>(&self, cf: &C, range: R) -> HashMap<K, V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk + Eq + std::hash::Hash,
        V: FromDisk,
        R: RangeBounds<K>;
}

/// How a [`DiskDb`] instance is opened.
///
/// These modes are mutually exclusive — an ephemeral database is a read-write primary
/// this process owns and deletes on drop, a persistent database is a read-write primary
/// whose files are kept, and a read-only secondary follows another process's primary and
/// never writes, flushes, or deletes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DbMode {
    /// A read-write primary backed by persistent on-disk files that are kept on drop.
    Persistent,

    /// A read-write primary backed by temporary files that are deleted on drop.
    Ephemeral,

    /// A read-only secondary that follows an existing primary's on-disk state. It never writes,
    /// flushes, or deletes primary files; its temporary workspace is deleted on drop.
    ReadOnlySecondary,
}

impl DbMode {
    /// Returns true if dropping the database should delete its files.
    fn deletes_files_on_drop(self) -> bool {
        matches!(self, DbMode::Ephemeral)
    }

    /// Returns true if this is a read-only secondary instance, which RocksDB does not
    /// allow writes or flushes on.
    fn is_read_only(self) -> bool {
        matches!(self, DbMode::ReadOnlySecondary)
    }
}

impl PartialEq for DiskDb {
    fn eq(&self, other: &Self) -> bool {
        if self.db.path() == other.db.path() {
            assert_eq!(
                self.network, other.network,
                "database with same path but different network configs",
            );
            assert_eq!(
                self.mode.deletes_files_on_drop(),
                other.mode.deletes_files_on_drop(),
                "database with same path but different ephemeral configs",
            );

            return true;
        }

        false
    }
}

impl Eq for DiskDb {}

/// # Deprecation
///
/// These impls should not be used in new code, use [`TypedColumnFamily`] instead.
//
// TODO: replace uses of these impls with TypedColumnFamily,
//       implement these methods directly on DiskDb, and delete the trait.
impl ReadDisk for DiskDb {
    fn zs_is_empty<C>(&self, cf: &C) -> bool
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        // Empty column families return invalid forward iterators.
        //
        // Checking iterator validity does not seem to cause database hangs.
        let iterator = self.db.iterator_cf(cf, rocksdb::IteratorMode::Start);
        let raw_iterator: rocksdb::DBRawIteratorWithThreadMode<DB> = iterator.into();

        !raw_iterator.valid()
    }

    #[allow(clippy::unwrap_in_result)]
    fn zs_get<C, K, V>(&self, cf: &C, key: &K) -> Option<V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk,
        V: FromDisk,
    {
        self.zs_try_get(cf, key)
            .expect("unexpected database failure")
    }

    fn zs_contains<C, K>(&self, cf: &C, key: &K) -> bool
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk,
    {
        self.zs_try_contains(cf, key)
            .expect("unexpected database failure")
    }

    fn zs_first_key_value<C, K, V>(&self, cf: &C) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        // Reading individual values from iterators does not seem to cause database hangs.
        self.zs_forward_range_iter(cf, ..).next()
    }

    fn zs_last_key_value<C, K, V>(&self, cf: &C) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        // Reading individual values from iterators does not seem to cause database hangs.
        self.zs_reverse_range_iter(cf, ..).next()
    }

    fn zs_next_key_value_from<C, K, V>(&self, cf: &C, lower_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        self.zs_forward_range_iter(cf, lower_bound..).next()
    }

    fn zs_next_key_value_strictly_after<C, K, V>(&self, cf: &C, lower_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        use std::ops::Bound::*;

        // There is no standard syntax for an excluded start bound.
        self.zs_forward_range_iter(cf, (Excluded(lower_bound), Unbounded))
            .next()
    }

    fn zs_prev_key_value_back_from<C, K, V>(&self, cf: &C, upper_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        self.zs_reverse_range_iter(cf, ..=upper_bound).next()
    }

    fn zs_prev_key_value_strictly_before<C, K, V>(&self, cf: &C, upper_bound: &K) -> Option<(K, V)>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        self.zs_reverse_range_iter(cf, ..upper_bound).next()
    }

    fn zs_items_in_range_ordered<C, K, V, R>(&self, cf: &C, range: R) -> BTreeMap<K, V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk + Ord,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_forward_range_iter(cf, range).collect()
    }

    fn zs_items_in_range_unordered<C, K, V, R>(&self, cf: &C, range: R) -> HashMap<K, V>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk + Eq + std::hash::Hash,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_forward_range_iter(cf, range).collect()
    }
}

impl DiskWriteBatch {
    /// Creates and returns a new transactional batch write.
    ///
    /// # Correctness
    ///
    /// Each block must be written to the state inside a batch, so that:
    /// - concurrent `ReadStateService` queries don't see half-written blocks, and
    /// - if Zebra calls `exit`, panics, or crashes, half-written blocks are rolled back.
    pub fn new() -> Self {
        DiskWriteBatch {
            batch: rocksdb::WriteBatch::default(),
        }
    }

    /// Return the exact serialized RocksDB write-batch size for internal benchmarks.
    #[cfg(feature = "internal-bench")]
    pub fn size_in_bytes(&self) -> usize {
        self.batch.size_in_bytes()
    }
}

impl DiskDb {
    /// Open one coherent RocksDB snapshot for a multi-collection audit.
    pub(crate) fn rocksdb_snapshot(&self) -> rocksdb::SnapshotWithThreadMode<'_, DB> {
        rocksdb::SnapshotWithThreadMode::new(&self.db)
    }

    /// Prints rocksdb metrics for each column family along with total database disk size, live data disk size and database memory size.
    pub fn print_db_metrics(&self) {
        let mut total_size_on_disk = 0;
        let mut total_live_size_on_disk = 0;
        let mut total_size_in_mem = 0;
        let db: &Arc<DB> = &self.db;
        let db_options = DiskDb::options();
        let column_families = DiskDb::construct_column_families(db_options, db.path(), [], false);
        let mut column_families_log_string = String::from("");

        write!(column_families_log_string, "Column families and sizes: ").unwrap();

        for cf_descriptor in column_families {
            let cf_name = &cf_descriptor.name();
            let cf_handle = db
                .cf_handle(cf_name)
                .expect("Column family handle must exist");
            let live_data_size = db
                .property_int_value_cf(cf_handle, "rocksdb.estimate-live-data-size")
                .unwrap_or(Some(0));
            let total_sst_files_size = db
                .property_int_value_cf(cf_handle, "rocksdb.total-sst-files-size")
                .unwrap_or(Some(0));
            let cf_disk_size = total_sst_files_size.unwrap_or(0);
            total_size_on_disk += cf_disk_size;
            total_live_size_on_disk += live_data_size.unwrap_or(0);
            let mem_table_size = db
                .property_int_value_cf(cf_handle, "rocksdb.size-all-mem-tables")
                .unwrap_or(Some(0));
            total_size_in_mem += mem_table_size.unwrap_or(0);

            write!(
                column_families_log_string,
                "{} (Disk: {}, Memory: {})",
                cf_name,
                format_bytes(cf_disk_size),
                format_bytes(mem_table_size.unwrap_or(0))
            )
            .unwrap();
        }

        debug!("{}", column_families_log_string);
        info!(
            "Total Database Disk Size: {}",
            format_bytes(total_size_on_disk)
        );
        info!(
            "Total Live Data Disk Size: {}",
            format_bytes(total_live_size_on_disk)
        );
        info!(
            "Total Database Memory Size: {}",
            format_bytes(total_size_in_mem)
        );
    }

    /// Exports RocksDB metrics to Prometheus.
    ///
    /// This function collects database statistics and exposes them as Prometheus metrics.
    /// Call this periodically (e.g., every 30 seconds) from a background task.
    pub(crate) fn export_metrics(&self) {
        let db: &Arc<DB> = &self.db;
        let db_options = DiskDb::options();
        let column_families = DiskDb::construct_column_families(db_options, db.path(), [], false);

        let mut total_disk: u64 = 0;
        let mut total_live: u64 = 0;
        let mut total_mem: u64 = 0;
        let mut measured_column_family = false;
        let mut complete_disk_measurement = true;

        for cf_descriptor in column_families {
            let cf_name = cf_descriptor.name().to_string();
            if let Some(cf_handle) = db.cf_handle(&cf_name) {
                measured_column_family = true;
                let disk = match db.property_int_value_cf(cf_handle, "rocksdb.total-sst-files-size")
                {
                    Ok(Some(disk)) => disk,
                    _ => {
                        complete_disk_measurement = false;
                        0
                    }
                };
                let live = db
                    .property_int_value_cf(cf_handle, "rocksdb.estimate-live-data-size")
                    .ok()
                    .flatten()
                    .unwrap_or(0);
                let mem = db
                    .property_int_value_cf(cf_handle, "rocksdb.size-all-mem-tables")
                    .ok()
                    .flatten()
                    .unwrap_or(0);

                total_disk += disk;
                total_live += live;
                total_mem += mem;

                metrics::gauge!("zakura.state.rocksdb.cf_disk_size_bytes", "cf" => cf_name.clone())
                    .set(disk as f64);
                metrics::gauge!("zakura.state.rocksdb.cf_memory_size_bytes", "cf" => cf_name)
                    .set(mem as f64);
            } else {
                complete_disk_measurement = false;
            }
        }

        metrics::gauge!("zakura.state.rocksdb.total_disk_size_bytes").set(total_disk as f64);
        if measured_column_family && complete_disk_measurement {
            self.cached_size
                .store(total_disk, atomic::Ordering::Relaxed);
        }
        metrics::gauge!("zakura.state.rocksdb.live_data_size_bytes").set(total_live as f64);
        metrics::gauge!("zakura.state.rocksdb.total_memory_size_bytes").set(total_mem as f64);

        // Compaction metrics - these use database-wide properties (not per-column-family)
        if let Ok(Some(pending)) = db.property_int_value("rocksdb.compaction-pending") {
            metrics::gauge!("zakura.state.rocksdb.compaction.pending_bytes").set(pending as f64);
        }

        if let Ok(Some(running)) = db.property_int_value("rocksdb.num-running-compactions") {
            metrics::gauge!("zakura.state.rocksdb.compaction.running").set(running as f64);
        }

        if let Ok(Some(cache)) = db.property_int_value("rocksdb.block-cache-usage") {
            metrics::gauge!("zakura.state.rocksdb.block_cache_usage_bytes").set(cache as f64);
        }

        // Level-by-level file counts (RocksDB typically has up to 7 levels)
        for level in 0..7 {
            let prop = format!("rocksdb.num-files-at-level{level}");
            if let Ok(Some(count)) = db.property_int_value(&prop) {
                metrics::gauge!("zakura.state.rocksdb.num_files_at_level", "level" => level.to_string())
                    .set(count as f64);
            }
        }
    }

    /// Returns the estimated total disk space usage of the database.
    pub fn size(&self) -> u64 {
        self.measure_size().0
    }

    /// Returns the most recently cached disk space estimate.
    pub(crate) fn cached_size(&self) -> u64 {
        self.cached_size.load(atomic::Ordering::Relaxed)
    }

    /// Refreshes the cached estimate of the database's disk usage.
    fn refresh_cached_size(&self) {
        let (size, complete) = self.measure_size();
        if complete {
            self.cached_size.store(size, atomic::Ordering::Relaxed);
        }
    }

    /// Measures the estimated disk usage and reports whether every property was available.
    fn measure_size(&self) -> (u64, bool) {
        let db: &Arc<DB> = &self.db;
        let db_options = DiskDb::options();
        let mut total_size_on_disk = 0;
        let mut measured_column_family = false;
        let mut complete = true;
        for cf_descriptor in DiskDb::construct_column_families(db_options, db.path(), [], false) {
            let cf_name = &cf_descriptor.name();
            let cf_handle = db
                .cf_handle(cf_name)
                .expect("column family handle exists because RocksDB opened every descriptor");
            measured_column_family = true;

            match db.property_int_value_cf(cf_handle, "rocksdb.total-sst-files-size") {
                Ok(Some(size)) => total_size_on_disk += size,
                _ => complete = false,
            }
        }

        (total_size_on_disk, measured_column_family && complete)
    }

    /// Sets `finished_format_upgrades` to true to indicate that Zebra has
    /// finished applying any required db format upgrades.
    pub fn mark_finished_format_upgrades(&self) {
        self.finished_format_upgrades
            .store(true, atomic::Ordering::SeqCst);
    }

    /// Returns true for the first caller across all clones of this database, and false after.
    ///
    /// The shutdown format check calls this so that it runs once per database, not once per
    /// instance that shuts the database down.
    pub(crate) fn claim_shutdown_format_check(&self) -> bool {
        !self
            .shutdown_format_check_claimed
            .swap(true, atomic::Ordering::SeqCst)
    }

    /// Returns true if the `finished_format_upgrades` flag has been set to true to
    /// indicate that Zebra has finished applying any required db format upgrades.
    pub fn finished_format_upgrades(&self) -> bool {
        self.finished_format_upgrades.load(atomic::Ordering::SeqCst)
    }

    /// Syncs the write-ahead log, so every batch written so far survives a power
    /// cut. [`DiskDb::write`] doesn't sync, so call this before deleting files that
    /// only those batches stop referencing.
    pub(crate) fn sync_wal(&self) -> Result<(), rocksdb::Error> {
        self.db.flush_wal(true)
    }

    /// Returns `true` if this is a read-only secondary instance.
    pub(crate) fn is_read_only_secondary(&self) -> bool {
        self.mode.is_read_only()
    }

    /// When called with a secondary DB instance, tries to catch up with the primary DB instance
    pub fn try_catch_up_with_primary(&self) -> Result<(), rocksdb::Error> {
        self.db.try_catch_up_with_primary()?;
        self.publish_retained_block_height();
        Ok(())
    }

    /// Compact the given key range in `cf`, including `from` and excluding
    /// `until_strictly_before`.
    pub fn zs_compact_range<C, K>(&self, cf: &C, from: K, until_strictly_before: K)
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + Debug,
    {
        let from_bytes = from.as_bytes();
        let until_strictly_before_bytes = until_strictly_before.as_bytes();

        self.db.compact_range_cf(
            cf,
            Some(from_bytes.as_ref()),
            Some(until_strictly_before_bytes.as_ref()),
        );
    }

    /// Returns the value for `key` in `cf` like [`ReadDisk::zs_get`], but returns
    /// a database error instead of panicking.
    pub(crate) fn zs_try_get<C, K, V>(&self, cf: &C, key: &K) -> Result<Option<V>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk,
        V: FromDisk,
    {
        // `get_pinned_cf` avoids copying the value before it is deserialized.
        Ok(self
            .db
            .get_pinned_cf(cf, key.as_bytes())?
            .map(V::from_bytes))
    }

    /// Returns `true` if `cf` contains `key`, like [`ReadDisk::zs_contains`], but
    /// returns a database error instead of panicking.
    pub(crate) fn zs_try_contains<C, K>(&self, cf: &C, key: &K) -> Result<bool, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk,
    {
        // `get_pinned_cf` avoids copying a value that is never used.
        Ok(self.db.get_pinned_cf(cf, key.as_bytes())?.is_some())
    }

    /// Returns the item with the highest key in `cf` that is at most `upper_bound`, like
    /// [`ReadDisk::zs_prev_key_value_back_from`], but returns a database error instead of panicking.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn zs_try_prev_key_value_back_from<C, K, V>(
        &self,
        cf: &C,
        upper_bound: &K,
    ) -> Result<Option<(K, V)>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
    {
        self.zs_try_range_iter_with_direction(cf, ..=upper_bound, true, None)
            .next()
            .transpose()
    }

    /// Returns a forward iterator over the items in `cf` in `range`, like
    /// [`Self::zs_forward_range_iter_with_read_ahead`] when `read_ahead_bytes` is
    /// set, that yields a database error instead of panicking. The iterator ends
    /// after its first error.
    ///
    /// Holding this iterator open might delay block commit transactions.
    pub(crate) fn zs_try_forward_range_iter<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
        read_ahead_bytes: Option<usize>,
    ) -> impl Iterator<Item = Result<(K, V), rocksdb::Error>> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_try_range_iter_with_direction(cf, range, false, read_ahead_bytes)
    }

    /// Returns a forward iterator over the items in `cf` in `range`.
    ///
    /// Holding this iterator open might delay block commit transactions.
    pub fn zs_forward_range_iter<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
    ) -> impl Iterator<Item = (K, V)> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_range_iter_with_direction(cf, range, false, None)
    }

    /// Returns a forward iterator over the items in `cf` in `range`, like
    /// [`Self::zs_forward_range_iter`], that fetches up to `read_ahead_bytes` of the range
    /// from disk at a time instead of one small block per read.
    ///
    /// Use this for a scan that reads a whole bounded range of large values. RocksDB does
    /// not read past the end of `range`, so a short range costs no extra disk reads.
    ///
    /// Holding this iterator open might delay block commit transactions.
    pub fn zs_forward_range_iter_with_read_ahead<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
        read_ahead_bytes: usize,
    ) -> impl Iterator<Item = (K, V)> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_range_iter_with_direction(cf, range, false, Some(read_ahead_bytes))
    }

    /// Returns a reverse iterator over the items in `cf` in `range`.
    ///
    /// Holding this iterator open might delay block commit transactions.
    pub fn zs_reverse_range_iter<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
    ) -> impl Iterator<Item = (K, V)> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_range_iter_with_direction(cf, range, true, None)
    }

    /// Returns an iterator over the items in `cf` in `range`.
    ///
    /// RocksDB iterators are ordered by increasing key bytes by default.
    /// Otherwise, if `reverse` is `true`, the iterator is ordered by decreasing key bytes.
    ///
    /// With `read_ahead_bytes`, the scan fetches that much of the range from disk at a time.
    /// Without it, RocksDB starts with single blocks and reads ahead only after two
    /// sequential reads.
    ///
    /// Holding this iterator open might delay block commit transactions.
    fn zs_range_iter_with_direction<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
        reverse: bool,
        read_ahead_bytes: Option<usize>,
    ) -> impl Iterator<Item = (K, V)> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        self.zs_try_range_iter_with_direction(cf, range, reverse, read_ahead_bytes)
            .map(|result| result.expect("unexpected database failure"))
    }

    /// Returns an iterator over the items in `cf` in `range`, like
    /// [`Self::zs_range_iter_with_direction`], that yields a database error
    /// instead of panicking. The iterator ends after its first error.
    fn zs_try_range_iter_with_direction<C, K, V, R>(
        &self,
        cf: &C,
        range: R,
        reverse: bool,
        read_ahead_bytes: Option<usize>,
    ) -> impl Iterator<Item = Result<(K, V), rocksdb::Error>> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
        K: IntoDisk + FromDisk,
        V: FromDisk,
        R: RangeBounds<K>,
    {
        use std::ops::Bound::{self, *};

        // Replace with map() when it stabilises:
        // https://github.com/rust-lang/rust/issues/86026
        let map_to_vec = |bound: Bound<&K>| -> Bound<Vec<u8>> {
            match bound {
                Unbounded => Unbounded,
                Included(x) => Included(x.as_bytes().as_ref().to_vec()),
                Excluded(x) => Excluded(x.as_bytes().as_ref().to_vec()),
            }
        };

        let start_bound = map_to_vec(range.start_bound());
        let end_bound = map_to_vec(range.end_bound());
        let range = (start_bound, end_bound);

        let mode = Self::zs_iter_mode(&range, reverse);
        let mut opts = Self::zs_iter_opts(&range);
        if let Some(read_ahead_bytes) = read_ahead_bytes {
            opts.set_readahead_size(read_ahead_bytes);
        }

        // Reading multiple items from iterators has caused database hangs,
        // in previous RocksDB versions
        self.db
            .iterator_cf_opt(cf, opts, mode)
            .map(|result| result.map(|(key, value)| (key.to_vec(), value)))
            // Skip excluded "from" bound and empty ranges. The `mode` already skips keys
            // strictly before the "from" bound.
            .skip_while({
                let range = range.clone();
                move |result| {
                    result
                        .as_ref()
                        .is_ok_and(|(key, _value)| !range.contains(key))
                }
            })
            // Take until the excluded "to" bound is reached,
            // or we're after the included "to" bound. Errors pass through.
            .take_while(move |result| match result {
                Ok((key, _value)) => range.contains(key),
                Err(_) => true,
            })
            .map(|result| result.map(|(key, value)| (K::from_bytes(key), V::from_bytes(value))))
    }

    /// Returns the RocksDB ReadOptions with a lower and upper bound for a range.
    fn zs_iter_opts<R>(range: &R) -> ReadOptions
    where
        R: RangeBounds<Vec<u8>>,
    {
        let mut opts = ReadOptions::default();
        let (lower_bound, upper_bound) = Self::zs_iter_bounds(range);

        if let Some(bound) = lower_bound {
            opts.set_iterate_lower_bound(bound);
        };

        if let Some(bound) = upper_bound {
            opts.set_iterate_upper_bound(bound);
        };

        opts
    }

    /// Returns a lower and upper iterate bounds for a range.
    ///
    /// Note: Since upper iterate bounds are always exclusive in RocksDB, this method
    ///       will increment the upper bound by 1 if the end bound of the provided range
    ///       is inclusive.
    fn zs_iter_bounds<R>(range: &R) -> (Option<Vec<u8>>, Option<Vec<u8>>)
    where
        R: RangeBounds<Vec<u8>>,
    {
        use std::ops::Bound::*;

        let lower_bound = match range.start_bound() {
            Included(bound) | Excluded(bound) => Some(bound.clone()),
            Unbounded => None,
        };

        let upper_bound = match range.end_bound().cloned() {
            Included(mut bound) => {
                // Increment the last byte in the upper bound that is less than u8::MAX, and
                // clear any bytes after it to increment the next key in lexicographic order
                // (next big-endian number). RocksDB uses lexicographic order for keys.
                let is_wrapped_overflow = increment_big_endian(&mut bound);

                if is_wrapped_overflow {
                    bound.insert(0, 0x01)
                }

                Some(bound)
            }
            Excluded(bound) => Some(bound),
            Unbounded => None,
        };

        (lower_bound, upper_bound)
    }

    /// Returns the RocksDB iterator "from" mode for `range`.
    ///
    /// RocksDB iterators are ordered by increasing key bytes by default.
    /// Otherwise, if `reverse` is `true`, the iterator is ordered by decreasing key bytes.
    fn zs_iter_mode<R>(range: &R, reverse: bool) -> rocksdb::IteratorMode<'_>
    where
        R: RangeBounds<Vec<u8>>,
    {
        use std::ops::Bound::*;

        let from_bound = if reverse {
            range.end_bound()
        } else {
            range.start_bound()
        };

        match from_bound {
            Unbounded => {
                if reverse {
                    // Reversed unbounded iterators start from the last item
                    rocksdb::IteratorMode::End
                } else {
                    // Unbounded iterators start from the first item
                    rocksdb::IteratorMode::Start
                }
            }

            Included(bound) | Excluded(bound) => {
                let direction = if reverse {
                    rocksdb::Direction::Reverse
                } else {
                    rocksdb::Direction::Forward
                };

                rocksdb::IteratorMode::From(bound.as_slice(), direction)
            }
        }
    }

    /// The ideal open file limit for Zebra
    const IDEAL_OPEN_FILE_LIMIT: u64 = 1024;

    /// The minimum number of open files for Zebra to operate normally. Also used
    /// as the default open file limit, when the OS doesn't tell us how many
    /// files we can use.
    ///
    /// We want 100+ file descriptors for peers, and 100+ for the database.
    ///
    /// On Windows, the default limit is 512 high-level I/O files, and 8192
    /// low-level I/O files:
    /// <https://docs.microsoft.com/en-us/cpp/c-runtime-library/reference/setmaxstdio?view=msvc-160#remarks>
    const MIN_OPEN_FILE_LIMIT: u64 = 512;

    /// The number of files used internally by Zebra.
    ///
    /// Zebra uses file descriptors for OS libraries (10+), polling APIs (10+),
    /// stdio (3), and other OS facilities (2+).
    const RESERVED_FILE_COUNT: u64 = 48;

    /// The size of the database memtable RAM cache in megabytes.
    ///
    /// <https://github.com/facebook/rocksdb/wiki/RocksDB-FAQ#configuration-and-tuning>
    const MEMTABLE_RAM_CACHE_MEGABYTES: usize = 128;

    /// The maximum total size of RocksDB write-ahead logs.
    ///
    /// Once the WAL exceeds this size, RocksDB forces flushes of the column
    /// families that are pinning the oldest live logs. This bounds restart
    /// recovery time during heavy sync without disabling WAL durability.
    const MAX_TOTAL_WAL_SIZE_BYTES: u64 = 4 * 1024 * 1024 * 1024;

    /// Build a vector of current column families on the disk and optionally any new column families.
    /// Returns an iterable collection of all column families.
    fn construct_column_families(
        db_options: Options,
        path: &Path,
        column_families_in_code: impl IntoIterator<Item = String>,
        read_only: bool,
    ) -> impl Iterator<Item = ColumnFamilyDescriptor> {
        // When opening the database in read/write mode, all column families must be opened.
        //
        // To make Zebra forward-compatible with databases updated by later versions,
        // we read any existing column families off the disk, then add any new column families
        // from the current implementation.
        //
        // <https://github.com/facebook/rocksdb/wiki/Column-Families#reference>
        let column_families_on_disk = DB::list_cf(&db_options, path).unwrap_or_default();
        let column_families_in_code = column_families_in_code.into_iter();

        // A read-only secondary cannot create column families, so naming one the database does
        // not have fails the open outright. Restricting to what is actually on disk is what lets
        // read-only tooling inspect a database written by an older version, which is exactly when
        // some newer column family is missing. Nothing is lost: a column family that does not
        // exist holds no data to read, and the accessors for one already handle its absence.
        let missing_is_fatal = !read_only;
        let on_disk: HashSet<String> = column_families_on_disk.iter().cloned().collect();

        column_families_on_disk
            .clone()
            .into_iter()
            .chain(
                column_families_in_code
                    .filter(move |cf_name| missing_is_fatal || on_disk.contains(cf_name)),
            )
            .unique()
            .map(move |cf_name: String| {
                let mut cf_options = db_options.clone();

                if cf_name == BALANCE_BY_TRANSPARENT_ADDR || cf_name == BALANCE_BY_PQ_KEY {
                    cf_options.set_merge_operator_associative(
                        BALANCE_BY_TRANSPARENT_ADDR_MERGE_OP,
                        fetch_add_balance_and_received,
                    );
                }

                rocksdb::ColumnFamilyDescriptor::new(cf_name, cf_options.clone())
            })
    }

    /// Opens or creates the database at a path based on the kind, major version and network,
    /// with the supplied column families, preserving any existing column families,
    /// and returns a shared low-level database wrapper.
    ///
    /// # Errors
    ///
    /// - In read-only mode, if the cache directory is missing or unreadable.
    ///
    /// # Panics
    ///
    /// - In read-write mode, if the cache directory does not exist and can't be created.
    /// - If the database cannot be opened for whatever reason.
    pub fn new(
        config: &Config,
        db_kind: impl AsRef<str>,
        format_version_in_code: &Version,
        network: &Network,
        column_families_in_code: impl IntoIterator<Item = String>,
        read_only: bool,
    ) -> Result<DiskDb, StateInitError> {
        // `ephemeral` and `read_only` describe mutually-exclusive modes: an ephemeral
        // database is a read-write primary this process owns and deletes on drop, while
        // a read-only secondary follows another process's primary and must never delete
        // it. Combining them is a configuration error — it would delete the primary's
        // files on drop — so reject it here rather than silently coercing it (a check
        // that must hold in release builds, not just debug).
        let mode = match (read_only, config.ephemeral) {
            (true, true) => return Err(StateInitError::ReadOnlyEphemeralConflict),
            (true, false) => DbMode::ReadOnlySecondary,
            (false, true) => DbMode::Ephemeral,
            (false, false) => DbMode::Persistent,
        };

        // If the database is ephemeral, we don't need to check the cache directory.
        if !config.ephemeral {
            if read_only {
                // A read-only secondary instance must never create the primary cache
                // directory: the primary zakurad owns it. At most, verify it already
                // exists and is readable, and fail with a clear error otherwise.
                DiskDb::check_cache_dir_readable(&config.cache_dir)?;
            } else {
                DiskDb::validate_cache_dir(&config.cache_dir);
            }
        }

        let db_kind = db_kind.as_ref();
        let temporary_dir = config
            .ephemeral
            .then(|| Config::temporary_db_dir(db_kind, format_version_in_code.major, network));
        let path = match &temporary_dir {
            Some(dir) => dir.path().to_owned(),
            None => config.db_path(db_kind, format_version_in_code.major, network),
        };

        let db_options = DiskDb::options();

        let column_families = DiskDb::construct_column_families(
            db_options.clone(),
            &path,
            column_families_in_code,
            read_only,
        );

        let secondary_dir = read_only.then(|| {
            Arc::new(
                zakura_chain::common::TempDir::new_in(
                    std::env::temp_dir(),
                    "zebra-secondary-state-",
                )
                .expect("temporary RocksDB secondary directory can be created"),
            )
        });

        let db_result = if let Some(secondary_dir) = &secondary_dir {
            let secondary_path = secondary_dir.path().to_path_buf();
            info!(
                path = ?secondary_path,
                "created temporary secondary db directory"
            );

            DB::open_cf_descriptors_as_secondary(
                &db_options,
                &path,
                &secondary_path,
                column_families,
            )
        } else {
            DB::open_cf_descriptors(&db_options, &path, column_families)
        };

        match db_result {
            Ok(db) => {
                info!("Opened Zakura state cache at {}", path.display());

                let db = DiskDb {
                    db_kind: db_kind.to_string(),
                    format_version_in_code: format_version_in_code.clone(),
                    network: network.clone(),
                    mode,
                    db: Arc::new(db),
                    _secondary_dir: secondary_dir,
                    finished_format_upgrades: Arc::new(AtomicBool::new(false)),
                    shutdown_format_check_claimed: Arc::new(AtomicBool::new(false)),
                    cached_size: Arc::new(AtomicU64::new(0)),
                    retained_block_height: tokio::sync::watch::channel(Height::MIN).0,
                };

                // DiskDb now owns cleanup. A failed open drops the directory guard instead.
                if let Some(dir) = temporary_dir {
                    dir.keep();
                }
                db.publish_retained_block_height();
                db.assert_default_cf_is_empty();
                db.refresh_cached_size();

                Ok(db)
            }

            Err(source) => Err(StateInitError::DatabaseOpen { path, source }),
        }
    }

    // Accessor methods

    /// Returns the configured database kind for this database.
    pub fn db_kind(&self) -> String {
        self.db_kind.clone()
    }

    /// Returns the format version of the running code that created this `DiskDb` instance in memory.
    pub fn format_version_in_code(&self) -> Version {
        self.format_version_in_code.clone()
    }

    /// Returns the fixed major version for this database.
    pub fn major_version(&self) -> u64 {
        self.format_version_in_code().major
    }

    /// Returns the configured network for this database.
    pub fn network(&self) -> Network {
        self.network.clone()
    }

    /// Returns the `Path` where the files used by this database are located.
    pub fn path(&self) -> &Path {
        self.db.path()
    }

    /// Returns the temporary RocksDB secondary workspace in tests.
    #[cfg(test)]
    pub(crate) fn secondary_path(&self) -> Option<&Path> {
        self._secondary_dir
            .as_deref()
            .map(zakura_chain::common::TempDir::path)
    }

    /// Returns the low-level rocksdb inner database.
    #[allow(dead_code)]
    fn inner(&self) -> &Arc<DB> {
        &self.db
    }

    /// Returns the column family handle for `cf_name`.
    pub fn cf_handle(&self, cf_name: &str) -> Option<rocksdb::ColumnFamilyRef<'_>> {
        // Note: the lifetime returned by this method is subtly wrong. As of December 2023 it is
        // the shorter of &self and &str, but RocksDB clones column family names internally, so it
        // should just be &self. To avoid this restriction, clone the string before passing it to
        // this method. Currently Zebra uses static strings, so this doesn't matter.
        self.db.cf_handle(cf_name)
    }

    /// Read raw bytes from one column family without panicking on RocksDB failure.
    pub(crate) fn raw_get_cf<C>(
        &self,
        cf: &C,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        self.db.get_cf(cf, key)
    }

    /// Read the first raw key/value pair from one column family.
    pub(crate) fn raw_first_cf<C>(
        &self,
        cf: &C,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        self.db
            .iterator_cf(cf, rocksdb::IteratorMode::Start)
            .next()
            .transpose()
            .map(|entry| entry.map(|(key, value)| (key.to_vec(), value.to_vec())))
    }

    /// Read the last raw key/value pair from one column family.
    pub(crate) fn raw_last_cf<C>(
        &self,
        cf: &C,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        self.db
            .iterator_cf(cf, rocksdb::IteratorMode::End)
            .next()
            .transpose()
            .map(|entry| entry.map(|(key, value)| (key.to_vec(), value.to_vec())))
    }

    /// Read at most `limit` raw rows at or after `lower` from one column family.
    ///
    /// # Performance
    ///
    /// This seeks straight to `lower` instead of walking from the start of the key space, so
    /// deleted keys below `lower` never reach the iterator. A caller that evicts from the low
    /// end of a column family must bound the read this way: every eviction leaves a tombstone
    /// at the start of the key space, and a small column family never grows enough to trigger
    /// the compaction that would collect them, so reading from the start there costs one
    /// iterator step per eviction ever performed.
    pub(crate) fn raw_prefix_cf_from<C>(
        &self,
        cf: &C,
        lower: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound(lower.to_vec());
        self.db
            .iterator_cf_opt(
                cf,
                options,
                rocksdb::IteratorMode::From(lower, rocksdb::Direction::Forward),
            )
            .take(limit)
            .map(|entry| entry.map(|(key, value)| (key.to_vec(), value.to_vec())))
            .collect()
    }

    /// Visit raw key/value pairs one at a time without collecting the column family.
    pub(crate) fn raw_visit_cf<C, E>(
        &self,
        cf: &C,
        visitor: &mut dyn FnMut(&[u8], &[u8]) -> Result<(), E>,
    ) -> Result<(), RawVisitError<E>>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        for entry in self.db.iterator_cf(cf, rocksdb::IteratorMode::Start) {
            let (key, value) = entry.map_err(RawVisitError::RocksDb)?;
            visitor(&key, &value).map_err(RawVisitError::Visitor)?;
        }
        Ok(())
    }

    /// Returns a forward iterator over the raw entries of `cf` in `lower..upper`,
    /// for one long sequential scan of cold data.
    ///
    /// It reads ahead [`SEQUENTIAL_SCAN_READAHEAD_BYTES`] at a time. RocksDB's
    /// adaptive readahead starts at 8 KiB per iterator and caps at 256 KiB, so
    /// cold scans otherwise become many small reads bound by disk latency.
    pub(crate) fn raw_sequential_scan_cf<C>(
        &self,
        cf: &C,
        lower: &[u8],
        upper: &[u8],
    ) -> impl Iterator<Item = (Box<[u8]>, Box<[u8]>)> + '_
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound(lower.to_vec());
        options.set_iterate_upper_bound(upper.to_vec());
        options.set_readahead_size(SEQUENTIAL_SCAN_READAHEAD_BYTES);
        options.fill_cache(false);
        self.db
            .iterator_cf_opt(
                cf,
                options,
                rocksdb::IteratorMode::From(lower, rocksdb::Direction::Forward),
            )
            .map(|result| result.expect("unexpected database failure"))
    }

    /// Collect a raw half-open key range without panicking on iterator failure.
    pub(crate) fn raw_range_cf<C>(
        &self,
        cf: &C,
        lower: &[u8],
        upper: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound(lower.to_vec());
        if let Some(upper) = upper {
            options.set_iterate_upper_bound(upper.to_vec());
        }
        self.db
            .iterator_cf_opt(
                cf,
                options,
                rocksdb::IteratorMode::From(lower, rocksdb::Direction::Forward),
            )
            .map(|result| result.map(|(key, value)| (key.to_vec(), value.to_vec())))
            .collect()
    }

    // Read methods are located in the ReadDisk trait

    // Write methods
    // Low-level write methods are located in the WriteDisk trait

    /// Writes `batch` to the database and publishes its retained-body floor.
    /// Body pruning must use this path so the floor is visible before callers publish a new tip.
    pub(crate) fn write(&self, batch: DiskWriteBatch) -> Result<(), rocksdb::Error> {
        self.db.write(batch.batch)?;
        // Header/full-state callers publish their new tip after this returns.
        // Publishing the floor first prevents a new tip using the previous floor.
        self.publish_retained_block_height();
        Ok(())
    }

    pub(super) fn lowest_retained_height(&self) -> Option<Height> {
        let metadata = self.cf_handle(super::PRUNING_METADATA)?;
        self.zs_get(&metadata, &())
    }

    pub(super) fn subscribe_retained_block_height(&self) -> tokio::sync::watch::Receiver<Height> {
        self.retained_block_height.subscribe()
    }

    fn publish_retained_block_height(&self) {
        // Read under the publication lock so concurrent writers cannot publish
        // an older observation after a newer one. Offline pruning can also lower
        // a stale marker when older bodies still exist.
        self.retained_block_height.send_if_modified(|current| {
            let retained = self.lowest_retained_height().unwrap_or(Height::MIN);
            if *current == retained {
                return false;
            }
            *current = retained;
            true
        });
    }

    /// Flushes pending writes to SST files.
    pub(crate) fn flush(&self) -> Result<(), rocksdb::Error> {
        self.db.flush()
    }

    /// Returns the bytes of the current SST files of the column family named `cf_name`.
    #[cfg(test)]
    pub(crate) fn live_sst_bytes_for_test(&self, cf_name: &str) -> u64 {
        let cf = self
            .cf_handle(cf_name)
            .expect("tests only read column families opened from the running schema");
        self.db
            .property_int_value_cf(&cf, "rocksdb.live-sst-files-size")
            .expect("reading a test database property succeeds")
            .unwrap_or(0)
    }

    /// Returns the paths of the current SST files of the column family named `cf_name`.
    #[cfg(test)]
    pub(crate) fn live_sst_paths_for_test(&self, cf_name: &str) -> Vec<std::path::PathBuf> {
        self.db
            .live_files()
            .expect("listing a test database's files succeeds")
            .into_iter()
            .filter(|file| file.column_family_name == cf_name)
            .map(|file| self.db.path().join(file.name.trim_start_matches('/')))
            .collect()
    }

    /// Deletes the SST files of `cf` whose keys all lie in `from..=to`, which
    /// frees their space at once instead of after compaction.
    ///
    /// Rows covered by a range delete stay on disk until compaction rewrites
    /// their files, which for cold history may never happen. This ignores
    /// snapshots, so only call it for ranges whose rows are all deleted. RocksDB
    /// leaves level 0 files and files partly outside the range for compaction.
    pub(crate) fn delete_files_in_range_cf<C>(
        &self,
        cf: &C,
        from: &[u8],
        to: &[u8],
    ) -> Result<(), rocksdb::Error>
    where
        C: rocksdb::AsColumnFamilyRef,
    {
        self.db.delete_file_in_range_cf(cf, from, to)
    }

    // Private methods

    /// Tries to reuse an existing db after a major upgrade.
    ///
    /// If the current db version belongs to `restorable_db_versions`, the function moves a previous
    /// db to a new path so it can be used again. It does so by merely trying to rename the path
    /// corresponding to the db version directly preceding the current version to the path that is
    /// used by the current db. If successful, it also deletes the db version file.
    ///
    /// Returns the old disk version if one existed and the db directory was renamed, or None otherwise.
    // TODO: Update this function to rename older major db format version to the current version (#9565).
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn try_reusing_previous_db_after_major_upgrade(
        restorable_db_versions: &[u64],
        format_version_in_code: &Version,
        config: &Config,
        db_kind: impl AsRef<str>,
        network: &Network,
    ) -> Option<Version> {
        if config.ephemeral {
            return None;
        }

        if let Some(&major_db_ver) = restorable_db_versions
            .iter()
            .find(|v| **v == format_version_in_code.major)
        {
            let db_kind = db_kind.as_ref();

            // A node may have skipped releases. Reuse the newest existing cache only while
            // every intervening major upgrade explicitly permits reuse. The ordered format
            // upgrades still run after the move, including any skipped intermediate migrations.
            let mut old_major_db_ver = major_db_ver.checked_sub(1)?;
            let old_path = loop {
                let candidate = config.db_path(db_kind, old_major_db_ver, network);
                if fs::exists(&candidate).ok()? {
                    // On Regtest and configured Testnets, which can set their own NU8
                    // height, format 33 can contain PQ transfers without PQ index rows.
                    // The node leaves that database in place and starts a new chain at
                    // genesis, even if PQ is now disabled. Mainnet and the default Testnet
                    // had no NU8 height while format 33 was written.
                    let may_hold_pq_coins =
                        *network != Network::Mainnet && !network.is_default_testnet();
                    if may_hold_pq_coins && old_major_db_ver == 33 && major_db_ver >= 34 {
                        warn!(
                            "not reusing the format 33 {network} {db_kind} database at \
                             {candidate:?}: format 33 lacks post-quantum index rows, so the \
                             chain restarts at genesis"
                        );
                        return None;
                    }
                    break candidate;
                }
                if !restorable_db_versions.contains(&old_major_db_ver) {
                    return None;
                }
                old_major_db_ver = old_major_db_ver.checked_sub(1)?;
            };

            let new_path = config.db_path(db_kind, major_db_ver, network);

            // RocksDB reads `old_path`, never the canonical path: on Windows, `fs::canonicalize`
            // returns verbatim `\\?\` paths, which disable `/` separator normalization. RocksDB
            // joins its file names with `/`, so it can't open a database at a verbatim path, and
            // the old database would look missing.
            //
            // The move uses the canonical path, so it moves the directory the containment check
            // below approved. Moving `old_path` would move a symlink rather than its target, and a
            // relative symlink resolves against its new parent once moved.
            let canonical_old_path = match fs::canonicalize(&old_path) {
                Ok(canonicalized_old_path) => canonicalized_old_path,
                Err(e) => {
                    warn!("could not canonicalize {old_path:?}: {e}");
                    return None;
                }
            };

            let canonical_cache_path = match fs::canonicalize(&config.cache_dir) {
                Ok(canonicalized_cache_path) => canonicalized_cache_path,
                Err(e) => {
                    warn!("could not canonicalize {:?}: {e}", config.cache_dir);
                    return None;
                }
            };

            // # Correctness
            //
            // Check that the path we're about to move is inside the cache directory.
            //
            // If the user has symlinked the state directory to a non-cache directory, we don't want
            // to move it, because it might contain other files.
            //
            // We don't attempt to guard against malicious symlinks created by attackers
            // (TOCTOU attacks). Zebra should not be run with elevated privileges.
            if !canonical_old_path.starts_with(&canonical_cache_path) {
                info!("skipped reusing previous state cache: state is outside cache directory");
                return None;
            }

            let opts = DiskDb::options();
            let old_db_exists = match DB::list_cf(&opts, &old_path) {
                Ok(cf) => !cf.is_empty(),
                Err(e) => {
                    warn!(
                        "skipped reusing previous state cache: could not read the database at \
                         {old_path:?}: {e}"
                    );
                    false
                }
            };
            let new_db_exists = DB::list_cf(&opts, &new_path).is_ok_and(|cf| !cf.is_empty());

            if old_db_exists && !new_db_exists {
                // Create the parent directory for the new db. This is because we can't directly
                // rename e.g. `state/v25/mainnet/` to `state/v26/mainnet/` with `fs::rename()` if
                // `state/v26/` does not exist.
                match fs::create_dir_all(
                    new_path
                        .parent()
                        .expect("new state cache must have a parent path"),
                ) {
                    Ok(()) => info!("created new directory for state cache at {new_path:?}"),
                    Err(e) => {
                        warn!(
                            "could not create new directory for state cache at {new_path:?}: {e}"
                        );
                        return None;
                    }
                };

                match fs::rename(&canonical_old_path, &new_path) {
                    Ok(()) => {
                        info!("moved state cache from {canonical_old_path:?} to {new_path:?}");

                        let mut disk_version =
                            database_format_version_on_disk(config, db_kind, major_db_ver, network)
                                .expect("unable to read database format version file")
                                .expect("unable to parse database format version");

                        disk_version.major = old_major_db_ver;

                        write_database_format_version_to_disk(
                            config,
                            db_kind,
                            major_db_ver,
                            &disk_version,
                            network,
                        )
                        .expect("unable to write database format version file to disk");

                        // Get the parent of the old path, e.g. `state/v25/` and delete it if it is
                        // empty.
                        let old_path = old_path
                            .parent()
                            .expect("old state cache must have parent path");

                        if fs::read_dir(old_path)
                            .expect("cached state dir needs to be readable")
                            .next()
                            .is_none()
                        {
                            match fs::remove_dir_all(old_path) {
                                Ok(()) => {
                                    info!("removed empty old state cache directory at {old_path:?}")
                                }
                                Err(e) => {
                                    warn!(
                                        "could not remove empty old state cache directory \
                                           at {old_path:?}: {e}"
                                    )
                                }
                            }
                        }

                        return Some(disk_version);
                    }
                    Err(e) => {
                        warn!(
                            "could not move state cache from {canonical_old_path:?} to \
                             {new_path:?}: {e}"
                        );
                    }
                };
            }
        };

        None
    }

    /// The fewest RocksDB background flush and compaction jobs to run.
    const MIN_BACKGROUND_JOBS: usize = 2;

    /// The most RocksDB background flush and compaction jobs to run.
    const MAX_BACKGROUND_JOBS: usize = 16;

    /// Returns the database options for the finalized state database.
    fn options() -> rocksdb::Options {
        let mut opts = rocksdb::Options::default();
        let mut block_based_opts = rocksdb::BlockBasedOptions::default();

        const ONE_MEGABYTE: usize = 1024 * 1024;

        opts.create_if_missing(true);
        opts.create_missing_column_families(true);

        // Use the recommended Ribbon filter setting for all column families.
        //
        // Ribbon filters are faster than Bloom filters in Zebra, as of April 2022.
        // (They aren't needed for single-valued column families, but they don't hurt either.)
        block_based_opts.set_ribbon_filter(9.9);

        // Use the recommended LZ4 compression type.
        //
        // https://github.com/facebook/rocksdb/wiki/Compression#configuration
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);

        // Tune level-style database file compaction.
        //
        // This improves Zebra's initial sync speed slightly, as of April 2022.
        opts.optimize_level_style_compaction(Self::MEMTABLE_RAM_CACHE_MEGABYTES * ONE_MEGABYTE);

        // Let flushes and compactions use the machine's cores. RocksDB defaults to
        // two background jobs, which lets compaction debt build up during sync
        // until writes stall.
        let background_jobs = std::thread::available_parallelism()
            .map(|cores| cores.get())
            .unwrap_or(Self::MIN_BACKGROUND_JOBS)
            .clamp(Self::MIN_BACKGROUND_JOBS, Self::MAX_BACKGROUND_JOBS);
        let background_jobs = i32::try_from(background_jobs)
            .expect("background job count is clamped to MAX_BACKGROUND_JOBS, which fits in i32");
        opts.increase_parallelism(background_jobs);
        opts.set_max_background_jobs(background_jobs);
        opts.set_max_subcompactions(4);

        // Bound WAL growth so heavy sync cannot accumulate tens of GiB of logs
        // that must be replayed before Zebra can restart.
        opts.set_max_total_wal_size(Self::MAX_TOTAL_WAL_SIZE_BYTES);

        // Increase the process open file limit if needed,
        // then use it to set RocksDB's limit.
        let open_file_limit = DiskDb::increase_open_file_limit();
        let db_file_limit = DiskDb::get_db_open_file_limit(open_file_limit);

        // If the current limit is very large, set the DB limit using the ideal limit
        let ideal_limit = DiskDb::get_db_open_file_limit(DiskDb::IDEAL_OPEN_FILE_LIMIT)
            .try_into()
            .expect("ideal open file limit fits in a c_int");
        let db_file_limit = db_file_limit.try_into().unwrap_or(ideal_limit);

        opts.set_max_open_files(db_file_limit);

        // Set the block-based options
        opts.set_block_based_table_factory(&block_based_opts);

        opts
    }

    /// Calculate the database's share of `open_file_limit`
    fn get_db_open_file_limit(open_file_limit: u64) -> u64 {
        // Give the DB half the files, and reserve half the files for peers
        (open_file_limit - DiskDb::RESERVED_FILE_COUNT) / 2
    }

    /// Increase the process open-file limit to [`Self::IDEAL_OPEN_FILE_LIMIT`].
    /// If that fails, try [`Self::MIN_OPEN_FILE_LIMIT`], then query the actual
    /// limit.
    ///
    /// If the current limit is above [`Self::IDEAL_OPEN_FILE_LIMIT`], leaves it
    /// unchanged.
    ///
    /// Returns the current limit, after any successful increases.
    ///
    /// # Panics
    ///
    /// If the actual limit is below [`Self::MIN_OPEN_FILE_LIMIT`] or cannot be
    /// queried.
    fn increase_open_file_limit() -> u64 {
        Self::increase_open_file_limit_with(increase_nofile_limit, current_nofile_limit)
    }

    fn increase_open_file_limit_with(
        mut increase: impl FnMut(u64) -> io::Result<u64>,
        query: impl FnOnce() -> io::Result<u64>,
    ) -> u64 {
        // Zebra mainly uses TCP sockets (`zakura-network`) and low-level files
        // (`zakura-state` database).
        //
        // On Unix-based platforms, `increase_nofile_limit` changes the limit for
        // both database files and TCP connections.
        //
        // It leaves Windows limits unchanged.
        //
        // On Windows, the default limits are:
        // - 512 high-level stream I/O files (via the C standard functions),
        // - 8192 low-level I/O files (via the Unix C functions), and
        // - 1000 TCP Control Block entries (network connections).
        //
        // https://docs.microsoft.com/en-us/cpp/c-runtime-library/reference/setmaxstdio?view=msvc-160#remarks
        // http://smallvoid.com/article/winnt-tcpip-max-limit.html
        //
        // `zakura-state`'s `IDEAL_OPEN_FILE_LIMIT` is much less than
        // the Windows low-level I/O file limit.
        //
        // The Windows `_setmaxstdio` and `_getmaxstdio` functions only change
        // the high-level I/O file limit.
        //
        // `zakura-network`'s default connection limit is much less than
        // the TCP Control Block limit on Windows.

        // We try setting the ideal limit, then the minimum limit.
        let current_limit = match increase(DiskDb::IDEAL_OPEN_FILE_LIMIT) {
            Ok(current_limit) => current_limit,
            Err(limit_error) => {
                // A sandbox can reject an increase even with a usable current
                // limit. Retry the minimum before querying the actual limit.
                info!(
                    ?limit_error,
                    min_limit = ?DiskDb::MIN_OPEN_FILE_LIMIT,
                    ideal_limit = ?DiskDb::IDEAL_OPEN_FILE_LIMIT,
                    "unable to increase the open file limit to the ideal, \
                     trying the minimum"
                );

                increase(DiskDb::MIN_OPEN_FILE_LIMIT).unwrap_or_else(|minimum_error| {
                    info!(
                        ?minimum_error,
                        "unable to increase the open file limit to the minimum, \
                         querying the current limit"
                    );
                    query().unwrap_or_else(|query_error| {
                        panic!(
                            "unable to determine the current open file limit: {query_error}. \
                             Zakura requires at least {} open files",
                            DiskDb::MIN_OPEN_FILE_LIMIT
                        )
                    })
                })
            }
        };

        if current_limit < DiskDb::MIN_OPEN_FILE_LIMIT {
            panic!(
                "open file limit too low: \
                 unable to set the number of open files to {}, \
                 the minimum number of files required by Zakura. \
                 Current limit is {:?}. \
                 Hint: Increase the open file limit to {} before launching Zakura",
                DiskDb::MIN_OPEN_FILE_LIMIT,
                current_limit,
                DiskDb::IDEAL_OPEN_FILE_LIMIT
            );
        } else if current_limit < DiskDb::IDEAL_OPEN_FILE_LIMIT {
            warn!(
                ?current_limit,
                min_limit = ?DiskDb::MIN_OPEN_FILE_LIMIT,
                ideal_limit = ?DiskDb::IDEAL_OPEN_FILE_LIMIT,
                "the maximum number of open files is below Zakura's ideal limit. \
                 Hint: Increase the open file limit to {} before launching Zakura",
                DiskDb::IDEAL_OPEN_FILE_LIMIT
            );
        } else if cfg!(windows) {
            info!(
                min_limit = ?DiskDb::MIN_OPEN_FILE_LIMIT,
                ideal_limit = ?DiskDb::IDEAL_OPEN_FILE_LIMIT,
                "assuming the open file limit is high enough for Zakura",
            );
        } else {
            debug!(
                ?current_limit,
                min_limit = ?DiskDb::MIN_OPEN_FILE_LIMIT,
                ideal_limit = ?DiskDb::IDEAL_OPEN_FILE_LIMIT,
                "the open file limit is high enough for Zakura",
            );
        }

        current_limit
    }

    // Cleanup methods

    /// Returns the number of shared instances of this database.
    ///
    /// # Concurrency
    ///
    /// The actual number of owners can be higher or lower than the returned value,
    /// because databases can simultaneously be cloned or dropped in other threads.
    ///
    /// However, if the number of owners is 1, and the caller has exclusive access,
    /// the count can't increase unless that caller clones the database.
    pub(crate) fn shared_database_owners(&self) -> usize {
        Arc::strong_count(&self.db) + Arc::weak_count(&self.db)
    }

    /// Shut down the database, cleaning up background tasks and ephemeral data.
    ///
    /// If `force` is true, clean up regardless of any shared references.
    /// `force` can cause errors accessing the database from other shared references.
    /// It should only be used in debugging or test code, immediately before a manual shutdown.
    ///
    /// TODO: make private after the stop height check has moved to the syncer (#3442)
    ///       move shutting down the database to a blocking thread (#2188)
    pub(crate) fn shutdown(&mut self, force: bool) {
        // # Correctness
        //
        // If we're the only owner of the shared database instance,
        // then there are no other threads that can increase the strong or weak count.
        //
        // ## Implementation Requirements
        //
        // This function and all functions that it calls should avoid cloning the shared database
        // instance. If they do, they must drop it before:
        // - shutting down database threads, or
        // - deleting database files.

        if self.shared_database_owners() > 1 {
            let path = self.path();

            let mut ephemeral_note = "";

            if force {
                if self.mode.deletes_files_on_drop() {
                    ephemeral_note = " and removing ephemeral files";
                }

                info!(
                    ?path,
                    "forcing shutdown{} of a state database with multiple active instances",
                    ephemeral_note,
                );
            } else {
                if self.mode.deletes_files_on_drop() {
                    ephemeral_note = " and files";
                }

                debug!(
                    ?path,
                    "dropping DiskDb clone, \
                     but keeping shared database instance{} until the last reference is dropped",
                    ephemeral_note,
                );
                return;
            }
        }

        self.assert_default_cf_is_empty();

        // Drop isn't guaranteed to run, such as when we panic, or if the tokio shutdown times out.
        //
        // Zebra's data should be fine if we don't clean up, because:
        // - the database flushes regularly anyway
        // - Zebra commits each block in a database transaction, any incomplete blocks get rolled back
        // - ephemeral files are placed in the os temp dir and should be cleaned up automatically eventually
        let path = self.path();
        debug!(?path, "flushing database to disk");

        // A read-only secondary instance has nothing to flush, and RocksDB rejects
        // `flush()`/`flush_wal()` on secondaries with "Not supported operation in
        // secondary mode". Only a read-write primary needs flushing on shutdown.
        if !self.mode.is_read_only() {
            // These flushes can fail during forced shutdown or during Drop after a shutdown,
            // particularly in tests. If they fail, there's nothing we can do about it anyway.
            if let Err(error) = self.db.flush() {
                if matches!(error.kind(), ErrorKind::ShutdownInProgress) {
                    debug!(
                        ?error,
                        ?path,
                        "expected shutdown error flushing database SST files to disk"
                    );
                } else {
                    info!(
                        ?error,
                        ?path,
                        "unexpected error flushing database SST files to disk during shutdown"
                    );
                }
            }

            if let Err(error) = self.db.flush_wal(true) {
                if matches!(error.kind(), ErrorKind::ShutdownInProgress) {
                    debug!(
                        ?error,
                        ?path,
                        "expected shutdown error flushing database WAL buffer to disk"
                    );
                } else {
                    info!(
                        ?error,
                        ?path,
                        "unexpected error flushing database WAL buffer to disk during shutdown"
                    );
                }
            }
        }

        // # Memory Safety
        //
        // We'd like to call `cancel_all_background_work()` before Zebra exits,
        // but when we call it, we get memory, thread, or C++ errors when the process exits.
        // (This seems to be a bug in RocksDB: cancel_all_background_work() should wait until
        // all the threads have cleaned up.)
        //
        // # Change History
        //
        // We've changed this setting multiple times since 2021, in response to new RocksDB
        // and Rust compiler behaviour.
        //
        // We enabled cancel_all_background_work() due to failures on:
        // - Rust 1.57 on Linux
        //
        // We disabled cancel_all_background_work() due to failures on:
        // - Rust 1.64 on Linux
        //
        // We tried enabling cancel_all_background_work() due to failures on:
        // - Rust 1.70 on macOS 12.6.5 on x86_64
        // but it didn't stop the aborts happening (PR #6820).
        //
        // There weren't any failures with cancel_all_background_work() disabled on:
        // - Rust 1.69 or earlier
        // - Linux with Rust 1.70
        // And with cancel_all_background_work() enabled or disabled on:
        // - macOS 13.2 on aarch64 (M1), native and emulated x86_64, with Rust 1.70
        //
        // # Detailed Description
        //
        // We see these kinds of errors:
        // ```
        // pthread lock: Invalid argument
        // pure virtual method called
        // terminate called without an active exception
        // pthread destroy mutex: Device or resource busy
        // Aborted (core dumped)
        // signal: 6, SIGABRT: process abort signal
        // signal: 11, SIGSEGV: invalid memory reference
        // ```
        //
        // # Reference
        //
        // The RocksDB wiki says:
        // > Q: Is it safe to close RocksDB while another thread is issuing read, write or manual compaction requests?
        // >
        // > A: No. The users of RocksDB need to make sure all functions have finished before they close RocksDB.
        // > You can speed up the waiting by calling CancelAllBackgroundWork().
        //
        // <https://github.com/facebook/rocksdb/wiki/RocksDB-FAQ>
        //
        // > rocksdb::DB instances need to be destroyed before your main function exits.
        // > RocksDB instances usually depend on some internal static variables.
        // > Users need to make sure rocksdb::DB instances are destroyed before those static variables.
        //
        // <https://github.com/facebook/rocksdb/wiki/Known-Issues>
        //
        // # TODO
        //
        // Try re-enabling this code and fixing the underlying concurrency bug.
        //
        //info!(?path, "stopping background database tasks");
        //self.db.cancel_all_background_work(true);

        // We'd like to drop the database before deleting its files,
        // because that closes the column families and the database correctly.
        // But Rust's ownership rules make that difficult,
        // so we just flush and delete ephemeral data instead.
        //
        // This implementation doesn't seem to cause any issues,
        // and the RocksDB Drop implementation handles any cleanup.
        self.delete_ephemeral();
    }

    /// If the database is `ephemeral`, delete its files.
    fn delete_ephemeral(&mut self) {
        // # Correctness
        //
        // This function and all functions that it calls should avoid cloning the shared database
        // instance. See `shutdown()` for details.

        if !self.mode.deletes_files_on_drop() {
            return;
        }

        let path = self.path();

        info!(?path, "removing temporary database files");

        // We'd like to use `rocksdb::Env::mem_env` for ephemeral databases,
        // but the Zcash blockchain might not fit in memory. So we just
        // delete the database files instead.
        //
        // We'd also like to call `DB::destroy` here, but calling destroy on a
        // live DB is undefined behaviour:
        // https://github.com/facebook/rocksdb/wiki/RocksDB-FAQ#basic-readwrite
        //
        // So we assume that all the database files are under `path`, and
        // delete them using standard filesystem APIs. Deleting open files
        // might cause errors on non-Unix platforms, so we ignore the result.
        // (The OS will delete them eventually anyway, if they are in a temporary directory.)
        let result = std::fs::remove_dir_all(path);

        if result.is_err() {
            info!(
                ?result,
                ?path,
                "removing temporary database files caused an error",
            );
        } else {
            debug!(
                ?result,
                ?path,
                "successfully removed temporary database files",
            );
        }
    }

    /// Check that the "default" column family is empty.
    ///
    /// # Panics
    ///
    /// If Zebra has a bug where it is storing data in the wrong column family.
    fn assert_default_cf_is_empty(&self) {
        // # Correctness
        //
        // This function and all functions that it calls should avoid cloning the shared database
        // instance. See `shutdown()` for details.

        if let Some(default_cf) = self.cf_handle("default") {
            assert!(
                self.zs_is_empty(&default_cf),
                "Zakura should not store data in the 'default' column family"
            );
        }
    }

    // Checks that a cache directory already exists and is readable, without creating it.
    //
    // Used when opening a read-only secondary instance, which must never create the
    // primary's cache directory. Returns a [`StateInitError`] if the directory is missing
    // or unreadable.
    pub(crate) fn check_cache_dir_readable(
        cache_dir: &std::path::Path,
    ) -> Result<(), StateInitError> {
        match fs::read_dir(cache_dir) {
            Ok(_) => Ok(()),
            Err(source) => Err(StateInitError::ReadOnlyCacheDirUnreadable {
                path: cache_dir.to_path_buf(),
                source,
            }),
        }
    }

    // Validates a cache directory and creates it if it doesn't exist.
    // If the directory cannot be created, it panics with a specific error message.
    fn validate_cache_dir(cache_dir: &std::path::PathBuf) {
        if let Err(e) = fs::create_dir_all(cache_dir) {
            match e.kind() {
                std::io::ErrorKind::PermissionDenied => panic!(
                    "Permission denied creating {cache_dir:?}. \
                     Hint: check if cache directory exist and has write permissions."
                ),
                std::io::ErrorKind::StorageFull => panic!(
                    "No space left on device creating {cache_dir:?}. \
                     Hint: check if the disk is full."
                ),
                _ => panic!("Could not create cache dir {cache_dir:?}: {e}"),
            }
        }
    }
}

impl Drop for DiskDb {
    fn drop(&mut self) {
        let path = self.path();
        debug!(?path, "dropping DiskDb instance");

        self.shutdown(false);
    }
}

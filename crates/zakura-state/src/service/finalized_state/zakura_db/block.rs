//! Provides high-level access to database [`Block`]s and [`Transaction`]s.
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
    collections::{BTreeMap, HashMap, HashSet},
    ops::{Bound, Range, RangeBounds},
    sync::Arc,
};

use chrono::{DateTime, Utc};
use itertools::{EitherOrBoth, Itertools};
use thiserror::Error;
use zakura_node_services::block_memory::{
    AdmissionFailure, BlockHandle, HeaderHandle, OwnedRawBlock, OwnedRawTransaction,
    ReadMemoryExhausted, TransactionHandle,
};

use zakura_chain::{
    amount::NonNegative,
    block::{self, Block, Height, MAX_BLOCK_BYTES},
    ironwood, orchard,
    parallel::{commitment_aux::BlockCommitmentRoots, tree::NoteCommitmentTrees},
    parameters::{Network, GENESIS_PREVIOUS_BLOCK_HASH},
    sapling,
    serialization::{
        CompactSizeMessage, TrustedPreallocate, ZcashDeserialize as _, ZcashSerialize as _,
    },
    transaction::{self, Transaction},
    transparent,
    value_balance::ValueBalance,
};

use crate::{
    config::MAX_DECODED_BYTES_PER_WIRE_BYTE,
    constants::MAX_PRUNE_HEIGHTS_PER_COMMIT,
    error::{CommitCheckpointVerifiedError, ValidateContextError},
    request::FinalizedBlock,
    service::finalized_state::{
        disk_db::{DiskWriteBatch, ReadDisk, WriteDisk},
        disk_format::{
            block::TransactionLocation,
            transparent::{AddressBalanceLocationUpdates, OutputLocation},
        },
        static_file::StaticFileError,
        vct::VctWriteData,
        zakura_db::{metrics::block_precommit_metrics, ZakuraDb},
        FromDisk, IntoDisk, RawBytes, RecoveryTreeBlockError, MAX_ON_DISK_HEIGHT, PRUNING_METADATA,
        VCT_SYNC_METADATA, VCT_UPGRADE_METADATA,
    },
    CommitBlockError, HashOrHeight,
};

#[cfg(feature = "indexer")]
use crate::request::Spend;

#[cfg(test)]
mod tests;

pub(in crate::service::finalized_state) const ZAKURA_HEADER_HASH_BY_HEIGHT: &str =
    "zakura_header_hash_by_height";
pub(in crate::service::finalized_state) const ZAKURA_HEADER_HEIGHT_BY_HASH: &str =
    "zakura_header_height_by_hash";
pub(in crate::service::finalized_state) const ZAKURA_HEADER_BY_HEIGHT: &str =
    "zakura_header_by_height";
/// Legacy column family kept registered for on-disk format compatibility.
/// Its writer was removed with the fork-aware header engine; body-size hints now come from
/// hash-keyed auxiliary deliveries and committed `BlockInfo`. Nothing reads or writes it.
pub const ZAKURA_HEADER_BODY_SIZE_BY_HEIGHT: &str = "zakura_header_body_size_by_height";

/// Why stored transactions can't be read.
#[derive(Debug, Error)]
pub enum StoredTransactionsError {
    /// RocksDB failed, and static files don't have the transactions.
    #[error("the state database can't be read: {0}")]
    Database(rocksdb::Error),

    /// A static file is damaged.
    #[error("a static file of the state database can't be read: {0}")]
    StaticFile(StaticFileError),
}

/// Why a row can't be used. Ordinary reads panic then.
#[derive(Debug, Error)]
pub enum StoredRowError {
    /// RocksDB failed.
    #[error("the state database can't be read: {0}")]
    Database(#[from] rocksdb::Error),

    /// The row is not what this version writes.
    #[error("a row of the table `{0}` is damaged")]
    Damaged(&'static str),

    /// A row that every database with these blocks has is absent.
    #[error("a row of the table `{0}` is missing")]
    Missing(&'static str),
}

/// How much of a block's transactions one disk read fetches when the whole block is read.
///
/// This is the largest read-ahead RocksDB reaches on its own after several sequential
/// reads. Asking for it up front fetches most old blocks in one read instead of two or three.
const BLOCK_TRANSACTIONS_READ_AHEAD_BYTES: usize = 256 * 1024;

impl IntoDisk for BlockCommitmentRoots {
    type Bytes = Vec<u8>;

    fn as_bytes(&self) -> Self::Bytes {
        self.zcash_serialize_to_vec()
            .expect("serializing block commitment roots to a vec does not fail")
    }
}

impl FromDisk for BlockCommitmentRoots {
    fn from_bytes(bytes: impl AsRef<[u8]>) -> Self {
        use zakura_chain::serialization::ZcashDeserializeInto;

        bytes
            .as_ref()
            .zcash_deserialize_into()
            .expect("block commitment roots should deserialize from the format used by IntoDisk")
    }
}

impl ZakuraDb {
    // Read block methods

    /// Returns true if the database is empty.
    //
    // TODO: move this method to the tip section
    pub fn is_empty(&self) -> bool {
        self.tip().is_none()
    }

    /// Returns the tip height and hash, if there is one.
    //
    // TODO: rename to finalized_tip()
    //       move this method to the tip section
    #[allow(clippy::unwrap_in_result)]
    pub fn tip(&self) -> Option<(block::Height, block::Hash)> {
        // The finalized tip is the highest full block committed to the consensus
        // `hash_by_height` column family. That CF is written only when a full
        // block body is committed (header-only Zakura frontier heights live in
        // the separate `zakura_header_*` CFs), and it is retained through
        // pruning. Reading it here — instead of the body tip via `tx_by_loc` —
        // keeps `tip()` correct in pruned storage mode, where checkpoint blocks
        // below the prune horizon have their `tx_by_loc` rows skipped/removed but
        // their `hash_by_height` row retained. In non-pruned mode the two are
        // identical, since every full block writes both rows.
        let hash_by_height = self.db.cf_handle("hash_by_height").unwrap();
        self.db.zs_last_key_value(&hash_by_height)
    }

    /// Returns `true` if `height` is present in the finalized state.
    #[allow(clippy::unwrap_in_result)]
    pub fn contains_height(&self, height: block::Height) -> bool {
        let hash_by_height = self.db.cf_handle("hash_by_height").unwrap();

        self.db.zs_contains(&hash_by_height, &height)
    }

    /// Returns `true` if a full block body is present and serveable at `height`.
    ///
    /// Valid Zcash blocks always have at least a coinbase transaction, so the
    /// presence of the first transaction location is the body-availability
    /// marker, in static files for moved heights and in `tx_by_loc` otherwise.
    /// A `false` result means the body is not serveable: either no body has
    /// been committed yet (a header-only frontier height above the body tip),
    /// or the body was committed and later pruned (pruning removes bodies but
    /// retains the header). This is a body predicate, not a "header-only"
    /// marker.
    #[allow(clippy::unwrap_in_result)]
    pub fn contains_body_at_height(&self, height: block::Height) -> bool {
        let tx_by_loc = self.db.cf_handle("tx_by_loc").unwrap();
        let first_tx = TransactionLocation::min_for_height(height);

        // Moved heights only read static files, see `Self::is_moved_height`.
        if self.is_moved_height(height) {
            return self.static_file_contains(height);
        }
        let in_tx_by_loc = match self.db.zs_try_contains(&tx_by_loc, &first_tx) {
            Ok(found) => found,
            // See `Self::raw_transaction_at`.
            Err(error) => {
                self.static_file_tip_after_failed_read(error);
                return self
                    .rescanned_static_file_block_transactions(height)
                    .is_some_and(|transactions| !transactions.is_empty());
            }
        };
        // The block may have moved while this read ran, see `Self::raw_transaction_at`.
        if self.is_moved_height(height) {
            return self.static_file_contains(height);
        }
        in_tx_by_loc
    }

    /// Returns the finalized hash for a given `block::Height` if it is present.
    #[allow(clippy::unwrap_in_result)]
    pub fn hash(&self, height: block::Height) -> Option<block::Hash> {
        let hash_by_height = self.db.cf_handle("hash_by_height").unwrap();
        self.db.zs_get(&hash_by_height, &height)
    }

    /// Returns the same hash as [`Self::hash`], but an error where that one panics, or if a final block has
    /// no hash. So this is only `None` above the finalized tip.
    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service::finalized_state) fn try_hash(
        &self,
        height: block::Height,
    ) -> Result<Option<block::Hash>, StoredRowError> {
        let table = "hash_by_height";
        let hash_by_height = self.db.cf_handle(table).unwrap();
        let row: Option<RawBytes> = self.db.zs_try_get(&hash_by_height, &height)?;
        let Some(row) = row else {
            let is_final = self.finalized_tip_height().is_some_and(|tip| height <= tip);
            return if is_final {
                Err(StoredRowError::Missing(table))
            } else {
                Ok(None)
            };
        };
        let hash = row.raw_bytes().as_slice().try_into();
        hash.map(|hash| Some(block::Hash(hash)))
            .map_err(|_wrong_length| StoredRowError::Damaged(table))
    }

    /// Returns the first height in `[start, end]` whose block body is not retained, if any.
    ///
    /// A body is absent because it was pruned, or because the height was never committed. Replaying
    /// note commitments needs every body in the replay range, so this reports whether a range is
    /// replayable at all.
    pub fn first_missing_block_body(&self, start: Height, end: Height) -> Option<Height> {
        (start.0..=end.0)
            .map(Height)
            .find(|height| !self.contains_body_at_height(*height))
    }

    /// Returns the height of the given block if it exists.
    #[allow(clippy::unwrap_in_result)]
    pub fn height(&self, hash: block::Hash) -> Option<block::Height> {
        let height_by_hash = self.db.cf_handle("height_by_hash").unwrap();
        self.db.zs_get(&height_by_hash, &hash)
    }

    /// Returns the [`block::Header`] with [`block::Hash`] or
    /// [`Height`], if it exists in the finalized chain.
    //
    /// This read takes no retained-byte charge, so chain-context reads cannot starve.
    /// Use [`Self::block_header_result`] for a header that leaves its read job.
    //
    // TODO: move this method to the start of the section
    #[allow(clippy::unwrap_in_result)]
    pub fn block_header(&self, hash_or_height: HashOrHeight) -> Option<Arc<block::Header>> {
        // Block Header
        let block_header_by_height = self.db.cf_handle("block_header_by_height").unwrap();

        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;
        let header = self.db.zs_get(&block_header_by_height, &height)?;

        Some(header)
    }

    /// Read a header that leaves its read job. Capacity refusal returns an error
    /// before decoding; the handle retains its charge through its final clone.
    #[allow(clippy::unwrap_in_result)]
    pub fn block_header_result(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Result<Option<HeaderHandle>, ReadMemoryExhausted> {
        let block_header_by_height = self.db.cf_handle("block_header_by_height").unwrap();
        let Some(height) = hash_or_height.height_or_else(|hash| self.height(hash)) else {
            return Ok(None);
        };
        // A header has a fixed size, so the reservation is exact.
        let reservation = self.read_capacity.memory.try_reserve(header_bytes())?;
        let Some(header) = self
            .db
            .zs_get::<_, _, block::Header>(&block_header_by_height, &height)
        else {
            return Ok(None);
        };
        Ok(Some(reservation.retain(header)?.into()))
    }

    /// Returns the raw [`block::Header`] with [`block::Hash`] or [`Height`], if
    /// it exists in the finalized chain.
    #[allow(clippy::unwrap_in_result)]
    fn raw_block_header(&self, hash_or_height: HashOrHeight) -> Option<RawBytes> {
        // Block Header
        let block_header_by_height = self.db.cf_handle("block_header_by_height").unwrap();

        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;
        let header: RawBytes = self.db.zs_get(&block_header_by_height, &height)?;

        Some(header)
    }

    /// Returns the [`Block`] with [`block::Hash`] or
    /// [`Height`], if it exists in the finalized chain and its raw transaction
    /// data is available.
    ///
    /// The read reserves an upper bound on the decoded block before reading it, and the
    /// result keeps its charge through its final holder. Missing or pruned bodies
    /// return `Ok(None)`; capacity refusal returns an error.
    pub fn block(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Result<Option<BlockHandle>, AdmissionFailure> {
        Ok(self.block_and_size(hash_or_height)?.map(|(block, _)| block))
    }

    /// Read a full block and its serialized size like [`Self::block`].
    pub fn block_and_size(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Result<Option<(BlockHandle, usize)>, AdmissionFailure> {
        let Some(height) = hash_or_height.height_or_else(|hash| self.height(hash)) else {
            return Ok(None);
        };
        let serialized = self.stored_block_size(height);
        let reservation = self
            .read_capacity
            .memory
            .try_reserve(serialized.saturating_mul(MAX_DECODED_BYTES_PER_WIRE_BYTE))?;
        let mut size = 0;
        let block = self
            .read_capacity
            .blocks
            .try_decode_reserved(reservation, || {
                let (block, stored_size) = self.stored_block_and_size(height.into())?;
                size = stored_size;
                Some(block)
            })?;
        Ok(block.map(|block| (block.into(), size)))
    }

    /// Reserves read-memory capacity for `serialized_bytes` and admits a decoded block
    /// returned by `decode` (used by lock-free `pread` of spilled non-finalized blocks).
    pub(crate) fn admit_decoded_block(
        &self,
        serialized_bytes: u64,
        decode: impl FnOnce() -> Block,
    ) -> Result<BlockHandle, AdmissionFailure> {
        let reservation = self
            .read_capacity
            .memory
            .try_reserve(serialized_bytes.saturating_mul(MAX_DECODED_BYTES_PER_WIRE_BYTE))?;
        let block = self
            .read_capacity
            .blocks
            .try_decode_reserved(reservation, || Some(decode()))?;
        Ok(block.expect("`decode` returns a block").into())
    }

    /// The block's recorded serialized size, or the largest legal size when the
    /// database has no record for it. Reads reserve memory from this bound.
    fn stored_block_size(&self, height: Height) -> u64 {
        self.block_info(height.into())
            .map_or(MAX_BLOCK_BYTES, |info| u64::from(info.size()))
    }

    /// Decode a stored block without read admission, and report its serialized size.
    ///
    /// Only startup migrations, offline tools, fixed partitions, and reads whose
    /// block never leaves its read worker may call this: other network reads use
    /// [`Self::block_and_size`]. Missing or pruned bodies return `None`.
    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service::finalized_state) fn stored_block_and_size(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<(Block, usize)> {
        let (raw_header, raw_txs) = self.raw_block(hash_or_height)?;
        let header = Arc::<block::Header>::from_bytes(raw_header.raw_bytes());
        let tx_count = CompactSizeMessage::try_from(raw_txs.len())
            .expect("stored block transaction count fits the wire format")
            .zcash_serialize_to_vec()
            .expect("serializing a transaction count to a vec cannot fail");
        let mut size = raw_header.raw_bytes().len() + tx_count.len();
        let mut transactions = Vec::with_capacity(raw_txs.len());
        for raw_tx in raw_txs {
            size += raw_tx.raw_bytes().len();
            transactions.push(Arc::<Transaction>::from_bytes(raw_tx.raw_bytes()));
        }
        Some((
            Block {
                header,
                transactions,
            },
            size,
        ))
    }

    /// Decode a stored block like [`Self::stored_block_and_size`], without its size.
    pub(in crate::service::finalized_state) fn stored_block(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<Block>> {
        self.stored_block_and_size(hash_or_height)
            .map(|(block, _)| Arc::new(block))
    }

    /// Returns the Zcash consensus serialization of the [`Block`] with
    /// [`block::Hash`] or [`Height`], if it exists in the finalized chain and
    /// its raw transaction data is available.
    ///
    /// The read reserves the block's recorded size before reading it, and the result
    /// keeps its charge through its final clone. Missing or pruned bodies return `Ok(None)`.
    pub fn raw_block_result(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Result<Option<OwnedRawBlock>, ReadMemoryExhausted> {
        let Some(height) = hash_or_height.height_or_else(|hash| self.height(hash)) else {
            return Ok(None);
        };
        let reservation = self
            .read_capacity
            .memory
            .try_reserve(self.stored_block_size(height))?;
        self.raw_block_bytes_within(height.into(), usize::MAX)
            .map(|bytes| reservation.retain(bytes))
            .transpose()
    }

    /// Returns the serialized finalized block like [`Self::raw_block_result`],
    /// unless it is longer than `max_bytes`.
    ///
    /// The block is assembled from the stored raw bytes — the header, the
    /// CompactSize-encoded transaction count, and the raw transactions — so
    /// it is never deserialized. The recorded block size is checked before the
    /// transactions are read, and the exact size before the parts are copied
    /// into the returned buffer.
    ///
    /// Returns `None` if the block does not exist, if its transaction bodies
    /// are missing because they have been pruned, or if it does not fit.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn raw_block_bytes_within(
        &self,
        hash_or_height: HashOrHeight,
        max_bytes: usize,
    ) -> Option<Vec<u8>> {
        // The recorded size skips a block that cannot fit before its
        // transactions are read.
        if self
            .block_info(hash_or_height)
            .is_some_and(|info| usize::try_from(info.size()).is_ok_and(|size| size > max_bytes))
        {
            return None;
        }
        let (raw_header, raw_txs) = self.raw_block(hash_or_height)?;

        let tx_count = CompactSizeMessage::try_from(raw_txs.len())
            .expect("must work for a previously serialized block");
        let tx_count = tx_count
            .zcash_serialize_to_vec()
            .expect("must work for a previously serialized block");

        let size = raw_header.raw_bytes().len()
            + tx_count.len()
            + raw_txs
                .iter()
                .map(|raw_tx| raw_tx.raw_bytes().len())
                .sum::<usize>();
        if size > max_bytes {
            return None;
        }

        let mut bytes = Vec::with_capacity(size);
        bytes.extend_from_slice(raw_header.raw_bytes());
        bytes.extend_from_slice(&tx_count);
        for raw_tx in &raw_txs {
            bytes.extend_from_slice(raw_tx.raw_bytes());
        }

        Some(bytes)
    }

    /// Returns the raw [`Block`] with [`block::Hash`] or
    /// [`Height`], if it exists in the finalized chain and its raw transaction
    /// data is available.
    ///
    /// Returns `None` if the block does not exist, or if its transaction bodies
    /// are missing because they have been pruned.
    #[allow(clippy::unwrap_in_result)]
    fn raw_block(&self, hash_or_height: HashOrHeight) -> Option<(RawBytes, Vec<RawBytes>)> {
        // Block
        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;
        if !self.contains_body_at_height(height) {
            return None;
        }

        let header = self.raw_block_header(height.into())?;

        // Transactions

        let transactions = self.raw_block_transactions(height);
        // Every block has a coinbase, so no transactions means the body is
        // missing. A secondary can see that when the primary prunes a jar
        // its own, older pruning marker still retains.
        if transactions.is_empty() {
            return None;
        }

        if self.raw_block_transactions_may_be_pruned(height) {
            let transaction_hashes = self.transaction_hashes_for_block(height.into())?;
            if transactions.len() != transaction_hashes.len() {
                return None;
            }
        }

        Some((header, transactions))
    }

    /// Returns `true` if `height` is in the range where raw transactions may
    /// have been pruned from `tx_by_loc`.
    fn raw_block_transactions_may_be_pruned(&self, height: Height) -> bool {
        height.0 != 0
            && self
                .lowest_retained_height()
                .is_some_and(|lowest| height < lowest)
    }

    /// Returns the Sapling [`note commitment tree`](sapling::tree::NoteCommitmentTree) specified by
    /// a hash or height, if it exists in the finalized state.
    #[allow(clippy::unwrap_in_result)]
    pub fn sapling_tree_by_hash_or_height(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<sapling::tree::NoteCommitmentTree>> {
        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;

        self.sapling_tree_by_height(&height)
    }

    /// Returns the Orchard [`note commitment tree`](orchard::tree::NoteCommitmentTree) specified by
    /// a hash or height, if it exists in the finalized state.
    #[allow(clippy::unwrap_in_result)]
    pub fn orchard_tree_by_hash_or_height(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<orchard::tree::NoteCommitmentTree>> {
        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;

        self.orchard_tree_by_height(&height)
    }

    /// Returns the Ironwood [`note commitment tree`](ironwood::tree::NoteCommitmentTree)
    /// specified by a hash or height, if it exists in the finalized state.
    #[allow(clippy::unwrap_in_result)]
    pub fn ironwood_tree_by_hash_or_height(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<ironwood::tree::NoteCommitmentTree>> {
        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;

        self.ironwood_tree_by_height(&height)
    }

    // Read tip block methods

    /// Returns the hash of the current finalized tip block.
    pub fn finalized_tip_hash(&self) -> block::Hash {
        self.tip()
            .map(|(_, hash)| hash)
            // if the state is empty, return the genesis previous block hash
            .unwrap_or(GENESIS_PREVIOUS_BLOCK_HASH)
    }

    /// Returns the height of the current finalized tip block.
    pub fn finalized_tip_height(&self) -> Option<block::Height> {
        self.tip().map(|(height, _)| height)
    }

    /// Returns the tip block, if there is one.
    pub fn tip_block(&self) -> Result<Option<BlockHandle>, AdmissionFailure> {
        let Some((height, _hash)) = self.tip() else {
            return Ok(None);
        };
        self.block(height.into())
    }

    /// Reserve a full block for chain-tip publication without spending data-result capacity.
    pub fn chain_tip_block(&self) -> Result<Option<BlockHandle>, AdmissionFailure> {
        let Some((height, _)) = self.tip() else {
            return Ok(None);
        };
        // The fixed partition's block count bounds this read with its results.
        let block = self
            .read_capacity
            .chain_tip_blocks
            .try_decode(|| Some(self.stored_block_and_size(height.into())?.0))?;
        Ok(block.map(Into::into))
    }

    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service) fn header_by_height(
        &self,
        height: block::Height,
    ) -> Option<(block::Hash, Arc<block::Header>)> {
        if let Some(hash) = self.hash(height) {
            return self
                .block_header(height.into())
                .map(|header| (hash, header));
        }

        let hash_by_height = self.db.cf_handle(ZAKURA_HEADER_HASH_BY_HEIGHT).unwrap();
        let header_by_height = self.db.cf_handle(ZAKURA_HEADER_BY_HEIGHT).unwrap();
        let hash = self.db.zs_get(&hash_by_height, &height)?;
        let header = self.db.zs_get(&header_by_height, &height)?;
        Some((hash, header))
    }

    /// Returns the canonical hash for a full-state or header-only height.
    ///
    /// The lookup resolves consensus `hash_by_height` rows without checking header-body
    /// availability. The lookup then falls back to the provisional Zakura frontier. A header-row
    /// check would hide a stored hash when the corresponding header row is absent. The durable
    /// frontier coherence check would report that hidden hash as a canonical-hash mismatch.
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn header_hash(&self, height: block::Height) -> Option<block::Hash> {
        self.hash(height).or_else(|| {
            let hash_by_height = self.db.cf_handle(ZAKURA_HEADER_HASH_BY_HEIGHT).unwrap();
            self.db.zs_get(&hash_by_height, &height)
        })
    }

    /// Returns the height for a canonical full-state or header-only hash.
    pub(crate) fn header_height(&self, hash: block::Hash) -> Option<block::Height> {
        self.height(hash).or_else(|| {
            let height_by_hash = self.db.cf_handle(ZAKURA_HEADER_HEIGHT_BY_HASH).unwrap();
            self.db.zs_get(&height_by_hash, &hash)
        })
    }

    /// Returns the highest canonical full-state or header-only tip.
    #[allow(clippy::unwrap_in_result)]
    pub fn best_header_tip(&self) -> Option<(block::Height, block::Hash)> {
        let body_tip = self.tip();
        let hash_by_height = self.db.cf_handle(ZAKURA_HEADER_HASH_BY_HEIGHT).unwrap();
        let header_tip = self.db.zs_last_key_value(&hash_by_height);

        match (body_tip, header_tip) {
            (Some(body_tip), Some(header_tip)) if body_tip.0 >= header_tip.0 => Some(body_tip),
            (Some(_), Some(header_tip)) => Some(header_tip),
            (Some(body_tip), None) => Some(body_tip),
            (None, Some(header_tip)) => Some(header_tip),
            (None, None) => None,
        }
    }

    // Read transaction methods

    /// Returns the [`Transaction`] with [`transaction::Hash`], and its [`Height`],
    /// if a transaction with that hash exists in the finalized chain.
    ///
    /// The read reserves an upper bound on the decoded transaction before decoding it,
    /// and the result keeps its charge through its final clone. Capacity refusal
    /// returns an error.
    pub fn transaction(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<(TransactionHandle, Height, DateTime<Utc>)>, ReadMemoryExhausted> {
        let Some((raw, height, time)) = self.raw_transaction_with_context(hash) else {
            return Ok(None);
        };
        let transaction = self.decode_transaction(&raw)?;
        Ok(Some((transaction, height, time)))
    }

    /// Returns the [`Transaction`] with [`transaction::Hash`] like [`Self::transaction`],
    /// along with its stored Zcash consensus serialization.
    ///
    /// The decoded transaction and its bytes each keep their read-memory charge
    /// through their final clones. Capacity refusal returns an error.
    #[allow(clippy::type_complexity)]
    pub fn transaction_and_raw(
        &self,
        hash: transaction::Hash,
    ) -> Result<
        Option<(
            TransactionHandle,
            OwnedRawTransaction,
            Height,
            DateTime<Utc>,
        )>,
        ReadMemoryExhausted,
    > {
        let Some((raw, height, time)) = self.raw_transaction_with_context(hash) else {
            return Ok(None);
        };
        let transaction = self.decode_transaction(&raw)?;
        let raw = self.retain_serialized_bytes(raw.into_raw_bytes())?;
        Ok(Some((transaction, raw, height, time)))
    }

    /// Reads the stored bytes of the transaction with `hash`, with its block
    /// height and time, without read admission or decoding.
    fn raw_transaction_with_context(
        &self,
        hash: transaction::Hash,
    ) -> Option<(RawBytes, Height, DateTime<Utc>)> {
        let location = self.transaction_location(hash)?;
        let header = self.block_header(location.height.into())?;
        let raw = self.raw_transaction_at(location)?;
        Some((raw, location.height, header.time))
    }

    /// Returns the Zcash consensus serialization of the [`Transaction`] with
    /// [`transaction::Hash`], if it exists in the finalized chain and its raw
    /// data is available.
    ///
    /// The stored bytes are returned without decoding them. The result keeps its
    /// read-memory charge through its final clone. Missing or pruned transactions
    /// return `Ok(None)`; capacity refusal returns an error.
    pub fn raw_transaction_result(
        &self,
        hash: transaction::Hash,
    ) -> Result<Option<OwnedRawTransaction>, ReadMemoryExhausted> {
        let Some(location) = self.transaction_location(hash) else {
            return Ok(None);
        };
        let Some(raw) = self.raw_transaction_at(location) else {
            return Ok(None);
        };
        let bytes = raw.into_raw_bytes();
        let reservation = self
            .read_capacity
            .memory
            .try_reserve(byte_count(bytes.capacity()))?;
        reservation.retain(bytes).map(Some)
    }

    /// Returns the [`Transaction`] with [`transaction::Hash`] like [`Self::transaction`],
    /// without read admission. Only startup migrations and offline tools may call this.
    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service::finalized_state) fn stored_transaction(
        &self,
        hash: transaction::Hash,
    ) -> Option<(Arc<Transaction>, Height, DateTime<Utc>)> {
        let transaction_location = self.transaction_location(hash)?;

        let block_time = self
            .block_header(transaction_location.height.into())
            .map(|header| header.time);

        let raw = self.raw_transaction_at(transaction_location)?;
        let tx = Arc::<Transaction>::from_bytes(raw.raw_bytes());

        block_time.map(|time| (tx, transaction_location.height, time))
    }

    /// Returns the raw transaction at `location`, from static files or `tx_by_loc`.
    ///
    /// Moved heights only read static files, see [`Self::is_moved_height`], so
    /// a body whose static file is gone or unreadable reads as missing. Other
    /// heights read `tx_by_loc`, then check again whether the height moved
    /// while this read ran, because a move adds a block to static files
    /// before it deletes the rows. On a secondary, a `tx_by_loc` read can fail
    /// after the primary moved the block, see
    /// [`Self::static_file_tip_after_failed_read`], so it reads static files.
    #[allow(clippy::unwrap_in_result)]
    fn raw_transaction_at(&self, location: TransactionLocation) -> Option<RawBytes> {
        if self.is_moved_height(location.height) {
            return self.static_file_transaction(location);
        }
        let tx_by_loc = self.db.cf_handle("tx_by_loc").unwrap();
        let row = match self.db.zs_try_get(&tx_by_loc, &location) {
            Ok(row) => row,
            Err(error) => {
                self.static_file_tip_after_failed_read(error);
                return self
                    .rescanned_static_file_block_transactions(location.height)?
                    .into_iter()
                    .nth(location.index.as_usize());
            }
        };
        if self.is_moved_height(location.height) {
            return self.static_file_transaction(location);
        }
        row
    }

    /// Reserve an upper bound on `raw`'s decoded transaction, decode it, and settle
    /// the reservation to the decoded size.
    fn decode_transaction(&self, raw: &RawBytes) -> Result<TransactionHandle, ReadMemoryExhausted> {
        let reservation = self.read_capacity.memory.try_reserve(
            byte_count(raw.raw_bytes().len()).saturating_mul(MAX_DECODED_BYTES_PER_WIRE_BYTE),
        )?;
        Ok(reservation
            .retain(Transaction::from_bytes(raw.raw_bytes()))?
            .into())
    }

    /// Returns an iterator of all [`Transaction`]s for a provided block height in finalized state.
    #[allow(clippy::unwrap_in_result)]
    pub fn transactions_by_height(
        &self,
        height: Height,
    ) -> impl Iterator<Item = Result<(TransactionLocation, TransactionHandle), ReadMemoryExhausted>> + '_
    {
        self.transactions_by_location_range(
            TransactionLocation::min_for_height(height)
                ..=TransactionLocation::max_for_height(height),
        )
    }

    /// Returns the raw transactions of block `height` in finalized state, from
    /// static files or `tx_by_loc`. Returns no transactions if the body is missing.
    ///
    /// The `tx_by_loc` scan reads [`BLOCK_TRANSACTIONS_READ_AHEAD_BYTES`] at a time,
    /// because the caller reads the whole block.
    #[allow(clippy::unwrap_in_result)]
    fn raw_block_transactions(&self, height: Height) -> Vec<RawBytes> {
        // Moved heights only read static files, see `Self::raw_transaction_at`.
        if self.is_moved_height(height) {
            return self
                .static_file_block_transactions(height)
                .unwrap_or_default();
        }

        let tx_by_loc = self.db.cf_handle("tx_by_loc").unwrap();
        let transactions: Result<Vec<RawBytes>, rocksdb::Error> = self
            .db
            .zs_try_forward_range_iter(
                tx_by_loc,
                TransactionLocation::min_for_height(height)
                    ..=TransactionLocation::max_for_height(height),
                Some(BLOCK_TRANSACTIONS_READ_AHEAD_BYTES),
            )
            .map(|row| row.map(|(_, raw): (TransactionLocation, RawBytes)| raw))
            .collect();
        let transactions = match transactions {
            Ok(transactions) => transactions,
            // See `Self::raw_transaction_at`.
            Err(error) => {
                self.static_file_tip_after_failed_read(error);
                return self
                    .rescanned_static_file_block_transactions(height)
                    .unwrap_or_default();
            }
        };

        // The block may have moved while this read ran.
        if self.is_moved_height(height) {
            return self
                .static_file_block_transactions(height)
                .unwrap_or_default();
        }

        transactions
    }

    /// Returns an iterator of all [`Transaction`]s in the provided range
    /// of [`TransactionLocation`]s in finalized state.
    ///
    /// Each item reserves an upper bound on its decoded bytes before decoding and keeps
    /// its charge through its final holder. The iterator ends after its first capacity error.
    pub fn transactions_by_location_range<R>(
        &self,
        range: R,
    ) -> impl Iterator<Item = Result<(TransactionLocation, TransactionHandle), ReadMemoryExhausted>> + '_
    where
        R: RangeBounds<TransactionLocation>,
    {
        let mut transactions = self.raw_transactions_by_location_range(range);
        let mut finished = false;
        std::iter::from_fn(move || {
            if finished {
                return None;
            }
            let (location, raw) = transactions.next()?;
            let transaction = self.decode_transaction(&raw);
            finished = transaction.is_err();
            Some(transaction.map(|transaction| (location, transaction)))
        })
    }

    /// Returns an iterator of all [`Transaction`]s in the provided range like
    /// [`Self::transactions_by_location_range`], without read admission.
    /// Only startup migrations and offline tools may call this.
    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service::finalized_state) fn stored_transactions_by_location_range<R>(
        &self,
        range: R,
    ) -> impl Iterator<Item = (TransactionLocation, Transaction)> + '_
    where
        R: RangeBounds<TransactionLocation>,
    {
        self.raw_transactions_by_location_range(range)
            .map(|(location, raw)| (location, Transaction::from_bytes(raw.raw_bytes())))
    }

    /// Returns an iterator of all raw [`Transaction`]s in the provided range
    /// of [`TransactionLocation`]s in finalized state, from `tx_by_loc` and
    /// static files merged in location order.
    ///
    /// On a secondary, a `tx_by_loc` read can fail after the primary moved the
    /// blocks it was reading, see [`Self::static_file_tip_after_failed_read`].
    /// The iterator then continues after the last row it returned, with static
    /// files up to their own tip, instead of panicking. It does that again for
    /// each later failure if the static files grew in between.
    pub fn raw_transactions_by_location_range<R>(
        &self,
        range: R,
    ) -> impl Iterator<Item = (TransactionLocation, RawBytes)> + '_
    where
        R: RangeBounds<TransactionLocation>,
    {
        self.try_raw_transactions_by_location_range(range)
            .map(|row| row.unwrap_or_else(|error| panic!("{error}")))
    }

    /// Returns the same iterator as [`Self::raw_transactions_by_location_range`], but with an error
    /// where that one panics. The iterator ends after its first error.
    pub(in crate::service::finalized_state) fn try_raw_transactions_by_location_range<R>(
        &self,
        range: R,
    ) -> impl Iterator<Item = Result<(TransactionLocation, RawBytes), StoredTransactionsError>> + '_
    where
        R: RangeBounds<TransactionLocation>,
    {
        let (start, end) = (range.start_bound().cloned(), range.end_bound().cloned());
        let mut rows = self.raw_transactions_in_bounds(start, end, None);
        let mut last = None;
        // The static file tip the last failed read resumed from. A long scan
        // on a secondary can outlast more than one move, so each failure may
        // resume once the static files have grown past that tip.
        let mut resumed_from: Option<Option<Height>> = None;
        let mut finished = false;
        std::iter::from_fn(move || loop {
            if finished {
                return None;
            }
            let error = match rows.next()? {
                Ok(row) => {
                    last = Some(row.0);
                    return Some(Ok(row));
                }
                Err(error) => error,
            };
            if let StoredTransactionsError::Database(error) = &error {
                if self.db.is_read_only_secondary() {
                    let static_tip = self.static_file_tip_after_failed_read(error.clone());
                    if resumed_from.is_none_or(|previous| static_tip > previous) {
                        resumed_from = Some(static_tip);
                        let start = last.map_or(start, Bound::Excluded);
                        rows = self.raw_transactions_in_bounds(start, end, static_tip);
                        continue;
                    }
                }
            }
            finished = true;
            return Some(Err(error));
        })
    }

    /// Returns the raw transactions between `start` and `end`, from `tx_by_loc`
    /// and static files merged in location order, or the first read error. With
    /// `static_tip`, blocks up to it only come from static
    /// files, read up to their own tip.
    #[allow(clippy::unwrap_in_result)]
    fn raw_transactions_in_bounds(
        &self,
        start: Bound<TransactionLocation>,
        end: Bound<TransactionLocation>,
        static_tip: Option<Height>,
    ) -> impl Iterator<Item = Result<(TransactionLocation, RawBytes), StoredTransactionsError>> + '_
    {
        let bounds = (start, end);
        let row_start = match (static_tip, start) {
            (Some(tip), Bound::Included(location) | Bound::Excluded(location))
                if location > TransactionLocation::max_for_height(tip) =>
            {
                start
            }
            (Some(tip), _) => Bound::Excluded(TransactionLocation::max_for_height(tip)),
            (None, _) => start,
        };

        // RocksDB iterators read a snapshot taken when they are created. Creating
        // it before listing static file ranges means a concurrent move can only
        // add a block to both sides, never remove it from both.
        let tx_by_loc = self.db.cf_handle("tx_by_loc").unwrap();
        let rows = self
            .db
            .zs_try_forward_range_iter(tx_by_loc, (row_start, end), None);

        let start = match start {
            Bound::Included(location) | Bound::Excluded(location) => location.height,
            Bound::Unbounded => Height(0),
        };
        let end = match end {
            Bound::Included(location) | Bound::Excluded(location) => location.height,
            Bound::Unbounded => Height::MAX,
        };
        // Read after the snapshot, so rows the snapshot still holds for heights
        // moved since then are dropped too, and static files supply them.
        let moved_through = static_tip.max(self.static_file_transactions_tip());
        let static_ranges = match static_tip {
            Some(_) => self.rescanned_static_file_ranges_within(start..=end),
            None => self.static_file_ranges_within(start..=end),
        };
        let static_rows = static_ranges
            .into_iter()
            .flat_map(|heights| (heights.start().0..=heights.end().0).map(Height))
            .flat_map(move |height| {
                // An error is at the start of the block, so it comes after the blocks before it.
                let (transactions, error) =
                    match self.try_static_file_block_transactions(height, static_tip.is_some()) {
                        Ok(transactions) => (transactions.unwrap_or_default(), None),
                        Err(error) => (Vec::new(), Some(error)),
                    };
                transactions
                    .into_iter()
                    .enumerate()
                    .map(move |(index, raw)| (TransactionLocation::from_usize(height, index), raw))
                    .filter(move |(location, _)| bounds.contains(location))
                    .map(|(location, raw)| (location, Ok(raw)))
                    .chain(
                        error
                            .map(|error| (TransactionLocation::min_for_height(height), Err(error))),
                    )
            });

        // Moved heights only read static files, see `Self::is_moved_height`.
        let rows = rows.filter(move |row| match row {
            Ok((location, _)) => {
                location.height == Height(0)
                    || moved_through.is_none_or(|tip| location.height > tip)
            }
            Err(_) => true,
        });
        // A `tx_by_loc` error sorts first, so it ends the merge as soon as it is read.
        rows.merge_join_by(static_rows, |row, static_row| match row {
            Ok(row) => row.0.cmp(&static_row.0),
            Err(_) => std::cmp::Ordering::Less,
        })
        .map(|rows| match rows {
            EitherOrBoth::Left(row) => row.map_err(StoredTransactionsError::Database),
            EitherOrBoth::Right((location, raw)) | EitherOrBoth::Both(_, (location, raw)) => raw
                .map(|raw| (location, raw))
                .map_err(StoredTransactionsError::StaticFile),
        })
    }

    /// Returns `true` if raw transaction bytes exist in the half-open height range
    /// `[from, until)`.
    pub(in super::super) fn raw_transactions_exist_in_range(
        &self,
        from: Height,
        until: Height,
    ) -> bool {
        if from >= until {
            return false;
        }

        self.raw_transactions_by_location_range(
            TransactionLocation::min_for_height(from)..TransactionLocation::min_for_height(until),
        )
        .next()
        .is_some()
    }

    /// Returns the [`TransactionLocation`] for [`transaction::Hash`],
    /// if it exists in the finalized chain.
    #[allow(clippy::unwrap_in_result)]
    pub fn transaction_location(&self, hash: transaction::Hash) -> Option<TransactionLocation> {
        let tx_loc_by_hash = self.db.cf_handle("tx_loc_by_hash").unwrap();
        self.db.zs_get(&tx_loc_by_hash, &hash)
    }

    /// Returns the [`transaction::Hash`] for [`TransactionLocation`],
    /// if it exists in the finalized chain.
    #[allow(clippy::unwrap_in_result)]
    #[allow(dead_code)]
    pub fn transaction_hash(&self, location: TransactionLocation) -> Option<transaction::Hash> {
        let hash_by_tx_loc = self.db.cf_handle("hash_by_tx_loc").unwrap();
        self.db.zs_get(&hash_by_tx_loc, &location)
    }

    /// Returns whether the finalized chain has a transaction at `location`, even if its body was
    /// pruned, or a database error instead of panicking.
    #[allow(clippy::unwrap_in_result)]
    pub(in crate::service::finalized_state) fn try_contains_transaction_hash(
        &self,
        location: TransactionLocation,
    ) -> Result<bool, rocksdb::Error> {
        let hash_by_tx_loc = self.db.cf_handle("hash_by_tx_loc").unwrap();
        self.db.zs_try_contains(&hash_by_tx_loc, &location)
    }

    /// Returns the [`transaction::Hash`] of the transaction that spent or revealed the given
    /// [`transparent::OutPoint`] or nullifier, if it is spent or revealed in the finalized state.
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`](crate::TransparentIndexesUnavailable) for a
    /// [`Spend::OutPoint`] if this database skips transparent indexes, even if a stale spender
    /// entry exists. Nullifier lookups are always answered.
    #[cfg(feature = "indexer")]
    pub fn spending_transaction_hash(
        &self,
        spend: &Spend,
    ) -> Result<Option<transaction::Hash>, crate::TransparentIndexesUnavailable> {
        let tx_loc = match spend {
            Spend::OutPoint(outpoint) => self.spending_tx_loc(outpoint)?,
            Spend::Sprout(nullifier) => self.sprout_revealing_tx_loc(nullifier),
            Spend::Sapling(nullifier) => self.sapling_revealing_tx_loc(nullifier),
            Spend::Orchard(nullifier) => self.orchard_revealing_tx_loc(nullifier),
            Spend::Ironwood(nullifier) => self.ironwood_revealing_tx_loc(nullifier),
        };

        Ok(tx_loc.and_then(|tx_loc| self.transaction_hash(tx_loc)))
    }

    /// Returns the [`transaction::Hash`]es in the block with `hash_or_height`,
    /// if it exists in this chain.
    ///
    /// Hashes are returned in block order.
    ///
    /// Returns `None` if the block is not found.
    #[allow(clippy::unwrap_in_result)]
    pub fn transaction_hashes_for_block(
        &self,
        hash_or_height: HashOrHeight,
    ) -> Option<Arc<[transaction::Hash]>> {
        // Block
        let height = hash_or_height.height_or_else(|hash| self.height(hash))?;
        if !self.contains_body_at_height(height) {
            return None;
        }

        // Transaction hashes
        let hash_by_tx_loc = self.db.cf_handle("hash_by_tx_loc").unwrap();

        // Manually fetch the entire block's transaction hashes
        let mut transaction_hashes = Vec::new();

        for tx_index in 0..=Transaction::max_allocation() {
            let tx_loc = TransactionLocation::from_u64(height, tx_index);

            if let Some(tx_hash) = self.db.zs_get(&hash_by_tx_loc, &tx_loc) {
                transaction_hashes.push(tx_hash);
            } else {
                break;
            }
        }

        Some(transaction_hashes.into())
    }

    // Pruning methods

    /// Returns the next block height managed by online pruning, if the database is
    /// in pruned storage mode.
    ///
    /// Raw transactions in non-genesis blocks below this height may have been
    /// pruned. When pruning is first enabled on an existing archive database,
    /// regular online pruning may advance this marker before older archive raw
    /// transactions are deleted. Checkpoint sync drains that archive backlog in
    /// bounded chunks before it skips raw transaction writes before its retention
    /// start.
    /// Returns `None` if the database has never pruned any data (it is
    /// effectively an archive database).
    pub fn lowest_retained_height(&self) -> Option<Height> {
        self.db.lowest_retained_height()
    }

    /// Subscribe to the durable body floor before commit callers publish their new tip.
    pub(crate) fn subscribe_retained_block_height(&self) -> tokio::sync::watch::Receiver<Height> {
        self.db.subscribe_retained_block_height()
    }

    /// Returns `true` if the database has pruned historical data, and therefore
    /// cannot be reopened in [`StorageMode::Archive`](crate::StorageMode::Archive).
    pub fn is_pruned(&self) -> bool {
        self.lowest_retained_height().is_some()
    }

    /// Returns `true` if this node's block data is subject to pruning: either
    /// pruned storage mode is configured, or the database has already pruned
    /// historical data.
    ///
    /// This is what `getblockchaininfo.pruned` reports, matching `zcashd`, which
    /// returns its prune-mode setting rather than whether any block has actually
    /// been deleted yet:
    /// <https://github.com/zcash/zcash/blob/v6.3.0/src/rpc/blockchain.cpp>
    ///
    /// ```text
    /// obj.pushKV("pruned", fPruneMode);
    /// ```
    ///
    /// A node configured with
    /// [`StorageMode::Pruned`](crate::StorageMode::Pruned) prunes nothing until
    /// its tip rises above the retention window, but it is still a pruned node,
    /// and clients must not assume it can serve arbitrary historical blocks.
    ///
    /// Use [`is_pruned`](Self::is_pruned) instead for the one-way on-disk state
    /// that decides whether a database may be reopened in archive mode.
    pub fn prunes_historical_data(&self) -> bool {
        self.config().pruning_config().is_some() || self.is_pruned()
    }

    /// Returns the lowest height at and above which every block body is
    /// retained, or `None` if this node does not prune.
    ///
    /// A pruning node that has not deleted anything yet still retains every
    /// body, so this is [`Height::MIN`] until the first prune. The genesis
    /// block is never pruned, so its body is available even when this returns a
    /// higher height.
    ///
    /// This is what `getblockchaininfo.pruneheight` reports. `zcashd` emits that
    /// field only when `pruned` is true, and reports the lowest height whose
    /// full block it still stores:
    /// <https://github.com/zcash/zcash/blob/v6.3.0/src/rpc/blockchain.cpp>
    pub fn prune_height(&self) -> Option<Height> {
        self.prunes_historical_data()
            .then(|| self.lowest_retained_height().unwrap_or(Height::MIN))
    }

    // Verified-commitment-trees fast-sync methods

    /// Returns the checkpoint handoff height `H` of a verified-commitment-trees fast-synced
    /// database: the upper (exclusive) bound of the band `[U, H)` in which per-height
    /// note-commitment trees are absent. `U` is [`vct_upgrade_height`](Self::vct_upgrade_height).
    ///
    /// The fast path skips per-height trees only below the handoff; at and above `H`, semantic sync
    /// writes them again. (Trees below the upgrade height `U` are also present — written before this
    /// binary ran.) Returns `None` if the database was synced normally (per-height trees for every
    /// height below the tip). Use [`vct_tree_absent`](Self::vct_tree_absent) to test a single
    /// height rather than comparing against this bound directly.
    pub fn vct_synced_below(&self) -> Option<Height> {
        let vct_sync_metadata = self.db.cf_handle(VCT_SYNC_METADATA)?;
        self.db.zs_get(&vct_sync_metadata, &())
    }

    /// Returns `true` if the database was built by the verified-commitment-trees
    /// path, and therefore lacks per-height note-commitment trees below the
    /// handoff height. The missing history is surfaced at the RPC boundary (§9);
    /// it does not prevent reopening in any storage mode.
    pub fn is_vct_synced(&self) -> bool {
        self.vct_synced_below().is_some()
    }

    /// Returns the verified-commitment-trees upgrade height `U`: the lowest height this binary
    /// committed, equal to the lowest height in the `commitment_roots_by_height` serving index.
    ///
    /// Written once on the first committed block and never moved (see
    /// [`VCT_UPGRADE_METADATA`]). Heights
    /// below `U` predate this binary, so they hold per-height trees but no index entry; heights at
    /// or above `U` hold an index entry. Returns `None` for a database written before this marker
    /// existed (a pre-index archive database), where every height is served from the trees.
    pub fn vct_upgrade_height(&self) -> Option<Height> {
        let vct_upgrade_metadata = self.db.cf_handle(VCT_UPGRADE_METADATA)?;
        self.db.zs_get(&vct_upgrade_metadata, &())
    }

    /// Returns `true` if the per-height note-commitment tree at `height` was never written because
    /// this is a vct-synced database, i.e. `height` falls in the absent band `[U, H)`.
    ///
    /// `U` is the upgrade height ([`vct_upgrade_height`](Self::vct_upgrade_height)) and `H` is the
    /// checkpoint handoff ([`vct_synced_below`](Self::vct_synced_below)). The fast path skips
    /// per-height trees only at and after the upgrade and only below the checkpoint: heights below
    /// `U` keep their pre-upgrade trees, and heights at or above `H` get trees again from semantic
    /// sync. Returns `false` for a normally-synced database (`H` is `None`). When `H` is set, `U`
    /// is too (both are written by the commit path), but `U` defaults to genesis if ever absent,
    /// which preserves the original "absent below `H`" behaviour.
    pub fn vct_tree_absent(&self, height: Height) -> bool {
        let Some(handoff) = self.vct_synced_below() else {
            return false;
        };
        let upgrade = self.vct_upgrade_height().unwrap_or(Height(0));
        upgrade <= height && height < handoff
    }

    /// Returns the half-open range of block heights `[from, until)` whose raw
    /// transaction data should be pruned when committing a block at `new_tip`,
    /// given the configured `retention` window. Returns `None` if there is
    /// nothing to prune in this commit.
    ///
    /// The genesis block (height 0) is never pruned. Regular online pruning
    /// starts at the current retention boundary rather than draining all
    /// historical raw transactions from height 1. Checkpoint-sync archive backlog
    /// draining is handled by [`Self::checkpoint_raw_transaction_prune_range`].
    /// Per-commit work is still bounded by [`MAX_PRUNE_HEIGHTS_PER_COMMIT`].
    ///
    /// # Correctness
    ///
    /// `retention` is always at least
    /// [`MIN_PRUNING_RETENTION`](crate::constants::MIN_PRUNING_RETENTION), which is strictly
    /// greater than [`MAX_BLOCK_REORG_HEIGHT`](crate::MAX_BLOCK_REORG_HEIGHT).
    /// Since the returned range only ever covers heights at or below
    /// `new_tip - retention`, pruning can never delete data that a reorg or
    /// rollback could read.
    pub(in super::super) fn prune_height_range(
        new_tip: Height,
        retention: u32,
        lowest_retained: Option<Height>,
    ) -> Option<(Height, Height)> {
        let lowest_retained = lowest_retained.map(|height| height.0);
        let (from, until) = prune_height_range_inner(new_tip.0, retention, lowest_retained)?;
        Some((Height(from), Height(until)))
    }

    /// Returns a bounded raw transaction prune range for checkpoint sync after
    /// pruning is enabled on an archive database before the checkpoint retention
    /// start.
    ///
    /// Checkpoint sync can skip raw transaction writes before the start, but a
    /// single pruning marker cannot represent skipped heights above still-retained
    /// archive data. While the caller's cached archive-backlog flag is set,
    /// checkpoint commits keep raw transaction bytes and drain the backlog in
    /// bounded chunks.
    pub(in super::super) fn checkpoint_raw_transaction_prune_range(
        &self,
        skipped_until: Height,
    ) -> Option<(Height, Height)> {
        let prune_from = self.lowest_retained_height().unwrap_or(Height(1));

        if prune_from >= skipped_until {
            return None;
        }

        let prune_until = Height(
            prune_from
                .0
                .saturating_add(MAX_PRUNE_HEIGHTS_PER_COMMIT)
                .min(skipped_until.0),
        );

        Some((prune_from, prune_until))
    }

    // Write block methods

    /// Prepare `finalized`, then delegate its only durable batch to `commit`.
    ///
    /// Uses:
    /// - `history_tree`: the current tip's history tree
    /// - `network`: the configured network
    /// - `source`: the source of the block in log messages
    ///
    /// # Errors
    ///
    /// - Propagates any errors from writing to the DB
    /// - Propagates any errors from computing the block's chain value balance change or
    ///   from applying the change to the chain value balance
    #[allow(clippy::unwrap_in_result)]
    #[allow(clippy::too_many_arguments)]
    pub(in super::super) fn write_block_with<C>(
        &mut self,
        finalized: FinalizedBlock,
        prev_note_commitment_trees: Option<NoteCommitmentTrees>,
        network: &Network,
        source: &str,
        retention: RetentionPlan,
        vct_data: VctWriteData,
        commit: C,
    ) -> Result<block::Hash, CommitCheckpointVerifiedError>
    where
        C: FnOnce(&mut Self, DiskWriteBatch) -> Result<(), CommitCheckpointVerifiedError>,
    {
        let tx_hash_indexes: HashMap<transaction::Hash, usize> = finalized
            .transaction_hashes
            .iter()
            .enumerate()
            .map(|(index, hash)| (*hash, index))
            .collect();

        // Get a list of the new UTXOs in the format we need for database updates.
        //
        // TODO: index new_outputs by TransactionLocation,
        //       simplify the spent_utxos location lookup code,
        //       and remove the extra new_outputs_by_out_loc argument
        let new_outputs_by_out_loc: BTreeMap<OutputLocation, transparent::Utxo> = finalized
            .new_outputs
            .iter()
            .map(|(outpoint, ordered_utxo)| {
                (
                    lookup_out_loc(finalized.height, outpoint, &tx_hash_indexes),
                    ordered_utxo.utxo.clone(),
                )
            })
            .collect();

        // Get the spent UTXOs before deleting any from the database. Contextual validation
        // already resolved them for contextually verified blocks; checkpoint-verified blocks
        // read them here.
        let outpoints: Vec<transparent::OutPoint> = finalized
            .block
            .view()
            .transactions()
            .flat_map(|tx| tx.spent_outpoints())
            .collect();

        // Serialize the raw transaction bytes for `tx_by_loc` concurrently with the
        // spent-UTXO reads. Serialization is CPU-bound while the reads wait on disk,
        // so overlapping them keeps the raw-tx serialization off the committer's
        // serial critical path. The bytes are handed to `prepare_block_batch`; if
        // `None` it serializes inline (e.g. the semantic path).
        let store_raw_txs = retention.stores_raw_transactions();
        let db: &ZakuraDb = self;
        let (spent_utxos, precomputed_raw_txs): (
            Vec<(transparent::OutPoint, OutputLocation, transparent::Utxo)>,
            Option<Vec<RawBytes>>,
        ) = rayon::join(
            || {
                if let Some(spent_outputs) = &finalized.spent_outputs {
                    outpoints
                        .into_iter()
                        .map(|outpoint| resolved_spent_utxo(outpoint, spent_outputs))
                        .collect()
                } else if outpoints.len() >= super::PARALLEL_BLOCK_READ_THRESHOLD {
                    use rayon::prelude::*;
                    outpoints
                        .into_par_iter()
                        .map(|outpoint| {
                            read_spent_utxo(
                                db,
                                finalized.height,
                                outpoint,
                                &tx_hash_indexes,
                                &finalized.new_outputs,
                            )
                        })
                        .collect()
                } else {
                    outpoints
                        .into_iter()
                        .map(|outpoint| {
                            read_spent_utxo(
                                db,
                                finalized.height,
                                outpoint,
                                &tx_hash_indexes,
                                &finalized.new_outputs,
                            )
                        })
                        .collect()
                }
            },
            || {
                if store_raw_txs {
                    use rayon::prelude::*;
                    Some(
                        finalized
                            .block
                            .view()
                            .parallel_transactions()
                            .map(|transaction| RawBytes::new_raw_bytes(transaction.as_bytes()))
                            .collect(),
                    )
                } else {
                    None
                }
            },
        );

        let spent_utxos_by_outpoint: HashMap<transparent::OutPoint, transparent::Utxo> =
            spent_utxos
                .iter()
                .map(|(outpoint, _output_loc, utxo)| (*outpoint, utxo.clone()))
                .collect();

        // Contextual validation already checked that each input spends a coin of its own
        // kind. Checkpoint-verified blocks skip that validation, so check it here, before
        // anything is written: the PQ key index writes below rely on it.
        if finalized.spent_outputs.is_none() {
            for transaction in finalized.block.view().transactions() {
                let spends = transaction
                    .inputs()
                    .iter()
                    .filter_map(transparent::Input::outpoint)
                    .map(|outpoint| (outpoint, false))
                    .chain(
                        transaction
                            .pq_inputs()
                            .iter()
                            .map(|input| (input.outpoint, true)),
                    );
                for (outpoint, pq_input) in spends {
                    let spent_is_pq = spent_utxos_by_outpoint
                        .get(&outpoint)
                        .expect("every spent outpoint was read above")
                        .is_pq();
                    if spent_is_pq != pq_input {
                        return Err(ValidateContextError::TransparentSpendKindMismatch {
                            outpoint,
                            pq_input,
                        }
                        .into());
                    }
                }
            }
        }

        // TODO: Add `OutputLocation`s to the values in `spent_utxos_by_outpoint` to avoid creating a second hashmap with the same keys
        #[cfg(feature = "indexer")]
        let out_loc_by_outpoint: HashMap<transparent::OutPoint, OutputLocation> = spent_utxos
            .iter()
            .map(|(outpoint, out_loc, _utxo)| (*outpoint, *out_loc))
            .collect();
        let spent_utxos_by_out_loc: BTreeMap<OutputLocation, transparent::Utxo> = spent_utxos
            .into_iter()
            .map(|(_outpoint, out_loc, utxo)| (out_loc, utxo))
            .collect();

        // Pruned checkpoint sync stops optional index writes in place. A durable marker
        // keeps them disabled after configuration changes or rollback.
        let skip_transparent_indexes = self.skips_transparent_indexes();

        // Get the current address balances, before the transactions in this block

        // Like the spent-UTXO reads above, the per-address balance lookups are
        // cache-served but serial. Fan them across the rayon pool once a block
        // touches enough addresses to amortize the fork-join cost.
        fn read_addr_locs<T: Send, F: Fn(&transparent::Address) -> Option<T> + Sync>(
            changed_addresses: HashSet<transparent::Address>,
            f: F,
        ) -> HashMap<transparent::Address, T> {
            if changed_addresses.len() >= super::PARALLEL_BLOCK_READ_THRESHOLD {
                use rayon::prelude::*;
                changed_addresses
                    .into_iter()
                    .collect::<Vec<_>>()
                    .into_par_iter()
                    .filter_map(|address| Some((address, f(&address)?)))
                    .collect()
            } else {
                changed_addresses
                    .into_iter()
                    .filter_map(|address| Some((address, f(&address)?)))
                    .collect()
            }
        }

        // # Performance
        //
        // It's better to update entries in RocksDB with insertions over merge operations when there is no risk that
        // insertions may overwrite values that are updated concurrently in database format upgrades as inserted values
        // are quicker to read and require less background compaction.
        //
        // Reading entries that have been updated with merge ops often requires reading the latest fully-merged value,
        // reading all of the pending merge operands (potentially hundreds), and applying pending merge operands to the
        // fully-merged value such that it's much faster to read entries that have been updated with insertions than it
        // is to read entries that have been updated with merge operations.
        //
        // A database without transparent indexes reads and writes no address balances.
        let address_balances: AddressBalanceLocationUpdates = if skip_transparent_indexes {
            AddressBalanceLocationUpdates::Insert(HashMap::new())
        } else {
            // Get the transparent addresses with changed balances/UTXOs
            let changed_addresses: HashSet<transparent::Address> = spent_utxos_by_out_loc
                .values()
                .chain(
                    finalized
                        .new_outputs
                        .values()
                        .map(|ordered_utxo| &ordered_utxo.utxo),
                )
                .filter_map(|utxo| utxo.output.address(network))
                .unique()
                .collect();

            if self.finished_format_upgrades() {
                AddressBalanceLocationUpdates::Insert(read_addr_locs(changed_addresses, |addr| {
                    self.address_balance_location(addr)
                }))
            } else {
                AddressBalanceLocationUpdates::Merge(read_addr_locs(changed_addresses, |addr| {
                    Some(self.address_balance_location(addr)?.into_new_change())
                }))
            }
        };

        let mut batch = DiskWriteBatch::new();

        // In case of errors, propagate and do not write the batch.
        batch.prepare_block_batch(
            self,
            network,
            &finalized,
            new_outputs_by_out_loc,
            spent_utxos_by_outpoint,
            spent_utxos_by_out_loc,
            #[cfg(feature = "indexer")]
            out_loc_by_outpoint,
            address_balances,
            skip_transparent_indexes,
            self.finalized_value_pool(),
            prev_note_commitment_trees,
            store_raw_txs,
            precomputed_raw_txs,
            vct_data,
        )?;

        // The first block committed without transparent indexes durably marks the database, in
        // the same atomic batch. This happens before any raw transaction pruning can start,
        // because pruning only runs in later commits or later in this batch.
        if skip_transparent_indexes && self.transparent_indexes_skipped_from().is_none() {
            batch.prepare_transparent_indexes_skipped_marker_batch(self, finalized.height);
        }

        // The first block whose Sprout note commitments this build left out of the Sprout tree
        // durably marks the database, in the same atomic batch.
        if !super::shielded::MAINTAINS_SPROUT_TREE
            && self.sprout_tree_skipped_from().is_none()
            && finalized.block.sprout_note_commitments().next().is_some()
        {
            batch.prepare_sprout_tree_skipped_marker_batch(self, finalized.height);
        }

        // In pruned storage mode, delete raw transaction history that has fallen
        // outside the retention window, and/or advance the pruning marker. This
        // goes in the same atomic batch as the tip advance, so pruning and the
        // tip advance are always consistent, and it reuses the single-writer
        // block commit path. In archive mode the plan is always `Store`, so this
        // is a no-op.
        retention.prepare_prune(&mut batch, self, &finalized);

        // Track batch commit latency for observability
        let batch_start = std::time::Instant::now();
        commit(self, batch)?;
        metrics::histogram!("zakura.state.rocksdb.batch_commit.duration_seconds")
            .record(batch_start.elapsed().as_secs_f64());

        tracing::trace!(?source, "committed block from");

        Ok(finalized.hash)
    }

    /// Writes the given batch to the database.
    pub fn write_batch(&self, batch: DiskWriteBatch) -> Result<(), rocksdb::Error> {
        self.db.write(batch)
    }

    /// Flushes pending writes to SST files.
    pub fn flush(&self) -> Result<(), rocksdb::Error> {
        self.db.flush()
    }

    /// Compact raw transaction data in the half-open height range
    /// `[prune_from, prune_until_strictly_before)`.
    pub fn compact_raw_transaction_range(
        &self,
        prune_from: Height,
        prune_until_strictly_before: Height,
    ) {
        let tx_by_loc = self.db.cf_handle("tx_by_loc").unwrap();
        let range_start = TransactionLocation::min_for_height(prune_from);
        let range_end = TransactionLocation::min_for_height(prune_until_strictly_before);

        self.db.zs_compact_range(&tx_by_loc, range_start, range_end);
    }
}

/// Convert an in-memory length to a memory charge.
fn byte_count(length: usize) -> u64 {
    u64::try_from(length).unwrap_or(u64::MAX)
}

/// The memory one decoded header retains: headers have no heap-backed fields.
fn header_bytes() -> u64 {
    byte_count(std::mem::size_of::<block::Header>())
}

/// Read a spent transparent UTXO and its output location before deleting it from the database.
///
/// Some UTXOs are created and spent in the same block, so they are in
/// `tx_hash_indexes` and `new_outputs` rather than the database.
fn read_spent_utxo(
    db: &ZakuraDb,
    height: Height,
    outpoint: transparent::OutPoint,
    tx_hash_indexes: &HashMap<transaction::Hash, usize>,
    new_outputs: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) -> (transparent::OutPoint, OutputLocation, transparent::Utxo) {
    let db_out_loc = db.output_location(&outpoint);
    let out_loc = db_out_loc.unwrap_or_else(|| lookup_out_loc(height, &outpoint, tx_hash_indexes));
    let utxo = db_out_loc
        .and_then(|loc| db.utxo_by_location(loc))
        .map(|ordered_utxo| ordered_utxo.utxo)
        .or_else(|| {
            new_outputs
                .get(&outpoint)
                .map(|ordered_utxo| ordered_utxo.utxo.clone())
        })
        .expect("already checked UTXO was in state or block");

    (outpoint, out_loc, utxo)
}

/// Returns a spent transparent UTXO and its output location from the UTXOs that contextual
/// validation resolved, without reading the database.
///
/// The output location comes from the height and transaction index recorded in the
/// [`transparent::OrderedUtxo`], so this works for UTXOs created in earlier blocks and in this
/// block.
fn resolved_spent_utxo(
    outpoint: transparent::OutPoint,
    spent_outputs: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) -> (transparent::OutPoint, OutputLocation, transparent::Utxo) {
    let ordered_utxo = spent_outputs.get(&outpoint).expect(
        "contextual validation resolves the UTXO spent by every transparent input in the block",
    );
    let tx_loc =
        TransactionLocation::from_usize(ordered_utxo.utxo.height, ordered_utxo.tx_index_in_block);

    (
        outpoint,
        OutputLocation::from_outpoint(tx_loc, &outpoint),
        ordered_utxo.utxo.clone(),
    )
}

/// Lookup the output location for an outpoint.
///
/// `tx_hash_indexes` must contain `outpoint.hash` and that transaction's index in its block.
fn lookup_out_loc(
    height: Height,
    outpoint: &transparent::OutPoint,
    tx_hash_indexes: &HashMap<transaction::Hash, usize>,
) -> OutputLocation {
    let tx_index = tx_hash_indexes
        .get(&outpoint.hash)
        .expect("already checked UTXO was in state or block");

    let tx_loc = TransactionLocation::from_usize(height, *tx_index);

    OutputLocation::from_outpoint(tx_loc, outpoint)
}

/// Computes the half-open range of block heights `[from, until)` to prune when a
/// block is committed at `new_tip`, given the `retention` window and the
/// `lowest_retained` pruning progress marker (`None` if nothing has been pruned
/// yet). Returns `None` if there is nothing to prune.
///
/// See [`ZakuraDb::prune_height_range`] for the correctness invariant.
fn prune_height_range_inner(
    new_tip: u32,
    retention: u32,
    lowest_retained: Option<u32>,
) -> Option<(u32, u32)> {
    // Highest height eligible for pruning: keep `retention` blocks below the tip.
    let max_prunable = new_tip.checked_sub(retention)?;

    // Never prune the genesis block (height 0); it is special-cased throughout.
    if max_prunable == 0 {
        return None;
    }

    // Resume pruning from the existing progress marker. If pruning is first enabled
    // on an existing archive database, leave older history intact and start at the
    // current retention boundary.
    let prune_from = lowest_retained.unwrap_or(max_prunable);
    if prune_from > max_prunable {
        // Nothing new to prune yet.
        return None;
    }

    // Bound the per-commit work when draining a backlog. `prune_until` is the
    // exclusive upper bound on the pruned heights.
    let prune_until = (max_prunable + 1).min(prune_from + MAX_PRUNE_HEIGHTS_PER_COMMIT);

    Some((prune_from, prune_until))
}

/// Returns true when pruning progress should be logged for operators.
fn should_log_prune_progress(
    already_pruned: bool,
    new_tip: Height,
    prune_from: Height,
    prune_until: Height,
) -> bool {
    !already_pruned
        || prune_until.0 - prune_from.0 >= MAX_PRUNE_HEIGHTS_PER_COMMIT
        || new_tip.0 % MAX_PRUNE_HEIGHTS_PER_COMMIT == 0
}

/// The resolved raw-transaction retention decision for committing one finalized
/// block.
///
/// [`FinalizedState::retention_plan`](super::super::FinalizedState::retention_plan) computes this
/// decision once per block.
/// [`ZakuraDb::write_block_with`] applies the decision without re-derivation.
///
/// Archive mode uses only [`RetentionPlan::Store`].
/// Pruned storage mode can produce the other variants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum RetentionPlan {
    /// Store this block's raw transactions and prune nothing in this commit.
    ///
    /// Archive mode, or pruned mode with nothing due, or with only blocks due that a recovery
    /// tree still needs.
    Store,

    /// Store this block's raw transactions, and delete the half-open raw
    /// transaction height range `[from, until)` that has aged out of the
    /// retention window (ordinary online pruning near the tip).
    Prune { from: Height, until: Height },

    /// Drain a bounded chunk `[from, until)` of pre-existing archive raw
    /// transaction backlog while checkpoint sync is before the retention start.
    ///
    /// `final_chunk` is set on the last chunk, which reaches the checkpoint skip
    /// boundary: this block's own raw transactions are skipped and the
    /// archive-backlog flag is cleared after the commit succeeds.
    DrainBacklog {
        from: Height,
        until: Height,
        final_chunk: bool,
    },

    /// Store this block's raw transactions and prune nothing in this commit, because a
    /// recovery tree still needs some of the archive backlog that starts at `from`.
    ///
    /// Sets the pruning marker to `from` if there is none. Ordinary pruning continues from the
    /// marker, so the backlog is also drained if checkpoint sync reaches the retention start first.
    PostponeDrain { from: Height },

    /// Skip this checkpoint block's raw transactions (it is before the retention
    /// start with no archive backlog left to drain).
    ///
    /// Advances the pruning marker to `lowest_retained` when `write_marker` is
    /// set (i.e. the marker is not already at or ahead of it).
    Skip {
        lowest_retained: Height,
        write_marker: bool,
    },
}

impl RetentionPlan {
    /// Returns `true` when this block's raw transaction bytes should be written
    /// to `tx_by_loc`.
    pub(in super::super) fn stores_raw_transactions(self) -> bool {
        match self {
            RetentionPlan::Store
            | RetentionPlan::Prune { .. }
            | RetentionPlan::PostponeDrain { .. } => true,
            RetentionPlan::DrainBacklog { final_chunk, .. } => !final_chunk,
            RetentionPlan::Skip { .. } => false,
        }
    }

    /// Returns `true` when the archive-backlog flag should be cleared after the
    /// commit succeeds, because the backlog has been fully drained.
    pub(in super::super) fn clears_archive_backlog(self) -> bool {
        matches!(
            self,
            RetentionPlan::DrainBacklog {
                final_chunk: true,
                ..
            }
        )
    }

    /// Adds this plan's raw transaction deletes and/or pruning marker to `batch`,
    /// and logs pruning progress for operators.
    ///
    /// The block header and transaction data must already have been added to
    /// `batch` (using [`Self::stores_raw_transactions`] to decide whether raw
    /// transactions were written), so that pruning and the tip advance commit
    /// together in one atomic batch.
    pub(in super::super) fn prepare_prune(
        self,
        batch: &mut DiskWriteBatch,
        zakura_db: &ZakuraDb,
        finalized: &FinalizedBlock,
    ) {
        let already_pruned = zakura_db.lowest_retained_height().is_some();
        let retention = zakura_db
            .config()
            .pruning_config()
            .map(|pruning| pruning.tx_retention);

        match self {
            RetentionPlan::Store => {}

            RetentionPlan::Prune { from, until } => {
                if should_log_prune_progress(already_pruned, finalized.height, from, until) {
                    tracing::info!(
                        prune_from = ?from,
                        prune_until = ?until,
                        tip = ?finalized.height,
                        ?retention,
                        "pruning raw transaction history outside the retention window",
                    );
                }

                batch.prepare_prune_batch(zakura_db, from, until);
            }

            RetentionPlan::DrainBacklog { from, until, .. } => {
                if should_log_prune_progress(already_pruned, finalized.height, from, until) {
                    tracing::info!(
                        prune_from = ?from,
                        prune_until = ?until,
                        tip = ?finalized.height,
                        ?retention,
                        "pruning archive raw transaction history before checkpoint skipping",
                    );
                }

                batch.prepare_prune_batch(zakura_db, from, until);
            }

            RetentionPlan::PostponeDrain { from } => {
                if !already_pruned {
                    batch.prepare_pruning_marker_batch(zakura_db, from);
                }
            }

            RetentionPlan::Skip {
                lowest_retained,
                write_marker,
            } => {
                if write_marker {
                    batch.prepare_pruning_marker_batch(zakura_db, lowest_retained);
                }

                debug_assert!(
                    ZakuraDb::prune_height_range(
                        finalized.height,
                        retention.expect("skipping raw transactions only happens in pruned mode"),
                        zakura_db.lowest_retained_height().max(Some(lowest_retained)),
                    )
                    .is_none(),
                    "checkpoint raw transaction skipping should keep the pruning marker ahead of online pruning"
                );
            }
        }
    }
}

impl DiskWriteBatch {
    // Write block methods

    /// Prepare a database batch containing `finalized.block`,
    /// and return it (without actually writing anything).
    ///
    /// If this method returns an error, it will be propagated,
    /// and the batch should not be written to the database.
    ///
    /// # Errors
    ///
    /// - Propagates any errors from computing the block's chain value balance change or
    ///   from applying the change to the chain value balance
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_block_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        network: &Network,
        finalized: &FinalizedBlock,
        new_outputs_by_out_loc: BTreeMap<OutputLocation, transparent::Utxo>,
        spent_utxos_by_outpoint: HashMap<transparent::OutPoint, transparent::Utxo>,
        spent_utxos_by_out_loc: BTreeMap<OutputLocation, transparent::Utxo>,
        #[cfg(feature = "indexer")] out_loc_by_outpoint: HashMap<
            transparent::OutPoint,
            OutputLocation,
        >,
        address_balances: AddressBalanceLocationUpdates,
        skip_transparent_indexes: bool,
        value_pool: ValueBalance<NonNegative>,
        prev_note_commitment_trees: Option<NoteCommitmentTrees>,
        store_raw_transactions: bool,
        precomputed_raw_txs: Option<Vec<RawBytes>>,
        vct_data: VctWriteData,
    ) -> Result<(), CommitCheckpointVerifiedError> {
        // Commit block, transaction, and note commitment tree data.
        self.prepare_block_header_and_transaction_data_batch(
            zakura_db,
            finalized,
            store_raw_transactions,
            precomputed_raw_txs,
        )?;
        // The consensus rules are silent on shielded transactions in the genesis block,
        // because there aren't any in the mainnet or testnet genesis blocks.
        // So this means the genesis anchor is the same as the empty anchor,
        // which is already present from height 1 to the first shielded transaction.
        //
        // In Zebra we include the nullifiers and note commitments in the genesis block because it simplifies our code.
        self.prepare_shielded_transaction_batch(zakura_db, finalized);
        self.prepare_trees_batch(zakura_db, finalized, prev_note_commitment_trees, vct_data)?;
        self.prepare_recovery_trees_batch(
            zakura_db,
            finalized.height,
            finalized.hash,
            &finalized.block,
        );

        // # Consensus
        //
        // > A transaction MUST NOT spend an output of the genesis block coinbase transaction.
        // > (There is one such zero-valued output, on each of Testnet and Mainnet.)
        //
        // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
        //
        // So we ignore the genesis UTXO, transparent address index, and value pool updates
        // for the genesis block. This also ignores genesis shielded value pool updates, but there
        // aren't any of those on mainnet or testnet.
        if !finalized.height.is_min() {
            // Commit transaction indexes
            self.prepare_transparent_transaction_batch(
                zakura_db,
                network,
                finalized,
                &new_outputs_by_out_loc,
                &spent_utxos_by_outpoint,
                &spent_utxos_by_out_loc,
                #[cfg(feature = "indexer")]
                &out_loc_by_outpoint,
                address_balances,
                skip_transparent_indexes,
            );
        }

        // Commit UTXOs and value pools
        self.prepare_chain_value_pools_batch(
            zakura_db,
            finalized,
            spent_utxos_by_outpoint,
            value_pool,
        )?;

        // The block has passed contextual validation, so update the metrics
        block_precommit_metrics(&finalized.block, finalized.hash, finalized.height);

        Ok(())
    }

    /// Adds deletes for pruned raw transaction data to this batch, for the
    /// half-open height range `[prune_from, prune_until_strictly_before)`, and
    /// records the new pruning progress marker.
    ///
    /// This prunes only the raw transaction bytes in `tx_by_loc`, which is the
    /// largest historical column family. Everything else is retained, including:
    ///
    /// - consensus-critical state (the UTXO set, nullifiers, anchors, note
    ///   commitment trees, history tree, and value pools), and
    /// - the transaction location indexes `tx_loc_by_hash` and `hash_by_tx_loc`.
    ///
    /// # Correctness
    ///
    /// `tx_loc_by_hash` must be retained even though it is historical lookup data:
    /// spending a UTXO resolves its outpoint to an [`OutputLocation`] via
    /// [`ZakuraDb::transaction_location`], which reads `tx_loc_by_hash`. A UTXO
    /// created in an old block can be spent at any later height, so pruning that
    /// index would break validation of those spends. Only the raw transaction
    /// bytes (needed for historical RPC queries, not for validating future blocks)
    /// are safe to prune.
    ///
    /// The range to prune must satisfy the retention invariant documented on
    /// [`ZakuraDb::prune_height_range`].
    pub fn prepare_prune_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        prune_from: Height,
        prune_until_strictly_before: Height,
    ) {
        let db = &zakura_db.db;

        let tx_by_loc = db.cf_handle("tx_by_loc").unwrap();
        let pruning_metadata = db.cf_handle(PRUNING_METADATA).unwrap();

        // Range-delete the height-keyed raw transaction column family with a
        // single tombstone over the pruned height span, which is cheap for RocksDB
        // to compact (unlike a tombstone per key).
        let range_start = TransactionLocation::min_for_height(prune_from);
        let range_end = TransactionLocation::min_for_height(prune_until_strictly_before);
        self.zs_delete_range(&tx_by_loc, range_start, range_end);

        // Record pruning progress: raw transactions below `prune_until_strictly_before`
        // (except genesis) are now pruned. Writing this entry also marks the
        // database as pruned, which is a one-way state.
        self.zs_insert(&pruning_metadata, (), prune_until_strictly_before);
    }

    /// Adds a write for the pruning progress marker to this batch.
    pub fn prepare_pruning_marker_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        lowest_retained_height: Height,
    ) {
        let pruning_metadata = zakura_db.db.cf_handle(PRUNING_METADATA).unwrap();

        // Writing this entry also marks the database as pruned, which is a
        // one-way state.
        self.zs_insert(&pruning_metadata, (), lowest_retained_height);
    }

    /// Prepare a database batch containing the block header and transaction data
    /// from `finalized.block`, and return it (without actually writing anything).
    #[allow(clippy::unwrap_in_result)]
    pub fn prepare_block_header_and_transaction_data_batch(
        &mut self,
        zakura_db: &ZakuraDb,
        finalized: &FinalizedBlock,
        store_raw_transactions: bool,
        precomputed_raw_txs: Option<Vec<RawBytes>>,
    ) -> Result<(), CommitCheckpointVerifiedError> {
        let db = &zakura_db.db;

        // Blocks
        let block_header_by_height = db.cf_handle("block_header_by_height").unwrap();
        let hash_by_height = db.cf_handle("hash_by_height").unwrap();
        let height_by_hash = db.cf_handle("height_by_hash").unwrap();

        // Transactions
        let tx_by_loc = db.cf_handle("tx_by_loc").unwrap();
        let hash_by_tx_loc = db.cf_handle("hash_by_tx_loc").unwrap();
        let tx_loc_by_hash = db.cf_handle("tx_loc_by_hash").unwrap();

        let FinalizedBlock {
            block,
            hash,
            height,
            transaction_hashes,
            ..
        } = finalized;

        // Commit authenticated full-block header data.
        let existing_body_header: Option<Arc<block::Header>> =
            db.zs_get(&block_header_by_height, height);
        if existing_body_header
            .is_some_and(|existing_header| existing_header.as_ref() != block.header())
        {
            return Err(CommitBlockError::HeaderChainError {
                error: format!("full block header conflicts with stored header at {height:?}"),
            }
            .into());
        }

        // Index the authenticated full-block header, hash, and height.
        self.zs_insert(&block_header_by_height, height, block.header());
        self.zs_insert(&hash_by_height, height, hash);
        self.zs_insert(&height_by_hash, hash, height);

        // Serialize the raw transaction bytes up front: on heavy shielded blocks
        // this serialization dominates the per-block write cost, and each
        // transaction serializes independently. The result is byte-identical to
        // inserting the transactions directly, because `RawBytes` is stored
        // verbatim. The serialized bytes are inserted in height/index order below.
        //
        // Only fan out to rayon once the block has enough transactions to amortize
        // the fork-join cost; small blocks serialize sequentially (see
        // PARALLEL_BLOCK_TX_THRESHOLD).
        let raw_transactions: Vec<RawBytes> = if !store_raw_transactions {
            Vec::new()
        } else if let Some(precomputed) = precomputed_raw_txs {
            // Serialized off the committer's critical path (overlapped with the
            // spent-UTXO reads in `write_block`); use those bytes directly.
            precomputed
        } else if block.view().transactions().len() >= super::PARALLEL_BLOCK_TX_THRESHOLD {
            use rayon::prelude::*;
            block
                .view()
                .parallel_transactions()
                .map(|transaction| RawBytes::new_raw_bytes(transaction.as_bytes()))
                .collect()
        } else {
            block
                .view()
                .transactions()
                .map(|transaction| RawBytes::new_raw_bytes(transaction.as_bytes()))
                .collect()
        };

        for (transaction_index, transaction_hash) in transaction_hashes.iter().enumerate() {
            let transaction_location = TransactionLocation::from_usize(*height, transaction_index);

            // Commit each transaction's raw bytes only when the storage policy
            // keeps historical transaction data for this height (then
            // `raw_transactions` holds the pre-serialized bytes in order).
            if let Some(raw_transaction) = raw_transactions.get(transaction_index) {
                self.zs_insert(&tx_by_loc, transaction_location, raw_transaction);
            }

            // Index each transaction hash and location
            self.zs_insert(&hash_by_tx_loc, transaction_location, transaction_hash);
            self.zs_insert(&tx_loc_by_hash, transaction_hash, transaction_location);
        }

        Ok(())
    }

    /// Deletes the block header at `height`.
    ///
    /// This is only used by rollback tests to prove modern rollback targets do not need pre-upgrade
    /// blocks for note commitment tree replay.
    #[cfg(test)]
    pub fn delete_block_header(&mut self, zakura_db: &ZakuraDb, height: Height) {
        let block_header_by_height = zakura_db.db.cf_handle("block_header_by_height").unwrap();
        self.zs_delete(&block_header_by_height, height);
    }
}

impl ZakuraDb {
    /// Check one archive window against the finalized hashes at both ends.
    /// Decode each row before reading the next and retain only the transaction roots.
    pub(in crate::service::finalized_state) fn recovery_transaction_roots(
        &self,
        range: Range<Height>,
    ) -> Result<Vec<block::merkle::Root>, RecoveryTreeBlockError> {
        use RecoveryTreeBlockError::{MissingHash, UnreadableHash};

        if range.is_empty() {
            return Ok(Vec::new());
        }
        let table = "block_header_by_height";
        let damaged = |height| UnreadableHash {
            height,
            source: StoredRowError::Damaged(table),
        };
        let missing = |height| UnreadableHash {
            height,
            source: StoredRowError::Missing(table),
        };
        let indexed = |height| {
            self.try_hash(height)
                .map_err(|source| UnreadableHash { height, source })?
                .ok_or(MissingHash(height))
        };
        // Genesis is never archived, so every window has a predecessor.
        let parent = range.start.previous().map_err(|_| damaged(range.start))?;
        let mut previous = indexed(parent)?;
        let cf = self
            .db
            .cf_handle(table)
            .ok_or_else(|| missing(range.start))?;
        let key = |height: Height| RawBytes::new_raw_bytes(height.as_bytes().to_vec());
        // The height after the largest disk key would encode as that same key.
        let end = if range.end > MAX_ON_DISK_HEIGHT {
            Bound::Unbounded
        } else {
            Bound::Excluded(key(range.end))
        };
        let bounds = (Bound::Included(key(range.start)), end);
        let mut rows = self
            .db
            .zs_try_forward_range_iter::<_, RawBytes, RawBytes, _>(
                &cf,
                bounds,
                Some(BLOCK_TRANSACTIONS_READ_AHEAD_BYTES),
            );
        let mut roots = Vec::new();
        for height in (range.start.0..range.end.0).map(Height) {
            let (key, raw) = rows
                .next()
                .ok_or_else(|| missing(height))?
                .map_err(|error| UnreadableHash {
                    height,
                    source: StoredRowError::from(error),
                })?;
            let mut bytes = raw.raw_bytes().as_slice();
            if key.raw_bytes().as_slice() != height.as_bytes()
                || bytes.len() > block::MAX_SERIALIZED_HEADER_BYTES
            {
                return Err(damaged(height));
            }
            let header = block::Header::zcash_deserialize_from_slice(&mut bytes)
                .map_err(|_| damaged(height))?;
            if !bytes.is_empty() || header.previous_block_hash != previous {
                return Err(damaged(height));
            }
            previous = header.hash();
            roots.push(header.merkle_root);
        }
        let last = Height(range.end.0 - 1);
        if rows.next().is_some() || indexed(last)? != previous {
            return Err(damaged(last));
        }
        Ok(roots)
    }
}

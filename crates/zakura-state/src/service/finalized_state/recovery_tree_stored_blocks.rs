//! Reads the blocks that a database already has, to add their notes to a recovery tree.

use std::{
    iter,
    ops::{Bound, Range},
};

use thiserror::Error;

use zakura_chain::{
    block::Height, recovery_tree::RecoveryTreeError, shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use crate::{
    service::finalized_state::{ZakuraDb, MAX_ON_DISK_HEIGHT},
    TransactionLocation,
};

/// Why the notes of a block can't be added to a recovery tree.
#[derive(Debug, Error)]
pub enum RecoveryTreeBlockError {
    /// The database does not have every transaction of a block, for example because it is pruned.
    #[error("block {} has missing transactions, so no later root can be computed", .0 .0)]
    MissingBlockBody(Height),

    /// The database could not say how many transactions a block has.
    ///
    /// This can happen in a long read-only scan next to a running node, because the node replaces
    /// database files that the scan has not opened yet. A new scan opens the new files.
    #[error("can't check that every transaction of block {} was read", height.0)]
    TransactionCount {
        /// The block.
        height: Height,
        /// The database error.
        source: rocksdb::Error,
    },

    /// The notes of a block could not be added.
    #[error("can't add the notes of block {} to the {pool} recovery tree", height.0)]
    Append {
        /// The pool.
        pool: ShieldedPool,
        /// The block.
        height: Height,
        /// Why the notes were refused.
        source: RecoveryTreeError,
    },
}

/// Returns the transactions of each block in `heights`, in chain order.
///
/// The last item is an error if the database does not have every transaction of a block. A block
/// is never skipped.
pub(super) fn stored_blocks(
    db: &ZakuraDb,
    heights: Range<Height>,
) -> impl Iterator<Item = Result<(Height, Vec<Transaction>), RecoveryTreeBlockError>> + '_ {
    // An empty or inverted range has no blocks, and no valid range of locations.
    let mut stored = (heights.start < heights.end)
        .then(|| {
            let start = Bound::Included(TransactionLocation::min_for_height(heights.start));
            // Encoding the height after the last on-disk height would clamp it
            // back to that block and exclude every transaction in it.
            let end = if heights.end > MAX_ON_DISK_HEIGHT {
                Bound::Unbounded
            } else {
                Bound::Excluded(TransactionLocation::min_for_height(heights.end))
            };
            db.stored_transactions_by_location_range((start, end))
        })
        .into_iter()
        .flatten()
        .peekable();
    let mut heights = (heights.start.0..heights.end.0).map(Height);
    let mut failed = false;

    iter::from_fn(move || {
        if failed {
            return None;
        }
        let height = heights.next()?;

        // This stops at the first transaction that is not stored.
        let mut transactions = Vec::new();
        loop {
            let next = TransactionLocation::from_usize(height, transactions.len());
            let Some((_, transaction)) = stored.next_if(|(location, _)| *location == next) else {
                break;
            };
            transactions.push(transaction);
        }

        let block =
            check_block_is_whole(db, height, transactions.len()).map(|()| (height, transactions));
        failed = block.is_err();
        Some(block)
    })
}

/// Checks that the block at `height` has no transactions after the first `read` ones.
///
/// The database keeps the hash of every transaction when it prunes the transaction or moves it to
/// a static file. So one lookup, for the hash after the last transaction that was read, is enough.
fn check_block_is_whole(
    db: &ZakuraDb,
    height: Height,
    read: usize,
) -> Result<(), RecoveryTreeBlockError> {
    let next = TransactionLocation::from_usize(height, read);
    // Every block has a coinbase transaction, so a block without one was not stored.
    let is_missing = read == 0
        || db
            .try_contains_transaction_hash(next)
            .map_err(|source| RecoveryTreeBlockError::TransactionCount { height, source })?;

    if is_missing {
        return Err(RecoveryTreeBlockError::MissingBlockBody(height));
    }
    Ok(())
}

//! Reads the blocks that a database already has, to add their notes to a recovery tree.

use std::{
    iter::{self, Peekable},
    ops::{Bound, Range},
};

use thiserror::Error;

use zakura_chain::{
    block::{self, Height},
    recovery_tree::{RecoveryPool, RecoveryTree, RecoveryTreeError},
    serialization::{SerializationError, ZcashDeserialize},
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

use crate::{
    service::finalized_state::{
        zakura_db::block::{StoredRowError, StoredTransactionsError},
        RawBytes, ZakuraDb, MAX_ON_DISK_HEIGHT,
    },
    TransactionLocation,
};

/// Why the notes of a block can't be added to a recovery tree.
#[derive(Debug, Error)]
pub enum RecoveryTreeBlockError {
    /// The database does not have every transaction of a block, for example because it is pruned.
    #[error("block {} has missing transactions, so no later root can be computed", .0 .0)]
    MissingBlockBody(Height),

    /// The database has the transactions of a block, but not its hash.
    #[error("block {} has no hash in the database", .0 .0)]
    MissingHash(Height),

    /// The hash of a block can't be read.
    #[error("can't read the hash of block {}: {source}", height.0)]
    UnreadableHash {
        /// The block.
        height: Height,
        /// Why the read failed.
        source: StoredRowError,
    },

    /// The database could not be read.
    ///
    /// This can happen in a long read-only scan next to a running node, because the node replaces
    /// database files that the scan has not opened yet. A new scan opens the new files.
    #[error("can't read the transactions at or after block {}", height.0)]
    Unreadable {
        /// The block that the scan was waiting for. The damage can be in a later one.
        height: Height,
        /// Why the read failed.
        source: StoredTransactionsError,
    },

    /// A stored transaction is damaged.
    #[error("can't decode a transaction of block {}", height.0)]
    Undecodable {
        /// The block.
        height: Height,
        /// Why the transaction was refused.
        source: SerializationError,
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

/// Adds the notes of the stored blocks in `heights` to `tree`, which must hold the block before them.
///
/// After each block, this calls `on_added` with its height and hash, the tree, and whether the
/// block changed the tree. An error keeps the blocks before it in the tree.
pub(super) fn append_stored_blocks<P: RecoveryPool, const DEPTH: u8>(
    db: &ZakuraDb,
    tree: &mut RecoveryTree<P, DEPTH>,
    heights: Range<Height>,
    mut on_added: impl FnMut(Height, block::Hash, &RecoveryTree<P, DEPTH>, bool),
) -> Result<(), RecoveryTreeBlockError> {
    if heights.is_empty() {
        return Ok(());
    }

    for block in stored_blocks(db, heights) {
        let (height, transactions) = block?;
        let leaves: Vec<_> = transactions.iter().flat_map(P::leaves).collect();
        let (hash, is_changed) = append_block(db, tree, height, &leaves)?;
        on_added(height, hash, tree, is_changed);
    }
    Ok(())
}

/// Adds the `leaves` of the stored block at `height` to `tree`. Returns the hash of the block, and whether
/// it added a note. After an error, the tree is unchanged.
pub(super) fn append_block<P: RecoveryPool, const DEPTH: u8>(
    db: &ZakuraDb,
    tree: &mut RecoveryTree<P, DEPTH>,
    height: Height,
    leaves: &[P::Leaf],
) -> Result<(block::Hash, bool), RecoveryTreeBlockError> {
    // Look this up first, because an error must not leave the notes of this block in the tree.
    let hash = db
        .try_hash(height)
        .map_err(|source| RecoveryTreeBlockError::UnreadableHash { height, source })?
        .ok_or(RecoveryTreeBlockError::MissingHash(height))?;
    let added = tree
        .append(leaves)
        .map_err(|source| RecoveryTreeBlockError::Append {
            pool: P::POOL,
            height,
            source,
        })?;
    Ok((hash, added > 0))
}

/// Returns the transactions of each block in `heights`, in chain order.
///
/// The last item is an error if the database does not have every transaction of a block, or can't read
/// or decode one. A block is never skipped.
pub(super) fn stored_blocks(
    db: &ZakuraDb,
    heights: Range<Height>,
) -> impl Iterator<Item = Result<(Height, Vec<Transaction>), RecoveryTreeBlockError>> + '_ {
    let start = Bound::Included(TransactionLocation::min_for_height(heights.start));
    // Encoding the height after the last on-disk height would clamp it
    // back to that block and exclude every transaction in it.
    let end = if heights.end > MAX_ON_DISK_HEIGHT {
        Bound::Unbounded
    } else {
        Bound::Excluded(TransactionLocation::min_for_height(heights.end))
    };
    let mut stored = db
        .try_raw_transactions_by_location_range((start, end))
        .peekable();
    let mut heights = (heights.start.0..heights.end.0).map(Height);
    let mut failed = false;

    iter::from_fn(move || {
        if failed {
            return None;
        }
        let height = heights.next()?;
        let transactions = block_transactions(db, height, &mut stored);
        failed = transactions.is_err();
        Some(transactions.map(|transactions| (height, transactions)))
    })
}

/// Each stored row must contain exactly one transaction.
pub(super) fn decode_transaction(mut bytes: &[u8]) -> Result<Transaction, SerializationError> {
    let transaction = Transaction::zcash_deserialize_from_slice(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(SerializationError::Parse(
            "trailing bytes after a stored transaction",
        ));
    }
    Ok(transaction)
}

/// Returns every transaction of the block at `height`. They are the next ones in `stored`.
fn block_transactions(
    db: &ZakuraDb,
    height: Height,
    stored: &mut Peekable<
        impl Iterator<Item = Result<(TransactionLocation, RawBytes), StoredTransactionsError>>,
    >,
) -> Result<Vec<Transaction>, RecoveryTreeBlockError> {
    // This stops at the first transaction that is not stored.
    let mut transactions = Vec::new();
    loop {
        let next = TransactionLocation::from_usize(height, transactions.len());
        let is_next = |row: &Result<_, _>| matches!(row, Ok((location, _)) if *location == next);
        let Some(Ok((_, raw))) = stored.next_if(is_next) else {
            break;
        };
        let transaction = decode_transaction(raw.raw_bytes())
            .map_err(|source| RecoveryTreeBlockError::Undecodable { height, source })?;
        transactions.push(transaction);
    }

    if is_whole_block(db, height, transactions.len())? {
        return Ok(transactions);
    }
    match stored.next_if(Result::is_err) {
        Some(Err(source)) => Err(RecoveryTreeBlockError::Unreadable { height, source }),
        _ => Err(RecoveryTreeBlockError::MissingBlockBody(height)),
    }
}

/// Returns whether the block at `height` has no transactions after the first `read` ones.
///
/// The database keeps the hash of every transaction when it prunes the transaction or moves it to
/// a static file. So one lookup, for the hash after the last transaction that was read, is enough.
pub(super) fn is_whole_block(
    db: &ZakuraDb,
    height: Height,
    read: usize,
) -> Result<bool, RecoveryTreeBlockError> {
    // Every block has a coinbase transaction, so a block without one was not stored.
    if read == 0 {
        return Ok(false);
    }
    let next = TransactionLocation::from_usize(height, read);
    db.try_contains_transaction_hash(next)
        .map(|has_more| !has_more)
        .map_err(|source| RecoveryTreeBlockError::Unreadable {
            height,
            source: StoredTransactionsError::Database(source),
        })
}

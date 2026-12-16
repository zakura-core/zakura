//! Checks that the finalized blocks follow the shielded pool freezes.
//!
//! Zakura doesn't verify the transactions of the blocks that it already stores when it starts. So
//! when a freeze height is set, or lowered, Zakura checks the finalized blocks at and above it
//! before it syncs. It records the freeze heights and the finalized tip of each check in a file
//! next to the database, so that later starts only check the blocks finalized since then. A pruned
//! node advances the record before it prunes blocks that the record doesn't cover.

use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::Instant,
};

use zakura_chain::{
    block::{self, Height},
    diagnostic::task::WaitForPanics,
    parameters::{
        checkpoint::list::CheckpointList, ShieldedPoolFreeze, ShieldedPoolFreezeHeights,
        ShieldedPoolFreezes,
    },
    shielded_pool::ShieldedPool,
};

use crate::{service::ReadStateService, TransactionLocation, ZakuraDb};

/// The name of the file that records the freeze heights and the finalized tip of the last check.
///
/// It is in the database directory, next to the database format version file.
pub(crate) const CHECKED_FREEZES_FILE_NAME: &str = "shielded_pool_freeze_heights";

/// The number of blocks between the progress logs of a check.
const PROGRESS_INTERVAL: u32 = 100_000;

/// A reason that the finalized blocks don't pass the shielded pool freeze check.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum StoredChainFreezeError {
    /// A finalized block has a component in a shielded pool that is frozen at its height.
    #[error(
        "the finalized block {hash} at height {} has a component in the {pool} pool, which is \
         frozen from height {} by a {} freeze height. This node followed a chain that the freeze \
         rejects. Roll the state back below it with \
         `zakurad rollback-state --network <NETWORK> --height {}`, or delete the state cache \
         directory. A pruned state may not keep the blocks that a rollback reads, so delete its \
         state cache directory instead. If the network didn't enforce the freeze, see the \
         freeze announcement for a replacement height",
        height.0,
        freeze.height.0,
        freeze.source,
        height.0.saturating_sub(1)
    )]
    FrozenBlock {
        /// The hash of the block.
        hash: block::Hash,
        /// The height of the block.
        height: Height,
        /// The frozen pool that the block has a component in.
        pool: ShieldedPool,
        /// The pool's freeze.
        freeze: ShieldedPoolFreeze,
    },

    /// The check needs the transactions of finalized blocks that pruning deleted.
    #[error(
        "the shielded pool freeze check must read the finalized blocks from height {}, but this \
         pruned state only keeps the transactions of the blocks from height {}, so it can't \
         check them or roll back below them. Delete the state cache directory, and let Zakura \
         sync again",
        from.0,
        lowest_retained.0
    )]
    PrunedBlocks {
        /// The lowest height that the check must read.
        from: Height,
        /// The lowest height whose transactions the state keeps.
        lowest_retained: Height,
    },
}

/// The freeze heights that Zakura checked the finalized blocks under, and the finalized tip that
/// it checked up to.
///
/// The record is a file of `key = value` lines, which is also valid TOML.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct CheckedFreezes {
    /// The finalized tip.
    tip: Option<(Height, block::Hash)>,

    /// The effective freeze height of each pool.
    freeze_heights: ShieldedPoolFreezeHeights,
}

impl CheckedFreezes {
    /// The comment at the start of the record.
    const HEADER: &'static str = "\
        # The shielded pool freeze heights that Zakura checked its finalized blocks under,\n\
        # and the finalized tip it checked up to. Zakura rewrites this file on each start,\n\
        # and before it prunes blocks that the file doesn't cover.\n";

    /// Returns the record of a check of the blocks up to `tip` under `freezes`.
    fn new(freezes: &ShieldedPoolFreezes, tip: Option<(Height, block::Hash)>) -> Self {
        let height = |pool| freezes.get(pool).map(|freeze| freeze.height);

        Self {
            tip,
            freeze_heights: ShieldedPoolFreezeHeights {
                sapling: height(ShieldedPool::Sapling),
                orchard: height(ShieldedPool::Orchard),
                ironwood: height(ShieldedPool::Ironwood),
            },
        }
    }

    /// Returns the record as the contents of its file.
    fn to_file_contents(&self) -> String {
        let mut contents = Self::HEADER.to_string();
        if let Some((height, hash)) = self.tip {
            contents.push_str(&format!(
                "tip_height = {}\ntip_hash = \"{hash}\"\n",
                height.0
            ));
        }
        for pool in ShieldedPool::ALL {
            if let Some(height) = self.freeze_heights.get(pool) {
                contents.push_str(&format!("{pool} = {}\n", height.0));
            }
        }

        contents
    }

    /// Returns the record in `contents`, or `None` if it isn't a valid record.
    fn from_file_contents(contents: &str) -> Option<Self> {
        let mut tip_height = None;
        let mut tip_hash = None;
        let mut freeze_heights = ShieldedPoolFreezeHeights::default();

        for line in contents.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (key, value) = line.split_once('=')?;
            let value = value.trim();
            let height = || value.parse().ok().map(Height);
            // `false` for an unknown or repeated key.
            let is_new_key = match key.trim() {
                "tip_height" => tip_height.replace(height()?).is_none(),
                "tip_hash" => {
                    let hash: block::Hash =
                        value.strip_prefix('"')?.strip_suffix('"')?.parse().ok()?;
                    tip_hash.replace(hash).is_none()
                }
                "sapling" => freeze_heights.sapling.replace(height()?).is_none(),
                "orchard" => freeze_heights.orchard.replace(height()?).is_none(),
                "ironwood" => freeze_heights.ironwood.replace(height()?).is_none(),
                _ => false,
            };
            if !is_new_key {
                return None;
            }
        }

        let tip = match (tip_height, tip_hash) {
            (Some(height), Some(hash)) => Some((height, hash)),
            (None, None) => None,
            _ => return None,
        };

        Some(Self {
            tip,
            freeze_heights,
        })
    }

    /// Reads the record at `path`, or returns `None` if it is missing or invalid.
    fn read(path: &Path) -> Option<Self> {
        let contents = std::fs::read_to_string(path).ok()?;
        let checked = Self::from_file_contents(&contents);

        if checked.is_none() {
            tracing::warn!(
                ?path,
                "ignoring an invalid shielded pool freeze check record: Zakura will check all the \
                 finalized blocks at and above the freeze heights"
            );
        }

        checked
    }

    /// Writes the record to `path`, replacing it atomically.
    fn write(&self, path: PathBuf) {
        match zakura_chain::common::atomic_write(path.clone(), self.to_file_contents().as_bytes()) {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => tracing::warn!(
                ?path,
                %error,
                "failed to replace the shielded pool freeze check record"
            ),
            Err(error) => tracing::warn!(
                ?path,
                %error,
                "failed to write the shielded pool freeze check record"
            ),
        }
    }

    /// Returns the height that the previous check of `pool` covered up to, if `self` is the
    /// record of that check and is still valid for `db`, or `None` if it isn't.
    ///
    /// A previous check covers the blocks up to its tip if the tip is still in the finalized
    /// chain, and if it checked the pool from the same height or a lower one.
    fn checked_up_to(
        &self,
        db: &ZakuraDb,
        pool: ShieldedPool,
        freeze_height: Height,
    ) -> Option<Height> {
        let (tip_height, tip_hash) = self.tip?;
        let checked_from = self.freeze_heights.get(pool)?;
        (checked_from <= freeze_height && db.hash(tip_height) == Some(tip_hash))
            .then_some(tip_height)
    }
}

/// The record of the check that this process ran at startup, shared by database clones.
///
/// It is empty until the check runs, so a process that didn't check the blocks against its
/// freezes never advances the record.
#[derive(Clone, Debug, Default)]
pub(super) struct CheckedFreezesHandle(Arc<Mutex<Option<CheckedFreezes>>>);

impl ZakuraDb {
    /// Advances the freeze check record to the finalized tip before pruning deletes the
    /// transactions below `prune_until`, if the record doesn't cover them yet.
    ///
    /// This process checked the finalized blocks under the recorded freezes at startup, and it
    /// verifies each block that it finalizes since then under the same freezes, so the record can
    /// cover them. Otherwise a later start would need the pruned transactions to check them
    /// again, and would refuse to start. This writes the file about once per retention window.
    pub(super) fn advance_shielded_pool_freeze_check_before_pruning(&self, prune_until: Height) {
        let mut checked = self
            .checked_shielded_pool_freezes()
            .0
            .lock()
            // The record is only replaced, so a panic can't leave it inconsistent.
            .unwrap_or_else(PoisonError::into_inner);
        let Some(record) = checked.as_mut() else {
            return;
        };
        let covered_until = record
            .tip
            .and_then(|(height, _)| height.next().ok())
            .unwrap_or(Height::MIN);
        if record.freeze_heights.is_empty() || prune_until <= covered_until {
            return;
        }

        record.tip = self.tip();
        record.write(self.path().join(CHECKED_FREEZES_FILE_NAME));
    }
}

impl ZakuraDb {
    /// Lowers the tip of the freeze check record to `new_tip` before a rollback to it, if the
    /// record covers the finalized chain up to a higher block.
    ///
    /// The rolled back chain is a prefix of the chain that the record covers. Call this before the
    /// rollback commits: after it, the record's tip isn't in the finalized chain, so a later start
    /// can't tell that the record covers the new tip.
    pub(super) fn shorten_shielded_pool_freeze_check(&self, new_tip: (Height, block::Hash)) {
        let path = self.path().join(CHECKED_FREEZES_FILE_NAME);
        let Some(mut record) = CheckedFreezes::read(&path) else {
            return;
        };
        if record
            .tip
            .is_some_and(|(height, hash)| height > new_tip.0 && self.hash(height) == Some(hash))
        {
            record.tip = Some(new_tip);
            record.write(path);
        }
    }
}

impl ReadStateService {
    /// Checks that no finalized block at or above a freeze height in `shielded_pool_freezes` has
    /// a component in the frozen pool, and records the check next to the database.
    ///
    /// Blocks up to the highest checkpoint in `checkpoints` at or below the finalized tip aren't
    /// checked when the finalized block at that checkpoint has the checkpoint's hash, because
    /// they are in the checkpointed chain. Blocks up to the finalized tip of a previous check that
    /// is still in the finalized chain aren't checked again, for the pools that check covered from
    /// the same freeze height or a lower one.
    ///
    /// The non-finalized blocks don't need a check: Zakura doesn't restore a non-finalized block
    /// in a frozen pool from its backup.
    ///
    /// # Errors
    ///
    /// Returns the lowest finalized block with a component in a frozen pool, or an error if
    /// pruning deleted blocks that the check must read. Doesn't record the check then.
    pub async fn check_stored_chain_shielded_pool_freezes(
        &self,
        shielded_pool_freezes: ShieldedPoolFreezes,
        checkpoints: Arc<CheckpointList>,
    ) -> Result<(), StoredChainFreezeError> {
        let db = self.db.clone();

        tokio::task::spawn_blocking(move || {
            check_finalized_blocks(&db, &shielded_pool_freezes, &checkpoints)
        })
        .wait_for_panics()
        .await
    }
}

/// Checks the finalized blocks in `db`, and records the check.
///
/// See [`ReadStateService::check_stored_chain_shielded_pool_freezes`].
fn check_finalized_blocks(
    db: &ZakuraDb,
    freezes: &ShieldedPoolFreezes,
    checkpoints: &CheckpointList,
) -> Result<(), StoredChainFreezeError> {
    let path = db.path().join(CHECKED_FREEZES_FILE_NAME);
    let tip = db.tip();
    let previous = CheckedFreezes::read(&path);

    // The blocks up to a checkpoint that the finalized chain has are in the checkpointed chain,
    // which follows the freezes: a configured freeze height is above the last checkpoint, and a
    // release builds in a height that the network enforced. Zakura checks the finalized blocks at
    // the checkpoint heights against the checkpoint list after it starts, so a finalized chain
    // that doesn't have the checkpoint is checked from the freeze heights here.
    let after_checkpoints = tip
        .and_then(|(tip_height, _)| checkpoints.max_height_in_range(..=tip_height))
        .filter(|&height| db.hash(height) == checkpoints.hash(height))
        .and_then(|height| height.next().ok())
        .unwrap_or(Height::MIN);

    // The height that the check of each pool starts at.
    let starts: Vec<(ShieldedPool, ShieldedPoolFreeze, Height)> = freezes
        .iter()
        .filter_map(|(pool, freeze)| {
            let (tip_height, _) = tip?;
            let after_previous_check = previous
                .as_ref()
                .and_then(|previous| previous.checked_up_to(db, pool, freeze.height))
                .and_then(|checked_tip| checked_tip.next().ok())
                .unwrap_or(Height::MIN);

            let start = freeze
                .height
                .max(after_checkpoints)
                .max(after_previous_check);
            (start <= tip_height).then_some((pool, freeze, start))
        })
        .collect();

    if let (Some((tip_height, _)), Some(first)) =
        (tip, starts.iter().map(|(_, _, start)| *start).min())
    {
        // A pruned state may have deleted the transactions below its retention floor, and the
        // range read below skips the missing rows.
        if let Some(lowest_retained) = db.lowest_retained_height() {
            if first < lowest_retained {
                return Err(StoredChainFreezeError::PrunedBlocks {
                    from: first,
                    lowest_retained,
                });
            }
        }

        tracing::info!(
            from = ?first,
            to = ?tip_height,
            "checking the finalized blocks against the shielded pool freeze heights"
        );
        let started = Instant::now();
        let mut last_progress = first;

        let transactions = db.stored_transactions_by_location_range(
            TransactionLocation::min_for_height(first)
                ..=TransactionLocation::max_for_height(tip_height),
        );
        for (location, transaction) in transactions {
            let height = location.height;
            if height.0 >= last_progress.0.saturating_add(PROGRESS_INTERVAL) {
                tracing::info!(
                    ?height,
                    to = ?tip_height,
                    "checking the finalized blocks against the shielded pool freeze heights"
                );
                last_progress = height;
            }

            let frozen = starts
                .iter()
                .find(|(pool, _, start)| height >= *start && transaction.uses_shielded_pool(*pool));
            if let Some(&(pool, freeze, _)) = frozen {
                return Err(StoredChainFreezeError::FrozenBlock {
                    hash: db
                        .hash(height)
                        .expect("the block of a finalized transaction is finalized"),
                    height,
                    pool,
                    freeze,
                });
            }
        }

        tracing::info!(
            elapsed = ?started.elapsed(),
            "the finalized blocks follow the shielded pool freeze heights"
        );
    }

    let checked = CheckedFreezes::new(freezes, tip);
    checked.write(path);
    *db.checked_shielded_pool_freezes()
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(checked);

    Ok(())
}

#[cfg(test)]
mod tests;

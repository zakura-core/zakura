use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::DirEntry,
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use zakura_node_services::block_memory::BlockHandle;

use hex::ToHex;
use zakura_chain::{
    amount::{Amount, DeferredPoolBalanceChange, NonNegative},
    block::{self, Block, Height},
    parameters::{
        subsidy::{self, SubsidyError},
        ShieldedPoolFreezes,
    },
    serialization::{ZcashDeserialize, ZcashSerialize},
};

use crate::{
    ContextuallyVerifiedBlock, IntoDisk, NonFinalizedState, SemanticallyVerifiedBlock,
    WatchReceiver, ZakuraDb,
};

#[cfg(not(test))]
use crate::service::write::validate_and_commit_non_finalized;

/// The minimum duration that Zebra will wait between updates to the non-finalized state backup cache.
pub(crate) const MIN_DURATION_BETWEEN_BACKUP_UPDATES: Duration = Duration::from_secs(5);

/// Accepts an optional path to the non-finalized state backup directory and a handle to the database.
///
/// Looks for blocks above the finalized tip height in the backup directory (if a path was provided) and
/// attempts to commit them to the non-finalized state.
///
/// Doesn't restore a block with a component in a pool that `shielded_pool_freezes` freezes at its
/// height, or the blocks after it in its chain. Restoring doesn't verify transactions, and the
/// block write task can finalize the restored blocks before Zakura checks its stored chain.
///
/// Returns the resulting non-finalized state.
pub(super) fn restore_backup(
    mut non_finalized_state: NonFinalizedState,
    backup_dir_path: &Path,
    finalized_state: &ZakuraDb,
    shielded_pool_freezes: &ShieldedPoolFreezes,
) -> NonFinalizedState {
    let mut store: BTreeMap<Height, Vec<SemanticallyVerifiedBlock>> = BTreeMap::new();
    // The blocks with a component in a frozen pool, and the blocks after them in their chains.
    let mut frozen_chain_blocks: HashSet<block::Hash> = HashSet::new();
    let mut blocks_after_frozen_blocks: usize = 0;

    for block in read_non_finalized_blocks_from_backup(backup_dir_path, finalized_state) {
        store.entry(block.height).or_default().push(block);
    }

    for (height, blocks) in store {
        for block in blocks {
            // A block can't be committed without its parent, and a failed commit logs the whole
            // block, so skip the blocks after a block in a frozen pool here. Blocks are restored
            // in height order, so a parent is always checked before its children.
            if frozen_chain_blocks.contains(&block.block.header().previous_block_hash) {
                frozen_chain_blocks.insert(block.hash);
                blocks_after_frozen_blocks += 1;
                continue;
            }

            if let Some((pool, freeze)) = block.block.transactions().find_map(|transaction| {
                shielded_pool_freezes.frozen_pool_used_by(&transaction, height)
            }) {
                tracing::warn!(
                    ?height,
                    hash = ?block.hash,
                    %pool,
                    freeze_height = ?freeze.height,
                    "not restoring a non-finalized block from the backup directory: it has a \
                     component in a frozen shielded pool"
                );
                frozen_chain_blocks.insert(block.hash);
                continue;
            }

            let block = match restore_pool_change(block, &non_finalized_state, finalized_state) {
                Ok(block) => block,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        ?height,
                        "failed to derive lockbox changes for backup block"
                    );
                    continue;
                }
            };
            #[cfg(test)]
            let commit_result = if non_finalized_state
                .any_chain_contains(&block.block.header().previous_block_hash)
            {
                non_finalized_state.commit_block(block, finalized_state)
            } else {
                non_finalized_state.commit_new_chain(block, finalized_state)
            };

            #[cfg(not(test))]
            let commit_result =
                validate_and_commit_non_finalized(finalized_state, &mut non_finalized_state, block);

            // Re-computes the block hash in case the hash from the filename is wrong.
            if let Err(commit_error) = commit_result {
                tracing::warn!(
                    ?commit_error,
                    ?height,
                    "failed to commit non-finalized block from backup directory"
                );
            }

            // Otherwise the first reader or commit would index every restored block. Index each
            // block here, because later blocks move its body to disk.
            non_finalized_state.build_deferred_indexes();
        }
    }

    if blocks_after_frozen_blocks > 0 {
        tracing::warn!(
            blocks_after_frozen_blocks,
            "not restoring the non-finalized blocks in the backup directory that come after a \
             block with a component in a frozen shielded pool"
        );
    }

    non_finalized_state
}

/// Recompute the deposits from the block's own parent before committing a cached block.
fn restore_pool_change(
    block: SemanticallyVerifiedBlock,
    state: &NonFinalizedState,
    db: &ZakuraDb,
) -> Result<SemanticallyVerifiedBlock, SubsidyError> {
    let network = &state.network;
    let parent_balance = if subsidy::is_zip234_active(network, block.height) {
        let parent = block.block.header().previous_block_hash.into();
        let info = state
            .chain_iter()
            .find_map(|chain| chain.block_info(parent))
            .or_else(|| db.block_info(parent))
            .ok_or(SubsidyError::MissingNsmValueBalance)?;
        Some(subsidy::parent_nsm_value_balance(
            info.value_pools().nsm_value_balance_amount(),
        )?)
    } else {
        None
    };
    let change = subsidy::deferred_pool_balance_change(block.height, network, parent_balance)?;
    Ok(block.with_deferred_pool_balance_change(Some(change)))
}

/// Updates the non-finalized state backup cache by writing any blocks that are in the
/// non-finalized state but missing in the backup cache, and deleting any backup files
/// that are no longer present in the non-finalized state.
///
/// `backup_blocks` should be the current contents of the backup directory, obtained by
/// calling [`list_backup_dir_entries`] before the non-finalized state was updated.
///
/// This function performs blocking I/O and should be called from a blocking context,
/// or wrapped in [`tokio::task::spawn_blocking`].
pub(super) fn update_non_finalized_state_backup(
    backup_dir_path: &Path,
    non_finalized_state: &NonFinalizedState,
    mut backup_blocks: HashMap<block::Hash, PathBuf>,
) {
    // A block below a fork is on every chain that shares it. Visit it once: a second visit
    // would find its entry already removed from `backup_blocks` and write the file again.
    let mut visited = HashSet::new();

    for block in non_finalized_state
        .chain_iter()
        .flat_map(|chain| chain.blocks.values())
        .filter(|block| visited.insert(block.hash))
        // Remove blocks from `backup_blocks` that are present in the non-finalized state
        .filter(|block| backup_blocks.remove(&block.hash).is_none())
    {
        // This loop will typically iterate only once, but may write multiple blocks if it misses
        // some non-finalized state changes while waiting for I/O ops.
        write_backup_block(backup_dir_path, block);
    }

    // Remove any backup blocks that are not present in the non-finalized state
    for (_, outdated_backup_block_path) in backup_blocks {
        if let Err(delete_error) = std::fs::remove_file(outdated_backup_block_path) {
            tracing::warn!(?delete_error, "failed to delete backup block file");
        }
    }
}

/// Updates the non-finalized state backup cache whenever the non-finalized state changes,
/// deleting any outdated backup files and writing any blocks that are in the non-finalized
/// state but missing in the backup cache.
pub(super) async fn run_backup_task(
    mut non_finalized_state_receiver: WatchReceiver<NonFinalizedState>,
    backup_dir_path: PathBuf,
) {
    let err = loop {
        let rate_limit = tokio::time::sleep(MIN_DURATION_BETWEEN_BACKUP_UPDATES);
        let backup_blocks = {
            let backup_dir_path = backup_dir_path.clone();
            tokio::task::spawn_blocking(move || list_backup_dir_entries(&backup_dir_path))
                .await
                .expect("failed to join blocking task when reading in backup task")
        };

        if let (Err(err), _) = tokio::join!(non_finalized_state_receiver.changed(), rate_limit) {
            break err;
        };

        let latest_non_finalized_state = non_finalized_state_receiver.cloned_watch_data();

        let backup_dir_path = backup_dir_path.clone();
        tokio::task::spawn_blocking(move || {
            update_non_finalized_state_backup(
                &backup_dir_path,
                &latest_non_finalized_state,
                backup_blocks,
            );
        })
        .await
        .expect("failed to join blocking task when writing in backup task");
    };

    tracing::warn!(
        ?err,
        "got recv error waiting on non-finalized state change, is Zakura shutting down?"
    )
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NonFinalizedBlockBackup {
    block: BlockHandle,
    deferred_pool_balance_change: DeferredPoolBalanceChange,
}

impl From<&ContextuallyVerifiedBlock> for NonFinalizedBlockBackup {
    fn from(cv_block: &ContextuallyVerifiedBlock) -> Self {
        Self {
            block: cv_block.load_block(),
            deferred_pool_balance_change: DeferredPoolBalanceChange::new(
                cv_block.chain_value_pool_change.deferred_amount(),
            )
            .with_fdldf(cv_block.chain_value_pool_change.fdldf_amount()),
        }
    }
}

impl NonFinalizedBlockBackup {
    /// Encodes a [`NonFinalizedBlockBackup`] as the deferred pool change, the block, and the
    /// FDLDF lockbox pool change.
    ///
    /// The FDLDF change goes last so files written before it existed still decode.
    fn as_bytes(&self) -> Vec<u8> {
        let mut bytes =
            Vec::with_capacity(2 * size_of::<Amount>() + self.block.zcash_serialized_size());
        bytes.extend_from_slice(&self.deferred_pool_balance_change.value().as_bytes());
        self.block
            .zcash_serialize(&mut bytes)
            .expect("verified block header version should be valid");
        bytes.extend_from_slice(&self.deferred_pool_balance_change.fdldf_value().as_bytes());
        bytes
    }

    /// Constructs a new [`NonFinalizedBlockBackup`] from a vector of bytes.
    ///
    /// A file without the trailing FDLDF change has a zero FDLDF change.
    fn from_bytes(bytes: Vec<u8>) -> Result<Self, io::Error> {
        let (deferred_pool_balance_change_bytes, mut block_bytes) = bytes
            .split_at_checked(size_of::<Amount>())
            .ok_or(io::Error::new(
                ErrorKind::InvalidInput,
                "input is too short",
            ))?;

        let block = Block::zcash_deserialize_from_slice(&mut block_bytes)
            .map_err(|err| io::Error::new(ErrorKind::InvalidData, err))?;

        let amount = |bytes: &[u8]| {
            Amount::from_bytes(
                bytes
                    .try_into()
                    .map_err(|_| io::Error::new(ErrorKind::InvalidData, "trailing bytes"))?,
            )
            .map_err(|err| io::Error::new(ErrorKind::InvalidData, err))
        };

        let fdldf = if block_bytes.is_empty() {
            Amount::zero()
        } else {
            let bytes: [u8; size_of::<Amount>()] = block_bytes
                .try_into()
                .map_err(|_| io::Error::new(ErrorKind::InvalidData, "trailing bytes"))?;
            Amount::<NonNegative>::from_bytes(bytes)
                .and_then(Amount::constrain)
                .map_err(|err| io::Error::new(ErrorKind::InvalidData, err))?
        };

        Ok(Self {
            block: Arc::new(block).into(),
            deferred_pool_balance_change: DeferredPoolBalanceChange::new(amount(
                deferred_pool_balance_change_bytes,
            )?)
            .with_fdldf(fdldf),
        })
    }
}

/// Writes a block to a file in the provided non-finalized state backup cache directory path.
fn write_backup_block(backup_dir_path: &Path, block: &ContextuallyVerifiedBlock) {
    let backup_block_file_name: String = block.hash.encode_hex();
    let backup_block_file_path = backup_dir_path.join(backup_block_file_name);
    let non_finalized_block_backup: NonFinalizedBlockBackup = block.into();

    let write = || -> io::Result<()> {
        use std::io::Write;
        let mut file = std::fs::File::create(backup_block_file_path)?;
        file.write_all(&non_finalized_block_backup.as_bytes())?;
        #[cfg(target_os = "linux")]
        if std::env::var_os("WAVE_SPILL_EVICT").is_some() {
            use std::os::fd::AsRawFd;
            file.sync_data()?;
            // The worker owns this descriptor. Evict only clean backup pages.
            #[allow(unsafe_code)]
            let status =
                unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
            if status != 0 {
                metrics::counter!("state.backup.advice_failed").increment(1);
            }
        }
        Ok(())
    };
    if let Err(err) = write() {
        tracing::warn!(?err, "failed to write non-finalized state backup block");
    }
}

/// Writes a semantically verified block to the non-finalized backup cache format.
///
/// This is used by offline finalized-state rollback, where blocks have already been
/// finalized and are being moved back into the non-finalized restore window.
pub(crate) fn write_semantically_verified_backup_block(
    backup_dir_path: &Path,
    block: &SemanticallyVerifiedBlock,
) -> io::Result<PathBuf> {
    std::fs::create_dir_all(backup_dir_path)?;

    let backup_block_file_name: String = block.hash.encode_hex();
    let backup_block_file_path = backup_dir_path.join(backup_block_file_name);
    let non_finalized_block_backup = NonFinalizedBlockBackup {
        block: block.block.clone(),
        deferred_pool_balance_change: block.deferred_pool_balance_change.unwrap_or_default(),
    };

    std::fs::write(
        &backup_block_file_path,
        non_finalized_block_backup.as_bytes(),
    )?;

    Ok(backup_block_file_path)
}

/// Reads blocks from the provided non-finalized state backup directory path.
///
/// Returns any blocks that are valid and not present in the finalized state.
fn read_non_finalized_blocks_from_backup<'a>(
    backup_dir_path: &Path,
    finalized_state: &'a ZakuraDb,
) -> impl Iterator<Item = SemanticallyVerifiedBlock> + 'a {
    list_backup_dir_entries(backup_dir_path)
        .into_iter()
        // It's okay to leave the file here, the backup task will delete it as long as
        // the block is not added to the non-finalized state.
        .filter(|&(block_hash, _)| finalized_state.height(block_hash).is_none())
        .filter_map(|(block_hash, file_path)| match std::fs::read(file_path) {
            Ok(block_bytes) => Some((block_hash, block_bytes)),
            Err(err) => {
                tracing::warn!(?err, "failed to open non-finalized state backup block file");
                None
            }
        })
        .filter_map(|(expected_block_hash, backup_block_file_contents)| {
            match NonFinalizedBlockBackup::from_bytes(backup_block_file_contents) {
                Ok(NonFinalizedBlockBackup {
                    block,
                    deferred_pool_balance_change,
                }) if block.coinbase_height().is_some() => {
                    let block = SemanticallyVerifiedBlock::from(block)
                        .with_deferred_pool_balance_change(Some(deferred_pool_balance_change));
                    if block.hash != expected_block_hash {
                        tracing::warn!(
                            block_hash = ?block.hash,
                            ?expected_block_hash,
                            "wrong block hash in file name"
                        );
                    }
                    Some(block)
                }
                Ok(block) => {
                    tracing::warn!(
                        ?block,
                        "invalid non-finalized backup block, missing coinbase height"
                    );
                    None
                }
                Err(err) => {
                    tracing::warn!(
                        ?err,
                        "failed to deserialize non-finalized backup data into block"
                    );
                    None
                }
            }
        })
}

/// Accepts a backup directory path, opens the directory, converts its entries
/// filenames to block hashes, and deletes any entries with invalid file names.
///
/// Reads the whole directory before it returns, so the caller's thread does all
/// the blocking I/O. A lazy iterator returned from [`tokio::task::spawn_blocking`]
/// would read the directory on the async worker that consumes it.
///
/// # Panics
///
/// If the provided path cannot be opened as a directory.
/// See [`read_backup_dir`] for more details.
pub(super) fn list_backup_dir_entries(backup_dir_path: &Path) -> HashMap<block::Hash, PathBuf> {
    read_backup_dir(backup_dir_path)
        .filter_map(process_backup_dir_entry)
        .collect()
}

/// Accepts a backup directory path and opens the directory.
///
/// Returns an iterator over all [`DirEntry`]s in the directory that are successfully read.
///
/// # Panics
///
/// If the provided path cannot be opened as a directory.
fn read_backup_dir(backup_dir_path: &Path) -> impl Iterator<Item = DirEntry> {
    std::fs::read_dir(backup_dir_path)
        .expect("failed to read non-finalized state backup directory")
        .filter_map(|entry| match entry {
            Ok(entry) => Some(entry),
            Err(io_err) => {
                tracing::warn!(
                    ?io_err,
                    "failed to read DirEntry in non-finalized state backup dir"
                );

                None
            }
        })
}

/// Accepts a [`DirEntry`] from the non-finalized state backup directory and
/// parses the filename into a block hash.
///
/// Returns the block hash and the file path if successful, or
/// returns None and deletes the file at the entry path otherwise.
fn process_backup_dir_entry(entry: DirEntry) -> Option<(block::Hash, PathBuf)> {
    let delete_file = || {
        if let Err(delete_error) = std::fs::remove_file(entry.path()) {
            tracing::warn!(?delete_error, "failed to delete backup block file");
        }
    };

    let block_file_name = match entry.file_name().into_string() {
        Ok(block_hash) => block_hash,
        Err(err) => {
            tracing::warn!(
                ?err,
                "failed to convert OsString to String, attempting to delete file"
            );

            delete_file();
            return None;
        }
    };

    let block_hash: block::Hash = match block_file_name.parse() {
        Ok(block_hash) => block_hash,
        Err(err) => {
            tracing::warn!(
                ?err,
                "failed to parse hex-encoded block hash from file name, attempting to delete file"
            );

            delete_file();
            return None;
        }
    };

    Some((block_hash, entry.path()))
}

#[cfg(test)]
mod tests {
    use zakura_chain::block::genesis::regtest_genesis_block;

    use super::*;

    #[test]
    fn backup_restore_derives_the_fdldf_deposit_for_the_block_height() {
        use crate::{service::finalized_state::FinalizedState, tests::FakeChainHelper, Config};
        use zakura_chain::parameters::{
            subsidy::FundingStreamReceiver,
            testnet::{
                ConfiguredActivationHeights, ConfiguredFundingStreamRecipient,
                ConfiguredFundingStreams, RegtestParameters,
            },
            Network,
        };

        let _guard = zakura_test::init();
        let network = Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu6_3: Some(1),
                nu7: Some(5),
                nu8: Some(6),
                nu9: None,
                ..Default::default()
            },
            funding_streams: Some(vec![ConfiguredFundingStreams {
                height_range: Some(Height(1)..Height(100)),
                recipients: Some(vec![ConfiguredFundingStreamRecipient {
                    receiver: FundingStreamReceiver::Fdldf,
                    numerator: 8,
                    addresses: None,
                }]),
            }]),
            ..Default::default()
        });
        let state = NonFinalizedState::new(&network);
        let finalized = FinalizedState::new(&Config::ephemeral(), &network).unwrap();
        let mut child = regtest_genesis_block();
        for _ in 0..6 {
            child = child.make_fake_child();
        }
        let expected = subsidy::deferred_pool_balance_change(Height(6), &network, None).unwrap();
        assert!(!expected.fdldf_value().is_zero());
        for cached in [0, 1] {
            let block = SemanticallyVerifiedBlock::from(child.clone())
                .with_deferred_pool_balance_change(Some(
                    DeferredPoolBalanceChange::zero().with_fdldf(Amount::try_from(cached).unwrap()),
                ));
            let restored = restore_pool_change(block, &state, &finalized.db).unwrap();
            assert_eq!(restored.deferred_pool_balance_change, Some(expected));
        }
    }

    /// The FDLDF change round trips, and a file written before it existed reads as a zero
    /// FDLDF change.
    #[test]
    fn backup_bytes_keep_the_fdldf_change_and_read_older_files() {
        let deferred = DeferredPoolBalanceChange::new(Amount::try_from(12).unwrap());
        let backup = NonFinalizedBlockBackup {
            block: regtest_genesis_block().into(),
            deferred_pool_balance_change: deferred.with_fdldf(Amount::try_from(8).unwrap()),
        };
        let bytes = backup.as_bytes();
        assert_eq!(
            NonFinalizedBlockBackup::from_bytes(bytes.clone()).unwrap(),
            backup
        );

        let older = bytes[..bytes.len() - size_of::<Amount>()].to_vec();
        assert_eq!(
            NonFinalizedBlockBackup::from_bytes(older)
                .unwrap()
                .deferred_pool_balance_change,
            deferred
        );
    }

    /// Corrupted negative trailing FDLDF changes are rejected at decode time, while
    /// negative leading deferred pool changes (ZIP 271 disbursements) remain valid.
    #[test]
    fn backup_bytes_reject_negative_fdldf_change() {
        let negative_deferred = DeferredPoolBalanceChange::new(Amount::try_from(-1000).unwrap());
        let valid_backup = NonFinalizedBlockBackup {
            block: regtest_genesis_block().into(),
            deferred_pool_balance_change: negative_deferred
                .with_fdldf(Amount::try_from(8).unwrap()),
        };
        let mut bytes = valid_backup.as_bytes();
        assert_eq!(
            NonFinalizedBlockBackup::from_bytes(bytes.clone()).unwrap(),
            valid_backup
        );

        let negative_fdldf = Amount::<zakura_chain::amount::NegativeAllowed>::try_from(-1000)
            .unwrap()
            .as_bytes();
        let len = bytes.len();
        bytes[len - size_of::<Amount>()..].copy_from_slice(&negative_fdldf);

        let error = NonFinalizedBlockBackup::from_bytes(bytes)
            .expect_err("negative trailing FDLDF change must be rejected");
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

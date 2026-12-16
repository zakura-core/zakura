//! Tests for the check of the finalized blocks against the shielded pool freezes.

use std::sync::Arc;

use zakura_chain::{
    amount::Amount,
    block::Block,
    parameters::{checkpoint::list::CheckpointList, FreezeHeightSource, Network},
    serialization::ZcashDeserializeInto,
    shielded_pool::ShieldedPool::Sapling,
    transaction::{arbitrary::transactions_from_blocks, LockTime, Transaction},
};

use crate::{
    service::finalized_state::RollbackFinalizedStateOptions,
    service::finalized_state::{
        disk_db::WriteDisk, DiskWriteBatch, FinalizedState, PRUNING_METADATA,
    },
    tests::FakeChainHelper,
    CheckpointVerifiedBlock, Config,
};

use super::*;

/// The height of the last Mainnet test block that the test chains use.
const LAST_VECTOR_HEIGHT: u32 = 10;

/// Returns a finalized state with the Mainnet test blocks up to [`LAST_VECTOR_HEIGHT`], then fake
/// blocks up to `tip`. The coinbase transaction of a fake block at a height in `sapling` has a
/// Sapling output.
fn finalized_chain(tip: u32, sapling: &[u32]) -> FinalizedState {
    let network = Network::Mainnet;
    let mut state = FinalizedState::new(&Config::ephemeral(), &network)
        .expect("opening an ephemeral finalized state succeeds");

    let mut sapling_outputs = transactions_from_blocks(network.block_iter())
        .find_map(|(_, tx)| match tx.as_ref() {
            Transaction::V4 {
                sapling_shielded_data: Some(data),
                ..
            } if tx.sapling_spends_per_anchor().next().is_none() => Some(data.clone()),
            _ => None,
        })
        .expect("the Mainnet test vectors have a V4 transaction with only Sapling outputs");
    // Moves no value into the pool, so the chain value pools stay valid.
    sapling_outputs.value_balance = Amount::zero();

    let mut parent: Option<Arc<Block>> = None;
    for height in 0..=tip {
        let block: Arc<Block> = match &parent {
            Some(parent) if height > LAST_VECTOR_HEIGHT => {
                // A fake child copies its parent's coinbase transaction, which is a V1
                // transaction in the test blocks. Its V4 copy can have a Sapling output.
                let mut block = Block::clone(&parent.make_fake_child());
                let coinbase = &block.transactions[0];
                let coinbase = Transaction::V4 {
                    inputs: coinbase.inputs().to_vec(),
                    outputs: coinbase.outputs().to_vec(),
                    lock_time: LockTime::unlocked(),
                    expiry_height: Height(0),
                    joinsplit_data: None,
                    sapling_shielded_data: sapling
                        .contains(&height)
                        .then(|| sapling_outputs.clone()),
                };
                block.transactions[0] = Arc::new(coinbase);
                Arc::new(block)
            }
            _ => network
                .block_map()
                .get(&height)
                .expect("the Mainnet test vectors have the block")
                .zcash_deserialize_into()
                .expect("the test vector is a valid block"),
        };
        state
            .commit_finalized_direct(
                CheckpointVerifiedBlock::from(block.clone()).into(),
                None,
                None,
                "test",
            )
            .expect("committing the test block succeeds");
        parent = Some(block);
    }

    state
}

/// Returns the Sapling pool frozen from `height`.
fn sapling_frozen_from(height: u32) -> ShieldedPoolFreezes {
    ShieldedPoolFreezes::default().with_configured_height(Sapling, Height(height))
}

/// Returns a checkpoint list with the genesis block, and the finalized blocks of `state` at
/// `heights`.
fn checkpoints(state: &FinalizedState, heights: &[u32]) -> CheckpointList {
    let hash = |height| {
        state
            .db
            .hash(Height(height))
            .expect("the checkpoint block is finalized")
    };
    let heights = std::iter::once(0).chain(heights.iter().copied().filter(|&height| height > 0));

    CheckpointList::from_list(heights.map(|height| (Height(height), hash(height))))
        .expect("the checkpoints are valid")
}

/// Returns the path of the check record of `state`.
fn record_path(state: &FinalizedState) -> PathBuf {
    state.db.path().join(CHECKED_FREEZES_FILE_NAME)
}

/// Returns the error for the Sapling component at `height`, frozen from `freeze_height`.
fn sapling_error(
    state: &FinalizedState,
    height: u32,
    freeze_height: u32,
) -> StoredChainFreezeError {
    StoredChainFreezeError::FrozenBlock {
        hash: state
            .db
            .hash(Height(height))
            .expect("the block is finalized"),
        height: Height(height),
        pool: Sapling,
        freeze: ShieldedPoolFreeze {
            height: Height(freeze_height),
            source: FreezeHeightSource::Configured,
        },
    }
}

/// The check refuses the lowest finalized block at or above the freeze height that has a
/// component in the frozen pool, and doesn't record the check. It ignores the blocks below the
/// freeze height, and up to the last checkpoint.
#[test]
fn finalized_blocks_in_a_frozen_pool_are_refused() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[12, 14]);
    let check = |freeze_height, last_checkpoint| {
        check_finalized_blocks(
            &state.db,
            &sapling_frozen_from(freeze_height),
            &checkpoints(&state, &[last_checkpoint]),
        )
    };

    let error = check(11, 0).expect_err("block 12 is in the frozen pool");
    assert_eq!(error, sapling_error(&state, 12, 11));
    assert!(
        error
            .to_string()
            .contains("zakurad rollback-state --network <NETWORK> --height 11"),
        "{error}"
    );
    assert!(!record_path(&state).exists());

    // Block 12 is below the freeze height, or at the last checkpoint.
    assert_eq!(check(13, 0), Err(sapling_error(&state, 14, 13)));
    assert_eq!(check(11, 12), Err(sapling_error(&state, 14, 11)));

    // Every block in the pool is below the freeze height, or at or below the last checkpoint.
    assert_eq!(check(15, 0), Ok(()));
    assert_eq!(check(11, 14), Ok(()));
    assert!(record_path(&state).exists());

    // Without a freeze, nothing is refused.
    assert_eq!(
        check_finalized_blocks(
            &state.db,
            &ShieldedPoolFreezes::default(),
            &checkpoints(&state, &[])
        ),
        Ok(())
    );
}

/// A pruned state refuses a check that must read blocks below its retention floor, and allows one
/// that starts at or above it.
#[test]
fn checks_below_the_pruning_floor_are_refused() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[14]);
    let pruning_metadata = state
        .db
        .db()
        .cf_handle(PRUNING_METADATA)
        .expect("the pruning metadata column family is opened from the running schema");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&pruning_metadata, (), Height(13));
    state
        .db
        .write_batch(batch)
        .expect("the retention floor is written");
    let check = |freeze_height| {
        check_finalized_blocks(
            &state.db,
            &sapling_frozen_from(freeze_height),
            &checkpoints(&state, &[]),
        )
    };

    assert_eq!(
        check(12),
        Err(StoredChainFreezeError::PrunedBlocks {
            from: Height(12),
            lowest_retained: Height(13),
        })
    );
    assert!(!record_path(&state).exists());

    assert_eq!(check(13), Err(sapling_error(&state, 14, 13)));
    assert_eq!(check(15), Ok(()));
}

/// The check skips only the blocks up to the highest checkpoint at or below the finalized tip,
/// and only when the finalized chain has that checkpoint's block. A checkpoint above the
/// finalized tip doesn't skip the blocks between the last stored checkpoint and the tip.
#[test]
fn checks_skip_only_the_blocks_that_a_stored_checkpoint_covers() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[12, 14]);
    let freezes = sapling_frozen_from(11);
    let above_tip = (Height(20), block::Hash([1; 32]));
    let check = |list: Vec<(Height, block::Hash)>| {
        let list = CheckpointList::from_list(list).expect("the checkpoints are valid");
        check_finalized_blocks(&state.db, &freezes, &list)
    };
    let stored = |height| {
        (
            Height(height),
            state
                .db
                .hash(Height(height))
                .expect("the block is finalized"),
        )
    };

    // The last checkpoint is above the tip, and block 13 is the last stored checkpoint.
    assert_eq!(
        check(vec![stored(0), stored(13), above_tip]),
        Err(sapling_error(&state, 14, 11))
    );

    // The only checkpoint below the tip is the genesis block.
    assert_eq!(
        check(vec![stored(0), above_tip]),
        Err(sapling_error(&state, 12, 11))
    );

    // The finalized chain doesn't have the block of the checkpoint at height 13.
    let other_block = (Height(13), stored(15).1);
    assert_eq!(
        check(vec![stored(0), other_block, above_tip]),
        Err(sapling_error(&state, 12, 11))
    );

    // Block 14 is the last stored checkpoint, so the blocks in the pool are skipped.
    assert_eq!(check(vec![stored(0), stored(14), above_tip]), Ok(()));
}

/// A check records the freeze heights and the finalized tip, and a later check with the same or a
/// higher freeze height only checks the blocks after that tip. A lower freeze height, an unset
/// one, or a tip that isn't in the finalized chain anymore makes the next check start from the
/// freeze height.
#[test]
fn checks_skip_the_blocks_that_a_previous_check_covered() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[14]);
    let path = record_path(&state);
    let tip = state.db.tip().expect("the state has blocks");
    let genesis_only = checkpoints(&state, &[]);
    let check =
        |freezes: &ShieldedPoolFreezes| check_finalized_blocks(&state.db, freezes, &genesis_only);
    let write_record = |tip: Option<(Height, block::Hash)>, sapling| {
        CheckedFreezes {
            tip,
            freeze_heights: ShieldedPoolFreezeHeights {
                sapling,
                ..Default::default()
            },
        }
        .write(path.clone())
    };

    // Without a freeze, the record has the tip and no height.
    assert_eq!(check(&ShieldedPoolFreezes::default()), Ok(()));
    assert_eq!(
        CheckedFreezes::read(&path),
        Some(CheckedFreezes {
            tip: Some(tip),
            freeze_heights: ShieldedPoolFreezeHeights::default(),
        })
    );

    // A record says that a check from height 13 covered the blocks up to the tip, so block 14
    // isn't checked again from height 13, or from a higher height.
    write_record(Some(tip), Some(Height(13)));
    assert_eq!(check(&sapling_frozen_from(13)), Ok(()));
    assert_eq!(
        CheckedFreezes::read(&path),
        Some(CheckedFreezes::new(&sapling_frozen_from(13), Some(tip)))
    );
    assert_eq!(check(&sapling_frozen_from(14)), Ok(()));

    // A lower freeze height than the recorded one.
    write_record(Some(tip), Some(Height(15)));
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );

    // A recorded tip that isn't in the finalized chain.
    let other_hash = state.db.hash(Height(15)).expect("the block is finalized");
    write_record(Some((tip.0, other_hash)), Some(Height(13)));
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );

    // A recorded tip below block 14.
    let below = (
        Height(13),
        state.db.hash(Height(13)).expect("the block is finalized"),
    );
    write_record(Some(below), Some(Height(13)));
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );

    // A check without the freeze records no height, so setting the height again checks the
    // blocks from it.
    write_record(Some(tip), Some(Height(13)));
    assert_eq!(check(&ShieldedPoolFreezes::default()), Ok(()));
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );

    // A missing record, from a crash before the check finished.
    std::fs::remove_file(&path).expect("the record exists");
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );

    // An invalid record.
    std::fs::write(&path, "tip_height = 16\n").expect("the record is writable");
    assert_eq!(
        check(&sapling_frozen_from(13)),
        Err(sapling_error(&state, 14, 13))
    );
}

/// A rollback lowers the tip of a record that covers the rolled back blocks to the new tip, so the
/// record still covers the blocks below it. It leaves a record whose tip isn't in the finalized
/// chain alone.
#[test]
fn rollback_shortens_the_record() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[14]);
    let path = record_path(&state);
    let hash = |height| {
        state
            .db
            .hash(Height(height))
            .expect("the block is finalized")
    };
    let rollback = |target| {
        state
            .db
            .rollback_for_test(
                &Network::Mainnet,
                RollbackFinalizedStateOptions {
                    target_height: Height(target),
                    keep_rolled_back_blocks: false,
                    max_checkpoint_height: None,
                },
            )
            .expect("the rollback succeeds")
    };
    let check = || {
        check_finalized_blocks(
            &state.db,
            &sapling_frozen_from(13),
            &checkpoints(&state, &[]),
        )
    };

    let not_in_chain = CheckedFreezes::new(&sapling_frozen_from(13), Some((Height(16), hash(15))));
    not_in_chain.write(path.clone());
    rollback(15);
    assert_eq!(CheckedFreezes::read(&path), Some(not_in_chain));

    CheckedFreezes::new(&sapling_frozen_from(13), Some((Height(15), hash(15)))).write(path.clone());
    rollback(14);
    assert_eq!(
        CheckedFreezes::read(&path),
        Some(CheckedFreezes::new(
            &sapling_frozen_from(13),
            Some((Height(14), hash(14)))
        ))
    );
    // The record covers block 14, which has a Sapling output.
    assert_eq!(check(), Ok(()));
}

/// Before pruning deletes blocks that the record doesn't cover, a process that checked the blocks
/// at startup advances the record to the finalized tip, so a later start doesn't need the pruned
/// blocks. A process that didn't check them leaves the record alone.
#[test]
fn pruning_advances_the_record_of_the_startup_check() {
    let _init_guard = zakura_test::init();

    let state = finalized_chain(16, &[]);
    let path = record_path(&state);
    let tip = state.db.tip().expect("the state has blocks");
    let block_12 = (
        Height(12),
        state.db.hash(Height(12)).expect("the block is finalized"),
    );
    let started_at_12 = CheckedFreezes::new(&sapling_frozen_from(11), Some(block_12));
    started_at_12.write(path.clone());

    // This process didn't run the check.
    state
        .db
        .advance_shielded_pool_freeze_check_before_pruning(Height(15));
    assert_eq!(CheckedFreezes::read(&path), Some(started_at_12.clone()));

    // This process checked the blocks up to 12 at startup.
    *state
        .db
        .checked_shielded_pool_freezes()
        .0
        .lock()
        .expect("the test doesn't panic while it holds the lock") = Some(started_at_12.clone());

    // Pruning below 13 deletes only blocks that the record covers.
    state
        .db
        .advance_shielded_pool_freeze_check_before_pruning(Height(13));
    assert_eq!(CheckedFreezes::read(&path), Some(started_at_12));

    state
        .db
        .advance_shielded_pool_freeze_check_before_pruning(Height(14));
    let advanced = CheckedFreezes::new(&sapling_frozen_from(11), Some(tip));
    assert_eq!(CheckedFreezes::read(&path), Some(advanced));

    // A later start with the same freeze heights doesn't need the pruned blocks.
    let pruning_metadata = state
        .db
        .db()
        .cf_handle(PRUNING_METADATA)
        .expect("the pruning metadata column family is opened from the running schema");
    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&pruning_metadata, (), Height(14));
    state
        .db
        .write_batch(batch)
        .expect("the retention floor is written");
    assert_eq!(
        check_finalized_blocks(
            &state.db,
            &sapling_frozen_from(11),
            &checkpoints(&state, &[])
        ),
        Ok(())
    );
}

/// The record is read back as written, and a record with a missing, unknown, repeated or invalid
/// field isn't read.
#[test]
fn check_records_round_trip() {
    let _init_guard = zakura_test::init();

    let hash: block::Hash = "00040fe8ec8471911baa1db1266ea15dd06b4a8a5c453883c000b031973dce08"
        .parse()
        .expect("the hash is valid");
    let records = [
        CheckedFreezes::default(),
        CheckedFreezes {
            tip: Some((Height(16), hash)),
            freeze_heights: ShieldedPoolFreezeHeights {
                sapling: Some(Height(13)),
                orchard: None,
                ironwood: Some(Height(20)),
            },
        },
    ];
    for record in records {
        let contents = record.to_file_contents();
        assert_eq!(
            CheckedFreezes::from_file_contents(&contents),
            Some(record),
            "{contents}"
        );
    }

    let valid = format!("tip_height = 16\ntip_hash = \"{hash}\"\nsapling = 13\n");
    assert!(CheckedFreezes::from_file_contents(&valid).is_some());
    for invalid in [
        format!("tip_hash = \"{hash}\"\n"),
        "tip_height = 16\n".to_string(),
        format!("{valid}sprout = 1\n"),
        format!("{valid}sapling = 14\n"),
        format!("{valid}orchard = -1\n"),
        format!("tip_height = 16\ntip_hash = {hash}\n"),
        "tip_height\n".to_string(),
    ] {
        assert_eq!(
            CheckedFreezes::from_file_contents(&invalid),
            None,
            "{invalid}"
        );
    }
}

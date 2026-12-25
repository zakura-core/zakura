//! Decide which results of an offline build can be included in a release.

use thiserror::Error;
use zakura_chain::{
    block::Height,
    parameters::{HardcodedRecoveryTrees, RecoveryRoot, ShieldedPoolFreezes},
    recovery_tree::{Sapling, CLOSED_POOL_DEPTH},
    shielded_pool::ShieldedPool,
};

use super::{
    stored_blocks, PoolBuild, RecoveryTreeBlockError, RecoveryTreeBuildError, RecoveryTreeBuilder,
};

/// Why a requested recovery value was left out of the generated constants.
#[derive(Debug, Error)]
pub enum RecoveryTreeOmission {
    /// Sapling is still open.
    #[error("no final Sapling root: no height is set from which the Sapling pool is frozen")]
    NoFreeze,
    /// Sapling never had a block before the freeze.
    #[error("no final Sapling root: the pool has no blocks before the freeze")]
    NoSaplingBlocks,
    /// The build has not reached the block before the freeze.
    #[error("no final Sapling root: the build ended at height {}, see --to", .0.0)]
    Incomplete(Height),
    /// The database does not yet establish finality.
    #[error("no final Sapling root: the freeze is only final at height {}, but the database ends at height {}", .0.0, .1.0)]
    Pending(Height, Height),
    /// The chain did not follow the freeze.
    #[error("no final Sapling root: block {} has a Sapling spend or output after the freeze began", .0.0)]
    SaplingUse(Height),
    /// The stored blocks cannot establish compliance with the freeze.
    #[error("no final Sapling root: cannot verify the freeze: {0}")]
    Unverified(#[from] RecoveryTreeBlockError),
    /// The block ending the Sapling tree is unavailable.
    #[error("no final Sapling root: the block before the freeze is missing")]
    MissingBlock,
    /// Starting here would skip required Ironwood roots.
    #[error("no Ironwood frontier: recovery activates at height {}, and nodes must start before that, see --to", .0.0)]
    IronwoodAfterActivation(Height),
}

impl RecoveryTreeBuilder {
    /// Returns release constants and the reasons for withholding requested values.
    ///
    /// Once the database reaches freeze finality, checks the full window even if the build stopped earlier.
    /// This does not change the trees or the ordinary reports.
    pub fn hardcoded_values(
        &self,
    ) -> Result<(HardcodedRecoveryTrees, Vec<RecoveryTreeOmission>), RecoveryTreeBuildError> {
        let mut values = HardcodedRecoveryTrees::NONE;
        let mut omissions = Vec::new();
        let Some((height, _)) = self.built_block()? else {
            return Ok((values, omissions));
        };
        let network = self.db.network();
        if let Some(build) = &self.sapling {
            if network
                .recovery_tree_blocks(ShieldedPool::Sapling)
                .is_some()
            {
                match self.check_sapling_freeze(build, height) {
                    Ok(()) => {
                        values.sapling = build
                            .last_block(&self.db, height)?
                            .map(|(last, hash)| RecoveryRoot::new(last, hash, &build.tree))
                    }
                    Err(reason) => omissions.push(reason),
                }
            }
        }
        if let Some(build) = &self.orchard {
            values.orchard = build.frontier(&self.db, height)?;
        }
        if let (Some(build), Some(range)) = (
            &self.ironwood,
            network.hardcoded_recovery_tree_blocks(ShieldedPool::Ironwood),
        ) {
            if height >= range.end {
                omissions.push(RecoveryTreeOmission::IronwoodAfterActivation(range.end));
            } else {
                values.ironwood = build.frontier(&self.db, height)?;
            }
        }
        Ok((values, omissions))
    }

    fn check_sapling_freeze(
        &self,
        build: &PoolBuild<Sapling, CLOSED_POOL_DEPTH>,
        height: Height,
    ) -> Result<(), RecoveryTreeOmission> {
        use RecoveryTreeOmission::*;
        let freeze = build.blocks.end;
        if freeze == Height::MAX {
            return Err(NoFreeze);
        }
        if build.blocks.is_empty() {
            return Err(NoSaplingBlocks);
        }
        if self.next_height < freeze {
            return Err(Incomplete(height));
        }
        let tip = self.db.finalized_tip_height().ok_or(MissingBlock)?;
        let final_at = Height(freeze.0 + ShieldedPoolFreezes::BLOCKS_UNTIL_FINAL);
        if tip < final_at {
            return Err(Pending(final_at, tip));
        }
        for block in stored_blocks(&self.db, freeze..Height(final_at.0 + 1)) {
            let (height, transactions) = block?;
            if transactions
                .iter()
                .any(|tx| tx.uses_shielded_pool(ShieldedPool::Sapling))
            {
                return Err(SaplingUse(height));
            }
        }
        Ok(())
    }
}

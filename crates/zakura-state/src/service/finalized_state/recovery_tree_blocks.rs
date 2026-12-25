//! Decides which blocks have the notes of each recovery tree.

use std::ops::Range;

use zakura_chain::{block::Height, parameters::Network, shielded_pool::ShieldedPool};

/// Like [`Network::recovery_tree_blocks`], but the Sapling tree ends at `sapling_freeze`, the height at which
/// that pool is frozen, if there is one.
pub(super) fn recovery_tree_blocks_until_freeze(
    network: &Network,
    pool: ShieldedPool,
    sapling_freeze: Option<Height>,
) -> Option<Range<Height>> {
    let blocks = network.recovery_tree_blocks(pool)?;
    let end = match (pool, sapling_freeze) {
        (ShieldedPool::Sapling, Some(freeze)) => blocks.end.min(freeze),
        _ => blocks.end,
    };

    Some(blocks.start..end)
}

/// Returns the last of `blocks` that is not above `height`, if there is one.
pub(super) fn last_block(blocks: &Range<Height>, height: Height) -> Option<Height> {
    let last = height.min(blocks.end.previous().ok()?);
    blocks.contains(&last).then_some(last)
}

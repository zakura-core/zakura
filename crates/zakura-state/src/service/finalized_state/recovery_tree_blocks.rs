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

/// Returns the blocks that a node adds to the tree of `pool` that it stores, or `None` if nodes do
/// not store that tree.
///
/// They come after the hardcoded frontier, if `network` has one. If it does not, nodes build the
/// Orchard tree only if recovery activates, because it has no final root before that. For Sapling,
/// nodes use a pinned root or replay the blocks instead of storing a frontier.
pub(super) fn stored_recovery_tree_blocks(
    network: &Network,
    pool: ShieldedPool,
) -> Option<Range<Height>> {
    let blocks = network.recovery_tree_blocks(pool)?;
    if let Some(frontier) = network.recovery_trees().frontier(pool) {
        return Some(Height(frontier.end.height.0 + 1)..blocks.end);
    }

    let is_stored = match pool {
        ShieldedPool::Sapling => false,
        ShieldedPool::Orchard => network.recovery_activation_height().is_some(),
        ShieldedPool::Ironwood => true,
    };
    (is_stored && !blocks.is_empty()).then_some(blocks)
}

/// Returns the last of `blocks` that is not above `height`, if there is one.
pub(super) fn last_block(blocks: &Range<Height>, height: Height) -> Option<Height> {
    let last = height.min(blocks.end.previous().ok()?);
    blocks.contains(&last).then_some(last)
}

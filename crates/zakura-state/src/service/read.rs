//! Shared state reading code.
//!
//! Used by [`StateService`][1] and [`ReadStateService`][2] to read from the
//! best [`Chain`][5] in the [`NonFinalizedState`][3], and the database in the
//! [`FinalizedState`][4].
//!
//! [1]: service::StateService
//! [2]: service::ReadStateService
//! [3]: service::non_finalized_state::NonFinalizedState
//! [4]: service::finalized_state::FinalizedState
//! [5]: service::non_finalized_state::Chain

// Tidy up some doc links
#[allow(unused_imports)]
use crate::service;

pub mod address;
pub mod block;
pub mod chain_tips;
pub mod difficulty;
pub mod find;
pub mod historical_tree;
pub mod pq_key;
pub mod tree;

#[cfg(test)]
mod tests;

pub use address::{
    balance::transparent_balance,
    tx_id::transparent_tx_ids,
    utxo::{address_utxos, AddressUtxos},
};
pub use block::{
    any_block, any_raw_transaction, any_transaction, any_utxo, block, block_and_size, block_header,
    block_header_result, block_info, block_info_by_hash_or_best_chain_height, mined_transaction,
    mined_transaction_ids, parent_inputs, raw_block, transaction_hashes_for_any_block,
    transaction_hashes_for_block, unspent_utxo,
};
pub use pq_key::{
    balance::pq_key_balance,
    tx_id::pq_key_tx_ids,
    utxo::{pq_key_utxos, PqKeyUtxos},
};

#[cfg(feature = "indexer")]
pub use block::spending_transaction_hash;

pub use chain_tips::{chain_tips, ChainTipInfo, ChainTipStatus, SelectedHeaders};

pub use find::{
    best_tip, block_locator, depth, finalized_state_contains_block_hash, find_chain_hashes,
    find_chain_headers, hash_by_height, height_by_hash, next_median_time_past,
    non_finalized_state_contains_block_hash, tip, tip_height, tip_with_value_balance,
};
pub use historical_tree::{
    derive_historical_frontiers, DerivedFrontiers, HistoricalTreeCache, MAX_CACHED_FRONTIERS,
};
pub(crate) use tree::{
    check_historical_ironwood_subtrees_available, check_historical_orchard_subtrees_available,
    check_historical_sapling_subtrees_available, ironwood_subtrees_with_gaps,
    orchard_subtrees_with_gaps, sapling_subtrees_with_gaps,
};
pub use tree::{
    contiguous_subtrees_from, ironwood_subtrees, ironwood_tree, merge_published_subtrees,
    orchard_subtrees, orchard_tree, retain_subtrees_completed_at_or_below, sapling_subtrees,
    sapling_tree,
};

#[cfg(test)]
#[allow(unused_imports)]
pub use address::utxo::ADDRESS_HEIGHTS_FULL_RANGE;

/// If a finalized state query is interrupted by a new finalized block,
/// retry this many times.
///
/// Once we're at the tip, we expect up to 2 blocks to arrive at the same time.
/// If any more arrive, the client should wait until we're synchronised with our peers.
pub const FINALIZED_STATE_QUERY_RETRIES: usize = 3;

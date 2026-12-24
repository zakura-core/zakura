//! Reads everything the block verifier needs from a body, before the checks that need state.
//!
//! These steps depend only on the body, and each one visits every transaction. [`BodyIndex::new`]
//! runs them beside each other in one Rayon job, so a large block waits for the longest step
//! instead of for their sum.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use rayon::prelude::*;

use zakura_chain::{
    block::{AuthDataDigests, BlockRef, Height},
    parameters::Network,
    transaction::{self, UnminedTxId},
    transparent,
};
use zakura_state::ValidateContextError;

use super::{check, VerifyBlockError};
use crate::error::BlockError;

/// What a body says about itself.
///
/// The header commits to the other fields only if `binding` holds. The verifier must return a
/// `binding` failure before it blames any of them on the header.
pub(super) struct BodyIndex {
    /// Whether the body holds one coinbase transaction, first, and shielded actions within the
    /// block limits.
    pub rules: Result<(), VerifyBlockError>,
    /// Whether the header commits to the body's transaction IDs.
    pub binding: Result<(), BlockError>,
    /// Whether no two transactions spend the same output.
    pub unique_spends: Result<(), ValidateContextError>,
    /// The authorizing-data digests, if the body carries its transactions' unmined IDs.
    pub auth_data_digests: Option<AuthDataDigests>,
    /// The outputs that the block creates.
    pub created: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    /// The hashes of the transactions that create those outputs.
    pub creators: HashSet<transaction::Hash>,
    /// The outputs that the block spends and does not create, in block order.
    pub external_inputs: Arc<[transparent::OutPoint]>,
}

impl BodyIndex {
    /// Reads `block`, whose coinbase claims `height` and whose transactions have `hashes` in
    /// block order, and `ids` if the body carries its unmined IDs.
    ///
    /// This is CPU-heavy, so call it on Rayon.
    ///
    /// # Panics
    ///
    /// If the block has no coinbase height.
    pub(super) fn new(
        network: &Network,
        height: Height,
        block: &BlockRef,
        hashes: &[transaction::Hash],
        ids: Option<&[UnminedTxId]>,
    ) -> Self {
        let from_ids = || {
            rayon::join(
                || check::merkle_root_validity(network, block, hashes),
                || ids.map(AuthDataDigests::from_unmined_ids),
            )
        };
        let from_transactions = || {
            let rules = check::coinbase_is_first(block)
                .map_err(VerifyBlockError::from)
                .and_then(|_| {
                    Ok(check::shielded_action_limits_are_valid(
                        block.transactions(),
                        height,
                        network,
                    )?)
                });
            let spends = Self::spends(block);
            let (unique_spends, (created, creators)) = rayon::join(
                || check::transparent_spends_are_unique(&spends),
                || {
                    let created = transparent::new_ordered_outputs(block, hashes);
                    let creators = created.keys().map(|outpoint| outpoint.hash).collect();
                    (created, creators)
                },
            );
            let external_inputs = spends
                .into_iter()
                .map(|(_, outpoint)| outpoint)
                .filter(|outpoint| !created.contains_key(outpoint))
                .collect();
            (rules, unique_spends, created, creators, external_inputs)
        };
        let (
            (binding, auth_data_digests),
            (rules, unique_spends, created, creators, external_inputs),
        ) = rayon::join(from_ids, from_transactions);
        Self {
            rules,
            binding,
            unique_spends,
            auth_data_digests,
            created,
            creators,
            external_inputs,
        }
    }

    /// Every output that `block` spends, in block order, with its spender's place in the block.
    pub(super) fn spends(block: &BlockRef) -> Vec<(usize, transparent::OutPoint)> {
        block
            .parallel_transactions()
            .enumerate()
            .with_min_len(check::MIN_TRANSACTIONS_PER_TASK)
            .flat_map_iter(|(spender, transaction)| {
                transaction
                    .spent_outpoints()
                    .map(move |outpoint| (spender, outpoint))
            })
            .collect()
    }
}

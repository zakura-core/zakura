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
            let grouped = (4096..=65_536).contains(&hashes.len());
            let rules = || {
                check::coinbase_is_first(block)
                    .map_err(VerifyBlockError::from)
                    .and_then(|_| {
                        Ok(check::block_action_limits_are_valid(
                            block, height, network,
                        )?)
                    })
            };
            let creators = || {
                let creates: Vec<bool> = block
                    .parallel_transactions()
                    .with_min_len(check::MIN_TRANSACTIONS_PER_TASK)
                    .map(|tx| !tx.outputs().is_empty() || !tx.pq_outputs().is_empty())
                    .collect();
                let keys = hashes
                    .iter()
                    .zip(creates)
                    .filter_map(|(hash, creates)| creates.then_some(*hash));
                if grouped {
                    let mut creators = HashSet::with_capacity(hashes.len());
                    creators.extend(keys);
                    creators
                } else {
                    keys.collect()
                }
            };
            let created = || transparent::new_ordered_outputs(block, hashes);
            let spends = || {
                let spends = Self::spends(block);
                // Give four groups at least 1,024 spends each on average. The upper
                // bound caps the candidate input array at 65,536 outpoints (2.25 MiB).
                let (unique, candidate) = if grouped && (4096..=65_536).contains(&spends.len()) {
                    rayon::join(
                        || check::grouped_spends_are_unique(&spends),
                        || external_candidate(&spends),
                    )
                } else {
                    (check::transparent_spends_are_unique(&spends), None)
                };
                (spends, unique, candidate)
            };
            let ((rules, creators), (created, (spends, unique_spends, candidate))) = rayon::join(
                || rayon::join(rules, creators),
                || rayon::join(created, spends),
            );
            // Each created outpoint has a hash in creators. On overlap,
            // compare the full outpoint, including its output index.
            let external_inputs = match candidate {
                Some((parents, inputs)) if parents.is_disjoint(&creators) => inputs,
                _ => {
                    let external: Vec<_> = spends
                        .into_par_iter()
                        .with_min_len(1024)
                        .map(|(_, outpoint)| outpoint)
                        .filter(|outpoint| !created.contains_key(outpoint))
                        .collect();
                    external.into()
                }
            };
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

/// Keep the original order and multiplicity while collecting distinct input sources.
/// More than 64 sources take the ordinary lookup path to bound speculative work.
fn external_candidate(
    spends: &[(usize, transparent::OutPoint)],
) -> Option<(HashSet<transaction::Hash>, Arc<[transparent::OutPoint]>)> {
    let mut parents = HashSet::new();
    let mut previous = None;
    for (_, outpoint) in spends {
        if previous != Some(outpoint.hash) {
            parents.insert(outpoint.hash);
            if parents.len() > 64 {
                return None;
            }
            previous = Some(outpoint.hash);
        }
    }
    let inputs = spends.iter().map(|(_, outpoint)| *outpoint).collect();
    Some((parents, inputs))
}

#[cfg(test)]
mod grouped_tests {
    use super::*;

    fn op(parent: u8, index: u32) -> transparent::OutPoint {
        transparent::OutPoint {
            hash: transaction::Hash([parent; 32]),
            index,
        }
    }

    #[test]
    fn conflicts_preserve_spender_and_error_order() {
        let mut spends: Vec<_> = (0..4096).map(|i| (i as usize, op(1, i))).collect();
        spends[3] = (2, op(1, 2));
        spends[4] = (4, op(2, 2));
        assert!(check::grouped_spends_are_unique(&spends).is_ok());

        // Group 3 conflicts before group 0. The repeated outpoint at index 2
        // belongs to one spender, so the block-level check accepts it.
        spends[9] = (9, op(1, 7));
        spends[10] = (10, op(1, 0));
        let first = check::transparent_spends_are_unique(&spends).unwrap_err();
        let grouped = check::grouped_spends_are_unique(&spends).unwrap_err();
        assert_eq!(format!("{first:?}"), format!("{grouped:?}"));

        let skewed = [(0, op(1, 0)), (1, op(2, 0)), (2, op(1, 0))];
        assert!(check::grouped_spends_are_unique(&skewed).is_err());
    }

    #[test]
    fn external_sources_keep_order_and_stop_at_limit() {
        let mut spends: Vec<_> = (0..64).map(|i| (0, op(i, 0))).collect();
        spends.push((0, op(1, 0)));
        spends.push((1, op(1, u32::MAX)));
        let (parents, inputs) = external_candidate(&spends).unwrap();
        assert_eq!(parents.len(), 64);
        assert!(inputs.iter().copied().eq(spends.iter().map(|(_, op)| *op)));
        assert!(!parents.is_disjoint(&HashSet::from([op(1, 3).hash])));
        assert!(parents.is_disjoint(&HashSet::from([op(64, 0).hash])));
        spends.push((2, op(64, 0)));
        assert!(external_candidate(&spends).is_none());
    }
}

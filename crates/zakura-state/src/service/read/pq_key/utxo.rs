//! PQ key index UTXO queries.
//!
//! In the functions in this module:
//!
//! The block write task commits blocks to the finalized state before updating
//! `chain` with a cached copy of the best non-finalized chain from
//! `NonFinalizedState.chain_set`. Then the block commit task can commit additional blocks to
//! the finalized state after we've cloned the `chain`.
//!
//! This means that some blocks can be in both:
//! - the cached [`Chain`], and
//! - the shared finalized [`ZakuraDb`] reference.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    ops::RangeInclusive,
};

use zakura_chain::{
    block::{self, Height},
    transaction, transparent,
};

use crate::{
    service::{
        finalized_state::ZakuraDb,
        non_finalized_state::Chain,
        read::{chain_extending_finalized_tip, FINALIZED_STATE_QUERY_RETRIES},
    },
    BoxError, OutputLocation, TransactionLocation, TransparentIndexesUnavailable,
};

/// The unspent PQ outputs of a PQ key query, and the IDs of the transactions that create them.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PqKeyUtxos {
    /// The unspent PQ outputs, which carry the key they are locked to.
    utxos: BTreeMap<OutputLocation, transparent::PqOutput>,

    /// The transaction IDs for each [`OutputLocation`] in `utxos`.
    tx_ids: BTreeMap<TransactionLocation, transaction::Hash>,
}

impl PqKeyUtxos {
    /// Creates a new set of PQ key UTXOs.
    pub fn new(
        utxos: BTreeMap<OutputLocation, transparent::PqOutput>,
        tx_ids: BTreeMap<TransactionLocation, transaction::Hash>,
    ) -> Self {
        Self { utxos, tx_ids }
    }

    /// Returns each unspent PQ output, the ID of its transaction, and its location, in chain
    /// order across all keys. The output index in the location counts the transaction's legacy
    /// outputs first.
    pub fn utxos(
        &self,
    ) -> impl Iterator<Item = (&transparent::PqOutput, &transaction::Hash, &OutputLocation)> {
        self.utxos.iter().map(|(out_loc, output)| {
            (
                output,
                self.tx_ids
                    .get(&out_loc.transaction_location())
                    .expect("PQ key indexes are consistent"),
                out_loc,
            )
        })
    }
}

/// Returns the unspent PQ outputs locked to the supplied keys, in chain order, and the IDs of
/// the transactions that create them.
///
/// If the keys do not exist in the non-finalized `chain` or finalized `db`, returns an empty
/// list.
///
/// # Errors
///
/// Returns [`TransparentIndexesUnavailable`] if `db` skips transparent indexes.
pub fn pq_key_utxos<C>(
    chain: Option<C>,
    db: &ZakuraDb,
    keys: HashSet<transparent::PqLock>,
) -> Result<PqKeyUtxos, BoxError>
where
    C: AsRef<Chain>,
{
    db.check_transparent_indexes_available()?;

    let mut utxo_error = None;

    // Retry the finalized UTXO query if it was interrupted by a finalizing block,
    // and the non-finalized chain doesn't overlap the changed heights.
    for _ in 0..=FINALIZED_STATE_QUERY_RETRIES {
        let (finalized_utxos, finalized_tip_range, finalized_tip) = finalized_pq_utxos(db, &keys)?;
        // Ignore the chain if finalization committed a different fork after the query took it.
        let chain = chain_extending_finalized_tip(chain.as_ref(), finalized_tip);

        // Apply the non-finalized UTXO changes.
        match chain_pq_utxo_changes(chain.as_ref(), &keys, finalized_tip_range) {
            Ok((created_chain_utxos, spent_chain_utxos)) => {
                let chain_transaction_locations = created_chain_utxos
                    .keys()
                    .map(|output_location| output_location.transaction_location())
                    .collect();
                let utxos =
                    apply_utxo_changes(finalized_utxos, created_chain_utxos, spent_chain_utxos);
                let tx_ids = lookup_tx_ids_for_utxos(
                    chain.as_ref(),
                    db,
                    &chain_transaction_locations,
                    &utxos,
                );

                return Ok(PqKeyUtxos::new(utxos, tx_ids));
            }

            Err(chain_utxo_error) => utxo_error = Some(Err(chain_utxo_error)),
        }
    }

    utxo_error.expect("unexpected missing error: attempts should set error or return")
}

/// Returns the unspent PQ outputs locked to `keys` in the finalized chain, the finalized tip
/// heights the UTXOs were queried at, and the last finalized tip.
fn finalized_pq_utxos(
    db: &ZakuraDb,
    keys: &HashSet<transparent::PqLock>,
) -> Result<
    (
        BTreeMap<OutputLocation, transparent::PqOutput>,
        Option<RangeInclusive<Height>>,
        Option<(Height, block::Hash)>,
    ),
    TransparentIndexesUnavailable,
> {
    // # Correctness
    //
    // The StateService can commit additional blocks while we are querying PQ UTXOs.

    // Check if the finalized state changed while we were querying it
    let start_finalized_tip = db.finalized_tip_height();

    let finalized_utxos = db.partial_finalized_pq_utxos(keys)?;

    let end_finalized_tip = db.tip();

    let finalized_tip_range = if let (Some(start_finalized_tip), Some((end_finalized_tip, _))) =
        (start_finalized_tip, end_finalized_tip)
    {
        Some(start_finalized_tip..=end_finalized_tip)
    } else {
        // State is empty
        None
    };

    Ok((finalized_utxos, finalized_tip_range, end_finalized_tip))
}

/// Returns the PQ UTXO changes (created and spent) for `keys` in the non-finalized chain,
/// matching or overlapping the UTXOs for the `finalized_tip_range`.
///
/// If the keys do not exist in the non-finalized `chain`, returns empty lists.
fn chain_pq_utxo_changes<C>(
    chain: Option<C>,
    keys: &HashSet<transparent::PqLock>,
    finalized_tip_range: Option<RangeInclusive<Height>>,
) -> Result<
    (
        BTreeMap<OutputLocation, transparent::PqOutput>,
        BTreeSet<OutputLocation>,
    ),
    BoxError,
>
where
    C: AsRef<Chain>,
{
    let key_count = keys.len();

    let finalized_tip_range = match finalized_tip_range {
        Some(finalized_tip_range) => finalized_tip_range,
        None => {
            assert!(
                chain.is_none(),
                "unexpected non-finalized chain when finalized state is empty"
            );

            debug!(
                ?finalized_tip_range,
                ?key_count,
                "chain PQ key UTXO query: state is empty, no UTXOs available",
            );

            return Ok(Default::default());
        }
    };

    // # Correctness
    //
    // We can compensate for deleted UTXOs by applying the overlapping non-finalized UTXO changes.

    // Check if the finalized and non-finalized states match or overlap
    let required_min_non_finalized_root = finalized_tip_range.start().0 + 1;

    // Work out if we need to compensate for finalized query results from multiple heights:
    // - Ok contains the finalized tip height (no need to compensate)
    // - Err contains the required non-finalized chain overlap
    let finalized_tip_status = required_min_non_finalized_root..=finalized_tip_range.end().0;
    let finalized_tip_status = if finalized_tip_status.is_empty() {
        let finalized_tip_height = *finalized_tip_range.end();
        Ok(finalized_tip_height)
    } else {
        let required_non_finalized_overlap = finalized_tip_status;
        Err(required_non_finalized_overlap)
    };

    if chain.is_none() {
        if finalized_tip_status.is_ok() {
            debug!(
                ?finalized_tip_status,
                ?required_min_non_finalized_root,
                ?finalized_tip_range,
                ?key_count,
                "chain PQ key UTXO query: \
                 finalized chain is consistent, and non-finalized chain is empty",
            );

            return Ok(Default::default());
        } else {
            // We can't compensate for inconsistent database queries,
            // because the non-finalized chain is empty.
            debug!(
                ?finalized_tip_status,
                ?required_min_non_finalized_root,
                ?finalized_tip_range,
                ?key_count,
                "chain PQ key UTXO query: \
                 finalized tip query was inconsistent, but non-finalized chain is empty",
            );

            return Err("unable to get PQ UTXOs: \
                        state was committing a block, and non-finalized chain is empty"
                .into());
        }
    }

    let chain = chain.unwrap();
    let chain = chain.as_ref();

    let non_finalized_root = chain.non_finalized_root_height();
    let non_finalized_tip = chain.non_finalized_tip_height();

    assert!(
        non_finalized_root.0 <= required_min_non_finalized_root,
        "unexpected chain gap: the best chain is updated after its previous root is finalized",
    );

    match finalized_tip_status {
        Ok(finalized_tip_height) => {
            // If we've already committed this entire chain, ignore its UTXO changes.
            // This is more likely if the non-finalized state is just getting started.
            if finalized_tip_height >= non_finalized_tip {
                debug!(
                    ?non_finalized_root,
                    ?non_finalized_tip,
                    ?finalized_tip_status,
                    ?finalized_tip_range,
                    ?key_count,
                    "chain PQ key UTXO query: \
                     non-finalized blocks have all been finalized, no new UTXO changes",
                );

                return Ok(Default::default());
            }
        }

        Err(ref required_non_finalized_overlap) => {
            // We can't compensate for inconsistent database queries,
            // because the non-finalized chain is below the inconsistent query range.
            if *required_non_finalized_overlap.end() > non_finalized_tip.0 {
                debug!(
                    ?non_finalized_root,
                    ?non_finalized_tip,
                    ?finalized_tip_status,
                    ?finalized_tip_range,
                    ?key_count,
                    "chain PQ key UTXO query: \
                     finalized tip query was inconsistent, \
                     and some inconsistent blocks are missing from the non-finalized chain",
                );

                return Err("unable to get PQ UTXOs: \
                            state was committing a block, \
                            that is missing from the non-finalized chain"
                    .into());
            }

            // Correctness: some finalized UTXOs might have duplicate creates or spends,
            // but we've just checked they can be corrected by applying the non-finalized UTXO changes.
            assert!(
                required_non_finalized_overlap
                    .clone()
                    .all(|height| chain.blocks.contains_key(&Height(height))),
                "UTXO query inconsistency: chain must contain required overlap blocks",
            );
        }
    }
    Ok(chain.partial_pq_utxo_changes(keys))
}

/// Combines the supplied finalized and non-finalized UTXOs,
/// removes the spent UTXOs, and returns the result.
fn apply_utxo_changes(
    finalized_utxos: BTreeMap<OutputLocation, transparent::PqOutput>,
    created_chain_utxos: BTreeMap<OutputLocation, transparent::PqOutput>,
    spent_chain_utxos: BTreeSet<OutputLocation>,
) -> BTreeMap<OutputLocation, transparent::PqOutput> {
    // Correctness: combine the created UTXOs, then remove spent UTXOs,
    // to compensate for overlapping finalized and non-finalized blocks.
    finalized_utxos
        .into_iter()
        .chain(created_chain_utxos)
        .filter(|(utxo_location, _output)| !spent_chain_utxos.contains(utxo_location))
        .collect()
}

/// Returns the [`transaction::Hash`]es containing the supplied UTXOs.
///
/// A transaction in `chain_transaction_locations` is read from the non-finalized `chain`,
/// and every other transaction from the finalized `db`. `chain_transaction_locations` must be
/// the locations of the UTXOs that `chain` created, so a UTXO read from `db` never gets the
/// hash of a `chain` block that a different finalized block has replaced at the same height.
///
/// # Panics
///
/// If any UTXO is not in the supplied state.
fn lookup_tx_ids_for_utxos<C>(
    chain: Option<C>,
    db: &ZakuraDb,
    chain_transaction_locations: &BTreeSet<TransactionLocation>,
    utxos: &BTreeMap<OutputLocation, transparent::PqOutput>,
) -> BTreeMap<TransactionLocation, transaction::Hash>
where
    C: AsRef<Chain>,
{
    // Get the unique set of transaction locations
    let transaction_locations: BTreeSet<TransactionLocation> = utxos
        .keys()
        .map(|output_location| output_location.transaction_location())
        .collect();

    // Each location is looked up on its own, so the work is bounded by the number of UTXOs,
    // not by the number of transactions the keys have in the chain.
    transaction_locations
        .iter()
        .map(|tx_loc| {
            let hash = if chain_transaction_locations.contains(tx_loc) {
                chain
                    .as_ref()
                    .and_then(|chain| chain.as_ref().transaction_hash_by_loc(*tx_loc))
                    .expect("the chain contains the transactions of the UTXOs it created")
            } else {
                db.transaction_hash(*tx_loc)
                    .expect("unexpected inconsistent PQ key UTXO indexes")
            };

            (*tx_loc, hash)
        })
        .collect()
}

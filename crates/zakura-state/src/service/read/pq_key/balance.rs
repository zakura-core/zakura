//! Reading PQ key balances.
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

use std::{collections::HashSet, sync::Arc};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::{self, Height},
    transparent,
};

use crate::{
    service::{
        finalized_state::ZakuraDb,
        non_finalized_state::Chain,
        read::{
            address::balance::apply_balance_change, chain_extending_finalized_tip,
            FINALIZED_STATE_QUERY_RETRIES,
        },
    },
    BoxError,
};

/// Returns the total balance and received balance of the PQ coins locked to the supplied
/// keys, in the best chain.
///
/// If the keys do not exist in the non-finalized `chain` or finalized `db`, returns zero.
///
/// # Errors
///
/// Returns [`TransparentIndexesUnavailable`](crate::TransparentIndexesUnavailable) if `db`
/// skips transparent indexes.
pub fn pq_key_balance(
    chain: Option<Arc<Chain>>,
    db: &ZakuraDb,
    keys: HashSet<transparent::PqLock>,
) -> Result<(Amount<NonNegative>, u64), BoxError> {
    db.check_transparent_indexes_available()?;

    // Retry the finalized balance query if it was interrupted by a finalizing block.
    let mut balance_result = finalized_pq_key_balance(db, &keys);
    for _ in 0..FINALIZED_STATE_QUERY_RETRIES {
        if balance_result.is_ok() {
            break;
        }

        balance_result = finalized_pq_key_balance(db, &keys);
    }

    let (mut balance, finalized_tip) = balance_result?;

    // Apply the non-finalized balance changes, ignoring the chain if finalization committed a
    // different fork after the query took it.
    if let Some(chain) = chain_extending_finalized_tip(chain, finalized_tip) {
        let finalized_tip = finalized_tip.map(|(height, _hash)| height);
        let chain_balance_change = chain_pq_key_balance_change(&chain, &keys, finalized_tip);

        balance = apply_balance_change(balance, chain_balance_change)?;
    }

    Ok(balance)
}

/// Returns the total balance of `keys` in the finalized chain, and the finalized tip the
/// balances were queried at.
///
/// If the keys do not exist in the finalized `db`, returns zero.
fn finalized_pq_key_balance(
    db: &ZakuraDb,
    keys: &HashSet<transparent::PqLock>,
) -> Result<((Amount<NonNegative>, u64), Option<(Height, block::Hash)>), BoxError> {
    // # Correctness
    //
    // The StateService can commit additional blocks while we are querying key balances.

    // Check if the finalized state changed while we were querying it
    let original_finalized_tip = db.tip();

    let finalized_balance = db.partial_finalized_pq_key_balance(keys)?;

    let finalized_tip = db.tip();

    if original_finalized_tip != finalized_tip {
        // Correctness: Some balances might be from before the block, and some after
        return Err("unable to get balance: state was committing a block".into());
    }

    Ok((finalized_balance, finalized_tip))
}

/// Returns the total balance change of `keys` in the non-finalized chain, matching the
/// balance for the `finalized_tip`.
///
/// If the keys do not exist in the non-finalized `chain`, returns zero.
fn chain_pq_key_balance_change(
    chain: &Chain,
    keys: &HashSet<transparent::PqLock>,
    finalized_tip: Option<Height>,
) -> (Amount<NegativeAllowed>, u64) {
    // # Correctness
    //
    // Find the balance adjustment that corrects for overlapping finalized and non-finalized blocks.

    // Check if the finalized and non-finalized states match
    let required_chain_root = finalized_tip
        .map(|tip| (tip + 1).unwrap())
        .unwrap_or(Height(0));

    assert!(
        chain.non_finalized_root_height() <= required_chain_root,
        "unexpected chain gap: the best chain is updated after its previous root is finalized"
    );

    // Correctness: blocks below `required_chain_root` are already in the finalized balance,
    // so only the blocks from the child of the finalized tip are added.
    // If we've already committed this entire chain, there are none.
    chain.partial_pq_key_balance_change(keys, required_chain_root)
}

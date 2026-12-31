//! Reject spent or nonexistent transparent outputs before submission to either queue.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tower::{BoxError, ServiceExt};
use zakura_chain::{
    transaction::{self, Transaction},
    transparent::{self, OutPoint},
};
use zakura_node_services::mempool::{self, MempoolService};
use zakura_state::{ReadRequest, ReadResponse, ReadState as ReadStateService};

/// Total time budget for the optional check before mempool admission.
pub(super) const SPENT_LOOKUP_TIMEOUT: Duration = Duration::from_millis(250);

/// The most inputs that are looked up one by one for a spent output.
///
/// The first look comes before the mempool's size, duplicate and queue limits, so it needs its
/// own. No look checks for spent outputs above this limit: the mempool alone answers then.
pub(super) const MAX_SPENT_LOOKUPS: usize = 1_000;

/// What the preliminary lookup established before submission.
pub(super) enum Inputs {
    Normal,
    Inconclusive,
    Spent,
    MissingParent,
}

/// Only shorten admission when a parent is absent from both sources.
pub(super) async fn check_inputs<ReadState, Pool: MempoolService>(
    pool: &Pool,
    read_state: &ReadState,
    transaction: &Transaction,
) -> Result<Inputs, BoxError>
where
    ReadState: ReadStateService,
{
    let inputs = transaction.spent_outpoints().count();
    if inputs == 0 {
        return Ok(Inputs::Normal);
    }
    if inputs > MAX_SPENT_LOOKUPS {
        return Ok(Inputs::Inconclusive);
    }
    let mut missing = parents(transaction);
    let mined = mined_transactions(read_state, missing.clone()).await?;
    if let Some(result) = check_mined_outputs(read_state, transaction, &mined).await? {
        return Ok(result);
    }

    missing.retain(|hash| !mined.contains(hash));
    if missing.is_empty() {
        return Ok(Inputs::Normal);
    }
    let request = mempool::Request::TransactionsByMinedId(missing);
    let mempool::Response::Transactions(pooled) = pool.clone().oneshot(request).await? else {
        unreachable!("wrong response for parent lookup")
    };
    let parents: HashMap<_, _> = pooled
        .iter()
        .map(|parent| (parent.id().mined_id(), parent.transaction()))
        .collect();

    // An unknown parent can arrive later. A known parent cannot gain an
    // output, so check every index even if another parent is missing.
    let mut unresolved = HashSet::new();
    for outpoint in transaction.spent_outpoints() {
        if mined.contains(&outpoint.hash) {
            continue;
        }
        match parents.get(&outpoint.hash) {
            Some(parent) if transparent::created_output(parent, outpoint.index).is_none() => {
                return Ok(Inputs::Spent);
            }
            Some(_) => {}
            None => {
                unresolved.insert(outpoint.hash);
            }
        }
    }
    if unresolved.is_empty() {
        return Ok(Inputs::Normal);
    }

    // A block can take a parent out of the pool between the two reads.
    // Only recheck those parents that neither lookup found.
    let count = unresolved.len();
    let newly_mined = mined_transactions(read_state, unresolved).await?;
    if let Some(result) = check_mined_outputs(read_state, transaction, &newly_mined).await? {
        return Ok(result);
    }
    Ok(if newly_mined.len() == count {
        Inputs::Normal
    } else {
        Inputs::MissingParent
    })
}

/// Stop early if an output is missing from a mined parent. Otherwise
/// continue checking the remaining parents.
async fn check_mined_outputs(
    read_state: &impl ReadStateService,
    transaction: &Transaction,
    mined: &HashSet<transaction::Hash>,
) -> Result<Option<Inputs>, BoxError> {
    for outpoint in transaction.spent_outpoints() {
        if !mined.contains(&outpoint.hash) || is_unspent(read_state, outpoint).await? {
            continue;
        }
        // A block can mine this transaction itself, or a reorg can remove the parent.
        let spender = transaction.hash();
        let current = mined_transactions(read_state, [spender, outpoint.hash].into()).await?;
        return Ok(Some(if current.contains(&spender) {
            Inputs::Normal
        } else if current.contains(&outpoint.hash) {
            Inputs::Spent
        } else {
            Inputs::Inconclusive
        }));
    }
    Ok(None)
}

/// Returns the transactions that create the coins that `transaction` spends.
fn parents(transaction: &Transaction) -> HashSet<transaction::Hash> {
    transaction
        .spent_outpoints()
        .map(|outpoint| outpoint.hash)
        .collect()
}

/// Returns the transactions in `hashes` that are mined in the best chain.
async fn mined_transactions<ReadState>(
    read_state: &ReadState,
    hashes: HashSet<transaction::Hash>,
) -> Result<HashSet<transaction::Hash>, BoxError>
where
    ReadState: ReadStateService,
{
    let request = ReadRequest::MinedTransactionIds(hashes);
    match read_state.clone().oneshot(request).await? {
        ReadResponse::MinedTransactionIds(mined) => Ok(mined),
        _ => unreachable!("unmatched response to a `MinedTransactionIds` request"),
    }
}

/// Returns whether `outpoint` is an unspent output in the best chain.
async fn is_unspent<ReadState>(read_state: &ReadState, outpoint: OutPoint) -> Result<bool, BoxError>
where
    ReadState: ReadStateService,
{
    let request = ReadRequest::UnspentBestChainUtxo(outpoint);
    match read_state.clone().oneshot(request).await? {
        ReadResponse::UnspentBestChainUtxo(utxo) => Ok(utxo.is_some()),
        _ => unreachable!("unmatched response to an `UnspentBestChainUtxo` request"),
    }
}

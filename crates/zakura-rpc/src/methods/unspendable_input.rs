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
    if inputs == 0 || inputs > MAX_SPENT_LOOKUPS {
        return Ok(Inputs::Normal);
    }
    let mut missing = parents(transaction);
    let mined = mined_transactions(read_state, missing.clone()).await?;

    for outpoint in transaction.spent_outpoints() {
        if !mined.contains(&outpoint.hash) || is_unspent(read_state, outpoint).await? {
            continue;
        }
        // The best chain can change between these lookups: a new block can mine `transaction`
        // itself, and a reorg can remove the parent.
        let spender = transaction.hash();
        let mined = mined_transactions(read_state, [spender, outpoint.hash].into()).await?;
        return Ok(
            if mined.contains(&outpoint.hash) && !mined.contains(&spender) {
                Inputs::Spent
            } else {
                Inputs::Normal
            },
        );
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
    let mut result = Inputs::Normal;
    for outpoint in transaction.spent_outpoints() {
        if mined.contains(&outpoint.hash) {
            continue;
        }
        match parents.get(&outpoint.hash) {
            Some(parent) if transparent::created_output(parent, outpoint.index).is_none() => {
                return Ok(Inputs::Spent);
            }
            Some(_) => {}
            None => result = Inputs::MissingParent,
        }
    }
    Ok(result)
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

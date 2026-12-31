//! Early answers for `sendrawtransaction` when a transparent input can't be spent.
//!
//! The mempool holds a transaction with a missing input for about a minute, because peers can
//! relay a transaction before its parent. An RPC caller needs its answer sooner:
//!
//! - an input that the best chain already spent is refused before the mempool sees the
//!   transaction (up to [`MAX_SPENT_LOOKUPS`] inputs), and
//! - an input that is still unknown after [`UNKNOWN_PARENT_WAIT`] ends the caller's wait. The
//!   mempool keeps the transaction, and accepts it if its parent arrives in time.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use thiserror::Error;
use tower::{BoxError, ServiceExt};

use zakura_chain::{
    transaction::{self, Transaction, UnminedTx},
    transparent::{self, OutPoint},
};
use zakura_node_services::mempool::{self, MempoolService};
use zakura_state::{ReadRequest, ReadResponse, ReadState as ReadStateService};

/// How long `sendrawtransaction` waits for the unknown parent of a transaction, and how often
/// it looks at the inputs again while the mempool has no answer.
///
/// A wallet can submit a parent just before its child, so the wait leaves time to verify the
/// parent, which normally takes well under a second. It is short enough that a client with a
/// timeout of 10 seconds normally gets the reason instead of a network error.
pub(super) const UNKNOWN_PARENT_WAIT: Duration = Duration::from_secs(5);

/// The most inputs that are looked up one by one for a spent output.
///
/// The first look comes before the mempool's size, duplicate and queue limits, so it needs its
/// own. No look checks for spent outputs above this limit: the mempool alone answers then.
pub(super) const MAX_SPENT_LOOKUPS: usize = 1_000;

/// Why a transaction can't spend one of its transparent inputs, legacy or post-quantum (PQ).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Error)]
pub(super) enum UnspendableInput {
    /// The best chain has the transaction that the input names, but not the unspent output.
    #[error("a transparent input is already spent in the best chain, or its output never existed")]
    Spent,

    /// Neither the best chain nor the mempool has the output that the input names.
    #[error(
        "could not find transparent input UTXO in the best chain or mempool, \
         the transaction stays queued in case its parent arrives"
    )]
    Unknown,
}

/// Returns whether the best chain already spent an input of `transaction`, as the reason to
/// refuse it.
///
/// Returns `None` for a transaction that is itself mined, because it spent its own inputs, and
/// for one with more than [`MAX_SPENT_LOOKUPS`] inputs.
pub(super) async fn spent_input<ReadState>(
    read_state: &ReadState,
    transaction: &Transaction,
) -> Result<Option<UnspendableInput>, BoxError>
where
    ReadState: ReadStateService,
{
    let inputs = transaction.spent_outpoints().count();
    if inputs == 0 || inputs > MAX_SPENT_LOOKUPS {
        return Ok(None);
    }
    let mined = mined_transactions(read_state, parents(transaction)).await?;

    for outpoint in transaction.spent_outpoints() {
        if !mined.contains(&outpoint.hash) || is_unspent(read_state, outpoint).await? {
            continue;
        }
        // The best chain can change between these lookups: a new block can mine `transaction`
        // itself, and a reorg can remove the parent.
        let spender = transaction.hash();
        let mined = mined_transactions(read_state, [spender, outpoint.hash].into()).await?;
        return Ok(
            (mined.contains(&outpoint.hash) && !mined.contains(&spender))
                .then_some(UnspendableInput::Spent),
        );
    }

    Ok(None)
}

/// Waits until `transaction`, which the mempool is verifying, has an input that it can't spend.
///
/// Looks every [`UNKNOWN_PARENT_WAIT`], and never returns while every input is available. So
/// callers must race this against the mempool's answer.
pub(super) async fn wait_for_unspendable_input<Mempool, ReadState>(
    mempool: Mempool,
    read_state: ReadState,
    transaction: UnminedTx,
) -> UnspendableInput
where
    Mempool: MempoolService,
    ReadState: ReadStateService,
{
    let transaction = transaction.transaction();
    if parents(transaction).is_empty() {
        return std::future::pending().await;
    }

    loop {
        tokio::time::sleep(UNKNOWN_PARENT_WAIT).await;
        match unspendable_input(&mempool, &read_state, transaction).await {
            Ok(Some(input)) => return input,
            Ok(None) => {}
            Err(error) => tracing::debug!(?error, "could not look up a sent transaction's inputs"),
        }
    }
}

/// Returns why an input of `transaction` can't be spent now, if there is one.
async fn unspendable_input<Mempool, ReadState>(
    mempool: &Mempool,
    read_state: &ReadState,
    transaction: &Transaction,
) -> Result<Option<UnspendableInput>, BoxError>
where
    Mempool: MempoolService,
    ReadState: ReadStateService,
{
    if let Some(spent) = spent_input(read_state, transaction).await? {
        return Ok(Some(spent));
    }

    // A new block moves parents from the mempool to the chain, so look in that order.
    let pooled = pooled_transactions(mempool, parents(transaction)).await?;
    let mined = mined_transactions(read_state, parents(transaction)).await?;
    let is_known = |outpoint: &OutPoint| {
        mined.contains(&outpoint.hash)
            || pooled.get(&outpoint.hash).is_some_and(|parent| {
                transparent::created_output(parent.transaction(), outpoint.index).is_some()
            })
    };
    let all_known = transaction
        .spent_outpoints()
        .all(|outpoint| is_known(&outpoint));
    Ok((!all_known).then_some(UnspendableInput::Unknown))
}

/// Returns the transactions that create the coins that `transaction` spends.
fn parents(transaction: &Transaction) -> HashSet<transaction::Hash> {
    transaction
        .spent_outpoints()
        .map(|outpoint| outpoint.hash)
        .collect()
}

/// Returns the transactions in `hashes` that are in the mempool.
async fn pooled_transactions<Mempool>(
    mempool: &Mempool,
    hashes: HashSet<transaction::Hash>,
) -> Result<HashMap<transaction::Hash, UnminedTx>, BoxError>
where
    Mempool: MempoolService,
{
    let request = mempool::Request::TransactionsByMinedId(hashes);
    match mempool.clone().oneshot(request).await? {
        mempool::Response::Transactions(transactions) => Ok(transactions
            .into_iter()
            .map(|transaction| (transaction.id().mined_id(), transaction))
            .collect()),
        _ => unreachable!("unmatched response to a `TransactionsByMinedId` request"),
    }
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

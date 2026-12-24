//! Consensus rule checks for the finalized state.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    ops::Range,
    sync::Arc,
};

use rayon::prelude::*;

use zakura_chain::{
    amount::{self, NegativeAllowed},
    block::BlockRef,
    transaction::Transaction,
    transparent::{self, CoinbaseSpendRestriction::*},
    value_balance::{ValueBalance, ValueBalanceError},
};

use crate::{
    constants::MIN_TRANSPARENT_COINBASE_MATURITY,
    service::{finalized_state::ZakuraDb, non_finalized_state::Chain},
    ParentUtxos, SemanticallyVerifiedBlock,
    ValidateContextError::{
        self, DuplicateTransparentSpend, EarlyTransparentSpend, ImmatureTransparentCoinbaseSpend,
        MissingTransparentOutput, TransparentSpendKindMismatch, UnshieldedTransparentCoinbaseSpend,
    },
};

/// The transactions that one parallel task checks.
///
/// Smaller blocks are checked on the calling thread, because handing them to another thread
/// costs about as much as checking them.
pub(crate) const TRANSACTIONS_PER_TASK: usize = 256;

/// The value balance of every transaction in a block, in block order.
pub type TransactionValueBalances = Vec<Result<ValueBalance<NegativeAllowed>, ValueBalanceError>>;

/// Applies `check` to consecutive ranges of a block's transaction indexes, in parallel for a
/// large block, and returns the results in block order.
fn check_transaction_ranges<T: Send>(
    transaction_count: usize,
    check: impl Fn(Range<usize>) -> T + Send + Sync,
) -> Vec<T> {
    if transaction_count <= TRANSACTIONS_PER_TASK {
        return vec![check(0..transaction_count)];
    }
    (0..transaction_count.div_ceil(TRANSACTIONS_PER_TASK))
        .into_par_iter()
        .map(|task| {
            let start = task * TRANSACTIONS_PER_TASK;
            check(start..transaction_count.min(start + TRANSACTIONS_PER_TASK))
        })
        .collect()
}

/// Returns the transactions of `block` in `range`, with their indexes.
fn transactions_in(
    block: &BlockRef,
    range: Range<usize>,
) -> impl Iterator<Item = (usize, &Transaction)> {
    range.map(|index| {
        let transaction = block
            .transaction_at(index)
            .expect("task ranges are within the block's transactions");
        (index, transaction)
    })
}

/// Lookup all the [`transparent::Utxo`]s spent by a [`SemanticallyVerifiedBlock`].
/// If any of the spends are invalid, return an error.
/// Otherwise, return the looked up UTXOs, and every transaction's value balance.
///
/// Checks for the following kinds of invalid spends:
///
/// Double-spends:
/// - duplicate spends that are both in this block,
/// - spends of an output that was spent by a previous block,
///
/// Missing spends:
/// - spends of an output that hasn't been created yet,
///   (in linear chain and transaction order),
/// - spends of UTXOs that were never created in this chain,
///
/// Invalid spends:
/// - a legacy input spending a post-quantum (PQ) coin, or a PQ input a legacy coin,
/// - spends of an immature transparent coinbase output,
/// - unshielded spends of a transparent coinbase output.
///
/// `non_finalized_chain` is the parent chain the block extends, if the parent isn't the
/// finalized tip.
///
/// Returns the error of the first invalid spend in block order, whatever order the parallel
/// tasks finish in.
pub(crate) fn transparent_spend_and_value_balances(
    semantically_verified: &SemanticallyVerifiedBlock,
    non_finalized_chain: Option<&Chain>,
    finalized_state: &ZakuraDb,
) -> Result<
    (
        Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
        TransactionValueBalances,
    ),
    ValidateContextError,
> {
    let block = semantically_verified.block.view();
    let transaction_count = block.transactions().len();
    let parent = block.header().previous_block_hash;
    let parent_utxos = Some(semantically_verified.parent_utxos.as_ref())
        .filter(|parent_utxos| parent_utxos.parent() == parent);

    // Each task stops at its first error, and returns the valid spends before it.
    let tasks = check_transaction_ranges(transaction_count, |range| {
        let mut spends = Vec::with_capacity(range.len());
        let error = transactions_in(block, range).try_for_each(|(index, transaction)| {
            transaction_spends(
                semantically_verified,
                index,
                transaction,
                parent_utxos,
                non_finalized_chain,
                finalized_state,
                &mut spends,
            )
        });
        (spends, error)
    });

    let spend_count = tasks.iter().map(|(spends, _)| spends.len()).sum();
    let mut block_spends = HashSet::with_capacity(spend_count);
    for (spends, result) in &tasks {
        for (spend, _) in spends {
            // We don't delete the UTXOs until the block is committed,
            // so we  need to check for duplicate spends within the same block.
            //
            // See `transparent_spend_chain_order` for the relevant consensus rule.
            if !block_spends.insert(*spend) {
                return Err(DuplicateTransparentSpend {
                    outpoint: *spend,
                    location: "the same block",
                });
            }
        }
        result.clone()?;
    }

    // The verifier usually passes on exactly the outputs that the block spends. The spends are
    // distinct, so the counts and the lookups together show that both sets are the same.
    let same_as_parent = parent_utxos.filter(|parent_utxos| {
        parent_utxos.len() == spend_count
            && block_spends
                .iter()
                .all(|spend| parent_utxos.get(spend).is_some())
    });
    let block_spends = match same_as_parent {
        Some(parent_utxos) => Arc::clone(parent_utxos.shared()),
        None => Arc::new(
            tasks
                .into_iter()
                .flat_map(|(spends, _)| spends)
                .map(|(spend, utxo)| (spend, utxo.into_owned()))
                .collect(),
        ),
    };

    let value_balances = remaining_transaction_value(semantically_verified, &block_spends)?;

    Ok((block_spends, value_balances))
}

/// Like [`transparent_spend_and_value_balances`], but returns only the looked up UTXOs.
#[cfg(any(test, feature = "internal-bench"))]
pub(crate) fn transparent_spend(
    semantically_verified: &SemanticallyVerifiedBlock,
    non_finalized_chain: Option<&Chain>,
    finalized_state: &ZakuraDb,
) -> Result<HashMap<transparent::OutPoint, transparent::OrderedUtxo>, ValidateContextError> {
    transparent_spend_and_value_balances(
        semantically_verified,
        non_finalized_chain,
        finalized_state,
    )
    .map(|(spent_utxos, _)| Arc::unwrap_or_clone(spent_utxos))
}

/// Checks the transparent spends of one transaction, and adds the outputs they spend to `spends`.
///
/// Doesn't check for two spends of the same output in the block.
fn transaction_spends<'a>(
    semantically_verified: &'a SemanticallyVerifiedBlock,
    spend_tx_index_in_block: usize,
    transaction: &Transaction,
    parent_utxos: Option<&'a ParentUtxos>,
    non_finalized_chain: Option<&'a Chain>,
    finalized_state: &ZakuraDb,
    spends: &mut Vec<(transparent::OutPoint, Cow<'a, transparent::OrderedUtxo>)>,
) -> Result<(), ValidateContextError> {
    // Coinbase inputs represent new coins,
    // so there are no UTXOs to mark as spent.
    //
    // Legacy and post-quantum (PQ) inputs spend from one UTXO set, each flagged with
    // whether it is a PQ input.
    let outpoints = transaction
        .inputs()
        .iter()
        .filter_map(transparent::Input::outpoint)
        .map(|outpoint| (outpoint, false))
        .chain(
            transaction
                .pq_inputs()
                .iter()
                .map(|input| (input.outpoint, true)),
        );

    for (spend, pq_input) in outpoints {
        let utxo = transparent_spend_chain_order(
            spend,
            spend_tx_index_in_block,
            &semantically_verified.new_outputs,
            parent_utxos,
            non_finalized_chain,
            finalized_state,
        )?;

        // A legacy input may spend only a legacy coin, and a PQ input only a PQ coin.
        if utxo.utxo.is_pq() != pq_input {
            return Err(TransparentSpendKindMismatch {
                outpoint: spend,
                pq_input,
            });
        }

        // The state service returns UTXOs from pending blocks,
        // which can be rejected by later contextual checks.
        // This is a particular issue for v5 transactions,
        // because their authorizing data is only bound to the block data
        // during contextual validation (#2336).
        //
        // We don't want to use UTXOs from invalid pending blocks,
        // so we check transparent coinbase maturity and shielding
        // using known valid UTXOs during non-finalized chain validation.
        let spend_restriction = transaction
            .coinbase_spend_restriction(&finalized_state.network(), semantically_verified.height);
        transparent_coinbase_spend(spend, spend_restriction, &utxo.utxo)?;

        spends.push((spend, utxo));
    }

    Ok(())
}

/// Check that transparent spends occur in chain order.
///
/// Because we are in the non-finalized state, we need to check spends within the same block,
/// spent non-finalized UTXOs, and unspent non-finalized and finalized UTXOs.
///
/// "Any input within this block can spend an output which also appears in this block
/// (assuming the spend is otherwise valid).
/// However, the TXID corresponding to the output must be placed at some point
/// before the TXID corresponding to the input.
/// This ensures that any program parsing block chain transactions linearly
/// will encounter each output before it is used as an input."
///
/// <https://developer.bitcoin.org/reference/block_chain.html#merkle-trees>
///
/// "each output of a particular transaction
/// can only be used as an input once in the block chain.
/// Any subsequent reference is a forbidden double spend-
/// an attempt to spend the same satoshis twice."
///
/// <https://developer.bitcoin.org/devguide/block_chain.html#introduction>
///
/// # Consensus
///
/// > Every non-null prevout MUST point to a unique UTXO in either a preceding block,
/// > or a previous transaction in the same block.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
fn transparent_spend_chain_order<'a>(
    spend: transparent::OutPoint,
    spend_tx_index_in_block: usize,
    block_new_outputs: &'a HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    parent_utxos: Option<&'a ParentUtxos>,
    non_finalized_chain: Option<&'a Chain>,
    finalized_state: &ZakuraDb,
) -> Result<Cow<'a, transparent::OrderedUtxo>, ValidateContextError> {
    if let Some(output) = block_new_outputs.get(&spend) {
        // reject the spend if it uses an output from this block,
        // but the output was not created by an earlier transaction
        //
        // we know the spend is invalid, because transaction IDs are unique
        //
        // (transaction IDs also commit to transaction inputs,
        // so it should be cryptographically impossible for a transaction
        // to spend its own outputs)
        if output.tx_index_in_block >= spend_tx_index_in_block {
            return Err(EarlyTransparentSpend { outpoint: spend });
        } else {
            // a unique spend of a previous transaction's output is ok
            return Ok(Cow::Borrowed(output));
        }
    }

    if let Some(output) = parent_utxos.and_then(|parent_utxos| parent_utxos.get_ordered(&spend)) {
        // The state found this output unspent in the chain ending at the parent, which is the
        // chain the lookups below would read.
        return Ok(Cow::Borrowed(output));
    }

    if non_finalized_chain.is_some_and(|chain| chain.spent_utxo(&spend).is_some()) {
        // reject the spend if its UTXO is already spent in the
        // non-finalized parent chain
        return Err(DuplicateTransparentSpend {
            outpoint: spend,
            location: "the non-finalized chain",
        });
    }

    // This lookup is unspent because the spent index was checked first.
    non_finalized_chain
        .and_then(|chain| chain.created_ordered_utxo(&spend))
        .map(Cow::Borrowed)
        // TODO: if finalized UTXO disk reads show up in profiles, fetch missing
        // UTXOs in parallel.
        .or_else(|| finalized_state.utxo(&spend).map(Cow::Owned))
        // we don't keep spent UTXOs in the finalized state,
        // so all we can say is that it's missing from both
        // the finalized and non-finalized chains
        // (it might have been spent in the finalized state,
        // or it might never have existed in this chain)
        .ok_or(MissingTransparentOutput {
            outpoint: spend,
            location: "the non-finalized and finalized chain",
        })
}

/// Check that `utxo` is spendable, based on the coinbase `spend_restriction`.
///
/// # Consensus
///
/// > A transaction with one or more transparent inputs from coinbase transactions
/// > MUST have no transparent outputs (i.e. tx_out_count MUST be 0).
/// > Inputs from coinbase transactions include Founders’ Reward outputs and
/// > funding stream outputs.
///
/// > A transaction MUST NOT spend a transparent output of a coinbase transaction
/// > from a block less than 100 blocks prior to the spend.
/// > Note that transparent outputs of coinbase transactions include
/// > Founders’ Reward outputs and transparent funding stream outputs.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
pub fn transparent_coinbase_spend(
    outpoint: transparent::OutPoint,
    spend_restriction: transparent::CoinbaseSpendRestriction,
    utxo: &transparent::Utxo,
) -> Result<(), ValidateContextError> {
    if !utxo.from_coinbase {
        return Ok(());
    }

    match spend_restriction {
        CheckCoinbaseMaturity { spend_height } => {
            let min_spend_height = utxo.height + MIN_TRANSPARENT_COINBASE_MATURITY.into();
            let min_spend_height =
                min_spend_height.expect("valid UTXOs have coinbase heights far below Height::MAX");
            if spend_height >= min_spend_height {
                Ok(())
            } else {
                Err(ImmatureTransparentCoinbaseSpend {
                    outpoint,
                    spend_height,
                    min_spend_height,
                    created_height: utxo.height,
                })
            }
        }
        DisallowCoinbaseSpend => Err(UnshieldedTransparentCoinbaseSpend { outpoint }),
    }
}

/// Returns the value balance of every transaction in `block`, in block order.
///
/// `utxos` must contain the output that each transparent input in the block spends.
pub(crate) fn transaction_value_balances(
    block: &BlockRef,
    utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) -> TransactionValueBalances {
    check_transaction_ranges(block.transactions().len(), |range| {
        transactions_in(block, range)
            .map(|(_, transaction)| transaction.value_balance_from_ordered_utxos(utxos))
            .collect::<Vec<_>>()
    })
    .into_iter()
    .flatten()
    .collect()
}

/// Reject negative remaining transaction value, and return each transaction's value balance.
///
/// "As in Bitcoin, the remaining value in the transparent transaction value pool
/// of a non-coinbase transaction is available to miners as a fee.
///
/// The remaining value in the transparent transaction value pool of a
/// coinbase transaction is destroyed.
///
/// Consensus rule: The remaining value in the transparent transaction value pool
/// MUST be nonnegative."
///
/// <https://zips.z.cash/protocol/protocol.pdf#transactions>
pub fn remaining_transaction_value(
    semantically_verified: &SemanticallyVerifiedBlock,
    utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) -> Result<TransactionValueBalances, ValidateContextError> {
    let value_balances = transaction_value_balances(semantically_verified.block.view(), utxos);

    for ((tx_index_in_block, transaction), value_balance) in semantically_verified
        .block
        .view()
        .transactions()
        .enumerate()
        .zip(&value_balances)
    {
        if transaction.is_coinbase() {
            continue;
        }

        // Check the remaining transparent value pool for this transaction
        match value_balance {
            Ok(vb) => match vb.remaining_transaction_value() {
                Ok(_) => Ok(()),
                Err(amount_error @ amount::Error::Constraint { .. })
                    if amount_error.invalid_value() < 0 =>
                {
                    Err(ValidateContextError::NegativeRemainingTransactionValue {
                        amount_error,
                        height: semantically_verified.height,
                        tx_index_in_block,
                        transaction_hash: semantically_verified.transaction_hashes
                            [tx_index_in_block],
                    })
                }
                Err(amount_error) => {
                    Err(ValidateContextError::CalculateRemainingTransactionValue {
                        amount_error,
                        height: semantically_verified.height,
                        tx_index_in_block,
                        transaction_hash: semantically_verified.transaction_hashes
                            [tx_index_in_block],
                    })
                }
            },
            Err(value_balance_error) => {
                Err(ValidateContextError::CalculateTransactionValueBalances {
                    value_balance_error: value_balance_error.clone(),
                    height: semantically_verified.height,
                    tx_index_in_block,
                    transaction_hash: semantically_verified.transaction_hashes[tx_index_in_block],
                })
            }
        }?
    }

    Ok(value_balances)
}

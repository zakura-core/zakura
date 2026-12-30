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
    parameters::Network,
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
pub(crate) fn check_transaction_ranges<T: Send>(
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
pub(crate) fn transactions_in(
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
    let check = SpendCheck {
        semantically_verified,
        parent_utxos,
        non_finalized_chain,
        finalized_state,
        network: finalized_state.network(),
    };

    // Each task stops at its first invalid spend, and returns the valid spends before it.
    let tasks = check_transaction_ranges(transaction_count, |range| {
        let mut task = SpendTask {
            spends: Vec::with_capacity(range.len()),
            spend_result: Ok(()),
            value_balances: Vec::with_capacity(range.len()),
            remaining_value_result: Ok(()),
        };
        task.spend_result = transactions_in(block, range).try_for_each(|(index, transaction)| {
            let first_spend = task.spends.len();
            check.transaction_spends(index, transaction, &mut task.spends)?;

            let value_balance = transaction.value_balance_from_spent_values(
                task.spends[first_spend..]
                    .iter()
                    .map(|(_, output)| output.get().utxo.output.value),
            );
            if task.remaining_value_result.is_ok() {
                task.remaining_value_result = remaining_value_is_non_negative(
                    semantically_verified,
                    index,
                    transaction,
                    &value_balance,
                );
            }
            task.value_balances.push(value_balance);
            Ok(())
        });
        task
    });

    let spend_count = tasks.iter().map(|task| task.spends.len()).sum();
    // Borrow the task's outpoints to shrink the temporary set for large blocks.
    if zakura_chain::block::MAX_BLOCK_BYTES == 256_000_000
        && (4096..=65_536).contains(&spend_count)
        && std::env::var_os("WAVE_STATE_REFS").as_deref() == Some(std::ffi::OsStr::new("1"))
    {
        check_distinct_spends(&tasks, spend_count, |op| op)?;
    } else {
        check_distinct_spends(&tasks, spend_count, |op| *op)?;
    }
    // An invalid spend anywhere in the block takes precedence over a negative remaining value.
    for task in &tasks {
        task.remaining_value_result.clone()?;
    }

    // The verifier usually passes on exactly the outputs that the block spends. The spends are
    // distinct, so if they all came from the verifier's map, an equal count means that the map
    // has no others.
    let same_as_parent = parent_utxos.filter(|parent_utxos| {
        parent_utxos.len() == spend_count
            && tasks
                .iter()
                .flat_map(|task| &task.spends)
                .all(|(_, output)| matches!(output, SpentOutput::Verifier(_)))
    });
    let mut value_balances = Vec::with_capacity(transaction_count);
    let mut found_spends = HashMap::new();
    for task in tasks {
        value_balances.extend(task.value_balances);
        if same_as_parent.is_none() {
            found_spends.reserve(spend_count - found_spends.len());
            found_spends.extend(
                task.spends
                    .into_iter()
                    .map(|(spend, output)| (spend, output.into_owned())),
            );
        }
    }
    let block_spends = same_as_parent.map_or_else(
        || Arc::new(found_spends),
        |parent_utxos| Arc::clone(parent_utxos.shared()),
    );

    Ok((block_spends, value_balances))
}

/// The result of checking the spends of consecutive transactions.
struct SpendTask<'a> {
    /// The spends before the first invalid one, in block order.
    spends: Vec<(transparent::OutPoint, SpentOutput<'a>)>,
    /// The first invalid spend.
    spend_result: Result<(), ValidateContextError>,
    /// The value balances of the transactions before the first invalid spend.
    value_balances: TransactionValueBalances,
    /// The first of those value balances with an invalid remaining value.
    remaining_value_result: Result<(), ValidateContextError>,
}

/// An output that a block spends, and where the spend check found it.
enum SpentOutput<'a> {
    /// The verifier found this output unspent at the block's parent.
    Verifier(&'a transparent::OrderedUtxo),
    /// The block or the state has this output.
    State(Cow<'a, transparent::OrderedUtxo>),
}

impl SpentOutput<'_> {
    fn get(&self) -> &transparent::OrderedUtxo {
        match self {
            Self::Verifier(output) => output,
            Self::State(output) => output,
        }
    }

    fn into_owned(self) -> transparent::OrderedUtxo {
        match self {
            Self::Verifier(output) => output.clone(),
            Self::State(output) => output.into_owned(),
        }
    }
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

/// What a block's transparent spends are checked against.
struct SpendCheck<'a> {
    semantically_verified: &'a SemanticallyVerifiedBlock,
    /// The outputs that the verifier found unspent at the block's parent.
    parent_utxos: Option<&'a ParentUtxos>,
    non_finalized_chain: Option<&'a Chain>,
    finalized_state: &'a ZakuraDb,
    /// The network of `finalized_state`, cloned once because every task reads it.
    network: Network,
}

impl<'a> SpendCheck<'a> {
    /// Checks the transparent spends of one transaction, and adds the outputs they spend to `spends`.
    ///
    /// Doesn't check for two spends of the same output in the block.
    fn transaction_spends(
        &self,
        spend_tx_index_in_block: usize,
        transaction: &Transaction,
        spends: &mut Vec<(transparent::OutPoint, SpentOutput<'a>)>,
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
            let output = transparent_spend_chain_order(
                spend,
                spend_tx_index_in_block,
                &self.semantically_verified.new_outputs,
                self.parent_utxos,
                self.non_finalized_chain,
                self.finalized_state,
            )?;

            // A legacy input may spend only a legacy coin, and a PQ input only a PQ coin.
            if output.get().utxo.is_pq() != pq_input {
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
                .coinbase_spend_restriction(&self.network, self.semantically_verified.height);
            transparent_coinbase_spend(spend, spend_restriction, &output.get().utxo)?;

            spends.push((spend, output));
        }

        Ok(())
    }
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
) -> Result<SpentOutput<'a>, ValidateContextError> {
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
            return Ok(SpentOutput::State(Cow::Borrowed(output)));
        }
    }

    if let Some(output) = parent_utxos.and_then(|parent_utxos| parent_utxos.get_ordered(&spend)) {
        // The state found this output unspent in the chain ending at the parent, which is the
        // chain the lookups below would read.
        return Ok(SpentOutput::Verifier(output));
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
        .map(SpentOutput::State)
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
/// See [`remaining_value_is_non_negative`] for the consensus rule.
#[cfg(feature = "internal-bench")]
pub fn remaining_transaction_value(
    semantically_verified: &SemanticallyVerifiedBlock,
    utxos: &HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) -> Result<TransactionValueBalances, ValidateContextError> {
    let block = semantically_verified.block.view();
    let value_balances = transaction_value_balances(block, utxos);
    for ((index, transaction), value_balance) in
        block.transactions().enumerate().zip(&value_balances)
    {
        remaining_value_is_non_negative(semantically_verified, index, transaction, value_balance)?;
    }

    Ok(value_balances)
}

/// Reject negative remaining transaction value.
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
fn remaining_value_is_non_negative(
    semantically_verified: &SemanticallyVerifiedBlock,
    tx_index_in_block: usize,
    transaction: &Transaction,
    value_balance: &Result<ValueBalance<NegativeAllowed>, ValueBalanceError>,
) -> Result<(), ValidateContextError> {
    if transaction.is_coinbase() {
        return Ok(());
    }

    let height = semantically_verified.height;
    let transaction_hash = semantically_verified.transaction_hashes[tx_index_in_block];
    let value_balance = value_balance.as_ref().map_err(|value_balance_error| {
        ValidateContextError::CalculateTransactionValueBalances {
            value_balance_error: value_balance_error.clone(),
            height,
            tx_index_in_block,
            transaction_hash,
        }
    })?;
    match value_balance.remaining_transaction_value() {
        Ok(_) => Ok(()),
        Err(amount_error @ amount::Error::Constraint { .. })
            if amount_error.invalid_value() < 0 =>
        {
            Err(ValidateContextError::NegativeRemainingTransactionValue {
                amount_error,
                height,
                tx_index_in_block,
                transaction_hash,
            })
        }
        Err(amount_error) => Err(ValidateContextError::CalculateRemainingTransactionValue {
            amount_error,
            height,
            tx_index_in_block,
            transaction_hash,
        }),
    }
}

/// Check the exact same spend sequence for either key representation. Each task
/// records its valid prefix before its first spend error, so a duplicate within
/// that prefix takes precedence. All keys expire before the tasks move.
fn check_distinct_spends<'a, Key: Eq + std::hash::Hash>(
    tasks: &'a [SpendTask<'_>],
    spend_count: usize,
    key: impl Fn(&'a transparent::OutPoint) -> Key,
) -> Result<(), ValidateContextError> {
    let mut distinct_spends = HashSet::with_capacity(spend_count);
    for task in tasks {
        for (spend, _) in &task.spends {
            if !distinct_spends.insert(key(spend)) {
                return Err(DuplicateTransparentSpend {
                    outpoint: *spend,
                    location: "the same block",
                });
            }
        }
        task.spend_result.clone()?;
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn borrowed_spend_keys_keep_error_order() {
    let coin = transparent::OrderedUtxo::new(
        transparent::Output::new(amount::Amount::zero(), transparent::Script::new(&[])),
        zakura_chain::block::Height(1),
        1,
    );
    let item = |hash, index| {
        let outpoint = transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([hash; 32]),
            index,
        };
        (outpoint, SpentOutput::Verifier(&coin))
    };
    let task = |spends| SpendTask {
        spends,
        spend_result: Ok(()),
        value_balances: Vec::new(),
        remaining_value_result: Ok(()),
    };
    let mut tasks = [
        task(vec![item(1, 0), item(1, 4)]),
        task(vec![item(2, 0), item(2, u32::MAX)]),
    ];
    let check = |t: &[SpendTask<'_>]| {
        let copied = check_distinct_spends(t, 4, |op| *op);
        let borrowed = check_distinct_spends(t, 4, |op| op);
        assert_eq!(format!("{copied:?}"), format!("{borrowed:?}"));
        borrowed
    };
    assert!(check(&tasks).is_ok());
    tasks[1].spends[0] = item(1, 4);
    assert!(
        matches!(check(&tasks), Err(DuplicateTransparentSpend {outpoint, ..}) if outpoint==item(1,4).0)
    );
    tasks[0].spend_result = Err(MissingTransparentOutput {
        outpoint: tasks[0].spends[0].0,
        location: "test",
    });
    assert!(matches!(
        check(&tasks),
        Err(MissingTransparentOutput { .. })
    ));
    tasks[0].spends[1] = item(1, 0);
    assert!(
        matches!(check(&tasks), Err(DuplicateTransparentSpend {outpoint, ..}) if outpoint==item(1,0).0)
    );
}

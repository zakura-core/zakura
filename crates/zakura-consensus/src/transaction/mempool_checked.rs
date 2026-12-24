//! Verifies a block's transactions whose inputs the mempool already checked.
//!
//! [`Verifier`](super::Verifier) gives every transaction its own request, future and Rayon jobs,
//! because a transaction can wait for state or for a proof batch. A transparent transaction with
//! a [`VerifiedInputs`] key waits for neither once the block verifier has read the coins it
//! spends. [`MempoolChecked`] runs the rules that remain for all of these transactions in one
//! Rayon job, and hands every other transaction back for its own request.
//!
//! A key proves the rules that depend only on the transaction, the coins it spends and the
//! network upgrade (see [`verified_inputs`](super::verified_inputs)). This module runs every rule
//! that reads the block: expiry, lock time, freeze heights, and the block's fee and
//! signature-operation totals.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use chrono::{DateTime, Utc};
use rayon::prelude::*;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block,
    parameters::{Network, NetworkUpgrade, ShieldedPoolFreezes},
    transaction::{Transaction, UnminedTxId},
    transparent,
};
use zakura_script::Sigops;
use zakura_state as zs;

use super::{
    check, check_structure, lock_verified_inputs, miner_fee_for_transaction,
    verified_inputs::VerifiedInputs, zip248, TransactionHandle,
};
use crate::error::TransactionError;

/// The fewest transactions one Rayon task checks.
const MIN_TRANSACTIONS_PER_TASK: usize = 32;

/// Checks block transactions against the record of inputs that mempool verification checked.
#[derive(Clone, Debug)]
pub struct MempoolChecked {
    pub(super) network: Network,
    pub(super) shielded_pool_freezes: ShieldedPoolFreezes,
    pub(super) verified_inputs: Arc<Mutex<VerifiedInputs>>,
}

/// What the rules of [`MempoolChecked`] read from the block.
pub(crate) struct BlockContext {
    pub(crate) height: block::Height,
    pub(crate) time: DateTime<Utc>,
    /// The outputs that the block creates.
    pub(crate) known_utxos: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
    /// Outputs that the block verifier read as unspent at the block's parent.
    pub(crate) parent_utxos: Arc<zs::ParentUtxos>,
}

/// What one transaction adds to its block's totals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CheckedTransaction {
    pub(crate) miner_fee: Amount<NonNegative>,
    /// Counts what [`Response::sigops`](super::Response::sigops) counts.
    pub(crate) sigops: u32,
    /// The scripted post-quantum inputs that the mempool checked.
    pub(crate) pq_inputs: usize,
}

/// The coins that one transaction spends.
struct SpentCoins {
    utxos: HashMap<transparent::OutPoint, transparent::Utxo>,
    /// The legacy coins, in input order.
    outputs: Vec<transparent::Output>,
    /// The post-quantum coins, in input order.
    pq_outputs: Vec<transparent::PqOutput>,
}

/// A block transaction with the ID computed from it.
pub(crate) type IdentifiedTransaction = (UnminedTxId, TransactionHandle);

impl MempoolChecked {
    /// Checks every transaction of `transactions` that needs no wait and no input check.
    ///
    /// Returns what those transactions add to the block's totals, and the transactions that still
    /// need their own [`Request::Block`](super::Request::Block), in their original order. Fails
    /// with the first error found, which makes the block invalid.
    ///
    /// This is CPU-heavy, so call it on Rayon.
    pub(crate) fn check(
        &self,
        block: &BlockContext,
        transactions: Vec<IdentifiedTransaction>,
    ) -> Result<(Vec<CheckedTransaction>, Vec<IdentifiedTransaction>), TransactionError> {
        let upgrade = NetworkUpgrade::current(&self.network, block.height);
        // A Rayon task can start unrelated work while it waits, so no task may hold this lock.
        let recorded: Vec<bool> = {
            let verified_inputs = lock_verified_inputs(&self.verified_inputs);
            transactions
                .iter()
                .map(|(id, _)| verified_inputs.contains(*id, upgrade))
                .collect()
        };
        let checked: Vec<Option<CheckedTransaction>> = transactions
            .par_iter()
            .zip(recorded)
            .with_min_len(MIN_TRANSACTIONS_PER_TASK)
            .map(|((_, transaction), recorded)| {
                if recorded {
                    self.check_recorded(block, transaction)
                } else {
                    Ok(None)
                }
            })
            .collect::<Result<_, _>>()?;

        let remaining = transactions
            .into_iter()
            .zip(&checked)
            .filter_map(|(transaction, checked)| checked.is_none().then_some(transaction))
            .collect();
        Ok((checked.into_iter().flatten().collect(), remaining))
    }

    /// Checks a transaction whose inputs the mempool checked under the block's network upgrade.
    ///
    /// Returns `None` if the transaction needs its own request: it has shielded proofs, or the
    /// block verifier has not read one of its coins.
    fn check_recorded(
        &self,
        block: &BlockContext,
        tx: &Transaction,
    ) -> Result<Option<CheckedTransaction>, TransactionError> {
        // The rules for a v4 transaction's version also depend on the height.
        if tx.has_shielded_data() || tx.is_coinbase() || tx.version() < 5 {
            return Ok(None);
        }
        check_structure(
            tx,
            block.height,
            &self.network,
            &self.shielded_pool_freezes,
            false,
        )?;
        check::lock_time_has_passed(tx, block.height, block.time)?;

        let Some(spent) = block.spent_coins(tx)? else {
            return Ok(None);
        };
        zip248::check_spent_outputs(tx, &spent.outputs, &spent.pq_outputs)?;

        Ok(Some(CheckedTransaction {
            miner_fee: miner_fee_for_transaction(tx, &spent.utxos)?,
            sigops: tx
                .sigops()
                .saturating_add(zakura_script::p2sh_sigop_count(tx, &spent.outputs))
                .saturating_add(zakura_script::pq_sigop_count(tx, &spent.pq_outputs)),
            pq_inputs: tx.scripted_pq_inputs().unwrap_or(0),
        }))
    }
}

impl BlockContext {
    /// Returns the coins that `tx` spends, or `None` if the block verifier has not read them all.
    fn spent_coins(&self, tx: &Transaction) -> Result<Option<SpentCoins>, TransactionError> {
        let coin = |outpoint: &transparent::OutPoint| {
            self.known_utxos
                .get(outpoint)
                .map(|created| &created.utxo)
                .or_else(|| self.parent_utxos.get(outpoint))
        };
        let mut spent = SpentCoins {
            utxos: HashMap::with_capacity(tx.inputs().len() + tx.pq_inputs().len()),
            outputs: Vec::with_capacity(tx.inputs().len()),
            pq_outputs: Vec::with_capacity(tx.pq_inputs().len()),
        };
        for (input_index, input) in tx.inputs().iter().enumerate() {
            let Some((outpoint, utxo)) = input
                .outpoint()
                .and_then(|outpoint| Some((outpoint, coin(&outpoint)?)))
            else {
                return Ok(None);
            };
            if utxo.is_pq() {
                return Err(TransactionError::LegacyInputSpendsPqCoin { input_index });
            }
            spent.outputs.push(utxo.output.clone());
            spent.utxos.insert(outpoint, utxo.clone());
        }
        for (pq_input_index, input) in tx.pq_inputs().iter().enumerate() {
            let Some(utxo) = coin(&input.outpoint) else {
                return Ok(None);
            };
            spent.pq_outputs.push(
                utxo.pq_output()
                    .ok_or(TransactionError::PqInputSpendsLegacyCoin { pq_input_index })?,
            );
            spent.utxos.insert(input.outpoint, utxo.clone());
        }
        Ok(Some(spent))
    }
}

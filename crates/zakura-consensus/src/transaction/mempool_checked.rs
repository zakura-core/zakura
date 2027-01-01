//! Verifies a block's transactions whose inputs the mempool already checked.
//!
//! [`Verifier`](super::Verifier) gives every transaction its own request, future and Rayon jobs,
//! because a transaction can wait for state or for a proof batch. A transparent transaction with
//! a [`VerifiedInputs`] key waits for neither once the block verifier has read the coins it
//! spends. [`MempoolChecked`] runs the rules that remain for all of these transactions in one
//! Rayon job, and leaves every other transaction to its own request.
//!
//! A key proves the rules that depend only on the transaction, the coins it spends and the
//! network upgrade (see [`verified_inputs`](super::verified_inputs)). This module runs every rule
//! that reads the block: expiry, lock time, freeze heights, and the block's fee and
//! signature-operation totals.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, RwLock},
};

use chrono::{DateTime, Utc};
use rayon::prelude::*;

use zakura_chain::{
    amount::{Amount, NonNegative},
    block::{self, BlockRef},
    parameters::{Network, NetworkUpgrade, ShieldedPoolFreezes},
    transaction::{self, Transaction, UnminedTx, UnminedTxId},
    transparent,
};
use zakura_script::Sigops;
use zakura_state as zs;

use super::{
    check, check_structure, miner_fee_for_transaction, read_verified_inputs, stated_miner_fee,
    verified_inputs::VerifiedInputs, zip248,
};
use crate::error::TransactionError;

/// The fewest transactions one Rayon task checks.
const MIN_TRANSACTIONS_PER_TASK: usize = 32;

/// Checks block transactions against the record of inputs that mempool verification checked.
#[derive(Clone, Debug)]
pub struct MempoolChecked {
    pub(super) network: Network,
    pub(super) shielded_pool_freezes: ShieldedPoolFreezes,
    pub(super) verified_inputs: Arc<RwLock<VerifiedInputs>>,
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
    /// The legacy coins, in input order.
    outputs: Vec<transparent::Output>,
    /// The post-quantum coins, in input order.
    pq_outputs: Vec<transparent::PqOutput>,
}

impl MempoolChecked {
    /// Checks every transaction of `block` that needs no wait and no input check. `ids` holds
    /// the ID of each transaction, computed from it, in block order.
    ///
    /// Returns, in block order, what each of those transactions adds to the block's totals, and
    /// `None` for each transaction that still needs its own
    /// [`Request::Block`](super::Request::Block). Fails with an error of one transaction, which
    /// makes the block invalid.
    ///
    /// This is CPU-heavy, so call it on Rayon.
    #[cfg(test)]
    pub(crate) fn check(
        &self,
        context: &BlockContext,
        block: &BlockRef,
        ids: &[UnminedTxId],
    ) -> Result<Vec<Option<CheckedTransaction>>, TransactionError> {
        self.check_batch(context, block, ids, false)
            .map(|(results, _)| results)
    }

    /// Return the number of fresh one-input PQ checks separately from cache hits.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn check_batch(
        &self,
        context: &BlockContext,
        block: &BlockRef,
        ids: &[UnminedTxId],
        direct: bool,
    ) -> Result<(Vec<Option<CheckedTransaction>>, usize), TransactionError> {
        self.check_batch_with_preverified(context, block, ids, direct, None)
    }

    /// Like [`Self::check_batch`], reusing per-block pre-verified one-input PQ checks
    /// strictly when the spent outpoint is unspent in `context.parent_utxos` and not
    /// created inside this block (`!context.known_utxos`).
    pub(crate) fn check_batch_with_preverified(
        &self,
        context: &BlockContext,
        block: &BlockRef,
        ids: &[UnminedTxId],
        direct: bool,
        preverified: Option<&HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>>,
    ) -> Result<(Vec<Option<CheckedTransaction>>, usize), TransactionError> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let fresh = AtomicUsize::new(0);
        let reused = AtomicUsize::new(0);
        let upgrade = NetworkUpgrade::current(&self.network, context.height);
        if block::MAX_BLOCK_BYTES == 256_000_000
            && direct
            && upgrade >= NetworkUpgrade::Nu8
            && (4096..=65536).contains(&ids.len())
            && std::env::var_os("WAVE_STREAM_REUSE").as_deref() == Some(std::ffi::OsStr::new("1"))
        {
            if let Some(results) =
                preverified.and_then(|pv| self.complete_stream(context, block, ids, upgrade, pv))
            {
                tracing::info!(
                    pool = 0,
                    streamed = ids.len() - 1,
                    direct_checks = 0,
                    "compact_checks"
                );
                return Ok((results, ids.len() - 1));
            }
        }
        let recorded: Vec<bool> = ids
            .par_chunks(MIN_TRANSACTIONS_PER_TASK)
            .flat_map_iter(|ids| {
                // A Rayon task can start unrelated work while it waits for other tasks. This one
                // waits for none while it holds the lock.
                let verified_inputs = read_verified_inputs(&self.verified_inputs);
                ids.iter()
                    .map(|id| verified_inputs.contains(*id, upgrade))
                    .collect::<Vec<_>>()
            })
            .collect();
        let hits = recorded.iter().filter(|v| **v).count();
        let results = block
            .parallel_transactions()
            .zip(recorded)
            .with_min_len(MIN_TRANSACTIONS_PER_TASK)
            .zip(ids.par_iter())
            .map(|((transaction, recorded), id)| {
                if recorded {
                    self.check_transparent(context, transaction, None)
                } else if direct
                    && upgrade >= NetworkUpgrade::Nu8
                    && Self::direct_input(transaction, id)
                {
                    if let Some(checked) = preverified
                        .and_then(|pv| Self::streamed_input(context, transaction, id, pv))
                    {
                        fresh.fetch_add(1, Ordering::Relaxed);
                        reused.fetch_add(1, Ordering::Relaxed);
                        return Ok(Some(checked));
                    }
                    let result = self.check_transparent(context, transaction, Some(*id))?;
                    if result.is_some() {
                        fresh.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(result)
                } else {
                    Ok(None)
                }
            })
            .collect::<Result<Vec<_>, TransactionError>>()?;
        if block::MAX_BLOCK_BYTES == 256_000_000 && ids.len() > 1000 {
            tracing::info!(pool=hits, streamed=reused.load(Ordering::Relaxed),
                direct_checks=fresh.load(Ordering::Relaxed)-reused.load(Ordering::Relaxed), "compact_checks");
        }
        Ok((results, fresh.into_inner()))
    }

    /// Reuse a complete streamed result only when every non-coinbase input key misses
    /// the mempool. Any miss or overlap returns the block to the regular batch check.
    fn complete_stream(
        &self,
        context: &BlockContext,
        block: &BlockRef,
        ids: &[UnminedTxId],
        upgrade: NetworkUpgrade,
        preverified: &HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>,
    ) -> Option<Vec<Option<CheckedTransaction>>> {
        // Keep the read guard within one small sequential lookup group. No Rayon
        // operation, script, or parent lookup can run while the worker holds it.
        const GROUP: usize = 128;
        if ids.len() != block.transactions().len()
            || ids.len().checked_sub(1)? != preverified.len()
            || !block.transaction_at(0)?.is_coinbase()
        {
            return None;
        }

        // The regular transaction service always handles the coinbase.
        let mut results = vec![None; ids.len()];
        results[1..]
            .par_chunks_mut(GROUP)
            .zip(ids[1..].par_chunks(GROUP))
            .enumerate()
            .try_for_each(|(group, (results, ids))| {
                {
                    let verified = read_verified_inputs(&self.verified_inputs);
                    if ids.iter().any(|id| verified.contains(*id, upgrade)) {
                        return None;
                    }
                }

                for (offset, (result, id)) in results.iter_mut().zip(ids).enumerate() {
                    let tx = block.transaction_at(1 + group * GROUP + offset)?;
                    if !Self::direct_input(tx, id) {
                        return None;
                    }
                    *result = Some(Self::streamed_input(context, tx, id, preverified)?);
                }
                Some(())
            })?;
        Some(results)
    }

    fn direct_input(tx: &Transaction, id: &UnminedTxId) -> bool {
        tx.version() == 7
            && tx.inputs().is_empty()
            && tx.pq_inputs().len() == 1
            && tx.scripted_pq_inputs() == Some(1)
            && matches!(id, UnminedTxId::Witnessed(_))
    }

    /// The caller has checked the version and single-input shape.
    fn streamed_input(
        context: &BlockContext,
        tx: &Transaction,
        id: &UnminedTxId,
        preverified: &HashMap<UnminedTxId, (transparent::OutPoint, CheckedTransaction)>,
    ) -> Option<CheckedTransaction> {
        let &(outpoint, checked) = preverified.get(id)?;
        (tx.pq_inputs()[0].outpoint == outpoint
            && !context.known_utxos.contains_key(&outpoint)
            && context.parent_utxos.get(&outpoint).is_some())
        .then_some(checked)
    }

    /// Speculatively verifies eligible one-input v7 PQ transactions during incremental
    /// stripe arrival against `parent_utxos` pinned to `parent_hash`. Never returns an
    /// error; any failed or ineligible transaction yields `None` so canonical verification
    /// still runs and classifies errors after Merkle binding.
    pub(crate) fn check_stream_batch(
        &self,
        height: block::Height,
        time: DateTime<Utc>,
        parent_utxos: &zs::ParentUtxos,
        created_txids: &HashSet<transaction::Hash>,
        txs: &[UnminedTx],
        fifo: bool,
    ) -> Vec<Option<(transparent::OutPoint, CheckedTransaction)>> {
        let upgrade = NetworkUpgrade::current(&self.network, height);
        if upgrade < NetworkUpgrade::Nu8 {
            return vec![None; txs.len()];
        }
        let verify = |unmined: &UnminedTx| {
            if block::MAX_BLOCK_BYTES == 256_000_000
                && read_verified_inputs(&self.verified_inputs).contains(unmined.id(), upgrade) {
                return None;
            }
            let tx = unmined.transaction();
            if tx.has_shielded_data()
                || tx.is_coinbase()
                || tx.version() != 7
                || !tx.inputs().is_empty()
                || tx.pq_inputs().len() != 1
                || tx.scripted_pq_inputs() != Some(1)
                || !matches!(unmined.id(), UnminedTxId::Witnessed(_))
            {
                return None;
            }
            let outpoint = tx.pq_inputs()[0].outpoint;
            if created_txids.contains(&outpoint.hash) {
                return None;
            }
            let utxo = parent_utxos.get(&outpoint)?;
            let pq_out = utxo.pq_output()?.clone();
            if check_structure(
                tx,
                height,
                &self.network,
                &self.shielded_pool_freezes,
                false,
            )
            .is_err()
            {
                return None;
            }
            if check::lock_time_has_passed(tx, height, time).is_err() {
                return None;
            }
            let pq_outputs = vec![pq_out];
            if zip248::check_spent_outputs(tx, &[], &pq_outputs).is_err() {
                return None;
            }
            let cached = zakura_script::CachedFfiTransaction::new_for_network_with_txid(
                tx.as_ref(),
                Some(unmined.id().mined_id()),
                Arc::new(Vec::new()),
                Arc::new(pq_outputs),
                &self.network,
                height,
            )
            .ok()?;
            if cached.is_valid_pq(0).is_err() {
                return None;
            }
            let mut spent_map = HashMap::with_capacity(1);
            spent_map.insert(outpoint, utxo.clone());
            let miner_fee = miner_fee_for_transaction(tx, &spent_map).ok()?;
            let sigops = tx.sigops().saturating_add(cached.p2sh_sigops());
            Some((
                outpoint,
                CheckedTransaction {
                    miner_fee,
                    sigops,
                    pq_inputs: 1,
                },
            ))
        };

        if fifo {
            // Give workers independent groups within the existing 1,024-spend chunk.
            // Each group writes its own positions before the Rayon scope returns.
            const GROUP: usize = 16;
            let mut results = vec![None; txs.len()];
            rayon::scope_fifo(|scope| {
                for (txs, output) in txs.chunks(GROUP).zip(results.chunks_mut(GROUP)) {
                    scope.spawn_fifo(move |_| {
                        for (tx, slot) in txs.iter().zip(output) {
                            *slot = verify(tx);
                        }
                    });
                }
            });
            return results;
        }

        txs.par_iter()
            .with_min_len(MIN_TRANSACTIONS_PER_TASK)
            .map(verify)
            .collect()
    }

    /// A fresh ID requires full script validation. Only a verified cache hit may omit it.
    ///
    /// Returns `None` if the transaction needs its own request: it has shielded proofs, or the
    /// block verifier has not read one of its coins.
    fn check_transparent(
        &self,
        block: &BlockContext,
        tx: &Transaction,
        fresh: Option<UnminedTxId>,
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

        if let Some(id) = fresh {
            // Keep intra-block dependencies and missing parents on the normal path.
            if block
                .parent_utxos
                .get(&tx.pq_inputs()[0].outpoint)
                .is_none()
                || block.known_utxos.contains_key(&tx.pq_inputs()[0].outpoint)
            {
                return Ok(None);
            }
            let Ok(cached) = zakura_script::CachedFfiTransaction::new_for_network_with_txid(
                tx,
                Some(id.mined_id()),
                Arc::new(spent.outputs),
                Arc::new(spent.pq_outputs),
                &self.network,
                block.height,
            ) else {
                return Ok(None);
            };
            // The regular verifier classifies script errors and any unsupported case.
            if cached.is_valid_pq(0).is_err() {
                return Ok(None);
            }
            return Ok(Some(CheckedTransaction {
                miner_fee: miner_fee_for_transaction(tx, &block.spent_utxos(tx))?,
                sigops: tx.sigops().saturating_add(cached.p2sh_sigops()),
                pq_inputs: 1,
            }));
        }

        let miner_fee = match stated_miner_fee(tx) {
            Some(fee) => fee?,
            None => miner_fee_for_transaction(tx, &block.spent_utxos(tx))?,
        };

        Ok(Some(CheckedTransaction {
            miner_fee,
            sigops: tx
                .sigops()
                .saturating_add(zakura_script::p2sh_sigop_count(tx, &spent.outputs))
                .saturating_add(zakura_script::pq_sigop_count(tx, &spent.pq_outputs)),
            pq_inputs: tx.scripted_pq_inputs().unwrap_or(0),
        }))
    }
}

impl BlockContext {
    /// Returns the coin at `outpoint`, or `None` if the block verifier has not read it.
    fn coin(&self, outpoint: &transparent::OutPoint) -> Option<&transparent::Utxo> {
        self.known_utxos
            .get(outpoint)
            .map(|created| &created.utxo)
            .or_else(|| self.parent_utxos.get(outpoint))
    }

    /// Returns the coins that `tx` spends, or `None` if the block verifier has not read them all.
    fn spent_coins(&self, tx: &Transaction) -> Result<Option<SpentCoins>, TransactionError> {
        let mut spent = SpentCoins {
            outputs: Vec::with_capacity(tx.inputs().len()),
            pq_outputs: Vec::with_capacity(tx.pq_inputs().len()),
        };
        for (input_index, input) in tx.inputs().iter().enumerate() {
            let Some(utxo) = input.outpoint().and_then(|outpoint| self.coin(&outpoint)) else {
                return Ok(None);
            };
            if utxo.is_pq() {
                return Err(TransactionError::LegacyInputSpendsPqCoin { input_index });
            }
            spent.outputs.push(utxo.output.clone());
        }
        for (pq_input_index, input) in tx.pq_inputs().iter().enumerate() {
            let Some(utxo) = self.coin(&input.outpoint) else {
                return Ok(None);
            };
            spent.pq_outputs.push(
                utxo.pq_output()
                    .ok_or(TransactionError::PqInputSpendsLegacyCoin { pq_input_index })?,
            );
        }
        Ok(Some(spent))
    }

    /// Returns the coins that `tx` spends and the block verifier has read, by outpoint.
    fn spent_utxos(&self, tx: &Transaction) -> HashMap<transparent::OutPoint, transparent::Utxo> {
        tx.spent_outpoints()
            .filter_map(|outpoint| Some((outpoint, self.coin(&outpoint)?.clone())))
            .collect()
    }
}

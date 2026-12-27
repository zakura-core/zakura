//! Fee calculations for [UnminedTx]s using [ZIP-317] action counts.
//!
//! Zakura uses a 400-zatoshi marginal fee for mempool and block production
//! policy, rather than ZIP-317's 5,000-zatoshi conventional fee.
//!
//! [ZIP-317]: https://zips.z.cash/zip-0317

use std::cmp::max;

use thiserror::Error;

use crate::{
    amount::{Amount, NonNegative},
    block::MAX_BLOCK_BYTES,
    serialization::ZcashSerialize,
    transaction::{Transaction, UnminedTx},
};

#[cfg(test)]
mod tests;

/// Zakura's marginal fee in zatoshis per logical action.
//
// TODO: allow Amount<NonNegative> in constants
pub const MARGINAL_FEE: u64 = 400;

/// The number of grace logical actions allowed by the ZIP-317 fee calculation.
const GRACE_ACTIONS: u32 = 2;

/// The standard size of p2pkh inputs for the ZIP-317 fee calculation, in bytes.
const P2PKH_STANDARD_INPUT_SIZE: usize = 160;

/// ZIP 273 counts one action per 800 aggregate bytes of the PQ inputs that carry a script.
const PQ_STANDARD_INPUT_SIZE: usize = 800;
const PQ_INPUT_DISCOUNT: usize = PQ_STANDARD_INPUT_SIZE / P2PKH_STANDARD_INPUT_SIZE;
const _: () = assert!(PQ_STANDARD_INPUT_SIZE.is_multiple_of(P2PKH_STANDARD_INPUT_SIZE));

/// The standard size of p2pkh outputs for the ZIP-317 fee calculation, in bytes.
const P2PKH_STANDARD_OUTPUT_SIZE: usize = 34;

/// The size of one logical action's worth of Ironwood opaque payload, in bytes.
///
/// Each action of a bundle of the opaque payload variant `(4, 2)` adds one logical action per
/// started chunk of this many bytes of its entry, so each 1,600-byte entry
/// adds four.
pub const OPAQUE_PAYLOAD_CHUNK_SIZE: usize = 500;

/// The minimum fee for the block production weight ratio calculation, in zatoshis.
/// If a transaction has a lower fee, this value is used instead.
///
/// This avoids special handling for transactions with zero weight.
const MIN_BLOCK_PRODUCTION_SUBSTITUTE_FEE: i64 = 1;

/// Maximum unpaid actions in Zakura's mempool and block templates.
///
/// Zero requires each transaction to pay the full 400-zatoshi fee per action.
pub const BLOCK_UNPAID_ACTION_LIMIT: u32 = 0;

/// The legacy minimum fee per kilobyte for Zakura mempool transactions.
///
/// Based on `DEFAULT_MIN_RELAY_TX_FEE` in `zcashd`:
/// <https://github.com/zcash/zcash/blob/f512291ff20098291442e83713de89bcddc07546/src/main.h#L71-L72>
///
/// This is a `usize` to simplify transaction size-based calculation code.
pub const MIN_MEMPOOL_TX_FEE_RATE: usize = 100;

/// The cap for the legacy size-based relay fee.
///
/// At two grace actions, the 400-zatoshi marginal fee already requires 800
/// zatoshis, so the legacy size-based fee cannot exceed the per-action fee.
pub const MEMPOOL_TX_FEE_REQUIREMENT_CAP: usize = 800;

/// Returns Zakura's conventional fee for `transaction` using [ZIP-317] actions.
///
/// [ZIP-317]: https://zips.z.cash/zip-0317#fee-calculation
pub fn conventional_fee(transaction: &Transaction) -> Amount<NonNegative> {
    fee_for_actions(conventional_actions(transaction))
}

pub(super) fn fee_for_actions(actions: u32) -> Amount<NonNegative> {
    let marginal_fee: Amount<NonNegative> = MARGINAL_FEE.try_into().expect("fits in amount");

    // marginal_fee * max(logical_actions, GRACE_ACTIONS)
    let conventional_fee = marginal_fee * actions.into();

    conventional_fee.expect("conventional fee is positive and limited by serialized size limit")
}

/// Returns unpaid actions for `transaction` under Zakura's marginal fee.
///
/// [ZIP-317]: https://zips.z.cash/zip-0317#block-production
pub fn unpaid_actions(transaction: &UnminedTx, miner_fee: Amount<NonNegative>) -> u32 {
    // max(logical_actions, GRACE_ACTIONS)
    let conventional_actions = transaction.conventional_actions;

    // floor(tx.fee / marginal_fee)
    let marginal_fee_weight_ratio = miner_fee / MARGINAL_FEE;
    let marginal_fee_weight_ratio: i64 = marginal_fee_weight_ratio
        .expect("marginal fee is not zero")
        .into();

    // max(0, conventional_actions - marginal_fee_weight_ratio)
    //
    // Subtracting MAX_MONEY/MARGINAL_FEE from a u32 can't exceed i64::MAX.
    let unpaid_actions = i64::from(conventional_actions) - marginal_fee_weight_ratio;

    unpaid_actions.try_into().unwrap_or_default()
}

/// Returns Zakura's block production fee weight ratio for `transaction`.
///
/// This calculation will always return a positive, non-zero value. Unlike
/// ZIP-317, Zakura doesn't cap the ratio, so a transaction's weight grows with
/// its whole fee.
///
/// [ZIP-317]: https://zips.z.cash/zip-0317#block-production
pub fn conventional_fee_weight_ratio(
    transaction: &UnminedTx,
    miner_fee: Amount<NonNegative>,
) -> f32 {
    // Check that this function will always return a positive, non-zero value.
    //
    // The maximum number of logical actions in a block is actually
    // MAX_BLOCK_BYTES / MIN_ACTION_BYTES. MIN_ACTION_BYTES is currently
    // the minimum transparent output size, but future transaction versions could change this.
    assert!(
        MIN_BLOCK_PRODUCTION_SUBSTITUTE_FEE as f32 / MAX_BLOCK_BYTES as f32 > 0.0,
        "invalid block production constants: the minimum fee ratio must not be zero"
    );

    let miner_fee = max(miner_fee.into(), MIN_BLOCK_PRODUCTION_SUBSTITUTE_FEE) as f32;

    let conventional_fee = i64::from(transaction.conventional_fee()) as f32;

    miner_fee / conventional_fee
}

/// The size of a post-quantum input apart from its script: a 36-byte previous output, a
/// 4-byte sequence number, and its authorizing record's `sighashInfo`, as the common
/// library counts it.
const PQ_INPUT_FIXED_SIZE: usize = 36 + 4 + crate::transaction::v7::SIGHASH_INFO_V0.len();

/// Discount up to half the weighted PQ input bytes for both individual and shared authorizations.
/// Every transparent output offsets one removal. Legacy inputs earn no credit.
fn shared_pq_bytes_after_discount(bytes: usize, inputs: usize, outputs: usize) -> usize {
    if inputs < 2 || inputs <= outputs {
        return bytes;
    }

    // Widen before multiplying so the product also fits on 32-bit targets.
    // All usize values on supported targets fit in u128. Round the credit down.
    let credit = (bytes as u128 * (inputs - outputs) as u128) / (2 * inputs as u128);
    bytes - usize::try_from(credit).expect("the credit is at most half the PQ input bytes")
}

/// Returns Zakura's [ZIP-317] action count with a PQ transparent consolidation discount
/// and the two-action minimum.
///
/// [ZIP-317]: https://zips.z.cash/zip-0317#fee-calculation
pub fn conventional_actions(transaction: &Transaction) -> u32 {
    if let Some(r) = transaction.recovery() {
        let actions =
            zcash_primitives::transaction::v7::ironwood_joinsplit::logical_actions(r.pairs())
                .expect("validated pair count");
        // A transfer also proves the two closed-pool inputs.
        return if r.source_anchor().is_some() {
            actions * 2
        } else {
            actions
        };
    }
    // V7 encodes a sighash record alongside each legacy input's script.
    let legacy_sighash_size = if transaction.version() == 7 {
        crate::transaction::v7::SIGHASH_INFO_V0.len()
    } else {
        0
    };
    let legacy_input_bytes: usize = transaction
        .inputs()
        .iter()
        .map(|input| input.zcash_serialized_size() + legacy_sighash_size)
        .sum();
    // PQ inputs that carry a script count at the PQ weight. The later inputs of a shared
    // spend rely on the first input's script and count at the legacy weight, as the shared
    // authorization ZIP's ZIP 317 input term says. A sighash variant this node does not
    // know has no scripted inputs here, so every PQ input counts at the legacy weight: the
    // highest fee that either known variant would ask.
    let pq_input_size = |input: &crate::transparent::PqInput| {
        PQ_INPUT_FIXED_SIZE + input.unlock_script.zcash_serialized_size()
    };
    let (scripted_pq_inputs, later_shared_pq_inputs) = transaction
        .pq_inputs()
        .split_at(transaction.scripted_pq_inputs().unwrap_or(0));
    let scripted_pq_input_bytes: usize = scripted_pq_inputs.iter().map(pq_input_size).sum();
    let later_shared_pq_input_bytes: usize = later_shared_pq_inputs.iter().map(pq_input_size).sum();

    // Express both kinds of PQ input in the same units before crediting removals.
    // Later shared inputs have the legacy weight but still remove PQ outputs.
    let pq_input_bytes = shared_pq_bytes_after_discount(
        scripted_pq_input_bytes + later_shared_pq_input_bytes * PQ_INPUT_DISCOUNT,
        transaction.pq_inputs().len(),
        transaction.outputs().len() + transaction.pq_outputs().len(),
    );

    // Scale the aggregate PQ size so both input types can share a partial action.
    let tx_in_total_size = legacy_input_bytes + pq_input_bytes.div_ceil(PQ_INPUT_DISCOUNT);

    let tx_out_total_size: usize = transaction
        .outputs()
        .iter()
        .map(|output| output.zcash_serialized_size())
        .chain(
            transaction
                .pq_outputs()
                .iter()
                .map(|_| crate::transparent::PQ_OUTPUT_BYTES),
        )
        .sum();

    let n_join_split = transaction.joinsplit_count();
    let n_spends_sapling = transaction.sapling_spends_per_anchor().count();
    let n_outputs_sapling = transaction.sapling_outputs().count();
    let n_actions_orchard = transaction.orchard_actions().count();
    let n_actions_ironwood = transaction.ironwood_actions().count();
    let n_payload_chunks = payload_chunks(transaction);

    let tx_in_logical_actions = tx_in_total_size.div_ceil(P2PKH_STANDARD_INPUT_SIZE);
    let tx_out_logical_actions = tx_out_total_size.div_ceil(P2PKH_STANDARD_OUTPUT_SIZE);

    let logical_actions = max(tx_in_logical_actions, tx_out_logical_actions)
        + 2 * n_join_split
        + max(n_spends_sapling, n_outputs_sapling)
        + n_actions_orchard
        + n_actions_ironwood
        + n_payload_chunks;
    let logical_actions: u32 = logical_actions
        .try_into()
        .expect("transaction items are limited by serialized size limit");

    max(GRACE_ACTIONS, logical_actions)
}

/// Returns the logical actions that the Ironwood opaque payloads of `transaction` add:
/// `nActions * ceil(1600 / OPAQUE_PAYLOAD_CHUNK_SIZE)`, or zero without them.
pub fn payload_chunks(transaction: &Transaction) -> usize {
    // Unmined transactions cache their fee before admission checks the branch
    // against the next block height. Earlier branches never pay this surcharge.
    if transaction.network_upgrade() < Some(crate::parameters::NetworkUpgrade::Nu9) {
        return 0;
    }

    transaction
        .ironwood_shielded_data()
        .and_then(|ironwood| ironwood.opaque_payloads())
        .map_or(0, |opaque_payloads| {
            opaque_payloads.payload_count()
                * crate::orchard::OPAQUE_PAYLOAD_LEN.div_ceil(OPAQUE_PAYLOAD_CHUNK_SIZE)
        })
}

/// Make ZIP-317 checks before inserting a transaction into the mempool.
pub fn mempool_checks(
    unpaid_actions: u32,
    miner_fee: Amount<NonNegative>,
    transaction_size: usize,
) -> Result<(), Error> {
    // With a zero unpaid-action limit, each transaction must pay Zakura's
    // marginal fee for every conventional action.
    if unpaid_actions > BLOCK_UNPAID_ACTION_LIMIT {
        return Err(Error::UnpaidActions);
    }

    // Preserve the legacy size-based check for relay compatibility. Its 800
    // zatoshi cap cannot exceed the minimum for two grace actions, so the
    // per-action fee is the effective mempool minimum.

    const KILOBYTE: usize = 1000;

    let max_block_size = usize::try_from(MAX_BLOCK_BYTES).map_err(|_| Error::InvalidMinFee)?;

    // Blocks, and therefore, txs are limited to 2 MB and usize is at least 4 GB, implying that we
    // can multiply MIN_MEMPOOL_TX_FEE_RATE by transaction_size without overflow.
    assert!(MIN_MEMPOOL_TX_FEE_RATE < usize::MAX / max_block_size);

    let min_fee: u64 = (MIN_MEMPOOL_TX_FEE_RATE * transaction_size / KILOBYTE)
        .clamp(MIN_MEMPOOL_TX_FEE_RATE, MEMPOOL_TX_FEE_REQUIREMENT_CAP)
        .try_into()
        .map_err(|_| Error::InvalidMinFee)?;

    let min_fee = Amount::<NonNegative>::try_from(min_fee).map_err(|_| Error::InvalidMinFee)?;

    if miner_fee < min_fee {
        return Err(Error::FeeBelowMinimumRate);
    }

    Ok(())
}

/// Errors related to ZIP-317.
#[derive(Error, Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum Error {
    #[error("Unpaid actions is higher than the limit")]
    UnpaidActions,

    #[error("Transaction fee is below the minimum fee rate")]
    FeeBelowMinimumRate,

    #[error("Minimum fee could not be calculated")]
    InvalidMinFee,
}

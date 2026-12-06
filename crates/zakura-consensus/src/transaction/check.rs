//! Transaction checks.
//!
//! After [`version_has_a_verifier`], checks can assume that no pre-V4 transactions are present.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    hash::Hash,
    sync::Arc,
};

use chrono::{DateTime, Utc};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::Height,
    orchard::Flags,
    parameters::{Network, NetworkUpgrade},
    primitives::zcash_note_encryption,
    transaction::{LockTime, Transaction},
    transparent,
};
use zakura_script::{p2sh_sigop_count, Sigops as _};
use zcash_script::script::{self, Evaluable as _};

use crate::error::TransactionError;

/// Rejects v1 to v3 transactions, since this node has no verifier for them.
///
/// This runs first among the quick checks so that the mempool's unconditional ban
/// for the wrong version is never replaced by a tip-dependent chain error.
pub fn version_has_a_verifier(tx: &Transaction) -> Result<(), TransactionError> {
    if !(4..=7).contains(&tx.version()) {
        return Err(TransactionError::WrongVersion);
    }
    Ok(())
}

/// Checks if the transaction's lock time allows this transaction to be included in a block.
///
/// Arguments:
/// - `block_height`: the height of the mined block, or the height of the next block for mempool
///   transactions
/// - `block_time`: the time in the mined block header, or the median-time-past of the next block
///   for the mempool. Optional if the lock time is a height.
///
/// # Panics
///
/// If the lock time is a time, and `block_time` is `None`.
///
/// # Consensus
///
/// > The transaction must be finalized: either its locktime must be in the past (or less
/// > than or equal to the current block height), or all of its sequence numbers must be
/// > 0xffffffff.
///
/// [`Transaction::lock_time`] validates the transparent input sequence numbers, returning [`None`]
/// if they indicate that the transaction is finalized by them.
/// Otherwise, this function checks that the lock time is in the past.
///
/// ## Mempool Consensus for Block Templates
///
/// > the nTime field MUST represent a time strictly greater than the median of the
/// > timestamps of the past PoWMedianBlockSpan blocks.
///
/// <https://zips.z.cash/protocol/protocol.pdf#blockheader>
///
/// > The transaction can be added to any block whose block time is greater than the locktime.
///
/// <https://developer.bitcoin.org/devguide/transactions.html#locktime-and-sequence-number>
///
/// If the transaction's lock time is less than the median-time-past,
/// it will always be less than the next block's time,
/// because the next block's time is strictly greater than the median-time-past.
/// (That is, `lock-time < median-time-past < block-header-time`.)
///
/// Using `median-time-past + 1s` (the next block's mintime) would also satisfy this consensus rule,
/// but we prefer the rule implemented by `zcashd`'s mempool:
/// <https://github.com/zcash/zcash/blob/9e1efad2d13dca5ee094a38e6aa25b0f2464da94/src/main.cpp#L776-L784>
pub fn lock_time_has_passed(
    tx: &Transaction,
    block_height: Height,
    block_time: impl Into<Option<DateTime<Utc>>>,
) -> Result<(), TransactionError> {
    match tx.lock_time() {
        Some(LockTime::Height(unlock_height)) => {
            // > The transaction can be added to any block which has a greater height.
            // The Bitcoin documentation is wrong or outdated here,
            // so this code is based on the `zcashd` implementation at:
            // https://github.com/zcash/zcash/blob/1a7c2a3b04bcad6549be6d571bfdff8af9a2c814/src/main.cpp#L722
            if block_height > unlock_height {
                Ok(())
            } else {
                Err(TransactionError::LockedUntilAfterBlockHeight(unlock_height))
            }
        }
        Some(LockTime::Time(unlock_time)) => {
            // > The transaction can be added to any block whose block time is greater than the locktime.
            // https://developer.bitcoin.org/devguide/transactions.html#locktime-and-sequence-number
            let block_time = block_time
                .into()
                .expect("time must be provided if LockTime is a time");

            if block_time > unlock_time {
                Ok(())
            } else {
                Err(TransactionError::LockedUntilAfterBlockTime(unlock_time))
            }
        }
        None => Ok(()),
    }
}

/// Checks that the transaction has inputs and outputs.
///
/// # Consensus
///
/// > [Sapling onward] If effectiveVersion < 5, then at least one of
/// > tx_in_count, nSpendsSapling, and nJoinSplit MUST be nonzero.
///
/// > [Sapling onward] If effectiveVersion < 5, then at least one of
/// > tx_out_count, nOutputsSapling, and nJoinSplit MUST be nonzero.
///
/// > [NU5 onward] If effectiveVersion = 5 then this condition MUST hold:
/// > tx_in_count > 0 or nSpendsSapling > 0 or (nActionsOrchard > 0 and enableSpendsOrchard = 1).
///
/// > [NU5 onward] If effectiveVersion = 5 then this condition MUST hold:
/// > tx_out_count > 0 or nOutputsSapling > 0 or (nActionsOrchard > 0 and enableOutputsOrchard = 1).
///
/// > [NU6.3 onward] If effectiveVersion >= 6 then this condition MUST hold:
/// > tx_in_count > 0 or nSpendsSapling > 0 or (nActionsOrchard > 0 and enableSpendsOrchard = 1) or (nActionsIronwood > 0 and enableSpendsIronwood = 1).
///
/// > [NU6.3 onward] If effectiveVersion >= 6 then this condition MUST hold:
/// > tx_out_count > 0 or nOutputsSapling > 0 or (nActionsOrchard > 0 and enableOutputsOrchard = 1) or (nActionsIronwood > 0 and enableOutputsIronwood = 1).
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
///
/// ZIP 248 adds, for v7 transactions, a coinbase bundle to the input-side conditions and
/// a positive ZIP 233 amount to the output-side conditions:
///
/// > [NU6.3 onward] If effectiveVersion ≥ 6, at least one of these input-side conditions
/// > MUST be satisfied: effectiveVersion ≥ 7 and mEffectBundles contains an entry with
/// > bundleType = CoinbaseBundleId; [...]
///
/// > [NU6.3 onward] If effectiveVersion ≥ 6, at least one of these output-side conditions
/// > MUST be satisfied: [...] zip233_amount > 0, as defined in ZIP 233.
///
/// <https://zips.z.cash/zip-0248#changes-to-the-protocol-specification>
///
/// This check counts both `Coinbase` and `PrevOut` transparent inputs.
pub fn has_inputs_and_outputs(tx: &Transaction) -> Result<(), TransactionError> {
    // ZIP 233's NSM bundle removes `zip233_amount` from the transparent transaction value
    // pool, so its delta is the negated amount.
    let zip233_amount_is_positive = tx
        .v7_fields()
        .is_some_and(|fields| i64::from(fields.value_deltas.nsm) < 0);
    if !tx.has_transparent_or_shielded_inputs() && tx.v7_coinbase().is_none() {
        Err(TransactionError::NoInputs)
    } else if !tx.has_transparent_or_shielded_outputs() && !zip233_amount_is_positive {
        Err(TransactionError::NoOutputs)
    } else {
        Ok(())
    }
}

/// Checks that the transaction has enough orchard flags.
///
/// # Consensus
///
/// For `Transaction::V5` only:
///
/// > [NU5 onward] If effectiveVersion >= 5 and nActionsOrchard > 0, then at least one of enableSpendsOrchard and enableOutputsOrchard MUST be 1.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
pub fn has_enough_orchard_flags(tx: &Transaction) -> Result<(), TransactionError> {
    if !tx.has_enough_orchard_flags() {
        return Err(TransactionError::NotEnoughFlags);
    }
    Ok(())
}

/// Check that Ironwood actions have at least one active flag.
///
/// # Consensus
///
/// > [NU6.3 onward] If effectiveVersion ≥ 6 and nActionsIronwood > 0, then at least one of
/// > enableSpendsIronwood and enableOutputsIronwood MUST be 1.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
pub fn has_enough_ironwood_flags(tx: &Transaction) -> Result<(), TransactionError> {
    if !tx.has_enough_ironwood_flags() {
        return Err(TransactionError::NotEnoughIronwoodFlags);
    }
    Ok(())
}

/// Checks that Orchard shielded data does not enable cross-address transfers.
///
/// Before NU6.3, the flags do not contain this bit, because it is unknown to
/// the circuit. In the NU6.3 flag format, bit 2 is `enableCrossAddress`.
/// The Orchard pool uses the Ironwood circuit in V6 transactions, but
/// consensus still requires transactional Orchard bundles to keep cross-address
/// transfers disabled. Ironwood shielded data is allowed to set this flag.
pub fn orchard_cross_address_disabled(tx: &Transaction) -> Result<(), TransactionError> {
    if let Some(orchard_shielded_data) = tx.orchard_shielded_data() {
        // The bit is not set before NU6.3, and must be zero from NU6.3 onward.
        if orchard_shielded_data
            .flags
            .contains(Flags::ENABLE_CROSS_ADDRESS)
        {
            return Err(TransactionError::OrchardHasEnableCrossAddress);
        }
    }

    Ok(())
}

/// Checks that Sapling value commitments and ephemeral public keys are canonical,
/// non-small-order Jubjub points.
///
/// # Consensus
///
/// > Check that an Output description's cv and epk are not of small order,
/// > \[and\] that a Spend description's cv and rk are not of small order.
///
/// <https://zips.z.cash/protocol/protocol.pdf#outputdesc>
/// <https://zips.z.cash/protocol/protocol.pdf#spenddesc>
///
/// Deserialization stores Sapling cv and epk as raw bytes and defers their
/// not-small-order check to keep point decompression off the checkpoint-sync hot
/// path. The semantic and mempool paths enforce it before any state lookup or
/// librustzcash conversion so invalid points fail fast. Spend rk is still
/// validated at deserialization.
pub fn sapling_point_encodings_are_valid(tx: &Transaction) -> Result<(), TransactionError> {
    if !tx.sapling_point_encodings_are_valid() {
        return Err(TransactionError::SmallOrder);
    }

    Ok(())
}

/// Checks that shielded proof sizes are canonical.
pub(super) fn shielded_proof_size_is_canonical(tx: &Transaction) -> Result<(), TransactionError> {
    if let Some(orchard_shielded_data) = tx.orchard_shielded_data() {
        if !orchard_shielded_data.proof_size_is_canonical() {
            return Err(TransactionError::OrchardProofSize);
        }
    }

    if let Some(ironwood_shielded_data) = tx.ironwood_shielded_data() {
        if !ironwood_shielded_data.proof_size_is_canonical() {
            return Err(TransactionError::IronwoodProofSize);
        }
    }

    Ok(())
}

/// Check that a coinbase transaction has no PrevOut inputs, JoinSplits, or spends.
///
/// # Consensus
///
/// > A coinbase transaction MUST NOT have any JoinSplit descriptions.
///
/// > A coinbase transaction MUST NOT have any Spend descriptions.
///
/// > [NU5 onward] In a version 5 coinbase transaction, the enableSpendsOrchard flag MUST be 0.
///
/// This check only counts `PrevOut` transparent inputs.
///
/// > [Pre-Heartwood] A coinbase transaction also MUST NOT have any Output descriptions.
///
/// Zebra does not validate this last rule explicitly because we checkpoint until Canopy activation.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
pub fn coinbase_tx_no_prevout_joinsplit_spend(tx: &Transaction) -> Result<(), TransactionError> {
    if tx.is_coinbase() {
        // Before v7, a coinbase transaction's only input is its coinbase input. A v7
        // coinbase transaction has a coinbase bundle instead, and ZIP 248 requires:
        //
        // > A coinbase transaction MUST NOT spend any transparent output.
        if tx.version() >= 7 && tx.has_transparent_inputs() {
            return Err(TransactionError::CoinbaseHasTransparentInput);
        }
        if tx.joinsplit_count() > 0 {
            return Err(TransactionError::CoinbaseHasJoinSplit);
        } else if tx.sapling_spends_per_anchor().count() > 0 {
            return Err(TransactionError::CoinbaseHasSpend);
        }

        if let Some(orchard_shielded_data) = tx.orchard_shielded_data() {
            if orchard_shielded_data.flags.contains(Flags::ENABLE_SPENDS) {
                return Err(TransactionError::CoinbaseHasEnableSpendsOrchard);
            }
        }

        if let Some(ironwood_shielded_data) = tx.ironwood_shielded_data() {
            if ironwood_shielded_data.flags.contains(Flags::ENABLE_SPENDS) {
                return Err(TransactionError::CoinbaseHasEnableSpendsIronwood);
            }
        }
    }

    Ok(())
}

/// Checks that no transparent input of a non-coinbase transaction spends the null
/// previous output.
///
/// # Consensus
///
/// > A transparent input in a non-coinbase transaction MUST NOT have a null prevout.
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
///
/// Before v7, decoding reads a null prevout as a coinbase input, which
/// [`Transaction::is_valid_non_coinbase`] rejects. A v7 transaction has no coinbase
/// inputs, so it decodes a null prevout as a spend. Callers run this before looking up
/// spent outputs, because no lookup can find the null previous output.
pub fn non_coinbase_has_no_null_prevout(tx: &Transaction) -> Result<(), TransactionError> {
    if !tx.is_coinbase()
        && tx
            .spent_outpoints()
            .any(|outpoint| outpoint == transparent::OutPoint::NULL)
    {
        return Err(TransactionError::NonCoinbaseHasNullPrevout);
    }
    Ok(())
}

/// Check if JoinSplits in the transaction have one of its v_{pub} values equal
/// to zero.
///
/// <https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc>
pub fn joinsplit_has_vpub_zero(tx: &Transaction) -> Result<(), TransactionError> {
    let zero = Amount::<NonNegative>::zero();

    let vpub_pairs = tx
        .output_values_to_sprout()
        .zip(tx.input_values_from_sprout());
    for (vpub_old, vpub_new) in vpub_pairs {
        // # Consensus
        //
        // > Either v_{pub}^{old} or v_{pub}^{new} MUST be zero.
        //
        // https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc
        if *vpub_old != zero && *vpub_new != zero {
            return Err(TransactionError::BothVPubsNonZero);
        }
    }

    Ok(())
}

/// Check if a transaction is adding to the sprout pool after Canopy
/// network upgrade given a block height and a network.
///
/// <https://zips.z.cash/zip-0211>
/// <https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc>
pub fn disabled_add_to_sprout_pool(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    let canopy_activation_height = NetworkUpgrade::Canopy
        .activation_height(network)
        .expect("Canopy activation height must be present for both networks");

    // # Consensus
    //
    // > [Canopy onward]: `vpub_old` MUST be zero.
    //
    // https://zips.z.cash/protocol/protocol.pdf#joinsplitdesc
    if height >= canopy_activation_height {
        let zero = Amount::<NonNegative>::zero();

        let tx_sprout_pool = tx.output_values_to_sprout();
        for vpub_old in tx_sprout_pool {
            if *vpub_old != zero {
                return Err(TransactionError::DisabledAddToSproutPool);
            }
        }
    }

    Ok(())
}

/// Check if a transaction is adding value to the Orchard pool after NU6.3 activation.
///
/// This is a net value balance rule. Negative `valueBalanceOrchard` adds value
/// to the Orchard chain pool, so it is rejected. Positive values withdraw from
/// Orchard, and zero leaves the Orchard chain pool unchanged even if the
/// transaction has both Orchard spends and outputs.
pub fn disabled_add_to_orchard_pool(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    let Some(nu6_3_activation_height) = NetworkUpgrade::Nu6_3.activation_height(network) else {
        return Ok(());
    };

    let zero = Amount::<NegativeAllowed>::zero();

    let value_balance_orchard = tx
        .orchard_shielded_data()
        .map(|shielded_data| shielded_data.value_balance)
        .unwrap_or_else(Amount::<NegativeAllowed>::zero);

    if height >= nu6_3_activation_height && value_balance_orchard < zero {
        return Err(TransactionError::DisabledAddToOrchardPool);
    }

    Ok(())
}

/// Check that a coinbase transaction has no Orchard shielded bundle after NU6.3.
///
/// From NU6.3 onward, shielded coinbase outputs use the Ironwood pool instead
/// of the Orchard pool. This structural rule is distinct from
/// [`disabled_add_to_orchard_pool`], which only rejects net additions to the
/// Orchard pool.
pub fn coinbase_has_no_orchard_shielded_data(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    let Some(nu6_3_activation_height) = NetworkUpgrade::Nu6_3.activation_height(network) else {
        return Ok(());
    };

    if height >= nu6_3_activation_height && tx.is_coinbase() && tx.orchard_shielded_data().is_some()
    {
        return Err(TransactionError::CoinbaseHasOrchardShieldedData);
    }

    Ok(())
}

/// Checks that a transaction adds no value to the Sapling pool from NU8 activation.
///
/// # Consensus
///
/// > [NU8 onward]: v^SaplingPoolBalance MUST be nonnegative.
///
/// <https://zips.z.cash/zip-0219#consensus-rules>
///
/// A transaction without Sapling data has a zero balance. Sapling-to-Sapling transfers
/// and withdrawals stay valid.
pub fn disabled_add_to_sapling_pool(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    // Reading the balance is cheaper than looking up NU8, and most transactions pass it.
    if tx.sapling_value_balance().sapling_amount() < Amount::<NegativeAllowed>::zero()
        && NetworkUpgrade::Nu8
            .activation_height(network)
            .is_some_and(|nu8| height >= nu8)
    {
        return Err(TransactionError::DisabledAddToSaplingPool);
    }

    Ok(())
}

/// Checks that a coinbase transaction has no Sapling outputs from NU8 activation.
///
/// # Consensus
///
/// > [NU8 onward]: A coinbase transaction MUST NOT contain any Sapling Output
/// > descriptions; that is, `nOutputsSapling` MUST be zero.
///
/// <https://zips.z.cash/zip-0219#consensus-rules>
///
/// This also rejects zero-valued outputs, which [`disabled_add_to_sapling_pool`] allows.
pub fn coinbase_has_no_sapling_outputs(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    if tx.is_coinbase()
        && tx.sapling_outputs().next().is_some()
        && NetworkUpgrade::Nu8
            .activation_height(network)
            .is_some_and(|nu8| height >= nu8)
    {
        return Err(TransactionError::CoinbaseHasSaplingOutputs);
    }

    Ok(())
}

/// Check if a transaction has any internal spend conflicts.
///
/// An internal spend conflict happens if the transaction spends a UTXO more than once or if it
/// reveals a nullifier more than once.
///
/// Consensus rules:
///
/// "each output of a particular transaction
/// can only be used as an input once in the block chain.
/// Any subsequent reference is a forbidden double spend-
/// an attempt to spend the same satoshis twice."
///
/// <https://developer.bitcoin.org/devguide/block_chain.html#introduction>
///
/// A _nullifier_ *MUST NOT* repeat either within a _transaction_, or across _transactions_ in a
/// _valid blockchain_. Sprout, Sapling, Orchard, and Ironwood nullifiers are
/// considered disjoint, even if they have the same bit pattern.
///
/// <https://zips.z.cash/protocol/protocol.pdf#nullifierset>
pub fn spend_conflicts(transaction: &Transaction) -> Result<(), TransactionError> {
    use crate::error::TransactionError::*;

    let transparent_outpoints = transaction.spent_outpoints().map(Cow::Owned);
    let sprout_nullifiers = transaction.sprout_nullifiers().map(Cow::Borrowed);
    let sapling_nullifiers = transaction.sapling_nullifiers().map(Cow::Borrowed);
    let orchard_nullifiers = transaction.orchard_nullifiers().map(Cow::Borrowed);
    let ironwood_nullifiers = transaction.ironwood_nullifiers().map(Cow::Borrowed);

    check_for_duplicates(transparent_outpoints, DuplicateTransparentSpend)?;
    check_for_duplicates(sprout_nullifiers, DuplicateSproutNullifier)?;
    check_for_duplicates(sapling_nullifiers, DuplicateSaplingNullifier)?;
    check_for_duplicates(orchard_nullifiers, DuplicateOrchardNullifier)?;
    check_for_duplicates(ironwood_nullifiers, DuplicateIronwoodNullifier)?;

    Ok(())
}

/// Check for duplicate items in a collection.
///
/// Each item should be wrapped by a [`Cow`] instance so that this helper function can properly
/// handle borrowed items and owned items.
///
/// If a duplicate is found, an error created by the `error_wrapper` is returned.
fn check_for_duplicates<'t, T>(
    items: impl IntoIterator<Item = Cow<'t, T>>,
    error_wrapper: impl FnOnce(T) -> TransactionError,
) -> Result<(), TransactionError>
where
    T: Clone + Eq + Hash + 't,
{
    const MAX_INITIAL_CAPACITY: usize = 1_024;

    let mut items = items.into_iter();
    // Avoid allocating a hash table for groups with at most four items.
    let mut small: [Option<Cow<'t, T>>; 4] = [None, None, None, None];
    let mut small_len = 0;

    while let Some(item) = items.next() {
        for previous in small[..small_len].iter().flatten() {
            if previous == &item {
                return Err(error_wrapper((*previous).clone().into_owned()));
            }
        }

        if small_len < small.len() {
            small[small_len] = Some(item);
            small_len += 1;
            continue;
        }

        // An early duplicate in a large untrusted transaction should not
        // allocate for every later input or action before it is rejected.
        let capacity = small
            .len()
            .saturating_add(1)
            .saturating_add(items.size_hint().1.unwrap_or(0))
            .min(MAX_INITIAL_CAPACITY);
        let mut hash_set = HashSet::with_capacity(capacity);
        hash_set.extend(small.into_iter().flatten());

        for item in std::iter::once(item).chain(items) {
            if let Some(duplicate) = hash_set.replace(item) {
                return Err(error_wrapper(duplicate.into_owned()));
            }
        }

        return Ok(());
    }

    Ok(())
}

/// Checks compatibility with [ZIP-212] shielded Sapling and Orchard coinbase output decryption
///
/// Pre-Heartwood: returns `Ok`.
/// Heartwood-onward: returns `Ok` if all Sapling or Orchard outputs, if any, decrypt successfully with
/// an all-zeroes outgoing viewing key. Returns `Err` otherwise.
///
/// This is used to validate coinbase transactions:
///
/// # Consensus
///
/// > [Heartwood onward] All Sapling and Orchard outputs in coinbase transactions MUST decrypt to a note
/// > plaintext, i.e. the procedure in § 4.20.3 ‘Decryption using a Full Viewing Key (Sapling and Orchard)’
/// > does not return ⊥, using a sequence of 32 zero bytes as the outgoing viewing key. (This implies that before
/// > Canopy activation, Sapling outputs of a coinbase transaction MUST have note plaintext lead byte equal to
/// > 0x01.)
///
/// > [Canopy onward] Any Sapling or Orchard output of a coinbase transaction decrypted to a note plaintext
/// > according to the preceding rule MUST have note plaintext lead byte equal to 0x02. (This applies even during
/// > the "grace period" specified in [ZIP-212].)
///
/// <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
///
/// [ZIP-212]: https://zips.z.cash/zip-0212#consensus-rule-change-for-coinbase-transactions
///
/// TODO: Currently, a 0x01 lead byte is allowed in the "grace period" mentioned since we're
/// using `librustzcash` to implement this and it doesn't currently allow changing that behavior.
/// <https://github.com/ZcashFoundation/zebra/issues/3027>
pub fn coinbase_outputs_are_decryptable(
    transaction: &Transaction,
    network: &Network,
    height: Height,
) -> Result<(), TransactionError> {
    // Do quick checks first so we can avoid an expensive tx conversion
    // in `zcash_note_encryption::decrypts_successfully`.

    // The consensus rule only applies to coinbase txs with shielded outputs.
    if !transaction.has_shielded_outputs() {
        return Ok(());
    }

    // The consensus rule only applies to Heartwood onward.
    if height
        < NetworkUpgrade::Heartwood
            .activation_height(network)
            .expect("Heartwood height is known")
    {
        return Ok(());
    }

    // The passed tx should have been be a coinbase tx.
    if !transaction.is_coinbase() {
        return Err(TransactionError::NotCoinbase);
    }

    if !zcash_note_encryption::decrypts_successfully(transaction, network, height) {
        return Err(TransactionError::CoinbaseOutputsNotDecryptable);
    }

    Ok(())
}

/// Returns `Ok(())` if the expiry height for the coinbase transaction is valid
/// according to specifications [7.1] and [ZIP-203].
///
/// [7.1]: https://zips.z.cash/protocol/protocol.pdf#txnencodingandconsensus
/// [ZIP-203]: https://zips.z.cash/zip-0203
pub fn coinbase_expiry_height(
    block_height: &Height,
    coinbase: &Transaction,
    network: &Network,
) -> Result<(), TransactionError> {
    let expiry_height = coinbase.expiry_height();

    if let Some(nu5_activation_height) = NetworkUpgrade::Nu5.activation_height(network) {
        // # Consensus
        //
        // > [NU5 onward] The nExpiryHeight field of a coinbase transaction
        // > MUST be equal to its block height.
        //
        // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
        if *block_height >= nu5_activation_height {
            return coinbase_height_matches_expiry(block_height, coinbase);
        }
    }

    // # Consensus
    //
    // > [Overwinter to Canopy inclusive, pre-NU5] nExpiryHeight MUST be less than
    // > or equal to 499999999.
    //
    // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
    validate_expiry_height_max(expiry_height, true, block_height, coinbase)
}

/// Checks the height rule for NU5+ coinbase transactions.
/// Their transaction IDs commit to the expiry height but exclude the coinbase input height.
pub(crate) fn coinbase_height_matches_expiry(
    block_height: &Height,
    coinbase: &Transaction,
) -> Result<(), TransactionError> {
    let expiry_height = coinbase.expiry_height();
    if expiry_height != Some(*block_height) {
        return Err(TransactionError::CoinbaseExpiryBlockHeight {
            expiry_height,
            block_height: *block_height,
            transaction_hash: coinbase.hash(),
        });
    }
    Ok(())
}

/// Returns `Ok(())` if the expiry height for a non coinbase transaction is
/// valid according to specifications [7.1] and [ZIP-203].
///
/// [7.1]: https://zips.z.cash/protocol/protocol.pdf#txnencodingandconsensus
/// [ZIP-203]: https://zips.z.cash/zip-0203
pub fn non_coinbase_expiry_height(
    block_height: &Height,
    transaction: &Transaction,
) -> Result<(), TransactionError> {
    if transaction.is_overwintered() {
        let expiry_height = transaction.expiry_height();

        // # Consensus
        //
        // > [Overwinter to Canopy inclusive, pre-NU5] nExpiryHeight MUST be
        // > less than or equal to 499999999.
        //
        // > [NU5 onward] nExpiryHeight MUST be less than or equal to 499999999
        // > for non-coinbase transactions.
        //
        // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
        validate_expiry_height_max(expiry_height, false, block_height, transaction)?;

        // # Consensus
        //
        // > [Overwinter onward] If a transaction is not a coinbase transaction and its
        // > nExpiryHeight field is nonzero, then it MUST NOT be mined at a block
        // > height greater than its nExpiryHeight.
        //
        // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
        validate_expiry_height_mined(expiry_height, block_height, transaction)?;
    }
    Ok(())
}

/// Checks that the expiry height of a transaction does not exceed the maximal
/// value.
///
/// Only the `expiry_height` parameter is used for the check. The
/// remaining parameters are used to give details about the error when the check
/// fails.
fn validate_expiry_height_max(
    expiry_height: Option<Height>,
    is_coinbase: bool,
    block_height: &Height,
    transaction: &Transaction,
) -> Result<(), TransactionError> {
    if let Some(expiry_height) = expiry_height {
        if expiry_height > Height::MAX_EXPIRY_HEIGHT {
            Err(TransactionError::MaximumExpiryHeight {
                expiry_height,
                is_coinbase,
                block_height: *block_height,
                transaction_hash: transaction.hash(),
            })?;
        }
    }

    Ok(())
}

/// Checks that a transaction does not exceed its expiry height.
///
/// The `transaction` parameter is only used to give details about the error
/// when the check fails.
fn validate_expiry_height_mined(
    expiry_height: Option<Height>,
    block_height: &Height,
    transaction: &Transaction,
) -> Result<(), TransactionError> {
    if let Some(expiry_height) = expiry_height {
        if *block_height > expiry_height {
            Err(TransactionError::ExpiredTransaction {
                expiry_height,
                block_height: *block_height,
                transaction_hash: transaction.hash(),
            })?;
        }
    }

    Ok(())
}

/// Accepts a transaction, block height, block UTXOs, and
/// the transaction's spent UTXOs from the chain.
///
/// Returns `Ok(())` if spent transparent coinbase outputs are
/// valid for the block height, or a [`Err(TransactionError)`](TransactionError)
pub fn tx_transparent_coinbase_spends_maturity(
    network: &Network,
    tx: impl AsRef<Transaction>,
    height: Height,
    block_new_outputs: Arc<HashMap<transparent::OutPoint, transparent::OrderedUtxo>>,
    spent_utxos: &HashMap<transparent::OutPoint, transparent::Utxo>,
) -> Result<(), TransactionError> {
    let tx = tx.as_ref();
    for spend in tx.spent_outpoints() {
        let utxo = block_new_outputs
            .get(&spend)
            .map(|ordered_utxo| ordered_utxo.utxo.clone())
            .or_else(|| spent_utxos.get(&spend).cloned())
            .expect("load_spent_utxos_fut.await should return an error if a utxo is missing");

        let spend_restriction = tx.coinbase_spend_restriction(network, height);

        zakura_state::check::transparent_coinbase_spend(spend, spend_restriction, &utxo)?;
    }

    Ok(())
}

// The standardness helpers live in `zakura-script`, below this crate, so the
// mempool's storage can use them without depending on the verifier. The four
// public ones are defined here over that copy, not re-exported, because the
// semver check does not see a re-export from another crate.

/// See [`zakura_script::standard::MAX_STANDARD_TX_SIGOPS`].
pub const MAX_STANDARD_TX_SIGOPS: u32 = zakura_script::standard::MAX_STANDARD_TX_SIGOPS;

/// See [`zakura_script::standard::MAX_P2SH_SIGOPS`].
pub const MAX_P2SH_SIGOPS: u32 = zakura_script::standard::MAX_P2SH_SIGOPS;

/// See [`zakura_script::standard::MAX_STANDARD_SCRIPTSIG_SIZE`].
pub const MAX_STANDARD_SCRIPTSIG_SIZE: usize = zakura_script::standard::MAX_STANDARD_SCRIPTSIG_SIZE;

/// See [`zakura_script::standard::standard_script_kind`].
pub fn standard_script_kind(
    lock_script: &transparent::Script,
) -> Option<zcash_script::solver::ScriptKind> {
    zakura_script::standard::standard_script_kind(lock_script)
}

/// See [`zakura_script::standard::are_inputs_standard`].
pub fn are_inputs_standard(tx: &Transaction, spent_outputs: &[transparent::Output]) -> bool {
    zakura_script::standard::are_inputs_standard(tx, spent_outputs)
}

#[cfg(test)]
pub(super) use zakura_script::standard::{
    count_script_push_ops, extract_p2sh_redeemed_script, script_sig_args_expected,
};

/// Standardness (policy) checks on a mempool transaction's transparent input scripts, applied
/// *before* the transaction is dispatched to script verification. The goal is to avoid the
/// expensive verification for non-standard transactions which would be rejected anyway
/// by `Storage::reject_if_non_standard_tx()`; this is a subset of the checks
/// in that function.
///
/// The checks bound each input's scripts and then the transaction's total signature operations
/// (legacy plus P2SH) at [`MAX_STANDARD_TX_SIGOPS`]. The per-input limits alone leave the total
/// unbounded, because a transaction can spend many inputs that are each within them.
///
/// `spent_outputs` must contain the output spent by each of the transaction's transparent inputs,
/// in input order. An error is returned if its length differs from the number of inputs.
pub fn mempool_standard_input_scripts(
    tx: &Transaction,
    spent_outputs: &[transparent::Output],
) -> Result<(), TransactionError> {
    if tx.inputs().len() != spent_outputs.len() {
        return Err(TransactionError::Other(format!(
            "spent_outputs must align with transaction inputs for non-coinbase txs: inputs={}, spent_outputs={}",
            tx.inputs().len(),
            spent_outputs.len(),
        )));
    }

    for (input_index, input) in tx.inputs().iter().enumerate() {
        let unlock_script = match input {
            transparent::Input::PrevOut { unlock_script, .. } => unlock_script,
            transparent::Input::Coinbase { .. } => continue,
        };

        // Rule: the scriptSig must be within the standard size limit.
        let size = unlock_script.as_raw_bytes().len();
        if size > MAX_STANDARD_SCRIPTSIG_SIZE {
            return Err(TransactionError::NonStandardScriptSigSize { input_index, size });
        }

        // Rule: the scriptSig must be push-only.
        if !script::Code(unlock_script.as_raw_bytes().to_vec()).is_push_only() {
            return Err(TransactionError::NonStandardScriptSigNotPushOnly { input_index });
        }
    }

    // Rule: all transparent inputs must pass `AreInputsStandard()` checks:
    // https://github.com/zcash/zcash/blob/v6.11.0/src/policy/policy.cpp#L137
    if !zakura_script::standard::are_inputs_standard(tx, spent_outputs) {
        return Err(TransactionError::NonStandardInputs);
    }

    // Rule: the legacy and P2SH signature operations of the whole transaction must be within
    // the standard limit. zcashd checks this total before `ContextualCheckInputs()`:
    // https://github.com/zcash/zcash/blob/v6.11.0/src/main.cpp#L1903
    let sigops = tx
        .sigops()
        .saturating_add(p2sh_sigop_count(tx, spent_outputs));
    if sigops > MAX_STANDARD_TX_SIGOPS {
        return Err(TransactionError::NonStandardSigops { sigops });
    }

    Ok(())
}

/// Rejects a transaction whose post-quantum (PQ) inputs are non-standard, before the
/// expensive verification of their signatures.
///
/// `spent_pq_outputs` are the PQ coins the PQ inputs spend, in PQ input order. The
/// legacy scriptSig size and push-only rules do not apply to PQ inputs, whose single
/// signature is larger than the standard scriptSig limit. PQ inputs have their own
/// standard size limit, and consensus requires them to be push-only. See
/// [`zakura_script::standard::are_pq_inputs_standard`].
pub fn mempool_standard_pq_inputs(
    tx: &Transaction,
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TransactionError> {
    if !zakura_script::standard::are_pq_inputs_standard(tx, spent_pq_outputs) {
        return Err(TransactionError::NonStandardInputs);
    }
    Ok(())
}

/// Rejects a post-quantum (PQ) output whose `(format, scheme)` pair is not defined in a
/// block at `height` on `network`, with the index of the first such output.
///
/// # Consensus
///
/// > [A transaction is invalid if] it contains a PQ output whose `value` is out of range,
/// > or whose `format` and `scheme` are not a pair defined at the height of the block
/// > that contains the transaction.
///
/// This is rule 2 of the draft PQ transparent ZIP (zcash/zips#1518) in the wording that
/// common#831 proposes. Decoding accepts every pair, so this check enforces the rule for
/// every PQ output a transaction creates, in a block or in the mempool, coinbase
/// transactions included, before any coin is stored. Common's
/// `zcash_primitives::transaction::v7::pq_parameters_at` defines which pairs are valid at
/// a height. The mempool passes the height of the next block. The check needs no spent
/// coin, so it runs before any is looked up.
pub fn pq_output_pairs_are_defined(
    tx: &Transaction,
    network: &Network,
    height: Height,
) -> Result<(), TransactionError> {
    match tx
        .pq_outputs()
        .iter()
        .position(|output| !pq_pair_is_defined(&output.lock, network, height))
    {
        Some(pq_output_index) => Err(TransactionError::PqOutputPairUndefined { pq_output_index }),
        None => Ok(()),
    }
}

/// Rejects a transaction one of whose post-quantum (PQ) inputs spends a coin whose
/// `(format, scheme)` pair is not defined in a block at `height` on `network`, with the
/// index of the first such input. `spent_pq_outputs` are the coins the PQ inputs spend,
/// in PQ input order.
///
/// # Consensus
///
/// > [A transaction is invalid if] a PQ input spends a PQ coin whose `format` and
/// > `scheme` are not a pair defined at the height of the block that contains the
/// > transaction.
///
/// This is the rule on spent coins that common#831 proposes for the draft PQ transparent
/// ZIP (zcash/zips#1518). The database stores each coin's raw pair, so this check, not
/// the database, decides whether a stored coin can be spent at `height`. With today's
/// pairs it rejects nothing that [`pq_output_pairs_are_defined`] let through when the
/// coin was created, since each pair stays defined from its activation onward.
pub fn spent_pq_coin_pairs_are_defined(
    spent_pq_outputs: &[transparent::PqOutput],
    network: &Network,
    height: Height,
) -> Result<(), TransactionError> {
    match spent_pq_outputs
        .iter()
        .position(|coin| !pq_pair_is_defined(&coin.lock, network, height))
    {
        Some(pq_input_index) => Err(TransactionError::PqSpentCoinPairUndefined { pq_input_index }),
        None => Ok(()),
    }
}

/// Returns `true` if Common's consensus rule defines `lock`'s `(format, scheme)` pair in
/// a block at `height` on `network`.
fn pq_pair_is_defined(lock: &transparent::PqLock, network: &Network, height: Height) -> bool {
    zcash_primitives::transaction::v7::pq_parameters_at(
        network,
        height.into(),
        lock.format,
        lock.scheme,
    )
    .is_some()
}

/// Checks the `nConsensusBranchId` field.
///
/// # Consensus
///
/// ## [7.1.2 Transaction Consensus Rules]
///
/// > [**NU5** onward] If `effectiveVersion` ≥ 5, the `nConsensusBranchId` field **MUST** match the
/// > consensus branch ID used for SIGHASH transaction hashes, as specified in [ZIP-244].
///
/// ### Notes
///
/// - When deserializing transactions, Zebra converts the `nConsensusBranchId` into
///   [`NetworkUpgrade`].
///
/// - The values returned by [`Transaction::version`] match `effectiveVersion` so we use them in
///   place of `effectiveVersion`. More details in [`Transaction::version`].
///
/// [ZIP-244]: <https://zips.z.cash/zip-0244>
/// [7.1.2 Transaction Consensus Rules]: <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
pub fn consensus_branch_id(
    tx: &Transaction,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    let current_nu = NetworkUpgrade::current(network, height);

    if current_nu < NetworkUpgrade::Nu5 || tx.version() < 5 {
        return Ok(());
    }

    let Some(tx_nu) = tx.network_upgrade() else {
        return Err(TransactionError::MissingConsensusBranchId);
    };

    if tx_nu != current_nu {
        return Err(TransactionError::WrongConsensusBranchId);
    }

    Ok(())
}

#[cfg(test)]
mod duplicate_tests {
    use std::hash::{Hash, Hasher};

    use super::*;

    #[derive(Clone, Debug)]
    struct Key {
        id: u8,
        payload: u8,
    }

    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            self.id == other.id
        }
    }

    impl Eq for Key {}

    impl Hash for Key {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.id.hash(state);
        }
    }

    #[test]
    fn duplicate_detection_matches_hash_set_for_small_and_large_inputs() {
        for length in 0usize..=10 {
            let unique: Vec<_> = (0..length)
                .map(|index| {
                    let index = u8::try_from(index).expect("test index is at most ten");
                    Key {
                        id: index,
                        payload: index,
                    }
                })
                .collect();

            let check = |keys: &[Key]| {
                let items = || {
                    keys.iter().enumerate().map(|(index, key)| {
                        if index % 2 == 0 {
                            Cow::Borrowed(key)
                        } else {
                            Cow::Owned(key.clone())
                        }
                    })
                };

                let actual = check_for_duplicates(items(), |key| {
                    TransactionError::Other(format!("{}:{}", key.id, key.payload))
                })
                .err()
                .map(|error| error.to_string());

                let mut unknown_size_items = items();
                let without_upper_bound = check_for_duplicates(
                    std::iter::from_fn(move || unknown_size_items.next()),
                    |key| TransactionError::Other(format!("{}:{}", key.id, key.payload)),
                )
                .err()
                .map(|error| error.to_string());

                let mut seen = HashSet::new();
                let expected = items().find_map(|item| {
                    seen.replace(item)
                        .map(|prior| format!("{}:{}", prior.id, prior.payload))
                });
                let expected = expected.map(|key| TransactionError::Other(key).to_string());

                assert_eq!(actual, expected, "keys: {keys:?}");
                assert_eq!(without_upper_bound, expected, "keys: {keys:?}");
            };

            check(&unique);
            for first in 0..length {
                for second in first + 1..length {
                    let mut duplicate = unique.clone();
                    duplicate[second].id = duplicate[first].id;
                    duplicate[second].payload =
                        200 + u8::try_from(second).expect("test index is at most ten");
                    check(&duplicate);
                }
            }
        }
    }
}

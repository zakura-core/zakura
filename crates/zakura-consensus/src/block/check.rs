//! Consensus check functions

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use rayon::prelude::*;

use zakura_chain::{
    amount::{
        Amount, DeferredPoolBalanceChange, Error as AmountError, NegativeAllowed, NonNegative,
    },
    block::{BlockRef, Hash, Header, Height},
    parameters::{
        subsidy::{
            founders_reward, founders_reward_address, funding_stream_values, miner_fee_share,
            take_lockbox_deposit, FundingStreamReceiver, ParameterSubsidy, SubsidyError,
            V7CoinbaseIssuance,
        },
        Network, NetworkUpgrade, GLOBAL_SHIELDED_BUDGET, ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
        SAPLING_BLOCK_IO_LIMIT, SPROUT_BLOCK_JOINSPLIT_LIMIT,
    },
    transaction::{self, v7::LockboxId, ShieldedActionCounts, Transaction},
    transparent::{self, Address, Output},
    work::{difficulty::ExpandedDifficulty, equihash},
};
use zakura_header_chain::{CompactTargetError, PowPolicy};
use zakura_state::ValidateContextError;

use crate::{error::*, funding_stream_address};

/// The fewest transactions one Rayon task reads.
pub(super) const MIN_TRANSACTIONS_PER_TASK: usize = 128;

/// Coinbase outputs that have not yet matched a required subsidy payment.
///
/// The source transaction bounds this vector through its serialized size limit.
struct UnmatchedCoinbaseOutputs {
    outputs: Vec<Output>,
}

impl UnmatchedCoinbaseOutputs {
    /// Copies the bounded outputs from a coinbase transaction.
    fn new(outputs: &[Output]) -> Self {
        Self {
            outputs: outputs.to_vec(),
        }
    }

    /// Removes one matching output, preserving duplicate output multiplicity.
    fn remove(&mut self, expected: &Output) -> bool {
        let Some(index) = self.outputs.iter().position(|output| output == expected) else {
            return false;
        };

        self.outputs.remove(index);
        true
    }

    /// Removes one output paying the required amount to the configured address.
    fn remove_payment(&mut self, address: &Address, amount: Amount<NonNegative>) -> bool {
        self.remove(&Output::new(amount, address.script()))
    }
}

/// Checks if there is exactly one coinbase transaction in `Block`,
/// and if that coinbase transaction is the first transaction in the block.
/// Returns the coinbase transaction.
///
/// > A transaction that has a single transparent input with a null prevout field,
/// > is called a coinbase transaction. Every block has a single coinbase
/// > transaction as the first transaction in the block.
///
/// <https://zips.z.cash/protocol/protocol.pdf#coinbasetransactions>
pub(super) fn coinbase_is_first(block: &BlockRef) -> Result<&Transaction, BlockError> {
    // # Consensus
    //
    // > A block MUST have at least one transaction
    //
    // <https://zips.z.cash/protocol/protocol.pdf#blockheader>
    let first = block
        .transactions()
        .next()
        .ok_or(BlockError::NoTransactions)?;
    // > The first transaction in a block MUST be a coinbase transaction,
    // > and subsequent transactions MUST NOT be coinbase transactions.
    //
    // <https://zips.z.cash/protocol/protocol.pdf#blockheader>
    //
    // > A transaction that has a single transparent input with a null prevout
    // > field, is called a coinbase transaction.
    //
    // <https://zips.z.cash/protocol/protocol.pdf#coinbasetransactions>
    if !first.is_coinbase() {
        Err(TransactionError::CoinbasePosition)?;
    }
    // A v7 coinbase transaction's inputs are not coinbase inputs, so the block would look
    // them up as spends. Reject them here, before that lookup, so that the block fails
    // with the coinbase rule rather than a missing input. Earlier coinbase transactions
    // have only their coinbase input, and keep their checks in the transaction verifier.
    if first.v7_coinbase().is_some() {
        crate::transaction::check::coinbase_tx_no_prevout_joinsplit_spend(first)?;
    }
    // > A transparent input in a non-coinbase transaction MUST NOT have a null prevout
    //
    // <https://zips.z.cash/protocol/protocol.pdf#txnconsensus>
    //
    // A v7 transaction decodes a null prevout as a spend, so the block would look it up
    // in its parent's outputs. Reject it here, before that lookup.
    let rejected = block
        .parallel_transactions()
        .skip(1)
        .with_min_len(MIN_TRANSACTIONS_PER_TASK)
        .find_map_first(|tx| {
            if !tx.is_valid_non_coinbase() {
                return Some(TransactionError::CoinbaseAfterFirst);
            }
            crate::transaction::check::non_coinbase_has_no_null_prevout(tx).err()
        });
    match rejected {
        Some(error) => Err(error.into()),
        None => Ok(first),
    }
}

/// Rejects transparent outputs spent by different transactions in the same block.
///
/// `spends` holds each spent output in block order, with its spender's place in the block.
///
/// This depends only on transaction IDs, so callers must establish the block's Merkle
/// binding before attributing a failure to its header. Duplicate inputs within one
/// transaction remain the transaction verifier's responsibility and retain its error
/// classification. Coinbase inputs do not reference outputs and are skipped.
pub(super) fn transparent_spends_are_unique(
    spends: &[(usize, transparent::OutPoint)],
) -> Result<(), ValidateContextError> {
    check_spenders(spends.iter(), spends.len())
}

/// Equal outpoints always share an output index and therefore a group. A skewed
/// distribution uses one pass. Any conflict also takes the original ordered pass
/// so the verifier reports the first conflict in block order.
pub(super) fn grouped_spends_are_unique(
    spends: &[(usize, transparent::OutPoint)],
) -> Result<(), ValidateContextError> {
    const GROUPS: usize = 4;
    let group = |op: &transparent::OutPoint| op.index as usize % GROUPS;
    let mut counts = [0usize; GROUPS];
    for (_, op) in spends {
        counts[group(op)] += 1;
    }
    if counts.iter().all(|&n| n <= spends.len() / 2)
        && counts.into_par_iter().enumerate().all(|(i, count)| {
            count == 0
                || check_spenders(spends.iter().filter(|(_, op)| group(op) == i), count).is_ok()
        })
    {
        Ok(())
    } else {
        transparent_spends_are_unique(spends)
    }
}

fn check_spenders<'a>(
    spends: impl Iterator<Item = &'a (usize, transparent::OutPoint)>,
    count: usize,
) -> Result<(), ValidateContextError> {
    let mut spenders = HashMap::with_capacity(count);
    for (spender, outpoint) in spends {
        if *spenders.entry(outpoint).or_insert(spender) != spender {
            return Err(ValidateContextError::duplicate_transparent_spend_in_block(
                *outpoint,
            ));
        }
    }
    Ok(())
}

/// Returns `Ok(ExpandedDifficulty)` if the`difficulty_threshold` of `header` is at least as difficult as
/// the target difficulty limit for `network` (PoWLimit)
///
/// If the header difficulty threshold is invalid, returns an error containing `height` and `hash`.
pub fn difficulty_threshold_is_valid(
    header: &Header,
    network: &Network,
    height: &Height,
    hash: &Hash,
) -> Result<ExpandedDifficulty, BlockError> {
    match zakura_header_chain::validate_compact_target(header, network) {
        Ok(target) => Ok(target),
        Err(CompactTargetError::Invalid) => Err(BlockError::InvalidDifficulty(*height, *hash)),
        Err(CompactTargetError::EasierThanLimit { target, limit }) => Err(
            BlockError::TargetDifficultyLimit(*height, *hash, target, network.clone(), limit),
        ),
    }
}

/// Returns `Ok(())` if `hash` passes:
///   - the target difficulty limit for `network` (PoWLimit), and
///   - the difficulty filter,
///
/// based on the fields in `header`.
///
/// If the block is invalid, returns an error containing `height` and `hash`.
pub fn difficulty_is_valid(
    header: &Header,
    network: &Network,
    height: &Height,
    hash: &Hash,
) -> Result<(), BlockError> {
    let difficulty_threshold = difficulty_threshold_is_valid(header, network, height, hash)?;

    // Note: the comparison in this function is a u256 integer comparison, like
    // zcashd and bitcoin. Greater values represent *less* work.

    // # Consensus
    //
    // > The block MUST pass the difficulty filter.
    //
    // https://zips.z.cash/protocol/protocol.pdf#blockheader
    //
    // The difficulty filter is also context-free.
    if zakura_header_chain::validate_hash_filter(*hash, difficulty_threshold).is_err() {
        return Err(BlockError::DifficultyFilter(
            *height,
            *hash,
            difficulty_threshold,
            network.clone(),
        ));
    }

    Ok(())
}

/// Returns `Ok(())` if the `EquihashSolution` is valid for `header` on `network`
pub fn equihash_solution_is_valid(
    header: &Header,
    network: &Network,
) -> Result<(), equihash::Error> {
    // # Consensus
    //
    // > `solution` MUST represent a valid Equihash solution.
    //
    // https://zips.z.cash/protocol/protocol.pdf#blockheader
    //
    // The Equihash `(n, k)` parameters are bound to `network`, so a peer cannot
    // downgrade the proof of work to the trivial Regtest `(48, 5)` parameters
    // by sending a short 36-byte solution on Mainnet or Testnet.
    PowPolicy::validating(network).validate_solution(header)
}

/// Returns `true` if `header` passes the context-free proof of work checks of the block verifier
/// on `network`, or if `network` waives them.
///
/// This lets callers reject blocks that cost nothing to make before spending anything on them.
/// It does not check the block's difficulty against the chain.
pub fn proof_of_work_is_valid(
    header: &Header,
    network: &Network,
    height: &Height,
    hash: &Hash,
) -> bool {
    match PowPolicy::for_network(network) {
        Ok(policy) if policy.is_authenticated_custom_waiver() => true,
        Ok(_) => {
            difficulty_is_valid(header, network, height, hash).is_ok()
                && equihash_solution_is_valid(header, network).is_ok()
        }
        Err(_) => false,
    }
}

/// What a block's coinbase transaction moves into and out of the lockboxes: the deferred
/// development fund pool of [ZIP 1015], and the Future Dev and Legal Defense Fund lockbox
/// of [ZIP 1018].
///
/// [ZIP 1015]: https://zips.z.cash/zip-1015
/// [ZIP 1018]: https://zips.z.cash/zip-1018
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LockboxFlows {
    /// The funding streams' deposit into the deferred development fund lockbox,
    /// `totalDeferredOutput(height)`.
    pub deposit: Amount<NonNegative>,
    /// The funding streams' deposit into the FDLDF lockbox, `totalFDLDFOutput(height)`.
    pub fdldf_deposit: Amount<NonNegative>,
    /// The [ZIP 271] one-time disbursement out of the lockbox, which is zero except at
    /// the NU6.1 activation height.
    ///
    /// [ZIP 271]: https://zips.z.cash/zip-0271
    pub disbursement: Amount<NonNegative>,
}

impl LockboxFlows {
    /// Returns the changes in the lockboxes' balances.
    pub fn balance_change(self) -> DeferredPoolBalanceChange {
        let change = self
            .deposit
            .constrain::<NegativeAllowed>()
            .expect("a nonnegative amount is a valid signed amount")
            - self
                .disbursement
                .constrain::<NegativeAllowed>()
                .expect("a nonnegative amount is a valid signed amount");
        DeferredPoolBalanceChange::new(
            change
                .expect("the difference of two amounts in 0..=MAX_MONEY is a valid signed amount"),
        )
        .with_fdldf(
            self.fdldf_deposit
                .constrain()
                .expect("a nonnegative amount is a valid signed amount"),
        )
    }
}

/// Returns `Ok()` with the deferred pool balance change of the coinbase transaction if the block
/// subsidy in `block` is valid for `network`
///
/// [3.9]: https://zips.z.cash/protocol/protocol.pdf#subsidyconcepts
pub fn subsidy_is_valid(
    block: &BlockRef,
    net: &Network,
    expected_block_subsidy: Amount<NonNegative>,
) -> Result<LockboxFlows, BlockError> {
    if expected_block_subsidy.is_zero() {
        return Ok(LockboxFlows::default());
    }

    let height = block.coinbase_height().ok_or(SubsidyError::NoCoinbase)?;

    let mut coinbase_outputs = UnmatchedCoinbaseOutputs::new(
        block
            .transactions()
            .next()
            .ok_or(SubsidyError::NoCoinbase)?
            .outputs(),
    );

    // # Note
    //
    // Canopy activation is at the first halving on Mainnet, but not on Testnet. [ZIP-1014] only
    // applies to Mainnet; [ZIP-214] contains the specific rules for Testnet funding stream amount
    // values.
    //
    // [ZIP-1014]: <https://zips.z.cash/zip-1014>
    // [ZIP-214]: <https://zips.z.cash/zip-0214
    if NetworkUpgrade::current(net, height) < NetworkUpgrade::Canopy {
        // # Consensus
        //
        // > [Pre-Canopy] A coinbase transaction at `height ∈ {1 .. FoundersRewardLastBlockHeight}`
        // > MUST include at least one output that pays exactly `FoundersReward(height)` zatoshi
        // > with a standard P2SH script of the form `OP_HASH160 FounderRedeemScriptHash(height)
        // > OP_EQUAL` as its `scriptPubKey`.
        //
        // ## Notes
        //
        // - `FoundersRewardLastBlockHeight := max({height : N | Halving(height) < 1})`
        //
        // <https://zips.z.cash/protocol/protocol.pdf#foundersreward>

        if Height::MIN < height && height < net.height_for_first_halving() {
            let addr = founders_reward_address(net, height).ok_or(BlockError::Other(format!(
                "founders reward address must be defined for height: {height:?}"
            )))?;

            if !coinbase_outputs.remove_payment(&addr, founders_reward(net, height)) {
                Err(SubsidyError::FoundersRewardNotFound)?;
            }
        }

        Ok(LockboxFlows::default())
    } else {
        // # Consensus
        //
        // > [Canopy onward] In each block with coinbase transaction `cb` at block height `height`,
        // > `cb` MUST contain at least the given number of distinct outputs for each of the
        // > following:
        //
        // > • for each funding stream `fs` active at that block height with a recipient identifier
        // > other than `DEFERRED_POOL` given by `fs.Recipient(height)`, one output that pays
        // > `fs.Value(height)` zatoshi in the prescribed way to the address represented by that
        // > recipient identifier;
        //
        // > • [NU6.1 onward] if the block height is `ZIP271ActivationHeight`,
        // > `ZIP271DisbursementChunks` equal outputs paying a total of `ZIP271DisbursementAmount`
        // > zatoshi in the prescribed way to the Key-Holder Organizations’ P2SH multisig address
        // > represented by `ZIP271DisbursementAddress`, as specified by [ZIP-271].
        //
        // > The term “prescribed way” is defined as follows:
        //
        // > The prescribed way to pay a transparent P2SH address is to use a standard P2SH script
        // > of the form `OP_HASH160 fs.RedeemScriptHash(height) OP_EQUAL` as the `scriptPubKey`.
        // > Here `fs.RedeemScriptHash(height)` is the standard redeem script hash for the recipient
        // > address for `fs.Recipient(height)` in _Base58Check_ form. Standard redeem script hashes
        // > are defined in [ZIP-48] for P2SH multisig addresses, or [Bitcoin-P2SH] for other P2SH
        // > addresses.
        //
        // <https://zips.z.cash/protocol/protocol.pdf#fundingstreams>
        //
        // [ZIP-271]: <https://zips.z.cash/zip-0271>
        // [ZIP-48]: <https://zips.z.cash/zip-0048>
        // [Bitcoin-P2SH]: <https://developer.bitcoin.org/devguide/transactions.html#pay-to-script-hash-p2sh>

        // The lockbox deposits have no outputs: they are checked in `miner_fees_are_valid()`
        // according to [ZIP-1015](https://zips.z.cash/zip-1015) and
        // [ZIP-1018](https://zips.z.cash/zip-1018).
        let mut funding_streams = funding_stream_values(height, net, expected_block_subsidy)?;
        let mut lockbox = LockboxFlows {
            deposit: take_lockbox_deposit(&mut funding_streams),
            fdldf_deposit: funding_streams
                .remove(&FundingStreamReceiver::Fdldf)
                .unwrap_or_default(),
            disbursement: Amount::zero(),
        };

        // Check the one-time lockbox disbursements in the NU6.1 activation block's coinbase tx
        // according to [ZIP-271] and [ZIP-1016].
        //
        // [ZIP-271]: <https://zips.z.cash/zip-0271>
        // [ZIP-1016]: <https://zips.z.cash/zip-101>
        if Some(height) == NetworkUpgrade::Nu6_1.activation_height(net) {
            let lockbox_disbursements = net.lockbox_disbursements(height);

            if lockbox_disbursements.is_empty() {
                Err(BlockError::Other(
                    "missing lockbox disbursements for NU6.1 activation block".to_string(),
                ))?;
            }

            lockbox.disbursement = lockbox_disbursements.into_iter().try_fold(
                Amount::zero(),
                |total, (addr, expected_amount)| {
                    if !coinbase_outputs.remove_payment(&addr, expected_amount) {
                        Err(SubsidyError::OneTimeLockboxDisbursementNotFound)?;
                    }

                    (total + expected_amount).map_err(|_| SubsidyError::Overflow)
                },
            )?;
        };

        // Check each funding stream output.
        funding_streams.into_iter().try_for_each(
            |(receiver, expected_amount)| -> Result<(), BlockError> {
                let addr =
                    funding_stream_address(height, net, receiver).ok_or(BlockError::Other(
                        "A funding stream other than the deferred pool must have an address"
                            .to_string(),
                    ))?;

                if !coinbase_outputs.remove_payment(addr, expected_amount) {
                    Err(SubsidyError::FundingStreamNotFound)?;
                }

                Ok(())
            },
        )?;

        Ok(lockbox)
    }
}

/// Returns `Ok(())` if the miner fees consensus rule is valid.
///
/// `block_transaction_fees` is the aggregate fee before the NU7 NSM contribution.
/// The coinbase must claim the remaining miner share from NU7 onward.
///
/// [7.1.2]: https://zips.z.cash/protocol/protocol.pdf#txnconsensus
pub fn miner_fees_are_valid(
    coinbase_tx: &Transaction,
    height: Height,
    block_transaction_fees: Amount<NonNegative>,
    expected_block_subsidy: Amount<NonNegative>,
    lockbox: LockboxFlows,
    network: &Network,
) -> Result<(), BlockError> {
    if let Some(coinbase) = coinbase_tx.v7_coinbase() {
        v7_coinbase_is_valid(
            coinbase_tx,
            coinbase,
            height,
            block_transaction_fees,
            expected_block_subsidy,
            lockbox,
            network,
        )?;
    }

    // A v7 coinbase transaction may pay post-quantum (PQ) outputs, which are transparent.
    let transparent_value_balance = coinbase_tx
        .outputs()
        .iter()
        .map(|output| output.value())
        .chain(coinbase_tx.pq_outputs().iter().map(|output| output.value()))
        .sum::<Result<Amount<NonNegative>, AmountError>>()
        .map_err(|_| SubsidyError::Overflow)?
        .constrain()
        .map_err(|e| BlockError::Other(format!("invalid transparent value balance: {e}")))?;
    let sapling_value_balance = coinbase_tx.sapling_value_balance().sapling_amount();
    let orchard_value_balance = coinbase_tx.orchard_value_balance().orchard_amount();
    let ironwood_value_balance = coinbase_tx.ironwood_value_balance().ironwood_amount();

    // # Consensus
    //
    // > - define the total output value of its coinbase transaction to be the total value in zatoshi of its transparent
    // >   outputs, minus vbalanceSapling, minus vbalanceOrchard, minus valueBalanceIronwood,
    // >   plus totalDeferredOutput(height), plus zip233_amount;
    // > – define the total input value of its coinbase transaction to be the value in zatoshi of the block subsidy,
    // >   plus the transaction fees paid by transactions in the block.
    //
    // https://zips.z.cash/protocol/protocol.pdf#txnconsensus
    // https://zips.z.cash/zip-0233#changes-to-the-zcash-protocol-specification
    //
    // ZIP 1018 adds `totalFDLDFOutput(height)` beside `totalDeferredOutput(height)`.
    //
    // The expected lockbox funding stream output of the coinbase transaction is also subtracted
    // from the block subsidy value plus the transaction fees paid by transactions in this block.
    // ZIP 233's amount is the negated NSM delta, zero before v7.
    let zip233_amount = coinbase_tx
        .v7_fields()
        .map_or_else(Amount::zero, |fields| -fields.value_deltas.nsm);
    let total_output_value = (transparent_value_balance
        - sapling_value_balance
        - orchard_value_balance
        - ironwood_value_balance
        + lockbox.balance_change().value()
        + lockbox.fdldf_deposit.constrain::<NegativeAllowed>()?
        + zip233_amount)
        .map_err(|_| SubsidyError::Overflow)?;

    // NU7 modifies ZIP 236's full-claim rule by excluding the NSM fee contribution.
    // Round once over the aggregate fees, independently of the reissuance start height.
    let block_miner_fees = miner_fee_share(height, network, block_transaction_fees);
    let total_input_value =
        (expected_block_subsidy + block_miner_fees).map_err(|_| SubsidyError::Overflow)?;

    // # Consensus
    //
    // > [Pre-NU6] The total output of a coinbase transaction MUST NOT be greater than its total
    // input.
    //
    // > [NU6 onward] The total output of a coinbase transaction MUST be equal to its total input.
    if if NetworkUpgrade::current(network, height) < NetworkUpgrade::Nu6 {
        total_output_value > total_input_value
    } else {
        total_output_value != total_input_value
    } {
        Err(SubsidyError::InvalidMinerFees)?
    };

    Ok(())
}

/// Checks a v7 coinbase transaction's coinbase bundle and value pool deltas against its
/// block.
///
/// The value balance rule of every v7 transaction, that its deltas sum to zero, then
/// makes the transaction pay out and remove from circulation exactly the subsidy less
/// the lockbox deposits plus the miner's share of the fees, which the total output check
/// below also requires.
///
/// # Consensus
///
/// > The fees collected by the coinbase transaction MUST equal the sum of the fees paid
/// > by all other transactions in the block, regardless of their transaction formats.
/// > [...] For a v7 coinbase transaction, its fee bundle value MUST equal this sum.
///
/// > The `blockHeight` field of the coinbase bundle's effecting data MUST equal the
/// > height of the block containing the transaction.
///
/// > The `blockSubsidy` field of the coinbase bundle's effecting data MUST equal the
/// > block subsidy for that block [...]
///
/// > In the `mLockboxDeposits` field of the coinbase bundle's effecting data:
/// >
/// > - every entry MUST have a `lockboxId` that is assigned in the Lockbox Identifier
/// >   Registry;
/// > - every entry MUST have `value` equal to LockboxDeposit(lockboxId, height) for the
/// >   height of the block containing the transaction; and
/// > - for every assigned lockbox identifier id for which LockboxDeposit(id, height) is
/// >   nonzero, an entry with `lockboxId` equal to id MUST be present.
///
/// > The value of mValuePoolDeltas[CoinbaseBundleId] MUST equal the block subsidy less
/// > the total of the lockbox deposits and NSMFeeContribution(height) for the block
/// > containing the transaction.
///
/// <https://zips.z.cash/zip-0248#cross-bundle-and-chain-context-rules>
///
/// # Lockbox disbursements
///
/// ZIP 248 has no bundle that pays out of the lockbox, so a v7 coinbase transaction
/// cannot pay a [ZIP 271] one-time disbursement: its deltas balance only without the
/// disbursement outputs, and the total output check requires them. A block at a
/// disbursement height needs a coinbase transaction of an earlier version, which block
/// templates fall back to there.
///
/// [ZIP 271]: https://zips.z.cash/zip-0271
fn v7_coinbase_is_valid(
    coinbase_tx: &Transaction,
    coinbase: &transaction::v7::CoinbaseBundle,
    height: Height,
    block_transaction_fees: Amount<NonNegative>,
    expected_block_subsidy: Amount<NonNegative>,
    lockbox: LockboxFlows,
    network: &Network,
) -> Result<(), BlockError> {
    let deltas = coinbase_tx
        .v7_fields()
        .expect("a transaction with a v7 coinbase bundle is a v7 transaction")
        .value_deltas;

    // Block verification reads `height` from this same field, so this cannot fail there:
    // the state's parent height sequencing is the real check. It is a cheap guard.
    if coinbase.height() != height {
        Err(SubsidyError::V7CoinbaseHeightMismatch)?;
    }
    let issuance = V7CoinbaseIssuance::with_lockbox_deposits(
        height,
        network,
        expected_block_subsidy,
        [
            (LockboxId::DEFERRED_POOL, lockbox.deposit),
            (LockboxId::FDLDF_POOL, lockbox.fdldf_deposit),
        ],
        block_transaction_fees,
    )?;
    if coinbase.block_subsidy() != issuance.block_subsidy {
        Err(SubsidyError::V7CoinbaseSubsidyMismatch)?;
    }
    // Comparing the whole list also rejects an unassigned lockbox, and a missing entry for
    // a lockbox that the funding streams deposit into.
    if coinbase.lockbox_deposits() != issuance.lockbox_deposits {
        Err(SubsidyError::V7CoinbaseLockboxMismatch)?;
    }
    // The transaction verifier's rule check already ties the coinbase delta to the
    // bundle's subsidy and lockbox deposit and to the fee delta, so check the fee delta
    // against the block first: a wrong fee then fails as a fee mismatch.
    if deltas.fee != issuance.fees.constrain::<NegativeAllowed>()? {
        Err(SubsidyError::V7CoinbaseFeesMismatch)?;
    }
    // ZIP 235 can make the coinbase delta negative:
    //
    // > Note that the coinbase value pool delta can be negative.
    if deltas.coinbase != issuance.coinbase_delta()? {
        Err(SubsidyError::V7CoinbaseDeltaMismatch)?;
    }

    Ok(())
}

/// Returns `Ok(())` if `header.time` is less than or equal to
/// 2 hours in the future, according to the node's local clock (`now`).
///
/// This is a non-deterministic rule, as clocks vary over time, and
/// between different nodes.
///
/// "In addition, a full validator MUST NOT accept blocks with nTime
/// more than two hours in the future according to its clock. This
/// is not strictly a consensus rule because it is nondeterministic,
/// and clock time varies between nodes. Also note that a block that
/// is rejected by this rule at a given point in time may later be
/// accepted." [§7.5][7.5]
///
/// [7.5]: https://zips.z.cash/protocol/protocol.pdf#blockheader
///
/// If the header time is invalid, returns an error containing `height` and `hash`.
pub fn time_is_valid_at(
    header: &Header,
    now: DateTime<Utc>,
    height: &Height,
    hash: &Hash,
) -> Result<(), zakura_chain::block::BlockTimeError> {
    zakura_header_chain::validate_future_time(header, now, *height, *hash)
}

/// Returns `Ok(())` if the ZIP 218 per-block shielded limits hold for the sum of
/// `transactions` on `network` at `height`.
///
/// The block verifier passes every transaction in the block. The transaction
/// verifier passes a single transaction, because a transaction whose own counts
/// exceed a per-block limit can never be mined, so the mempool rejects it on
/// submission.
///
/// The limits apply only once NU7 is active, so this is a no-op on any network
/// without an NU7 activation height.
///
/// # Consensus
///
/// > For each block at height `height` where `IsNU7Activated(height)`, the
/// > following limits MUST be satisfied:
/// >
/// > - The total number of Orchard actions across all transactions in the block
/// >   MUST NOT exceed `OrchardProtocolBlockActionLimit`.
/// > - The total number of Ironwood actions across all transactions in the block
/// >   MUST NOT exceed `OrchardProtocolBlockActionLimit`.
/// > - The total number of Sapling inputs and outputs across all transactions in
/// >   the block MUST NOT exceed `SaplingBlockIOLimit`.
/// > - The total number of Sprout JoinSplits across all transactions in the
/// >   block MUST NOT exceed `SproutBlockJoinSplitLimit`.
/// > - The total shielded cost across all pools MUST NOT exceed
/// >   `GlobalShieldedBudget`, where that cost is
/// >   `Σ (orchard_actions + ironwood_actions) + Σ (sapling_spends +
/// >   sapling_outputs) + 2 * Σ joinsplits`.
///
/// <https://zips.z.cash/zip-0218#shielded-pool-action-limits>
///
/// Orchard and Ironwood each get their own per-pool limit, and both draw on the
/// single global shielded budget.
///
/// The draft opaque payloads ZIP adds the post-quantum shielded parts of NU9 to that
/// cost: each Ironwood JoinSplit, Orchard key switch proof and Sapling withdrawal costs
/// the larger of its input and output counts. They have no per-pool limit.
///
/// ZIP 218 sets `SproutBlockJoinSplitLimit` to zero. Zakura rejects any
/// JoinSplit at or after NU7, because ZIP 2003 disallows the only transaction
/// versions that can carry one. See [`SPROUT_BLOCK_JOINSPLIT_LIMIT`].
pub fn shielded_action_limits_are_valid<T: AsRef<Transaction>>(
    transactions: impl IntoIterator<Item = T>,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    if !NetworkUpgrade::is_nu7_active(network, height) {
        return Ok(());
    }

    let totals = transactions
        .into_iter()
        .map(|tx| tx.as_ref().shielded_action_counts())
        .fold(
            ShieldedActionCounts::default(),
            ShieldedActionCounts::saturating_add,
        );
    shielded_action_totals_are_valid(totals)
}

/// Check shielded action limits in parallel across transaction ranges.
/// Every count is at least zero, so saturating addition gives the same totals in any order.
pub(super) fn block_action_limits_are_valid(
    block: &BlockRef,
    height: Height,
    network: &Network,
) -> Result<(), TransactionError> {
    if !NetworkUpgrade::is_nu7_active(network, height) {
        return Ok(());
    }
    let totals = block
        .parallel_transactions()
        .with_min_len(MIN_TRANSACTIONS_PER_TASK)
        .map(|tx| tx.shielded_action_counts())
        .reduce(
            ShieldedActionCounts::default,
            ShieldedActionCounts::saturating_add,
        );
    shielded_action_totals_are_valid(totals)
}

fn shielded_action_totals_are_valid(totals: ShieldedActionCounts) -> Result<(), TransactionError> {
    if totals.orchard_actions > ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT {
        return Err(TransactionError::OrchardActionsExceedBlockLimit {
            actions: totals.orchard_actions,
            limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
        });
    }

    if totals.ironwood_actions > ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT {
        return Err(TransactionError::IronwoodActionsExceedBlockLimit {
            actions: totals.ironwood_actions,
            limit: ORCHARD_PROTOCOL_BLOCK_ACTION_LIMIT,
        });
    }

    if totals.sapling_ios > SAPLING_BLOCK_IO_LIMIT {
        return Err(TransactionError::SaplingIOsExceedBlockLimit {
            ios: totals.sapling_ios,
            limit: SAPLING_BLOCK_IO_LIMIT,
        });
    }

    if totals.sprout_joinsplits > SPROUT_BLOCK_JOINSPLIT_LIMIT {
        return Err(TransactionError::SproutJoinSplitsExceedBlockLimit {
            joinsplits: totals.sprout_joinsplits,
            limit: SPROUT_BLOCK_JOINSPLIT_LIMIT,
        });
    }

    let cost = totals.cost();
    if cost > GLOBAL_SHIELDED_BUDGET {
        return Err(TransactionError::ShieldedCostExceedsBlockBudget {
            cost,
            limit: GLOBAL_SHIELDED_BUDGET,
        });
    }

    Ok(())
}

/// Check Merkle root validity.
///
/// `transaction_hashes` is a precomputed list of transaction hashes.
///
/// # Consensus rules:
///
/// - A SHA-256d hash in internal byte order. The merkle root is derived from the
///   hashes of all transactions included in this block, ensuring that none of
///   those transactions can be modified without modifying the header. [7.6]
///
/// # Panics
///
/// - If block does not have a coinbase transaction.
///
/// [ZIP-244]: https://zips.z.cash/zip-0244
/// [7.1]: https://zips.z.cash/protocol/nu5.pdf#txnencodingandconsensus
/// [7.6]: https://zips.z.cash/protocol/nu5.pdf#blockheader
pub fn merkle_root_validity(
    network: &Network,
    block: &BlockRef,
    transaction_hashes: &[transaction::Hash],
) -> Result<(), BlockError> {
    // Check the header commitments first. The network upgrade check trusts the coinbase height,
    // which a peer can rewrite without changing a V5 block's hash.
    let merkle_root = transaction_hashes.iter().cloned().collect();

    if block.header().merkle_root != merkle_root {
        return Err(BlockError::BadMerkleRoot {
            actual: merkle_root,
            expected: block.header().merkle_root,
        });
    }

    // Bitcoin's transaction Merkle trees are malleable, allowing blocks with
    // duplicate transactions to have the same Merkle root as blocks without
    // duplicate transactions.
    //
    // Collecting into a HashSet deduplicates, so this checks that there are no
    // duplicate transaction hashes, preventing Merkle root malleability.
    //
    // ## Full Block Validation
    //
    // Duplicate transactions should cause a block to be
    // rejected, as duplicate transactions imply that the block contains a
    // double-spend. As a defense-in-depth, however, we also check that there
    // are no duplicate transaction hashes.
    //
    // ## Checkpoint Validation
    //
    // To prevent malleability (CVE-2012-2459), we also need to check
    // whether the transaction hashes are unique.
    if transaction_hashes.len() != transaction_hashes.iter().collect::<HashSet<_>>().len() {
        return Err(BlockError::DuplicateTransaction);
    }

    // TODO: deduplicate zakura-chain and zakura-consensus errors (#2908)
    block
        .check_transaction_network_upgrade_consistency(network)
        .map_err(|_| BlockError::WrongTransactionConsensusBranchId)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use zakura_chain::{
        amount::{Amount, NonNegative},
        parameters::NetworkKind,
        transparent::{Address, Output, Script},
    };

    use super::UnmatchedCoinbaseOutputs;

    fn output(value: u64) -> Output {
        let value = Amount::<NonNegative>::try_from(value).expect("test value is a valid amount");
        Output::new(value, Script::new(&[]))
    }

    #[test]
    fn unmatched_coinbase_outputs_remove_one_duplicate_at_a_time() {
        let repeated_output = output(1);
        let distinct_output = output(2);
        let mut outputs = UnmatchedCoinbaseOutputs::new(&[
            repeated_output.clone(),
            repeated_output.clone(),
            distinct_output.clone(),
        ]);

        assert!(outputs.remove(&repeated_output));
        assert!(outputs.remove(&repeated_output));
        assert!(!outputs.remove(&repeated_output));
        assert!(outputs.remove(&distinct_output));
    }

    #[test]
    fn coinbase_payment_matches_configured_address_and_amount() {
        let nu7_fpf_address: Address = "t1MkHnkxVjNpNbCrSs3AJ8J7ZSp6NTYiUcG"
            .parse()
            .expect("ZIP 2008 specifies a valid transparent address");
        let p2sh_address = Address::from_script_hash(NetworkKind::Mainnet, [0; 20]);
        let wrong_address = Address::from_pub_key_hash(NetworkKind::Mainnet, [0; 20]);
        let amount = Amount::<NonNegative>::new(1);

        for address in [p2sh_address, nu7_fpf_address] {
            let mut outputs =
                UnmatchedCoinbaseOutputs::new(&[Output::new(amount, address.script())]);

            assert!(!outputs.remove_payment(&wrong_address, amount));
            assert!(!outputs.remove_payment(&address, Amount::new(2)));
            assert!(outputs.remove_payment(&address, amount));
            assert!(!outputs.remove_payment(&address, amount));
        }
    }
}

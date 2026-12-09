//! The issuance and fee amounts that a ZIP 248 v7 coinbase transaction states.

use crate::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::Height,
    parameters::Network,
    transaction::v7::{LockboxDeposit, LockboxId},
};

use super::{funding_stream_values, miner_fee_share, SubsidyError};

/// What a [ZIP 248] v7 coinbase transaction states about its block's issuance and fees.
///
/// Block production builds the coinbase bundle from these amounts, and block validation
/// checks the coinbase bundle against them, so both derive them here.
///
/// [ZIP 248]: https://zips.z.cash/zip-0248
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct V7CoinbaseIssuance {
    /// The block subsidy (`blockSubsidy`).
    pub block_subsidy: Amount<NonNegative>,
    /// The parts of the block subsidy that funding streams deposit into each lockbox
    /// (`mLockboxDeposits`): one entry per nonzero deposit, in ascending order of
    /// `lockboxId`.
    pub lockbox_deposits: Vec<LockboxDeposit>,
    /// The fees paid by the block's other transactions, before ZIP 235 removes a part of
    /// them; the coinbase fee bundle collects this amount.
    pub fees: Amount<NonNegative>,
    /// `NSMFeeContribution(height)`: the part of `fees` that ZIP 235 removes from
    /// circulation.
    pub nsm_fee_contribution: Amount<NonNegative>,
}

impl V7CoinbaseIssuance {
    /// Returns the amounts for the block at `height` with `block_subsidy`, whose other
    /// transactions pay `fees` in total, depositing each lockbox funding stream.
    pub fn new(
        height: Height,
        network: &Network,
        block_subsidy: Amount<NonNegative>,
        fees: Amount<NonNegative>,
    ) -> Result<Self, SubsidyError> {
        let lockbox_deposits = funding_stream_values(height, network, block_subsidy)?
            .into_iter()
            .filter_map(|(receiver, value)| Some((receiver.lockbox_id()?, value)));
        Self::with_lockbox_deposits(height, network, block_subsidy, lockbox_deposits, fees)
    }

    /// Returns the amounts like [`Self::new`], for the deposit into each lockbox that the
    /// caller has already derived from the funding streams.
    pub fn with_lockbox_deposits(
        height: Height,
        network: &Network,
        block_subsidy: Amount<NonNegative>,
        lockbox_deposits: impl IntoIterator<Item = (LockboxId, Amount<NonNegative>)>,
        fees: Amount<NonNegative>,
    ) -> Result<Self, SubsidyError> {
        let nsm_fee_contribution =
            (fees - miner_fee_share(height, network, fees)).map_err(|_| SubsidyError::Underflow)?;
        // ZIP 248 elides a zero deposit, and orders the deposits by `lockboxId`.
        let mut lockbox_deposits: Vec<_> = lockbox_deposits
            .into_iter()
            .filter(|(_, value)| !value.is_zero())
            .map(|(lockbox_id, value)| LockboxDeposit { lockbox_id, value })
            .collect();
        lockbox_deposits.sort_unstable_by_key(|deposit| deposit.lockbox_id);
        Ok(Self {
            block_subsidy,
            lockbox_deposits,
            fees,
            nsm_fee_contribution,
        })
    }

    /// The coinbase bundle's value pool delta: the block subsidy less the lockbox deposits
    /// and the ZIP 235 fee contribution. It can be negative.
    pub fn coinbase_delta(&self) -> Result<Amount<NegativeAllowed>, SubsidyError> {
        let deductions = self
            .lockbox_deposits
            .iter()
            .map(|deposit| deposit.value)
            .chain([self.nsm_fee_contribution]);
        deductions
            .fold(
                self.block_subsidy.constrain::<NegativeAllowed>(),
                |remainder, amount| {
                    remainder
                        .and_then(|remainder| remainder - amount.constrain::<NegativeAllowed>()?)
                },
            )
            .map_err(|_| SubsidyError::Underflow)
    }
}

#[cfg(test)]
mod tests;

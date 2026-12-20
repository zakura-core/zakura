//! The ZIP 248 rules that one v7 transaction decides by itself, which `zcash_primitives`
//! implements.

use zcash_primitives::transaction::{v7::MAX_V7_INPUT_COUNT, TxVersion};

use crate::{
    amount::MAX_MONEY,
    parameters::NetworkUpgrade,
    serialization::MAX_PROTOCOL_MESSAGE_LEN,
    transaction::{v7::V7Ref, Hash},
    transparent,
};

pub use zcash_primitives::transaction::v7::TransactionRuleError;

/// Maximum non-coinbase v7 expiry height (ZIP 203), matching `zcash_primitives`.
const MAX_V7_EXPIRY_HEIGHT: u32 = 499_999_999;

/// Why [`Transaction::check_v7_transaction_rules`](crate::transaction::Transaction::check_v7_transaction_rules)
/// rejected a v7 transaction.
#[derive(Clone, Debug, thiserror::Error)]
pub enum RuleCheckError {
    /// The transaction breaks a rule.
    #[error(transparent)]
    Rule(TransactionRuleError),

    /// `zcash_primitives` cannot represent the transaction in the given network upgrade,
    /// because it breaks a rule that `zcash_primitives` checks when decoding. That depends
    /// only on the transaction, so the transaction is invalid.
    #[error("zcash_primitives cannot represent the v7 transaction: {0}")]
    Unrepresentable(crate::Error),
}

impl V7Ref<'_> {
    /// Native fast path for [`Transaction::check_v7_transaction_rules`] on
    /// non-shielded, non-coinbase v7 transactions.
    ///
    /// Returns `Some(result)` when every decode-time and bundle-local rule of
    /// `zcash_primitives` is satisfied so the exact cross-bundle rules can be
    /// evaluated directly without serializing and re-decoding the transaction.
    /// Returns `None` for shielded transactions, coinbase transactions, or any
    /// unrepresentable edge case so the caller falls back to
    /// `to_librustzcash_data(nu)` and preserves identical errors.
    pub(crate) fn check_non_shielded_non_coinbase_rules(
        &self,
        nu: NetworkUpgrade,
    ) -> Option<Result<(), RuleCheckError>> {
        if self.sapling.is_some()
            || self.orchard.is_some()
            || self.ironwood.is_some()
            || self.fields.coinbase.is_some()
            || self.fields.pq_sighash_variant != transparent::PqSighashVariant::Individual
        {
            return None;
        }

        // Verify exact `librustzcash_branch_id` and `TxVersion::V7.valid_in_branch`.
        if self.network_upgrade != nu {
            return None;
        }
        let branch_id = nu
            .branch_id()
            .and_then(|id| zcash_protocol::consensus::BranchId::try_from(id).ok())?;
        if !TxVersion::V7.valid_in_branch(branch_id) {
            return None;
        }

        // Decode-time and bundle-local rules checked by `TransactionData::read` /
        // `check_bundle_local_rules`: fall back to `to_librustzcash_data` if any fails.
        if self.expiry_height.0 > MAX_V7_EXPIRY_HEIGHT {
            return None;
        }
        if self.inputs.len() > MAX_V7_INPUT_COUNT
            || self.fields.pq_inputs.len() > MAX_V7_INPUT_COUNT
        {
            return None;
        }
        let deltas = &self.fields.value_deltas;
        if (!deltas.transparent.is_zero() && !self.has_transparent_effects())
            || !deltas.coinbase.is_zero()
        {
            return None;
        }
        // Conservative upper bounds on the transparent effecting and authorizing
        // bundle payload sizes so `to_librustzcash_data` cannot fail on a
        // `CompactSizeMessage` (`MAX_PROTOCOL_MESSAGE_LEN`) overflow.
        let mut effects_upper_bound = 32usize
            .saturating_add(self.inputs.len().saturating_mul(40))
            .saturating_add(self.fields.pq_inputs.len().saturating_mul(40))
            .saturating_add(self.fields.pq_outputs.len().saturating_mul(42));
        let mut auth_upper_bound = 0usize;
        for input in self.inputs {
            match input {
                transparent::Input::PrevOut { unlock_script, .. } => {
                    auth_upper_bound = auth_upper_bound
                        .saturating_add(10)
                        .saturating_add(unlock_script.as_raw_bytes().len());
                }
                _ => return None,
            }
        }
        for output in self.outputs {
            effects_upper_bound = effects_upper_bound
                .saturating_add(17)
                .saturating_add(output.lock_script.as_raw_bytes().len());
        }
        for input in &self.fields.pq_inputs {
            auth_upper_bound = auth_upper_bound
                .saturating_add(10)
                .saturating_add(input.unlock_script.as_raw_bytes().len());
        }
        if effects_upper_bound > MAX_PROTOCOL_MESSAGE_LEN
            || auth_upper_bound > MAX_PROTOCOL_MESSAGE_LEN
        {
            return None;
        }

        // Exact mirror of `zcash_primitives::transaction::v7::check_transaction_local_rules`
        // for a non-coinbase, non-shielded v7 transaction.
        let fee = i128::from(deltas.fee.zatoshis());
        if fee > 0 {
            return Some(Err(RuleCheckError::Rule(TransactionRuleError::FeePositive)));
        }
        let nsm = i128::from(deltas.nsm.zatoshis());
        if nsm > 0 {
            return Some(Err(RuleCheckError::Rule(
                TransactionRuleError::NsmDeltaPositive,
            )));
        }
        if let Some(index) = self.fields.pq_inputs.iter().position(|input| {
            input.unlock_script.as_raw_bytes().len() > zcash_script::pq::MAX_INPUT_SCRIPT_BYTES
        }) {
            return Some(Err(RuleCheckError::Rule(
                TransactionRuleError::PqInputScriptTooLarge(index),
            )));
        }

        let is_null_prevout = |outpoint: &transparent::OutPoint| {
            outpoint.hash == Hash([0; 32]) && outpoint.index == u32::MAX
        };
        let legacy_prevouts = self.inputs.iter().map(|input| match input {
            transparent::Input::PrevOut { outpoint, .. } => outpoint,
            transparent::Input::Coinbase { .. } => {
                unreachable!("coinbase inputs already returned None above")
            }
        });
        let pq_prevouts = self.fields.pq_inputs.iter().map(|input| &input.outpoint);
        if legacy_prevouts
            .clone()
            .chain(pq_prevouts.clone())
            .any(is_null_prevout)
        {
            return Some(Err(RuleCheckError::Rule(TransactionRuleError::NullPrevout)));
        }

        let total_inputs = self.inputs.len() + self.fields.pq_inputs.len();
        if total_inputs == 2 {
            let mut it = legacy_prevouts.chain(pq_prevouts);
            if it.next() == it.next() {
                return Some(Err(RuleCheckError::Rule(
                    TransactionRuleError::DuplicatePrevout,
                )));
            }
        } else if total_inputs > 2 {
            let mut prevouts: Vec<(Hash, u32)> = legacy_prevouts
                .chain(pq_prevouts)
                .map(|o| (o.hash, o.index))
                .collect();
            prevouts.sort_unstable();
            if prevouts.windows(2).any(|pair| pair[0] == pair[1]) {
                return Some(Err(RuleCheckError::Rule(
                    TransactionRuleError::DuplicatePrevout,
                )));
            }
        }

        let mut output_total: u64 = 0;
        // Safe cast: `MAX_MONEY` (21M ZEC in zatoshis) is positive and fits in `u64`.
        let max_money = MAX_MONEY as u64;
        for value in self
            .outputs
            .iter()
            .map(|output| u64::from(output.value))
            .chain(
                self.fields
                    .pq_outputs
                    .iter()
                    .map(|output| u64::from(output.value)),
            )
        {
            output_total = match output_total.checked_add(value) {
                Some(sum) if sum <= max_money => sum,
                _ => {
                    return Some(Err(RuleCheckError::Rule(
                        TransactionRuleError::TransparentOutputTotalTooLarge,
                    )));
                }
            };
        }
        let output_total = i128::from(output_total);
        let transparent_delta = i128::from(deltas.transparent.zatoshis());
        if transparent_delta < -output_total
            || (!self.has_transparent_auth() && transparent_delta != -output_total)
        {
            return Some(Err(RuleCheckError::Rule(
                TransactionRuleError::TransparentDeltaMismatch,
            )));
        }

        if !self.has_transparent_auth() {
            return Some(Err(RuleCheckError::Rule(TransactionRuleError::NoInputs)));
        }
        if self.outputs.is_empty() && self.fields.pq_outputs.is_empty() && nsm == 0 {
            return Some(Err(RuleCheckError::Rule(TransactionRuleError::NoOutputs)));
        }
        if transparent_delta + fee + nsm != 0 {
            return Some(Err(RuleCheckError::Rule(TransactionRuleError::Unbalanced)));
        }

        Some(Ok(()))
    }
}

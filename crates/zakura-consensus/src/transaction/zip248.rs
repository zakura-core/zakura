//! The [ZIP 248] consensus rules on a v7 transaction's bundles and value pool deltas.
//!
//! Decoding already enforces the rules on each bundle's own encoding. The rules here
//! relate a transaction's bundles to each other, to the epoch of its block, and to the
//! outputs it spends. The rules that one transaction decides by itself come from
//! `zcash_primitives`, the one implementation that wallets, the builder, and this node
//! share. The coinbase rules that relate the coinbase transaction to its block live with
//! the block's miner fee check.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use zakura_chain::{
    parameters::{subsidy::SubsidyError, NetworkUpgrade},
    transaction::{
        v7::{BundleKind, RuleCheckError, TransactionRuleError, ValueDeltas},
        Transaction,
    },
    transparent,
};

use crate::error::TransactionError;

/// Returns the network upgrade that activates `bundle` in v7 transactions, or `None` if
/// no upgrade this node knows activates it.
///
/// The post-quantum (PQ) transparent bundle has no network upgrade: see
/// [`is_active`], which activates it on Regtest alone.
///
/// # Consensus
///
/// > For every `(bundleType, bundleVariant)` pair appearing in any of
/// > `mValuePoolDeltas`, `mEffectBundles`, or `mAuthBundles`, a full validator MUST
/// > verify that the pair is registered for v7 and activated for the consensus epoch of
/// > the block containing the transaction.
///
/// <https://zips.z.cash/zip-0248#bundle-availability>
pub(crate) fn activation(bundle: BundleKind) -> Option<NetworkUpgrade> {
    match bundle {
        BundleKind::Transparent
        | BundleKind::Coinbase
        | BundleKind::Sapling
        | BundleKind::Orchard
        | BundleKind::Ironwood
        | BundleKind::Fee => Some(NetworkUpgrade::Nu7_1),
        // NU7.1 does not deploy ZIP 233. Activating it also needs `zcash_primitives` to
        // decode an NSM delta and to check ZIP 233's sign rule on it in
        // `check_v7_transaction_rules`, and its output rule to count a ZIP 233 amount as
        // an output, as `check::has_inputs_and_outputs` does.
        BundleKind::Nsm => None,
        // No network upgrade activates the post-quantum transparent bundle. Regtest can
        // activate it at a configured height, see `is_active`.
        BundleKind::PqTransparent => None,
    }
}

/// Returns `true` if `bundle` is active in v7 transactions of a block whose network
/// upgrade is `network_upgrade`.
///
/// `pq_active` says whether the post-quantum (PQ) transparent bundle is active at the
/// block's height, see [`zakura_script::pq_bundle_active`]: never on a public network,
/// and on Regtest from the configured PQ activation height, which the network
/// configuration requires to be at or after NU7.1.
pub(crate) fn is_active(
    bundle: BundleKind,
    network_upgrade: NetworkUpgrade,
    pq_active: bool,
) -> bool {
    match bundle {
        BundleKind::PqTransparent => pq_active,
        bundle => activation(bundle).is_some_and(|upgrade| network_upgrade >= upgrade),
    }
}

/// Checks the ZIP 248 rules on a v7 transaction's bundles and value pool deltas that
/// need only the transaction and the network upgrade of its block. Earlier transaction
/// versions pass.
///
/// These run before the spent outputs are loaded, so a transaction that fails them costs
/// no state lookups. The transaction verifier checks the expiry height range before them.
///
/// `pq_active` says whether the PQ transparent bundle is active, see [`is_active`].
pub(crate) fn check_bundles_and_deltas(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
    pq_active: bool,
) -> Result<(), TransactionError> {
    let Some(fields) = tx.v7_fields() else {
        return Ok(());
    };

    // `zcash_primitives` checks these when decoding, so they run before
    // `transaction_rules_hold` converts the transaction, and their errors name the rule.
    bundles_are_active(tx, network_upgrade, pq_active)?;
    deltas_have_bundles(tx, &fields.value_deltas)?;
    transaction_rules_hold(tx, network_upgrade)
}

/// Checks the ZIP 248 rules that relate a v7 transaction's transparent delta to the
/// outputs its transparent inputs spend, given in input order, and its post-quantum (PQ)
/// transparent delta to the PQ coins its PQ inputs spend, given in PQ input order.
/// Earlier transaction versions pass.
///
/// [`check_bundles_and_deltas`] runs first, so once this passes, the deltas balance and
/// the stated fee is the value the transaction leaves.
pub(crate) fn check_spent_outputs(
    tx: &Transaction,
    spent_outputs: &[transparent::Output],
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TransactionError> {
    match tx.v7_fields() {
        Some(fields) => {
            transparent_delta_matches_spent_outputs(tx, &fields.value_deltas, spent_outputs)?;
            pq_delta_matches_spent_outputs(tx, spent_pq_outputs)
        }
        None => Ok(()),
    }
}

/// Checks that the post-quantum (PQ) transparent delta is the value of the spent PQ coins
/// minus the value of the PQ outputs. A transaction without a PQ bundle has no PQ delta.
fn pq_delta_matches_spent_outputs(
    tx: &Transaction,
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TransactionError> {
    let Some(bundle) = tx.pq_bundle() else {
        return Ok(());
    };
    // Each value is within MAX_MONEY and a block bounds their count, so the sums fit
    // in an i128.
    let total = |outputs: &[transparent::PqOutput]| -> i128 {
        outputs
            .iter()
            .map(|output| i128::from(i64::from(output.value())))
            .sum()
    };
    if spent_pq_outputs.len() == bundle.inputs.len()
        && i128::from(i64::from(bundle.value_balance))
            == total(spent_pq_outputs) - total(&bundle.outputs)
    {
        Ok(())
    } else {
        Err(TransactionError::V7PqTransparentDeltaMismatch)
    }
}

/// Rejects a bundle that is not active in the block's epoch.
fn bundles_are_active(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
    pq_active: bool,
) -> Result<(), TransactionError> {
    match tx
        .v7_bundles()
        .into_iter()
        .find(|bundle| !is_active(*bundle, network_upgrade, pq_active))
    {
        Some(inactive) => Err(TransactionError::V7BundleNotActive(inactive)),
        None => Ok(()),
    }
}

/// Rejects a transparent or coinbase value pool delta without its effecting bundle.
///
/// # Consensus
///
/// > Each entry in `mValuePoolDeltas` for variant 0 of the transparent, coinbase,
/// > Sapling, Orchard, or Ironwood bundle MUST have a corresponding entry in
/// > `mEffectBundles`.
///
/// A Sapling, Orchard, or Ironwood delta is its bundle's value balance, so decoding
/// already rejects one without its bundle.
fn deltas_have_bundles(tx: &Transaction, deltas: &ValueDeltas) -> Result<(), TransactionError> {
    // The legacy transparent bundle alone: a PQ bundle carries its own delta, which the
    // bundle's encoding always pairs with it.
    if !deltas.transparent.is_zero() && tx.inputs().is_empty() && tx.outputs().is_empty() {
        return Err(TransactionError::V7DeltaWithoutBundle(
            BundleKind::Transparent,
        ));
    }
    if !deltas.coinbase.is_zero() && tx.v7_coinbase().is_none() {
        return Err(TransactionError::V7DeltaWithoutBundle(BundleKind::Coinbase));
    }
    Ok(())
}

/// Checks the rules that one v7 transaction decides by itself with
/// [`Transaction::check_v7_transaction_rules`], mapping each violation to the error of
/// the rule it breaks.
///
/// # Consensus
///
/// > For coinbase transactions, the value of mValuePoolDeltas[FeeBundleId] MUST be
/// > nonnegative. [...] For non-coinbase transactions, the value of
/// > mValuePoolDeltas[FeeBundleId] MUST be nonpositive.
///
/// > For every transaction, the sum of all value pool delta values MUST equal 0.
///
/// <https://zips.z.cash/zip-0248#cross-bundle-and-chain-context-rules>
///
/// The check also covers the input and output, Orchard pool, and coinbase rules that
/// [`TransactionRuleError`] lists. Its coinbase rules check the coinbase bundle against
/// itself. The block checks the bundle against the block.
fn transaction_rules_hold(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
) -> Result<(), TransactionError> {
    tx.check_v7_transaction_rules(network_upgrade)
        .map_err(|error| match error {
            RuleCheckError::Rule(rule) => rule_error(tx, rule),
            // `zcash_primitives` also checks, when decoding, that each Orchard and Ironwood
            // action's `rk` is a valid point, which this node's decoder leaves to signature
            // verification. Whether a transaction converts depends only on its bytes, so a
            // failure is a broken rule that scores the peer. The mempool ignores
            // `UnsupportedByNetworkUpgrade`, so mapping to it would let a peer repeat the
            // conversion's cost for free.
            RuleCheckError::Unrepresentable(error) => {
                TransactionError::V7RuleViolated(error.to_string())
            }
        })
}

/// Returns the error of the rule that `rule` reports `tx` breaking.
fn rule_error(tx: &Transaction, rule: TransactionRuleError) -> TransactionError {
    match rule {
        TransactionRuleError::CoinbaseFeeNegative => TransactionError::V7CoinbaseFeeRemovesValue,
        TransactionRuleError::FeePositive => TransactionError::V7FeeAddsValue,
        TransactionRuleError::Unbalanced => TransactionError::V7UnbalancedValuePoolDeltas,
        TransactionRuleError::TransparentDeltaMismatch => {
            TransactionError::V7TransparentDeltaMismatch
        }
        TransactionRuleError::NoInputs => TransactionError::NoInputs,
        TransactionRuleError::NoOutputs => TransactionError::NoOutputs,
        TransactionRuleError::OrchardBalanceNegative => TransactionError::DisabledAddToOrchardPool,
        TransactionRuleError::CoinbaseOrchardActions => {
            TransactionError::CoinbaseHasOrchardShieldedData
        }
        TransactionRuleError::NoSpendsOrOutputs(_) => TransactionError::NotEnoughFlags,
        TransactionRuleError::NullPrevout => TransactionError::NonCoinbaseHasNullPrevout,
        TransactionRuleError::CoinbaseDeltaMismatch => SubsidyError::V7CoinbaseDeltaMismatch.into(),
        TransactionRuleError::CoinbaseExpiryMismatch => match tx.coinbase_height() {
            Some(block_height) => TransactionError::CoinbaseExpiryBlockHeight {
                expiry_height: tx.expiry_height(),
                block_height,
                transaction_hash: tx.hash(),
            },
            None => TransactionError::V7RuleViolated(rule.to_string()),
        },
        // A rule that a later `zcash_primitives` adds. It is enforced as soon as the Common
        // pin moves, so moving the pin is a consensus change.
        _ => TransactionError::V7RuleViolated(rule.to_string()),
    }
}

/// Checks that the transparent delta is the value of the spent outputs minus the value
/// of the created outputs.
///
/// # Consensus
///
/// > A full validator MUST verify that the value pool delta for `bundleType = 0` equals
/// > the total value of the transparent inputs minus the total value of the transparent
/// > outputs.
fn transparent_delta_matches_spent_outputs(
    tx: &Transaction,
    deltas: &ValueDeltas,
    spent_outputs: &[transparent::Output],
) -> Result<(), TransactionError> {
    let delta = deltas.transparent;
    // Each value is within MAX_MONEY and a block bounds their count, so the sums fit
    // in an i128.
    let total = |outputs: &[transparent::Output]| -> i128 {
        outputs
            .iter()
            .map(|output| i128::from(i64::from(output.value())))
            .sum()
    };
    let spent = total(spent_outputs);
    let created = total(tx.outputs());
    if i128::from(i64::from(delta)) == spent - created {
        Ok(())
    } else {
        Err(TransactionError::V7TransparentDeltaMismatch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_chain::{
        block::Height,
        transaction::{
            v7::{PqBundle, V7Fields},
            LockTime,
        },
    };

    #[test]
    fn pq_outputs_cannot_back_a_legacy_delta() {
        let pq_output = transparent::PqOutput {
            value: 1u64.try_into().unwrap(),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [0; 32],
            },
        };
        let deltas = ValueDeltas {
            transparent: 1i64.try_into().unwrap(),
            ..ValueDeltas::default()
        };
        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu7_1,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: deltas,
                pq: Some(PqBundle {
                    outputs: vec![pq_output],
                    value_balance: (-1i64).try_into().unwrap(),
                    ..PqBundle::default()
                }),
                ..V7Fields::default()
            }),
        };
        assert_eq!(
            deltas_have_bundles(&tx, &deltas),
            Err(TransactionError::V7DeltaWithoutBundle(
                BundleKind::Transparent
            ))
        );
    }
}

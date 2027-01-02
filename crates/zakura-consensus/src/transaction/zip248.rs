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
        v7::{BundleKind, RuleCheckError, TransactionRuleError, V7Fields, ValueDeltas},
        Transaction,
    },
    transparent,
};

use crate::error::TransactionError;

/// Returns the network upgrade that activates `bundle` in v7 transactions, or `None` if
/// no upgrade this node knows activates it.
///
/// Post-quantum (PQ) inputs and outputs have no activation of their own. The transparent
/// bundle carries them, so they activate with it at each network's NU8 activation height,
/// as the Deployment section of zcash/zips#1518 requires. A transaction with a PQ input or
/// output always has a transparent bundle, so [`check_bundles_and_deltas`] refuses it with
/// [`TransactionError::V7BundleNotActive`] in a block before NU8. The rule reads only the
/// network upgrade schedule and the block height, so nodes that agree on NU8 agree on PQ.
/// Nodes that disagree on NU8 already disagree on the consensus branch ID that every v7
/// transaction commits to.
///
/// # Consensus
///
/// > For every `(bundleType, bundleVariant)` pair appearing in any of
/// > `mValuePoolDeltas`, `mEffectBundles`, or `mAuthBundles`, a full validator MUST
/// > verify that the pair is registered for v7 and activated for the consensus epoch of
/// > the block containing the transaction.
///
/// Apply the activation rules at the candidate block height, including after a reorg.
///
/// <https://zips.z.cash/zip-0248#bundle-availability>
pub(crate) fn activation(bundle: BundleKind) -> Option<NetworkUpgrade> {
    match bundle {
        BundleKind::Transparent
        | BundleKind::Coinbase
        | BundleKind::Sapling
        | BundleKind::Orchard
        | BundleKind::Ironwood
        | BundleKind::Fee
        | BundleKind::Nsm => Some(NetworkUpgrade::Nu8),
        BundleKind::SaplingWithdrawal
        | BundleKind::OrchardKeySwitch
        | BundleKind::IronwoodJoinSplit => Some(NetworkUpgrade::Nu9),
    }
}

/// Returns `true` if `bundle` is active in v7 transactions of a block whose network
/// upgrade is `network_upgrade`.
pub(crate) fn is_active(bundle: BundleKind, network_upgrade: NetworkUpgrade) -> bool {
    activation(bundle).is_some_and(|upgrade| network_upgrade >= upgrade)
}

/// Checks the ZIP 248 rules on a v7 transaction's bundles and value pool deltas that
/// need only the transaction and the network upgrade of its block. Earlier transaction
/// versions pass.
///
/// These run before the spent outputs are loaded, so a transaction that fails them costs
/// no state lookups. The transaction verifier checks the expiry height range before them.
pub(crate) fn check_bundles_and_deltas(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
) -> Result<(), TransactionError> {
    let Some(fields) = tx.v7_fields() else {
        return Ok(());
    };

    // `zcash_primitives` checks these when decoding, so they run before
    // `transaction_rules_hold` converts the transaction, and their errors name the rule.
    bundles_are_active(tx, network_upgrade)?;
    shared_pq_authorization_is_active(fields, network_upgrade)?;
    deltas_have_bundles(tx, &fields.value_deltas)?;
    transaction_rules_hold(tx, network_upgrade)
}

/// Checks the ZIP 248 rule that relates a v7 transaction's transparent delta to the
/// outputs its legacy inputs spend, given in input order, and the post-quantum (PQ) coins
/// its PQ inputs spend, given in PQ input order. Earlier transaction versions pass.
///
/// [`check_bundles_and_deltas`] runs first, so once this passes, the deltas balance and
/// the stated fee is the value the transaction leaves.
pub(crate) fn check_spent_outputs(
    tx: &Transaction,
    spent_outputs: &[transparent::Output],
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TransactionError> {
    match tx.v7_fields() {
        Some(fields) => transparent_delta_matches_spent_outputs(
            tx,
            &fields.value_deltas,
            spent_outputs,
            spent_pq_outputs,
        ),
        None => Ok(()),
    }
}

/// Rejects a bundle that is not active in the block's epoch.
fn bundles_are_active(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
) -> Result<(), TransactionError> {
    match tx
        .v7_bundles()
        .into_iter()
        .find(|bundle| !is_active(*bundle, network_upgrade))
    {
        Some(inactive) => Err(TransactionError::V7BundleNotActive(inactive)),
        None => Ok(()),
    }
}

/// Rejects post-quantum (PQ) inputs that share one authorization (sighash variant 1) in
/// a block before NU9, and PQ inputs that use a sighash variant this node does not know.
/// Block validation, mempool admission and block proposals all reach this check before
/// any state lookup.
///
/// # Consensus
///
/// > Before the adopting network upgrade activates, full validators MUST reject shared
/// > authorization.
///
/// The common library's transaction rules, which run next, reject shared authorization
/// in a transaction whose branch is not NU9. This check holds the rule to the block's
/// network upgrade too, before the transaction is converted for those rules.
///
/// This check allows NU9 and every later upgrade, and the common library's gate,
/// `shares_pq_authorization` in `zcash_primitives::transaction::v7::pq`, lists the
/// branches that allow it, today NU9 alone. A later network upgrade changes both
/// together.
fn shared_pq_authorization_is_active(
    fields: &V7Fields,
    network_upgrade: NetworkUpgrade,
) -> Result<(), TransactionError> {
    match fields.pq_sighash_variant {
        transparent::PqSighashVariant::Individual => Ok(()),
        transparent::PqSighashVariant::Shared if network_upgrade < NetworkUpgrade::Nu9 => {
            Err(TransactionError::V7SharedPqAuthorizationNotActive)
        }
        transparent::PqSighashVariant::Shared => Ok(()),
        _ => Err(unknown_pq_sighash_variant()),
    }
}

/// The rejection of post-quantum inputs that use a sighash variant this node does not
/// know. The decoder accepts only variants 0 and 1, so only a transaction built in memory
/// can carry another.
pub(super) fn unknown_pq_sighash_variant() -> TransactionError {
    TransactionError::V7RuleViolated(
        "the post-quantum inputs use an unknown sighash variant".to_owned(),
    )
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
    // The transparent bundle is present when it has a legacy or post-quantum (PQ) input
    // or output.
    if !deltas.transparent.is_zero()
        && tx.inputs().is_empty()
        && tx.outputs().is_empty()
        && tx.pq_inputs().is_empty()
        && tx.pq_outputs().is_empty()
    {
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
/// > The value of mValuePoolDeltas[NSMBundleId], if present, MUST be nonpositive.
///
/// <https://zips.z.cash/zip-0233#changes-to-the-zcash-protocol-specification>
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
        TransactionRuleError::NsmDeltaPositive => TransactionError::V7NsmAddsValue,
        TransactionRuleError::Unbalanced => TransactionError::V7UnbalancedValuePoolDeltas,
        TransactionRuleError::TransparentDeltaMismatch => {
            TransactionError::V7TransparentDeltaMismatch
        }
        TransactionRuleError::PqInputScriptTooLarge(_) => TransactionError::Script(
            zakura_script::Error::Pq(zcash_script::pq::Error::InputSize.to_string()),
        ),
        TransactionRuleError::SharedPqAuthorization(error) => {
            TransactionError::V7SharedPqAuthorization(error.to_string())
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

/// Checks that the transparent delta is the value of the spent coins minus the value of
/// the created outputs, counting legacy and post-quantum (PQ) ones alike.
///
/// # Consensus
///
/// > A full validator MUST verify that the value pool delta for `bundleType = 0` equals
/// > the total value of the transparent inputs minus the total value of the transparent
/// > outputs.
///
/// PQ inputs and outputs are transparent inputs and outputs for this rule.
fn transparent_delta_matches_spent_outputs(
    tx: &Transaction,
    deltas: &ValueDeltas,
    spent_outputs: &[transparent::Output],
    spent_pq_outputs: &[transparent::PqOutput],
) -> Result<(), TransactionError> {
    if spent_outputs.len() != tx.inputs().len() || spent_pq_outputs.len() != tx.pq_inputs().len() {
        return Err(TransactionError::V7TransparentDeltaMismatch);
    }
    let spent = spent_outputs
        .iter()
        .map(transparent::Output::value)
        .chain(spent_pq_outputs.iter().map(transparent::PqOutput::value));
    let created = tx
        .outputs()
        .iter()
        .map(transparent::Output::value)
        .chain(tx.pq_outputs().iter().map(transparent::PqOutput::value));
    zcash_primitives::transaction::pq::check_transparent_delta(
        i64::from(deltas.transparent),
        spent.map(u64::from),
        created.map(u64::from),
    )
    .map_err(|_| TransactionError::V7TransparentDeltaMismatch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use zakura_chain::amount::MAX_MONEY;
    use zakura_chain::{
        block::Height,
        transaction::{v7::V7Fields, LockTime},
    };

    fn pq_output(value: u64) -> transparent::PqOutput {
        transparent::PqOutput {
            value: value.try_into().unwrap(),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: [0; 32],
            },
        }
    }

    /// A v7 transaction whose only transparent entries are `pq_outputs`, with a
    /// transparent delta of `delta`.
    fn pq_outputs_only(pq_outputs: Vec<transparent::PqOutput>, delta: i64) -> Transaction {
        Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: delta.try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                pq_outputs,
                ..V7Fields::default()
            }),
        }
    }

    #[test]
    fn pq_outputs_alone_carry_the_transparent_delta() {
        let tx = pq_outputs_only(vec![pq_output(1)], -1);
        let deltas = tx.v7_fields().unwrap().value_deltas;
        assert_eq!(deltas_have_bundles(&tx, &deltas), Ok(()));
        assert_eq!(check_spent_outputs(&tx, &[], &[]), Ok(()));

        let wrong = pq_outputs_only(vec![pq_output(1)], -2);
        assert_eq!(
            check_spent_outputs(&wrong, &[], &[]),
            Err(TransactionError::V7TransparentDeltaMismatch)
        );
    }

    #[test]
    fn the_transparent_delta_counts_spent_pq_coins() {
        let mut tx = pq_outputs_only(vec![pq_output(300)], 400);
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs = vec![transparent::PqInput {
            outpoint: transparent::OutPoint::from_usize(
                zakura_chain::transaction::Hash([1; 32]),
                0,
            ),
            sequence: 0,
            unlock_script: transparent::Script::new(&[]),
        }];
        assert_eq!(check_spent_outputs(&tx, &[], &[pq_output(700)]), Ok(()));
        assert_eq!(
            check_spent_outputs(&tx, &[], &[]),
            Err(TransactionError::V7TransparentDeltaMismatch),
            "every PQ input needs its spent coin"
        );
    }

    fn legacy_output(value: u64) -> transparent::Output {
        transparent::Output {
            value: value.try_into().unwrap(),
            lock_script: transparent::Script::new(&[]),
        }
    }

    // Keep the pre-Common calculation independent of the production iterators.
    fn reference_delta(
        spent: &[u64],
        spent_pq: &[u64],
        created: &[u64],
        created_pq: &[u64],
    ) -> i128 {
        let total = |values: &[u64]| values.iter().copied().map(i128::from).sum::<i128>();
        (total(spent) + total(spent_pq)) - (total(created) + total(created_pq))
    }

    fn coin_values() -> impl Strategy<Value = Vec<u64>> {
        let max = u64::try_from(MAX_MONEY).unwrap();
        proptest::collection::vec(prop_oneof![Just(0), Just(max), 0..=max / 8, 0..=max], 0..=4)
    }

    fn delta_transaction(
        legacy_inputs: usize,
        pq_inputs: usize,
        created: &[u64],
        created_pq: &[u64],
        delta: i64,
    ) -> Transaction {
        let mut tx = pq_outputs_only(created_pq.iter().copied().map(pq_output).collect(), delta);
        let Transaction::V7 {
            inputs,
            outputs,
            v7_fields,
            ..
        } = &mut tx
        else {
            unreachable!()
        };
        let outpoint = |tag, i| {
            transparent::OutPoint::from_usize(zakura_chain::transaction::Hash([tag; 32]), i)
        };
        *inputs = (0..legacy_inputs)
            .map(|i| transparent::Input::PrevOut {
                outpoint: outpoint(3, i),
                unlock_script: transparent::Script::new(&[]),
                sequence: 0,
            })
            .collect();
        *outputs = created.iter().copied().map(legacy_output).collect();
        v7_fields.pq_inputs = (0..pq_inputs)
            .map(|i| transparent::PqInput {
                outpoint: outpoint(2, i),
                ..pq_input()
            })
            .collect();
        tx
    }

    proptest! {
        #[test]
        fn transparent_delta_matches_previous_calculation(
            spent in coin_values(),
            spent_pq in coin_values(),
            created in coin_values(),
            created_pq in coin_values(),
            arbitrary_delta in -MAX_MONEY..=MAX_MONEY,
        ) {
            let expected = reference_delta(&spent, &spent_pq, &created, &created_pq);
            let coins: Vec<_> = spent.iter().copied().map(legacy_output).collect();
            let pq_coins: Vec<_> = spent_pq.iter().copied().map(pq_output).collect();
            for delta in [0, i128::from(arbitrary_delta), expected - 1, expected + 1, expected] {
                // Totals can differ by more than a V7 delta can represent.
                if delta.abs() > i128::from(MAX_MONEY) {
                    continue;
                }
                let tx = delta_transaction(
                    coins.len(), pq_coins.len(), &created, &created_pq, i64::try_from(delta).unwrap(),
                );
                let verdict = if delta == expected {
                    Ok(())
                } else {
                    Err(TransactionError::V7TransparentDeltaMismatch)
                };
                prop_assert_eq!(check_spent_outputs(&tx, &coins, &pq_coins), verdict);
            }
        }

        #[test]
        fn transparent_delta_requires_one_coin_per_input(
            value in 0..=u64::try_from(MAX_MONEY).unwrap(),
        ) {
            // The amounts balance even when one coin is missing or extra.
            let coins = [legacy_output(value)];
            let pq_coins = [pq_output(value)];
            for (legacy, pq) in [(0, 1), (2, 1), (1, 0), (1, 2), (0, 2), (2, 0)] {
                let tx = delta_transaction(legacy, pq, &[value], &[value], 0);
                prop_assert_eq!(check_spent_outputs(&tx, &coins, &pq_coins),
                    Err(TransactionError::V7TransparentDeltaMismatch));
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(8))]
        #[test]
        fn transparent_delta_matches_previous_calculation_above_u64(
            value in 0..=u64::try_from(MAX_MONEY).unwrap(),
        ) {
            // A 64-bit sum would lose the entire repeated group on either side.
            let large = vec![1u64 << 50; 1 << 14];
            for (spent, created) in [(&large[..], &[][..]), (&[][..], &large[..]), (&large[..], &large[..])] {
                let coins: Vec<_> = spent.iter().copied().map(legacy_output).collect();
                let tx = delta_transaction(spent.len(), 1, &[], created, i64::try_from(value).unwrap());
                let expected = reference_delta(spent, &[value], &[], created);
                let verdict = if expected == i128::from(value) {
                    Ok(())
                } else {
                    Err(TransactionError::V7TransparentDeltaMismatch)
                };
                prop_assert_eq!(check_spent_outputs(&tx, &coins, &[pq_output(value)]), verdict);
            }
        }
    }

    fn pq_input() -> transparent::PqInput {
        transparent::PqInput {
            outpoint: transparent::OutPoint::from_usize(
                zakura_chain::transaction::Hash([2; 32]),
                0,
            ),
            sequence: 0,
            unlock_script: transparent::Script::new(&[]),
        }
    }

    /// The signature digest indexes each input list separately with two bytes.
    /// Either full list exceeds the wire size limit, so add the inputs in memory
    /// after converting the transaction to the data checked by Common.
    #[test]
    fn each_transparent_input_list_allows_65_536_entries() {
        use zcash_primitives::transaction::{
            v7::{PqParts, PqTxIn},
            Authorized,
        };
        use zcash_transparent::{
            address::Script,
            bundle::{self, OutPoint, TxIn},
        };

        let tx = pq_outputs_only(vec![pq_output(0)], 0);
        let check = |legacy_count: u32, pq_count: u32| {
            let data = tx.to_librustzcash_data(NetworkUpgrade::Nu8).unwrap();
            let legacy = bundle::Bundle {
                vin: (0..legacy_count)
                    .map(|i| TxIn::from_parts(OutPoint::new([1; 32], i), Script::default(), 0))
                    .collect(),
                vout: vec![],
                authorization: bundle::Authorized,
            };
            let pq = (0..pq_count)
                .map(|i| PqTxIn::from_parts(OutPoint::new([2; 32], i), Script::default(), 0))
                .collect();
            let data = data.map_bundles::<Authorized>(
                |_| Some(legacy),
                |sapling| sapling,
                |orchard| orchard,
                |parts| {
                    let parts = parts.expect("the transaction has one PQ output");
                    Some(PqParts::from_parts(pq, parts.outputs().to_vec()))
                },
            );
            data.check_v7_transaction_rules()
                .map_err(|rule| rule_error(&tx, rule))
        };

        for (legacy, pq) in [(65_536, 1), (1, 65_536), (65_536, 65_536)] {
            assert_eq!(
                check(legacy, pq),
                Ok(()),
                "{legacy} legacy and {pq} PQ inputs"
            );
        }
        let too_many =
            TransactionError::V7RuleViolated(TransactionRuleError::TooManyInputs.to_string());
        assert_eq!(check(65_537, 1), Err(too_many.clone()));
        assert_eq!(check(1, 65_537), Err(too_many));
    }

    /// Legacy and PQ outputs share one limit. In a coinbase the excess also
    /// disagrees with the transparent delta, but the output total is checked first.
    #[test]
    fn mixed_transparent_outputs_share_the_max_money_limit() {
        use zakura_chain::{amount::MAX_MONEY, transaction::v7::CoinbaseBundle};

        let check = |pq_value, coinbase: bool| {
            let mut tx = pq_outputs_only(vec![pq_output(pq_value)], 0);
            let Transaction::V7 {
                outputs,
                expiry_height,
                v7_fields,
                ..
            } = &mut tx
            else {
                unreachable!()
            };
            outputs.push(transparent::Output {
                value: (MAX_MONEY - 1).try_into().unwrap(),
                lock_script: transparent::Script::new(&[0x51]),
            });
            if coinbase {
                *expiry_height = Height(1);
                v7_fields.coinbase = Some(
                    CoinbaseBundle::new(
                        *expiry_height,
                        MAX_MONEY.try_into().unwrap(),
                        vec![],
                        vec![],
                        None,
                    )
                    .unwrap(),
                );
                v7_fields.value_deltas.coinbase = MAX_MONEY.try_into().unwrap();
                v7_fields.value_deltas.transparent = (-MAX_MONEY).try_into().unwrap();
            } else {
                v7_fields.pq_inputs.push(pq_input());
            }
            check_bundles_and_deltas(&tx, NetworkUpgrade::Nu8)
        };

        for coinbase in [false, true] {
            assert_eq!(check(1, coinbase), Ok(()), "coinbase: {coinbase}");
            assert_eq!(
                check(2, coinbase),
                Err(TransactionError::V7RuleViolated(
                    TransactionRuleError::TransparentOutputTotalTooLarge.to_string()
                )),
                "coinbase: {coinbase}"
            );
        }
    }

    /// The transparent delta must equal every coin spent, legacy and PQ, less every output
    /// created, legacy and PQ: a delta above that would create value, and one below it
    /// would destroy value, so both are rejected.
    #[test]
    fn the_transparent_delta_sums_both_kinds_of_coin_and_output() {
        let legacy_coin = transparent::Output {
            value: 1_000u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        };
        let legacy_output = transparent::Output {
            value: 300u64.try_into().unwrap(),
            lock_script: transparent::Script::new(&[0x51]),
        };
        let spend = |legacy: bool, delta: i64| {
            let mut tx = pq_outputs_only(vec![pq_output(400)], delta);
            let Transaction::V7 {
                inputs,
                outputs,
                v7_fields,
                ..
            } = &mut tx
            else {
                unreachable!()
            };
            v7_fields.pq_inputs = vec![pq_input()];
            if legacy {
                inputs.push(transparent::Input::PrevOut {
                    outpoint: transparent::OutPoint::from_usize(
                        zakura_chain::transaction::Hash([3; 32]),
                        0,
                    ),
                    unlock_script: transparent::Script::new(&[]),
                    sequence: 0,
                });
                outputs.push(legacy_output.clone());
            }
            tx
        };
        let pq_coins = [pq_output(700)];

        let legacy_coins = std::slice::from_ref(&legacy_coin);

        // The supplied values balance in both cases, but the legacy coin is
        // missing from the first and has no corresponding input in the second.
        assert_eq!(
            check_spent_outputs(&spend(true, 0), &[], &pq_coins),
            Err(TransactionError::V7TransparentDeltaMismatch)
        );
        assert_eq!(
            check_spent_outputs(&spend(false, 1_300), legacy_coins, &pq_coins),
            Err(TransactionError::V7TransparentDeltaMismatch)
        );

        // Mixed: 1_000 + 700 spent, 300 + 400 created, so the delta is 1_000.
        assert_eq!(
            check_spent_outputs(&spend(true, 1_000), legacy_coins, &pq_coins),
            Ok(())
        );
        for delta in [1_001, 999, 1_700, 300] {
            assert_eq!(
                check_spent_outputs(&spend(true, delta), legacy_coins, &pq_coins),
                Err(TransactionError::V7TransparentDeltaMismatch),
                "mixed transaction with a delta of {delta}"
            );
        }

        // PQ only: 700 spent, 400 created, so the delta is 300.
        assert_eq!(
            check_spent_outputs(&spend(false, 300), &[], &pq_coins),
            Ok(())
        );
        for delta in [301, 299, 700] {
            assert_eq!(
                check_spent_outputs(&spend(false, delta), &[], &pq_coins),
                Err(TransactionError::V7TransparentDeltaMismatch),
                "PQ-only transaction with a delta of {delta}"
            );
        }
    }

    /// A PQ entry gives a v7 transaction a transparent bundle, so bundle availability
    /// refuses it before NU8 and admits it from NU8.
    #[test]
    fn pq_entries_activate_with_the_transparent_bundle() {
        let tx = pq_outputs_only(vec![pq_output(1)], -1);
        assert_eq!(tx.v7_bundles(), vec![BundleKind::Transparent]);
        assert_eq!(
            bundles_are_active(&tx, NetworkUpgrade::Nu7),
            Err(TransactionError::V7BundleNotActive(BundleKind::Transparent))
        );
        assert_eq!(bundles_are_active(&tx, NetworkUpgrade::Nu8), Ok(()));
    }
}

//! Tests of v7 transaction verification ([ZIP 248]).
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{Arc, LazyLock},
};
use zakura_chain::transaction::v7::PoolBundle;

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};
use zcash_primitives::transaction::{
    builder::{BuildConfig, Builder, BundlePadding},
    TxVersion,
};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::Height,
    parameters::{
        subsidy::SubsidyError,
        testnet::{ConfiguredActivationHeights, Parameters},
        Network, NetworkUpgrade, ShieldedPoolFreezes,
    },
    serialization::ZcashDeserializeInto,
    shielded_pool::ShieldedPool,
    transaction::{
        v7::{BundleKind, CoinbaseBundle, ShieldedBundle, V7Fields, ValueDeltas},
        LockTime, SigHash, SigHasher, Transaction,
    },
    transparent,
};

use crate::{
    error::TransactionError,
    primitives::{halo2, BundleSighashes},
    transaction::{check, zip248, Request, Verifier},
};

use super::{mock_transparent_transfer, TestVerifier};

mod nu8;

#[test]
fn pq_shielded_does_not_change_standard_activation() {
    use zakura_chain::transaction::v7::BundleKind;
    assert_eq!(
        zip248::activation(BundleKind::Ironwood),
        Some(NetworkUpgrade::Nu8)
    );
    for kind in [
        BundleKind::SaplingWithdrawal,
        BundleKind::OrchardKeySwitch,
        BundleKind::IronwoodJoinSplit,
    ] {
        assert_eq!(zip248::activation(kind), Some(NetworkUpgrade::Nu9));
    }
}

/// The height at which [`network`] activates NU8.
pub(super) const NU8_HEIGHT: Height = Height(13);

/// The height at which [`network_with_nu9`] activates NU9.
const NU9_HEIGHT: Height = Height(14);

/// A network that activates every upgrade by height 12, and NU8 at [`NU8_HEIGHT`].
pub(super) fn network() -> Network {
    network_activating_nu9_at(None)
}

/// Like [`network`], and activates NU9 at [`NU9_HEIGHT`].
fn network_with_nu9() -> Network {
    network_activating_nu9_at(Some(NU9_HEIGHT))
}

fn network_activating_nu9_at(nu9: Option<Height>) -> Network {
    Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            before_overwinter: Some(1),
            overwinter: Some(2),
            sapling: Some(3),
            blossom: Some(4),
            heartwood: Some(5),
            canopy: Some(6),
            nu5: Some(7),
            nu6: Some(8),
            nu6_1: Some(9),
            nu6_2: Some(10),
            nu6_3: Some(11),
            nu7: Some(12),
            nu8: Some(NU8_HEIGHT.0),
            nu9: nu9.map(|height| height.0),
            #[cfg(zcash_unstable = "zfuture")]
            zfuture: None,
        })
        .expect("activation heights are ordered")
        .clear_funding_streams()
        .to_network()
        .expect("the configured network parameters are valid")
}

fn amount(zatoshis: i64) -> Amount<NegativeAllowed> {
    zatoshis.try_into().expect("test amounts are valid")
}

fn v7(
    inputs: Vec<transparent::Input>,
    outputs: Vec<transparent::Output>,
    value_deltas: ValueDeltas,
    coinbase: Option<CoinbaseBundle>,
) -> Transaction {
    Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas,
            coinbase,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    }
}

/// A transparent v7 transfer that spends 10_000 zatoshis, pays 1, and states a fee of
/// 9_999, with the output it spends.
fn transfer(value_deltas: ValueDeltas) -> (Transaction, Vec<transparent::Output>) {
    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let spent = known_utxos
        .into_values()
        .map(|utxo| utxo.utxo.output)
        .collect();
    (v7(vec![input], vec![output], value_deltas, None), spent)
}

fn balanced_transfer_deltas() -> ValueDeltas {
    ValueDeltas {
        transparent: amount(9_999),
        fee: amount(-9_999),
        ..ValueDeltas::default()
    }
}

/// A v7 coinbase transaction at [`NU8_HEIGHT`] that pays 100 zatoshis of subsidy,
/// collects no fees, and expires at its block height.
fn coinbase(value_deltas: ValueDeltas) -> Transaction {
    coinbase_at(NU8_HEIGHT, value_deltas)
}

/// A v7 coinbase transaction like [`coinbase`], in the block at `height`.
fn coinbase_at(height: Height, value_deltas: ValueDeltas) -> Transaction {
    let bundle = CoinbaseBundle::new(
        height,
        100.try_into().expect("valid"),
        Vec::new(),
        b"miner".to_vec(),
        None,
    )
    .expect("the coinbase fields are in range");
    let output = transparent::Output {
        value: 100.try_into().expect("valid"),
        lock_script: transparent::Script::new(&[0x51]),
    };
    with_expiry(
        v7(Vec::new(), vec![output], value_deltas, Some(bundle)),
        height,
    )
}

fn with_expiry(mut tx: Transaction, height: Height) -> Transaction {
    if let Transaction::V7 { expiry_height, .. } = &mut tx {
        *expiry_height = height;
    }
    tx
}

/// Runs both phases of the ZIP 248 checks in the verifier's order.
fn zip248_check(
    tx: &Transaction,
    network_upgrade: NetworkUpgrade,
    spent_outputs: &[transparent::Output],
) -> Result<(), TransactionError> {
    zip248::check_bundles_and_deltas(tx, network_upgrade)?;
    zip248::check_spent_outputs(tx, spent_outputs, &[])
}

fn check_at_nu8(
    tx: &Transaction,
    spent_outputs: &[transparent::Output],
) -> Result<(), TransactionError> {
    zip248_check(tx, NetworkUpgrade::Nu8, spent_outputs)
}

#[test]
fn balanced_transfer_passes() {
    let _init_guard = zakura_test::init();
    let (tx, spent) = transfer(balanced_transfer_deltas());
    assert_eq!(check_at_nu8(&tx, &spent), Ok(()));
    assert_eq!(TestVerifier::legacy_script_input_count(&tx), Ok(1));
}

#[test]
fn coinbase_balancing_its_subsidy_passes() {
    let _init_guard = zakura_test::init();
    let tx = coinbase(ValueDeltas {
        transparent: amount(-100),
        coinbase: amount(100),
        ..ValueDeltas::default()
    });
    assert_eq!(check_at_nu8(&tx, &[]), Ok(()));
    assert_eq!(TestVerifier::legacy_script_input_count(&tx), Ok(0));
}

/// NU8 activates every bundle, ZIP 233's NSM bundle included, and no bundle before
/// NU8.
#[test]
fn bundles_must_be_active() {
    let _init_guard = zakura_test::init();
    assert_eq!(
        zip248::activation(BundleKind::Nsm),
        Some(NetworkUpgrade::Nu8)
    );

    let (tx, spent) = transfer(balanced_transfer_deltas());
    assert_eq!(
        zip248_check(&tx, NetworkUpgrade::Nu7, &spent),
        Err(TransactionError::V7BundleNotActive(BundleKind::Transparent))
    );
}

#[test]
fn deltas_need_their_effecting_bundles() {
    let _init_guard = zakura_test::init();
    let no_transparent_bundle = v7(
        Vec::new(),
        Vec::new(),
        ValueDeltas {
            transparent: amount(5),
            fee: amount(-5),
            ..ValueDeltas::default()
        },
        None,
    );
    assert_eq!(
        check_at_nu8(&no_transparent_bundle, &[]),
        Err(TransactionError::V7DeltaWithoutBundle(
            BundleKind::Transparent
        ))
    );

    let (no_coinbase_bundle, spent) = transfer(ValueDeltas {
        coinbase: amount(1),
        fee: amount(-10_000),
        ..balanced_transfer_deltas()
    });
    assert_eq!(
        check_at_nu8(&no_coinbase_bundle, &spent),
        Err(TransactionError::V7DeltaWithoutBundle(BundleKind::Coinbase))
    );
}

#[test]
fn fee_sign_depends_on_the_transaction_kind() {
    let _init_guard = zakura_test::init();
    let (adds_value, spent) = transfer(ValueDeltas {
        transparent: amount(-1),
        fee: amount(1),
        ..ValueDeltas::default()
    });
    assert_eq!(
        check_at_nu8(&adds_value, &spent),
        Err(TransactionError::V7FeeAddsValue)
    );

    let removes_value = coinbase(ValueDeltas {
        transparent: amount(-100),
        coinbase: amount(101),
        fee: amount(-1),
        ..ValueDeltas::default()
    });
    assert_eq!(
        check_at_nu8(&removes_value, &[]),
        Err(TransactionError::V7CoinbaseFeeRemovesValue)
    );
}

/// A ZIP 233 removal is a negative NSM delta. A positive one would mint value, so it is
/// rejected.
#[test]
fn nsm_delta_must_not_add_value() {
    let _init_guard = zakura_test::init();
    let (removal, spent) = transfer(ValueDeltas {
        nsm: amount(-1),
        fee: amount(-9_998),
        ..balanced_transfer_deltas()
    });
    assert_eq!(check_at_nu8(&removal, &spent), Ok(()));

    let (mint, spent) = transfer(ValueDeltas {
        nsm: amount(1),
        fee: amount(-10_000),
        ..balanced_transfer_deltas()
    });
    assert_eq!(
        check_at_nu8(&mint, &spent),
        Err(TransactionError::V7NsmAddsValue)
    );
}

/// A coinbase transaction's delta is its bundle's subsidy less its lockbox deposit and
/// the ZIP 235 contribution from the fees it collects.
#[test]
fn coinbase_delta_must_match_its_bundle() {
    let _init_guard = zakura_test::init();
    let tx = coinbase(ValueDeltas {
        transparent: amount(-99),
        coinbase: amount(99),
        ..ValueDeltas::default()
    });
    assert_eq!(
        check_at_nu8(&tx, &[]),
        Err(SubsidyError::V7CoinbaseDeltaMismatch.into())
    );
}

#[test]
fn coinbase_expiry_must_be_its_bundle_height() {
    let _init_guard = zakura_test::init();
    let tx = with_expiry(
        coinbase(ValueDeltas {
            transparent: amount(-100),
            coinbase: amount(100),
            ..ValueDeltas::default()
        }),
        Height(0),
    );
    assert_eq!(
        check_at_nu8(&tx, &[]),
        Err(TransactionError::CoinbaseExpiryBlockHeight {
            expiry_height: None,
            block_height: NU8_HEIGHT,
            transaction_hash: tx.hash(),
        })
    );
}

/// ZIP 203's 499,999,999 expiry height limit doesn't apply to a v7 coinbase, whose
/// expiry height is its block height, but still applies to other v7 transactions.
#[test]
fn v7_coinbase_expiry_is_exempt_from_the_zip_203_limit() {
    let _init_guard = zakura_test::init();
    let network = network();
    let height = Height(500_000_000);
    assert!(height > Height::MAX_EXPIRY_HEIGHT);

    let tx = coinbase_at(
        height,
        ValueDeltas {
            transparent: amount(-100),
            coinbase: amount(100),
            ..ValueDeltas::default()
        },
    );
    assert_eq!(
        check::coinbase_expiry_height(&height, &tx, &network),
        Ok(())
    );
    assert_eq!(check_at_nu8(&tx, &[]), Ok(()));

    let next = Height(height.0 + 1);
    assert_eq!(
        check::coinbase_expiry_height(&next, &tx, &network),
        Err(TransactionError::CoinbaseExpiryBlockHeight {
            expiry_height: Some(height),
            block_height: next,
            transaction_hash: tx.hash(),
        })
    );

    let non_coinbase = with_expiry(transfer(balanced_transfer_deltas()).0, height);
    assert_eq!(
        check::non_coinbase_expiry_height(&height, &non_coinbase),
        Err(TransactionError::MaximumExpiryHeight {
            expiry_height: height,
            is_coinbase: false,
            block_height: height,
            transaction_hash: non_coinbase.hash(),
        })
    );
}

#[test]
fn transaction_needs_an_output() {
    let _init_guard = zakura_test::init();
    let (tx, spent) = transfer(balanced_transfer_deltas());
    let Transaction::V7 { inputs, .. } = &tx else {
        unreachable!("the fixture is v7");
    };
    let no_outputs = v7(
        inputs.clone(),
        Vec::new(),
        ValueDeltas {
            transparent: amount(10_000),
            fee: amount(-10_000),
            ..ValueDeltas::default()
        },
        None,
    );
    assert_eq!(
        check_at_nu8(&no_outputs, &spent),
        Err(TransactionError::NoOutputs)
    );
}

/// The verifier's own checks reject these transactions first. When `zcash_primitives`
/// rejects them, the rejection carries the same error.
#[test]
fn rules_checked_twice_keep_their_errors() {
    let _init_guard = zakura_test::init();

    let (null_prevout, _) = spends_the_null_prevout();
    assert_eq!(
        zip248::check_bundles_and_deltas(&null_prevout, NetworkUpgrade::Nu8),
        Err(TransactionError::NonCoinbaseHasNullPrevout)
    );

    let mut no_flags = SHIELDING_TO_IRONWOOD.tx.clone();
    let Transaction::V7 {
        ironwood_shielded_data: Some(PoolBundle::Standard(ironwood)),
        ..
    } = &mut no_flags
    else {
        unreachable!("the fixture is a v7 transaction with an Ironwood bundle");
    };
    ironwood.flags = zakura_chain::orchard::Flags::empty();
    assert_eq!(
        zip248::check_bundles_and_deltas(&no_flags, NetworkUpgrade::Nu8),
        Err(TransactionError::NotEnoughFlags)
    );

    let mut orchard_coinbase = coinbase(ValueDeltas {
        transparent: amount(-100),
        coinbase: amount(100),
        ..ValueDeltas::default()
    });
    let Transaction::V7 {
        orchard_shielded_data,
        ..
    } = &mut orchard_coinbase
    else {
        unreachable!("the fixture is v7");
    };
    let Transaction::V7 {
        orchard_shielded_data: orchard,
        ..
    } = &SPENDING_FROM_ORCHARD.tx
    else {
        unreachable!("the fixture is v7");
    };
    orchard_shielded_data.clone_from(orchard);
    // A coinbase transaction never enables spends, which `zcash_primitives` checks when it
    // decodes the bundle.
    let Some(PoolBundle::Standard(bundle)) = orchard_shielded_data else {
        panic!("the fixture requires a standard Orchard bundle");
    };
    bundle.flags = zakura_chain::orchard::Flags::ENABLE_OUTPUTS;
    assert_eq!(
        zip248::check_bundles_and_deltas(&orchard_coinbase, NetworkUpgrade::Nu8),
        Err(TransactionError::CoinbaseHasOrchardShieldedData)
    );
}

/// This node's decoder keeps an Ironwood action's `rk` as bytes, but `zcash_primitives`
/// rejects one that is not a valid point when the rule check converts the transaction.
/// That depends only on the transaction, so it is rejected as invalid, not retried, and
/// with an error the mempool scores the peer for.
#[test]
fn ironwood_rk_that_is_not_a_point_is_invalid() {
    let _init_guard = zakura_test::init();
    let mut tx = SHIELDING_TO_IRONWOOD.tx.clone();
    let Transaction::V7 {
        ironwood_shielded_data: Some(PoolBundle::Standard(ironwood)),
        ..
    } = &mut tx
    else {
        unreachable!("the fixture is a v7 transaction with an Ironwood bundle");
    };
    ironwood
        .actions
        .iter_mut()
        .next()
        .expect("the bundle has an action")
        .action
        .rk = [0xff; 32].into();

    let error = zip248::check_bundles_and_deltas(&tx, NetworkUpgrade::Nu8)
        .expect_err("zcash_primitives rejects the rk");
    assert!(
        matches!(error, TransactionError::V7RuleViolated(_)),
        "{error:?}"
    );
    assert!(matches!(
        error.body_verification_class(),
        zakura_header_chain::BodyVerificationClass::ConsensusInvalid(_)
    ));
}

#[test]
fn deltas_must_sum_to_zero() {
    let _init_guard = zakura_test::init();
    let (tx, spent) = transfer(ValueDeltas {
        fee: amount(-9_998),
        ..balanced_transfer_deltas()
    });
    assert_eq!(
        check_at_nu8(&tx, &spent),
        Err(TransactionError::V7UnbalancedValuePoolDeltas)
    );
}

/// A transaction that balances its own deltas still cannot misstate the value it spends.
#[test]
fn transparent_delta_must_match_spent_outputs() {
    let _init_guard = zakura_test::init();
    let (tx, spent) = transfer(ValueDeltas {
        transparent: amount(9_000),
        fee: amount(-9_000),
        ..ValueDeltas::default()
    });
    assert_eq!(
        check_at_nu8(&tx, &spent),
        Err(TransactionError::V7TransparentDeltaMismatch)
    );
}

#[test]
fn earlier_versions_are_not_checked() {
    let _init_guard = zakura_test::init();
    let (
        Transaction::V7 {
            inputs, outputs, ..
        },
        spent,
    ) = transfer(balanced_transfer_deltas())
    else {
        unreachable!("the fixture is a v7 transaction");
    };
    let v5 = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu6_3,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    assert_eq!(zip248_check(&v5, NetworkUpgrade::Nu5, &spent), Ok(()));
}

/// ZIP 248 counts a coinbase bundle as an input and a ZIP 233 amount as an output.
#[test]
fn inputs_and_outputs_include_v7_bundles() {
    let _init_guard = zakura_test::init();
    let tx = coinbase(ValueDeltas::default());
    assert!(!tx.has_transparent_or_shielded_inputs());
    assert_eq!(check::has_inputs_and_outputs(&tx), Ok(()));

    let (input, _, _) = mock_transparent_transfer(Height(1), true, 0, Amount::zero());
    let burns = v7(
        vec![input.clone()],
        Vec::new(),
        ValueDeltas {
            nsm: amount(-1),
            ..ValueDeltas::default()
        },
        None,
    );
    assert_eq!(check::has_inputs_and_outputs(&burns), Ok(()));

    let pays_nothing = v7(vec![input], Vec::new(), ValueDeltas::default(), None);
    assert_eq!(
        check::has_inputs_and_outputs(&pays_nothing),
        Err(TransactionError::NoOutputs)
    );
}

#[test]
fn v7_coinbase_must_not_spend_transparent_outputs() {
    let _init_guard = zakura_test::init();
    let (input, _, _) = mock_transparent_transfer(Height(1), true, 0, Amount::zero());
    let mut legacy = coinbase(ValueDeltas::default());
    let mut pq = legacy.clone();
    let Transaction::V7 { inputs, .. } = &mut legacy else {
        unreachable!("the fixture is a v7 transaction");
    };
    inputs.push(input);
    let Transaction::V7 { v7_fields, .. } = &mut pq else {
        unreachable!("the fixture is a v7 transaction");
    };
    v7_fields.pq_inputs.push(transparent::PqInput {
        outpoint: transparent::OutPoint::from_usize(zakura_chain::transaction::Hash([2; 32]), 0),
        sequence: 0,
        unlock_script: transparent::Script::new(&[]),
    });

    for tx in [legacy, pq] {
        assert!(tx.is_coinbase());
        assert_eq!(
            check::coinbase_tx_no_prevout_joinsplit_spend(&tx),
            Err(TransactionError::CoinbaseHasTransparentInput)
        );
        assert_eq!(
            TestVerifier::legacy_script_input_count(&tx),
            Err(TransactionError::CoinbaseHasTransparentInput)
        );
    }
}

/// A v7 transfer whose second input spends the null previous output, which a v7
/// transaction decodes as a spend, with the known output its first input spends.
fn spends_the_null_prevout() -> (
    Transaction,
    HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
) {
    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let null_prevout = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint::NULL,
        unlock_script: transparent::Script::new(&[]),
        sequence: u32::MAX,
    };
    let tx = v7(
        vec![input, null_prevout],
        vec![output],
        balanced_transfer_deltas(),
        None,
    );
    (tx, known_utxos)
}

#[test]
fn v7_non_coinbase_must_not_spend_the_null_prevout() {
    let _init_guard = zakura_test::init();
    let (tx, _) = spends_the_null_prevout();
    assert!(tx.is_valid_non_coinbase());
    assert_eq!(
        check::non_coinbase_has_no_null_prevout(&tx),
        Err(TransactionError::NonCoinbaseHasNullPrevout)
    );

    let (tx, _) = transfer(balanced_transfer_deltas());
    assert_eq!(check::non_coinbase_has_no_null_prevout(&tx), Ok(()));
}

/// The verifier rejects a null prevout before it looks up any spent output: the state
/// services here panic on any request.
#[tokio::test]
async fn verifier_rejects_a_v7_null_prevout_before_any_lookup() {
    let _init_guard = zakura_test::init();
    let (tx, known_utxos) = spends_the_null_prevout();
    assert_eq!(
        verify_in_block(tx.clone(), known_utxos, NU8_HEIGHT).await,
        Err(TransactionError::NonCoinbaseHasNullPrevout)
    );

    let verifier = Verifier::new_for_tests(
        &network(),
        service_fn(|_| async { unreachable!("the null prevout fails before any lookup") }),
    );
    let result = verifier
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height: NU8_HEIGHT,
        })
        .await;
    assert_eq!(
        result.map(|_| ()),
        Err(TransactionError::NonCoinbaseHasNullPrevout)
    );
}

#[test]
fn v7_has_a_verifier() {
    let _init_guard = zakura_test::init();
    let (tx, _) = transfer(balanced_transfer_deltas());
    assert_eq!(check::version_has_a_verifier(&tx), Ok(()));
}

#[test]
fn v7_is_valid_only_from_nu8() {
    let _init_guard = zakura_test::init();
    let (tx, _) = transfer(balanced_transfer_deltas());
    assert_eq!(
        TestVerifier::verify_v7_transaction_network_upgrade(&tx, NetworkUpgrade::Nu7),
        Err(TransactionError::UnsupportedByNetworkUpgrade(
            7,
            NetworkUpgrade::Nu7
        ))
    );
    assert_eq!(
        TestVerifier::verify_v7_transaction_network_upgrade(&tx, NetworkUpgrade::Nu8),
        Ok(())
    );
}

/// Verifies `tx` as a transaction of a block at `height` on [`network`], spending
/// `known_utxos`.
async fn verify_in_block(
    tx: Transaction,
    known_utxos: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    height: Height,
) -> Result<Option<Amount<NonNegative>>, TransactionError> {
    verify_in_block_on(&network(), tx, known_utxos, height).await
}

/// Verifies `tx` as a transaction of a block at `height` on `network`, spending
/// `known_utxos`.
async fn verify_in_block_on(
    network: &Network,
    tx: Transaction,
    known_utxos: HashMap<transparent::OutPoint, transparent::OrderedUtxo>,
    height: Height,
) -> Result<Option<Amount<NonNegative>>, TransactionError> {
    let verifier = Verifier::new_for_tests(
        network,
        service_fn(|_| async { unreachable!("block transactions do not query the state") }),
    );
    let response = verifier
        .oneshot(Request::Block {
            transaction_id: tx.unmined_id(),
            transaction: Arc::new(tx).into(),
            known_utxos: Arc::new(known_utxos),
            parent_utxos: Arc::default(),
            known_outpoint_hashes: Arc::new(HashSet::new()),
            height,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await?;
    Ok(response.miner_fee())
}

/// The fee a v7 transaction pays is the fee it states.
#[tokio::test]
async fn verifier_accepts_a_v7_transfer_and_reads_its_stated_fee() {
    let _init_guard = zakura_test::init();
    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let tx = v7(vec![input], vec![output], balanced_transfer_deltas(), None);

    assert_eq!(
        verify_in_block(tx, known_utxos, NU8_HEIGHT).await,
        Ok(Some(9_999.try_into().expect("valid")))
    );
}

#[tokio::test]
async fn verifier_applies_the_zip_248_rules() {
    let _init_guard = zakura_test::init();
    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let misstated = ValueDeltas {
        transparent: amount(9_000),
        fee: amount(-9_000),
        ..ValueDeltas::default()
    };
    let tx = v7(vec![input], vec![output], misstated, None);

    assert_eq!(
        verify_in_block(tx, known_utxos, NU8_HEIGHT).await,
        Err(TransactionError::V7TransparentDeltaMismatch)
    );
}

#[tokio::test]
async fn verifier_rejects_v7_before_nu8() {
    let _init_guard = zakura_test::init();
    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let tx = v7(vec![input], vec![output], balanced_transfer_deltas(), None);
    let before = (NU8_HEIGHT - 1).expect("NU8 activates above genesis");

    // The transaction commits to the NU8 branch ID, which is not the branch ID of a
    // block before NU8.
    assert_eq!(
        verify_in_block(tx, known_utxos, before).await,
        Err(TransactionError::WrongConsensusBranchId)
    );
}

/// A v7 transaction that commits to the NU9 branch ID is valid only in blocks where NU9
/// is active, and from then on a transaction that commits to the NU8 branch ID is not.
#[tokio::test]
async fn verifier_accepts_the_nu9_branch_only_once_nu9_is_active() {
    let _init_guard = zakura_test::init();
    let network = network_with_nu9();
    let last_nu8_height = (NU9_HEIGHT - 1).expect("NU9 activates above genesis");
    assert_eq!(
        NetworkUpgrade::current(&network, last_nu8_height),
        NetworkUpgrade::Nu8
    );
    assert_eq!(
        NetworkUpgrade::current(&network, NU9_HEIGHT),
        NetworkUpgrade::Nu9
    );

    let transfer_on = |network_upgrade| {
        let (input, output, known_utxos) =
            mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
        let mut tx = v7(vec![input], vec![output], balanced_transfer_deltas(), None);
        let Transaction::V7 {
            network_upgrade: committed,
            ..
        } = &mut tx
        else {
            unreachable!("`v7` builds a v7 transaction");
        };
        *committed = network_upgrade;
        (tx, known_utxos)
    };

    let (tx, known_utxos) = transfer_on(NetworkUpgrade::Nu9);
    assert_eq!(
        verify_in_block_on(&network, tx, known_utxos, last_nu8_height).await,
        Err(TransactionError::WrongConsensusBranchId)
    );

    let (tx, known_utxos) = transfer_on(NetworkUpgrade::Nu9);
    assert_eq!(
        verify_in_block_on(&network, tx, known_utxos, NU9_HEIGHT).await,
        Ok(Some(9_999.try_into().expect("valid")))
    );

    let (tx, known_utxos) = transfer_on(NetworkUpgrade::Nu8);
    assert_eq!(
        verify_in_block_on(&network, tx, known_utxos, NU9_HEIGHT).await,
        Err(TransactionError::WrongConsensusBranchId)
    );
}

/// A v7 transaction built by the `zcash_primitives` builder, with the outputs its
/// transparent inputs spend.
struct Signed {
    tx: Transaction,
    spent_outputs: Vec<transparent::Output>,
}

/// A P2PKH input of 100_000 zatoshis, signed with its v7 digest, pays an Ironwood output
/// of 85_000 zatoshis with real proofs, and the transaction states the 15_000 zatoshi
/// ZIP 317 fee.
static SHIELDING_TO_IRONWOOD: LazyLock<Signed> = LazyLock::new(build_ironwood_shielding);

/// An Orchard note of 100_000 zatoshis pays a transparent output of 85_000 zatoshis, with
/// real proofs, and the transaction states the 15_000 zatoshi ZIP 317 fee. NU8 accepts
/// no new Orchard outputs, so the bundle spends.
static SPENDING_FROM_ORCHARD: LazyLock<Signed> = LazyLock::new(build_orchard_spending);

fn orchard_spending_key() -> ::orchard::keys::SpendingKey {
    ::orchard::keys::SpendingKey::from_bytes([0; 32]).expect("valid spending key")
}

pub(super) fn orchard_address() -> ::orchard::Address {
    ::orchard::keys::FullViewingKey::from(&orchard_spending_key()).address(
        ::orchard::keys::Diversifier::from_bytes([0; 11]),
        ::orchard::keys::Scope::External,
    )
}

fn build_ironwood_shielding() -> Signed {
    build_ironwood_shielding_at(network(), NU8_HEIGHT)
}

/// Builds the transaction of [`SHIELDING_TO_IRONWOOD`] for the block at `height` of
/// `network`.
fn build_ironwood_shielding_at(network: Network, height: Height) -> Signed {
    use zcash_protocol::{memo::MemoBytes, value::Zatoshis};
    use zcash_transparent::{
        address::{Script, TransparentAddress},
        builder::TransparentSigningSet,
        bundle::{OutPoint, TxOut},
    };

    let mut builder = v7_builder_at(
        network,
        height,
        BuildConfig::Standard {
            sapling_anchor: None,
            orchard_anchor: None,
            ironwood_anchor: Some(::orchard::Anchor::empty_tree()),
            orchard_padding: BundlePadding::DEFAULT,
            ironwood_padding: BundlePadding::DEFAULT,
        },
    );

    let mut signing_set = TransparentSigningSet::new();
    let pubkey = signing_set
        .add_key(secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).expect("valid secret key"));
    let script: Script = TransparentAddress::from_pubkey(&pubkey).script().into();
    builder
        .add_transparent_p2pkh_input(
            pubkey,
            OutPoint::new([1; 32], 0),
            TxOut::new(Zatoshis::const_from_u64(100_000), script.clone()),
        )
        .expect("the input is a P2PKH input of the added key");
    builder
        .add_ironwood_output::<Infallible>(
            None,
            orchard_address(),
            Zatoshis::const_from_u64(85_000),
            MemoBytes::empty(),
        )
        .expect("NU8 accepts Ironwood outputs");

    Signed {
        tx: build(builder, &signing_set, &[], &[]),
        spent_outputs: vec![transparent::Output {
            value: 100_000.try_into().expect("valid"),
            lock_script: transparent::Script::new(&script.0 .0),
        }],
    }
}

fn build_orchard_spending() -> Signed {
    use ::orchard::{
        note::{NoteVersion, RandomSeed, Rho},
        tree::MerkleHashOrchard,
        value::NoteValue,
        Note,
    };
    use incrementalmerkletree::{frontier::CommitmentTree, witness::IncrementalWitness};
    use zcash_protocol::value::Zatoshis;
    use zcash_transparent::{address::TransparentAddress, builder::TransparentSigningSet};

    let rho = Rho::from_bytes(&[1; 32]).expect("a canonical field element");
    let note = Note::from_parts(
        orchard_address(),
        NoteValue::from_raw(100_000),
        rho,
        RandomSeed::from_bytes([2; 32], &rho).expect("a valid seed"),
        NoteVersion::V2,
    )
    .expect("the note has a commitment");
    let mut tree = CommitmentTree::<MerkleHashOrchard, 32>::empty();
    tree.append(MerkleHashOrchard::from_cmx(&note.commitment().into()))
        .expect("the tree has room");
    let witness = IncrementalWitness::from_tree(tree).expect("the tree is nonempty");

    let mut builder = v7_builder(BuildConfig::Standard {
        sapling_anchor: None,
        orchard_anchor: Some(witness.root().into()),
        ironwood_anchor: None,
        orchard_padding: BundlePadding::DEFAULT,
        ironwood_padding: BundlePadding::DEFAULT,
    });
    builder
        .add_orchard_spend::<Infallible>(
            ::orchard::keys::FullViewingKey::from(&orchard_spending_key()),
            note,
            witness.path().expect("the witness has a path").into(),
        )
        .expect("the note is in the anchor's tree");
    builder
        .add_transparent_output(
            &TransparentAddress::PublicKeyHash([0; 20]),
            Zatoshis::const_from_u64(85_000),
        )
        .expect("NU8 accepts transparent outputs");

    Signed {
        tx: build(
            builder,
            &TransparentSigningSet::new(),
            &[],
            &[::orchard::keys::SpendAuthorizingKey::from(
                &orchard_spending_key(),
            )],
        ),
        spent_outputs: Vec::new(),
    }
}

/// A v7 transaction built by the `zcash_primitives` builder that spends two Sapling notes
/// of 40_000 and 30_000 zatoshis to a transparent output of 55_000 zatoshis, and states
/// the 15_000 zatoshi ZIP 317 fee. Its proofs are all zeros: this host has no Sapling
/// proving parameters, so tests of it check signatures only.
static SAPLING_SPENDING: LazyLock<Transaction> = LazyLock::new(build_sapling_spending_transaction);

fn build_sapling_spending_transaction() -> Transaction {
    use incrementalmerkletree::{frontier::CommitmentTree, witness::IncrementalWitness};
    use sapling_crypto::{value::NoteValue, zip32::ExtendedSpendingKey, Node, Rseed};
    use zcash_protocol::value::Zatoshis;
    use zcash_transparent::{address::TransparentAddress, builder::TransparentSigningSet};

    let extsk = ExtendedSpendingKey::master(&[]);
    let dfvk = extsk.to_diversifiable_full_viewing_key();
    // Not every diversifier gives an address, so take the first that does.
    let to = (0..=u8::MAX)
        .find_map(|first| {
            let mut diversifier = [0; 11];
            diversifier[0] = first;
            dfvk.fvk()
                .vk
                .to_payment_address(sapling_crypto::Diversifier(diversifier))
        })
        .expect("about half of all diversifiers are valid");
    let notes = [(40_000, [1; 32]), (30_000, [2; 32])].map(|(value, rseed)| {
        to.create_note(NoteValue::from_raw(value), Rseed::AfterZip212(rseed))
    });
    let mut tree = CommitmentTree::<Node, 32>::empty();
    tree.append(Node::from_cmu(&notes[0].cmu()))
        .expect("the tree has room");
    let mut first = IncrementalWitness::from_tree(tree.clone()).expect("the tree is nonempty");
    tree.append(Node::from_cmu(&notes[1].cmu()))
        .expect("the tree has room");
    first
        .append(Node::from_cmu(&notes[1].cmu()))
        .expect("the witness has room");
    let second = IncrementalWitness::from_tree(tree).expect("the tree is nonempty");

    let mut builder = v7_builder(BuildConfig::Standard {
        sapling_anchor: Some(first.root().into()),
        orchard_anchor: None,
        ironwood_anchor: None,
        orchard_padding: BundlePadding::DEFAULT,
        ironwood_padding: BundlePadding::DEFAULT,
    });
    for (note, witness) in notes.iter().zip([&first, &second]) {
        builder
            .add_sapling_spend::<Infallible>(
                dfvk.fvk().clone(),
                note.clone(),
                witness.path().expect("the witness has a path"),
            )
            .expect("the note is in the anchor's tree");
    }
    builder
        .add_transparent_output(
            &TransparentAddress::PublicKeyHash([0; 20]),
            Zatoshis::const_from_u64(55_000),
        )
        .expect("NU8 accepts transparent outputs");

    build(builder, &TransparentSigningSet::new(), &[extsk], &[])
}

/// A `zcash_primitives` builder for a v7 transaction at [`NU8_HEIGHT`].
fn v7_builder(config: BuildConfig) -> Builder<Network, ()> {
    v7_builder_at(network(), NU8_HEIGHT, config)
}

/// A builder for a v7 transaction in the block at `height` of `network`, which must be
/// at or after NU8.
fn v7_builder_at(network: Network, height: Height, config: BuildConfig) -> Builder<Network, ()> {
    let mut builder = Builder::new(network, height.0.into(), config);
    builder
        .propose_version::<Infallible>(TxVersion::V7)
        .expect("v7 is valid from NU8, and callers build at or after it");
    builder
}

/// Builds, signs, and proves the transaction, then decodes it with Zakura.
fn build(
    builder: Builder<Network, ()>,
    signing_set: &zcash_transparent::builder::TransparentSigningSet,
    sapling_keys: &[sapling_crypto::zip32::ExtendedSpendingKey],
    orchard_keys: &[::orchard::keys::SpendAuthorizingKey],
) -> Transaction {
    let built = builder
        .build(
            signing_set,
            sapling_keys,
            orchard_keys,
            rand_10::rng(),
            &ZeroSaplingProofs,
            &ZeroSaplingProofs,
            &zcash_primitives::transaction::fees::zip317::FeeRule::standard(),
        )
        .expect("the transaction balances to its ZIP 317 fee");
    let mut bytes = Vec::new();
    built
        .transaction()
        .write(&mut bytes)
        .expect("writing to a vector succeeds");
    bytes
        .zcash_deserialize_into()
        .expect("Zakura decodes the transactions zcash_primitives builds")
}

/// A Sapling prover that makes all-zero proofs, for tests that check only signatures.
pub(super) struct ZeroSaplingProofs;

/// The size of a Groth16 proof: two G1 points and one G2 point, compressed.
const GROTH_PROOF_SIZE: usize = 48 + 96 + 48;

impl sapling_crypto::prover::SpendProver for ZeroSaplingProofs {
    type Proof = sapling_crypto::bundle::GrothProofBytes;

    fn prepare_circuit(
        _: sapling_crypto::ProofGenerationKey,
        _: sapling_crypto::Diversifier,
        _: sapling_crypto::Rseed,
        _: sapling_crypto::value::NoteValue,
        _: jubjub::Fr,
        _: sapling_crypto::value::ValueCommitTrapdoor,
        _: bls12_381::Scalar,
        _: sapling_crypto::MerklePath,
    ) -> Option<sapling_crypto::circuit::Spend> {
        Some(sapling_crypto::circuit::Spend {
            value_commitment_opening: None,
            proof_generation_key: None,
            payment_address: None,
            commitment_randomness: None,
            ar: None,
            auth_path: Vec::new(),
            anchor: None,
        })
    }

    fn create_proof<R: rand_core_10::Rng>(
        &self,
        _: sapling_crypto::circuit::Spend,
        _: &mut R,
    ) -> Self::Proof {
        [0; GROTH_PROOF_SIZE]
    }

    fn encode_proof(proof: Self::Proof) -> sapling_crypto::bundle::GrothProofBytes {
        proof
    }
}

impl sapling_crypto::prover::OutputProver for ZeroSaplingProofs {
    type Proof = sapling_crypto::bundle::GrothProofBytes;

    fn prepare_circuit(
        _: &sapling_crypto::keys::EphemeralSecretKey,
        _: sapling_crypto::PaymentAddress,
        _: jubjub::Fr,
        _: sapling_crypto::value::NoteValue,
        _: sapling_crypto::value::ValueCommitTrapdoor,
    ) -> sapling_crypto::circuit::Output {
        sapling_crypto::circuit::Output {
            value_commitment_opening: None,
            payment_address: None,
            commitment_randomness: None,
            esk: None,
        }
    }

    fn create_proof<R: rand_core_10::Rng>(
        &self,
        _: sapling_crypto::circuit::Output,
        _: &mut R,
    ) -> Self::Proof {
        [0; GROTH_PROOF_SIZE]
    }

    fn encode_proof(proof: Self::Proof) -> sapling_crypto::bundle::GrothProofBytes {
        proof
    }
}

/// The verifier checks the transparent signature against its v7 digest and each
/// Ironwood signature against its own digest, and pays the stated fee.
///
/// It runs on [`zakura_test::MULTI_THREADED_RUNTIME`] because it reaches the global
/// proof and signature verifiers, whose batch workers run on whichever runtime first
/// touches them.
#[test]
fn verifier_accepts_a_signed_v7_shielding_transaction() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let Signed { tx, spent_outputs } = &*SHIELDING_TO_IRONWOOD;
        let transparent::Input::PrevOut { outpoint, .. } = tx.inputs()[0] else {
            unreachable!("the fixture spends a transparent output");
        };
        let known_utxos = HashMap::from([(
            outpoint,
            transparent::OrderedUtxo::new(spent_outputs[0].clone(), Height(1), 1),
        )]);

        assert_eq!(
            verify_in_block(tx.clone(), known_utxos, NU8_HEIGHT).await,
            Ok(Some(15_000.try_into().expect("valid")))
        );
    });
}

/// An Orchard or Ironwood bundle of a v7 transaction verifies against its per-signature
/// digests, and not against one digest shared by every signature.
#[test]
fn orchard_style_bundles_verify_only_against_their_per_signature_digests() {
    let _init_guard = zakura_test::init();
    for (pool, fixture) in [
        (ShieldedBundle::Orchard, &SPENDING_FROM_ORCHARD),
        (ShieldedBundle::Ironwood, &SHIELDING_TO_IRONWOOD),
    ] {
        let Signed { tx, spent_outputs } = &**fixture;
        let sighasher = SigHasher::new(
            tx,
            NetworkUpgrade::Nu8,
            Arc::new(spent_outputs.clone()),
            &[],
        )
        .expect("the transaction converts");
        let bundle = match pool {
            ShieldedBundle::Orchard => sighasher.orchard_bundle(),
            _ => sighasher.ironwood_bundle(),
        }
        .expect("the transaction has a bundle in the pool");
        let sighashes = sighasher
            .v7_shielded_sighashes(pool)
            .expect("the spent output is known");
        assert!(
            bundle.actions().len() >= 2,
            "padding adds a dummy action, whose signature has its own digest"
        );
        let shared = SigHash(sighashes.binding());

        assert!(
            halo2::Item::new(
                bundle.clone(),
                BundleSighashes::PerSignature(Arc::new(sighashes))
            )
            .verify_single(&halo2::VERIFYING_KEY_NU6_3_ONWARD),
            "{pool:?}"
        );
        assert!(
            !halo2::Item::new(bundle, shared).verify_single(&halo2::VERIFYING_KEY_NU6_3_ONWARD),
            "{pool:?}"
        );
    }
}

/// Each Sapling signature of a v7 transaction verifies against its own digest in
/// [`ShieldedSighashes`](zakura_chain::transaction::v7::ShieldedSighashes), and a spend
/// authorization signature does not verify against the digest of the binding signature.
#[test]
fn sapling_signatures_verify_only_against_their_per_signature_digests() {
    use sapling_crypto::value::CommitmentSum;

    let _init_guard = zakura_test::init();
    let sighasher = SigHasher::new(
        &SAPLING_SPENDING,
        NetworkUpgrade::Nu8,
        Arc::new(Vec::new()),
        &[],
    )
    .expect("the transaction converts");
    let bundle = sighasher
        .sapling_bundle()
        .expect("the transaction has a Sapling bundle");
    let sighashes = sighasher
        .v7_shielded_sighashes(ShieldedBundle::Sapling)
        .expect("the transaction has no transparent inputs");
    assert_eq!(bundle.shielded_spends().len(), 2);

    for (index, spend) in bundle.shielded_spends().iter().enumerate() {
        let own = sighashes.spend_auth(index).expect("the spend exists");
        assert!(spend.rk().verify(&own, spend.spend_auth_sig()).is_ok());
        assert!(spend
            .rk()
            .verify(&sighashes.binding(), spend.spend_auth_sig())
            .is_err());
    }

    let spends = CommitmentSum::try_sum(bundle.shielded_spends().iter().map(|spend| spend.cv()))
        .expect("the value commitments are valid");
    let outputs =
        CommitmentSum::try_sum(bundle.shielded_outputs().iter().map(|output| output.cv()))
            .expect("the value commitments are valid");
    let bvk = (spends - outputs).into_bvk(i64::from(*bundle.value_balance()));
    assert!(bvk
        .verify(&sighashes.binding(), &bundle.authorization().binding_sig)
        .is_ok());
}

/// The mempool admits a signed v7 transaction that `zcash_primitives` builds, paying the
/// ZIP 317 fee it states.
///
/// It runs on [`zakura_test::MULTI_THREADED_RUNTIME`] because it reaches the global
/// proof and signature verifiers, whose batch workers run on whichever runtime first
/// touches them.
#[test]
fn mempool_admits_a_signed_v7_shielding_transaction() {
    use zakura_test::mock_service::MockService;

    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        let Signed { tx, spent_outputs } = &*SHIELDING_TO_IRONWOOD;
        let transparent::Input::PrevOut { outpoint, .. } = tx.inputs()[0] else {
            unreachable!("the fixture spends a transparent output");
        };
        let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
        let verifier = Verifier::new_for_tests(&network(), state.clone());

        let utxo = transparent::Utxo::new(spent_outputs[0].clone(), Height(1), false);
        tokio::spawn(async move {
            state
                .expect_request(zakura_state::Request::UnspentBestChainUtxo(outpoint))
                .await
                .expect("the verifier looks up the spent output")
                .respond(zakura_state::Response::UnspentBestChainUtxo(Some(utxo)));
            state
                .expect_request_that(|request| {
                    matches!(
                        request,
                        zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                    )
                })
                .await
                .expect("the verifier checks the shielded anchors")
                .respond(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors);
        });

        let response = verifier
            .oneshot(Request::Mempool {
                transaction: tx.clone().into(),
                height: NU8_HEIGHT,
            })
            .await
            .expect("the mempool admits the transaction");

        let crate::transaction::Response::Mempool { transaction, .. } = response else {
            unreachable!("a mempool request has a mempool response");
        };
        assert_eq!(i64::from(transaction.miner_fee), 15_000);
        assert_eq!(transaction.unpaid_actions, 0);
        assert_eq!(transaction.transaction.id(), tx.unmined_id());
    });
}

/// Submit the same transaction for a block and for mempool admission at its height.
fn freeze_requests(tx: Arc<Transaction>, height: Height) -> [Request; 2] {
    [
        Request::Block {
            transaction_id: tx.unmined_id(),
            transaction: tx.clone().into(),
            known_utxos: Arc::default(),
            parent_utxos: Arc::default(),
            known_outpoint_hashes: Arc::default(),
            height,
            time: DateTime::<Utc>::MAX_UTC,
        },
        Request::Mempool {
            transaction: tx.into(),
            height,
        },
    ]
}

/// NU8 forbids net deposits but still accepts withdrawals. A Sapling freeze changes
/// that decision for both block and mempool verification within the same NU.
#[tokio::test]
async fn sapling_freeze_stops_v7_withdrawals_at_the_configured_height() {
    let _init_guard = zakura_test::init();
    let network = network();
    let freeze_height = NU8_HEIGHT.next().expect("room for the freeze");
    let freezes =
        ShieldedPoolFreezes::default().with_configured_height(ShieldedPool::Sapling, freeze_height);

    // We used build_sapling_spending_transaction with the Sapling spend and output
    // provers in place of ZeroSaplingProofs. CI can verify the 70,000 zatoshi
    // withdrawal without installing the proving parameters.
    let tx: Transaction = hex::decode(include_str!("sapling-withdrawal-v7.txt").trim())
        .expect("hex fixture")
        .zcash_deserialize_into()
        .expect("v7 withdrawal");
    assert_eq!(tx.version(), 7);
    assert_eq!(tx.sapling_value_balance().sapling_amount(), amount(70_000));
    let tx = Arc::new(tx);
    let accepted = Ok(Some(15_000.try_into().expect("valid fee")));
    let rejected = Err(TransactionError::FrozenShieldedPool {
        pool: ShieldedPool::Sapling,
        freeze_height,
    });

    for (height, schedule, expected) in [
        (NU8_HEIGHT, freezes, &accepted),
        (freeze_height, ShieldedPoolFreezes::default(), &accepted),
        (freeze_height, freezes, &rejected),
        (
            freeze_height.next().expect("room after the freeze"),
            freezes,
            &rejected,
        ),
    ] {
        for request in freeze_requests(tx.clone(), height) {
            let mempool = request.is_mempool();
            let state = service_fn(|request| async move {
                assert!(matches!(
                    request,
                    zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_)
                ));
                Ok(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors)
            });
            let result = Verifier::new_for_tests(&network, state)
                .with_shielded_pool_freezes(schedule)
                .oneshot(request)
                .await
                .map(|response| response.miner_fee());
            assert_eq!(
                &result, expected,
                "{height:?}, {schedule:?}, mempool={mempool}"
            );
        }
    }

    for other in [&SPENDING_FROM_ORCHARD.tx, &SHIELDING_TO_IRONWOOD.tx] {
        assert_eq!(
            check::shielded_pools_not_frozen(other, freeze_height, &freezes),
            Ok(())
        );
    }
}

/// A freeze from before NU8 still applies to v7 transactions after NU8 activates, in block and
/// mempool requests, for each pool. The freeze rejects them before any state lookup.
#[tokio::test]
async fn v7_transactions_in_a_frozen_pool_are_rejected_after_nu8() {
    let _init_guard = zakura_test::init();
    let freeze_height = Height(11);
    assert!(freeze_height < NU8_HEIGHT);

    let cases = [
        (ShieldedPool::Sapling, SAPLING_SPENDING.clone()),
        (ShieldedPool::Orchard, SPENDING_FROM_ORCHARD.tx.clone()),
        (ShieldedPool::Ironwood, SHIELDING_TO_IRONWOOD.tx.clone()),
    ];
    for (pool, tx) in cases {
        assert!(tx.uses_shielded_pool(pool), "{pool}");
        let tx = Arc::new(tx);
        let verifier = || {
            Verifier::new_for_tests(
                &network(),
                service_fn(|_| async { unreachable!("the freeze rejects before any lookup") }),
            )
            .with_shielded_pool_freezes(
                ShieldedPoolFreezes::default().with_configured_height(pool, freeze_height),
            )
        };
        let expected = Err(TransactionError::FrozenShieldedPool {
            pool,
            freeze_height,
        });

        for request in freeze_requests(tx, NU8_HEIGHT) {
            let mempool = request.is_mempool();
            let result = verifier().oneshot(request).await;
            assert_eq!(
                result.map(|response| response.tx_id()),
                expected,
                "{pool}, mempool={mempool}"
            );
        }
    }
}

/// NU9 keeps each pool frozen and rejects its components before state lookups.
#[tokio::test]
async fn shielded_pool_freezes_persist_after_nu9() {
    let _init_guard = zakura_test::init();
    let network = network_with_nu9();
    let freeze_height = NU8_HEIGHT;

    for (pool, mut tx) in [
        (ShieldedPool::Sapling, SAPLING_SPENDING.clone()),
        (ShieldedPool::Orchard, SPENDING_FROM_ORCHARD.tx.clone()),
        (ShieldedPool::Ironwood, SHIELDING_TO_IRONWOOD.tx.clone()),
    ] {
        // Changing the branch invalidates the signatures. This test checks only
        // that the freeze rejects before signatures, proofs, and state lookups.
        tx.update_network_upgrade(NetworkUpgrade::Nu9)
            .expect("V7 supports NU9");
        let freezes = ShieldedPoolFreezes::default().with_configured_height(pool, freeze_height);
        let tx = Arc::new(tx);
        for height in [
            NU9_HEIGHT,
            NU9_HEIGHT.next().expect("NU9 is below the height limit"),
        ] {
            for request in freeze_requests(tx.clone(), height) {
                let verifier = Verifier::new_for_tests(
                    &network,
                    service_fn(|_| async {
                        unreachable!("the freeze rejects before state lookup")
                    }),
                )
                .with_shielded_pool_freezes(freezes);
                assert_eq!(
                    verifier
                        .oneshot(request)
                        .await
                        .map(|response| response.tx_id()),
                    Err(TransactionError::FrozenShieldedPool {
                        pool,
                        freeze_height
                    }),
                    "{pool}, {height:?}",
                );
            }
        }
    }
}

#[test]
fn pq_shielded_bundle_registration_starts_at_nu9() {
    use zakura_chain::serialization::ZcashDeserialize;
    for bytes in [
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin")
            .as_slice(),
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/payment-5x5.bin")
            .as_slice(),
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/sapling-one.bin")
            .as_slice(),
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/orchard-switch.bin")
            .as_slice(),
    ] {
        let tx = Transaction::zcash_deserialize(bytes).unwrap();
        let expiry = tx.expiry_height().unwrap();
        assert!(check::non_coinbase_expiry_height(&expiry, &tx).is_ok());
        assert!(check::non_coinbase_expiry_height(&Height(expiry.0 + 1), &tx).is_err());
        assert!(matches!(
            zip248::check_bundles_and_deltas(&tx, NetworkUpgrade::Nu8),
            Err(TransactionError::V7BundleNotActive(_))
        ));
        zip248::check_bundles_and_deltas(&tx, NetworkUpgrade::Nu9).unwrap();
    }
}

#[test]
fn a_payment_without_transparent_inputs_still_uses_its_prepared_proof() {
    use crate::transaction::{verify_pq_shielded, PqShieldedContext, TransactionHandle};
    use zakura_chain::serialization::ZcashDeserialize;
    use zakura_script::CachedFfiTransaction;

    let bytes = include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin");
    let tx = Arc::new(Transaction::zcash_deserialize(bytes.as_slice()).unwrap());
    let handle: TransactionHandle = tx.clone().into();
    let cache = CachedFfiTransaction::new_for_network(
        handle,
        Arc::default(),
        Arc::default(),
        &network_with_nu9(),
        NU9_HEIGHT,
    )
    .unwrap();
    assert!(cache.prepared_payment().unwrap().pq_inputs().is_none());
    verify_pq_shielded(&tx, &cache, None, PqShieldedContext::Block).unwrap();

    // The legacy script cache has no prepared payment, even for the same valid proof.
    let unprepared =
        CachedFfiTransaction::new(tx.clone().into(), Arc::default(), NetworkUpgrade::Nu9).unwrap();
    assert!(unprepared.prepared_payment().is_none());
    assert_eq!(
        verify_pq_shielded(&tx, &unprepared, None, PqShieldedContext::Block),
        Err(TransactionError::InvalidRecoveryPayment)
    );

    // The transaction ID alone cannot identify the authorization that was prepared.
    let mut changed = bytes.to_vec();
    *changed.last_mut().unwrap() ^= 1;
    let other = Transaction::zcash_deserialize(changed.as_slice()).unwrap();
    assert_eq!(tx.hash(), other.hash());
    assert_ne!(tx.auth_digest(), other.auth_digest());
    assert_eq!(
        verify_pq_shielded(&other, &cache, None, PqShieldedContext::Block),
        Err(TransactionError::InvalidRecoveryPayment)
    );
}

/// The coins of a payment get the checks of any other coins, and its proof is still checked
/// when they pass. This proof does not sign the coins, so no block can have the payment.
#[tokio::test]
async fn verifier_checks_the_coins_of_a_recovery_payment() {
    use super::recovery_activation::{nu9_regtest, ACTIVATION};
    use zakura_chain::transaction::arbitrary::with_coins_of;
    let _init_guard = zakura_test::init();

    let (input, output, known_utxos) =
        mock_transparent_transfer(Height(1), true, 0, 10_000.try_into().expect("valid"));
    let transfer = v7(vec![input], vec![output], balanced_transfer_deltas(), None);
    let payment =
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin");
    let network = nu9_regtest(Some(ACTIVATION));

    for (delta, expected) in [
        (10_000, TransactionError::V7TransparentDeltaMismatch),
        (9_999, TransactionError::InvalidRecoveryPayment),
    ] {
        let bytes = with_coins_of(payment, &transfer, delta);
        let tx = bytes
            .zcash_deserialize_into()
            .expect("the payment has coins");
        let result = verify_in_block_on(&network, tx, known_utxos.clone(), ACTIVATION).await;
        assert_eq!(result, Err(expected));
    }
}

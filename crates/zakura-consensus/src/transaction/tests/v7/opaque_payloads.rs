//! The opaque payload variant `(4, 2)` of the v7 Ironwood bundle in the transaction verifier,
//! on each side of NU9.

use zakura_chain::{ironwood, serialization::ZcashSerialize, transaction::v7::IronwoodVariant};

use super::*;

/// The opaque payload variant of the Ironwood bundle.
const OPAQUE_PAYLOAD: BundleKind = BundleKind::Ironwood(IronwoodVariant::OpaquePayloads);

/// The transaction of [`SHIELDING_TO_IRONWOOD`], built for the block at [`NU9_HEIGHT`]
/// of [`network_with_nu9`], so it commits to the NU9 branch ID.
static SHIELDING_AT_NU9: LazyLock<Signed> =
    LazyLock::new(|| build_ironwood_shielding_at(network_with_nu9(), NU9_HEIGHT));

/// `tx` with one 1,120-byte opaque payload per Ironwood action and the branch ID of
/// `network_upgrade`, after a round trip through its encoding, as a peer sends it.
///
/// The payloads change the transaction's digests, so its signatures no longer verify.
fn carrying_opaque_payloads(tx: &Transaction, network_upgrade: NetworkUpgrade) -> Transaction {
    carrying_payloads(tx, network_upgrade, 1120)
}

fn carrying_payloads(tx: &Transaction, network_upgrade: NetworkUpgrade, len: usize) -> Transaction {
    let mut tx = tx.clone();
    let Transaction::V7 {
        network_upgrade: upgrade,
        ironwood_shielded_data: Some(bundle),
        ..
    } = &mut tx
    else {
        unreachable!("the fixtures are v7 transactions with an Ironwood bundle");
    };
    *upgrade = network_upgrade;
    let payloads =
        ironwood::OpaquePayloads::from_payloads(vec![vec![0xd1; len]; bundle.actions.len()])
            .expect("an Ironwood bundle has an action, and the payloads have one valid length");
    **bundle = bundle
        .as_ref()
        .clone()
        .with_opaque_payloads(payloads)
        .expect("there is one payload per action");
    assert!(tx.v7_bundles().contains(&OPAQUE_PAYLOAD));

    let bytes = tx
        .zcash_serialize_to_vec()
        .expect("a bundle with one field per action encodes");
    bytes
        .zcash_deserialize_into()
        .expect("Zakura decodes the opaque payload variant in any epoch")
}

/// The spent output of a fixture, as the known output of its block.
fn known_utxos(signed: &Signed) -> HashMap<transparent::OutPoint, transparent::OrderedUtxo> {
    let transparent::Input::PrevOut { outpoint, .. } = signed.tx.inputs()[0] else {
        unreachable!("the fixtures spend a transparent output");
    };
    HashMap::from([(
        outpoint,
        transparent::OrderedUtxo::new(signed.spent_outputs[0].clone(), Height(1), 1),
    )])
}

/// Returns `true` if `error` is the failure of a signature over the transaction's
/// digests, the only check that opaque payloads added after signing break.
fn is_signature_failure(error: &TransactionError) -> bool {
    matches!(
        error,
        TransactionError::Script(_) | TransactionError::RedPallas(_)
    )
}

/// NU9 activates the opaque payload variant, and variant 0 stays active from NU8.
#[test]
fn opaque_payload_variant_activates_at_nu9() {
    let _init_guard = zakura_test::init();
    let base = BundleKind::Ironwood(IronwoodVariant::Base);
    assert_eq!(
        zip248::activation(OPAQUE_PAYLOAD),
        Some(NetworkUpgrade::Nu9)
    );
    assert_eq!(zip248::activation(base), Some(NetworkUpgrade::Nu8));
    for network_upgrade in NetworkUpgrade::iter() {
        assert_eq!(
            zip248::is_active(OPAQUE_PAYLOAD, network_upgrade),
            network_upgrade >= NetworkUpgrade::Nu9,
            "{network_upgrade:?}"
        );
        assert_eq!(
            zip248::is_active(base, network_upgrade),
            network_upgrade >= NetworkUpgrade::Nu8,
            "{network_upgrade:?}"
        );
    }

    let before = carrying_opaque_payloads(&SHIELDING_TO_IRONWOOD.tx, NetworkUpgrade::Nu8);
    assert_eq!(
        zip248::check_bundles_and_deltas(&before, NetworkUpgrade::Nu8),
        Err(TransactionError::V7BundleNotActive(OPAQUE_PAYLOAD))
    );
    let after = carrying_opaque_payloads(&SHIELDING_AT_NU9.tx, NetworkUpgrade::Nu9);
    assert_eq!(
        zip248::check_bundles_and_deltas(&after, NetworkUpgrade::Nu9),
        Ok(())
    );
    assert_eq!(
        zip248::check_bundles_and_deltas(&SHIELDING_AT_NU9.tx, NetworkUpgrade::Nu9),
        Ok(())
    );
}

/// The verifier rejects the opaque payload variant before NU9 with the bundle availability
/// rule, in a block and in the mempool, and from NU9 checks the transaction to its
/// signatures, which the added fields break. Variant 0 verifies in full at NU9.
///
/// It runs on [`zakura_test::MULTI_THREADED_RUNTIME`] because it reaches the global
/// proof and signature verifiers, whose batch workers run on whichever runtime first
/// touches them, so a per-test runtime would cancel them for every later test.
#[test]
fn verifier_checks_the_opaque_payload_variant_against_nu9() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        // The same candidate height can be active, one block early, or on a
        // network that never activates NU9.
        let later = (NU9_HEIGHT + 1).unwrap();
        let delayed = network_activating_nu9_at(Some(later));
        let scheduled = network_with_nu9();
        assert_inactive(&scheduled, NU8_HEIGHT).await;
        assert_inactive(&delayed, NU9_HEIGHT).await;
        assert_inactive(&network(), NU9_HEIGHT).await;

        for (net, height) in [(&scheduled, NU9_HEIGHT), (&delayed, later)] {
            block_requests_check_the_opaque_payload_variant(net, height).await;
            mempool_requests_check_the_opaque_payload_variant(net, height).await;
        }
    });
}

async fn assert_inactive(network: &Network, height: Height) {
    let base = &*SHIELDING_TO_IRONWOOD;
    // An empty payload still selects variant 2. Use the correct branch ID
    // so a branch mismatch cannot hide an early activation.
    for len in [0, 1120] {
        let tx = carrying_payloads(&base.tx, NetworkUpgrade::Nu8, len);
        assert_eq!(
            verify_in_block_on(network, tx.clone(), known_utxos(base), height).await,
            Err(TransactionError::V7BundleNotActive(OPAQUE_PAYLOAD))
        );
        let verifier = Verifier::new_for_tests(
            network,
            service_fn(|_| async { unreachable!("an inactive bundle fails before any lookup") }),
        );
        let result = verifier
            .oneshot(Request::Mempool {
                transaction: tx.into(),
                height,
            })
            .await;
        assert_eq!(
            result.map(|_| ()),
            Err(TransactionError::V7BundleNotActive(OPAQUE_PAYLOAD))
        );
    }
}

async fn block_requests_check_the_opaque_payload_variant(network: &Network, height: Height) {
    let base = &*SHIELDING_AT_NU9;
    assert_eq!(
        verify_in_block_on(network, base.tx.clone(), known_utxos(base), height).await,
        Ok(Some(15_000.try_into().expect("valid")))
    );

    // A transaction for NU9 in the last NU8 block commits to the wrong branch ID.
    let after = carrying_opaque_payloads(&base.tx, NetworkUpgrade::Nu9);
    assert_eq!(
        verify_in_block_on(
            network,
            after.clone(),
            known_utxos(base),
            (height - 1).unwrap()
        )
        .await,
        Err(TransactionError::WrongConsensusBranchId)
    );

    let error = verify_in_block_on(network, after, known_utxos(base), height)
        .await
        .expect_err("the fields were added after signing");
    assert!(is_signature_failure(&error), "{error:?}");
}

async fn mempool_requests_check_the_opaque_payload_variant(network: &Network, height: Height) {
    use zakura_test::mock_service::MockService;

    let base = &*SHIELDING_AT_NU9;
    let after = carrying_opaque_payloads(&base.tx, NetworkUpgrade::Nu9);
    let transparent::Input::PrevOut { outpoint, .. } = after.inputs()[0] else {
        unreachable!("the fixture spends a transparent output");
    };
    let mut state: MockService<_, _, _, _> = MockService::build().for_prop_tests();
    let verifier = Verifier::new_for_tests(network, state.clone());
    let utxo = transparent::Utxo::new(base.spent_outputs[0].clone(), Height(1), false);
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
    let error = verifier
        .oneshot(Request::Mempool {
            transaction: after.into(),
            height,
        })
        .await
        .map(|_| ())
        .expect_err("the fields were added after signing");
    assert!(is_signature_failure(&error), "{error:?}");
}

/// A v7 coinbase transaction in the block at [`NU9_HEIGHT`] with an Ironwood bundle,
/// with opaque payloads if `opaque_payloads` is set.
fn coinbase_with_ironwood(opaque_payloads: bool) -> Transaction {
    let mut tx = coinbase_at(
        NU9_HEIGHT,
        ValueDeltas {
            transparent: amount(-100),
            coinbase: amount(100),
            ..ValueDeltas::default()
        },
    );
    let mut bundle =
        super::super::ironwood_shielded_data(0, zakura_chain::orchard::Flags::ENABLE_OUTPUTS);
    if opaque_payloads {
        let payloads = ironwood::OpaquePayloads::from_payloads(vec![[0xd1]; bundle.actions.len()])
            .expect("the fixture has an action");
        bundle = bundle
            .with_opaque_payloads(payloads)
            .expect("there is one payload per action");
    }
    let Transaction::V7 {
        network_upgrade,
        ironwood_shielded_data,
        ..
    } = &mut tx
    else {
        unreachable!("coinbase_at builds a v7 transaction");
    };
    *network_upgrade = NetworkUpgrade::Nu9;
    *ironwood_shielded_data = Some(Box::new(bundle));
    tx
}

#[test]
fn coinbase_checks_and_relay_policy_are_independent() {
    for opaque_payloads in [false, true] {
        let tx = coinbase_with_ironwood(opaque_payloads);
        assert_eq!(check::coinbase_tx_no_prevout_joinsplit_spend(&tx), Ok(()));
        assert_eq!(
            zip248::check_bundles_and_deltas(&tx, NetworkUpgrade::Nu9),
            Ok(())
        );
    }
    let base = &SHIELDING_AT_NU9.tx;
    assert_eq!(check::mempool_standard_ironwood_payloads(base), Ok(()));
    for len in [0, 1, 1088, 1119, 1120, 1121, 2048] {
        let tx = carrying_payloads(base, NetworkUpgrade::Nu9, len);
        assert_eq!(
            zip248::check_bundles_and_deltas(&tx, NetworkUpgrade::Nu9),
            Ok(())
        );
        let expected = match len {
            0 | 1120 => Ok(()),
            _ => Err(TransactionError::NonStandardIronwoodPayload { len }),
        };
        assert_eq!(check::mempool_standard_ironwood_payloads(&tx), expected);
    }
}

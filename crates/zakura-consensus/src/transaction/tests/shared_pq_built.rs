// Post-quantum (PQ) inputs that share one authorization, built and signed with the common
// library's transaction builder and checked by the node's verifier. Included after
// `shared_pq.rs` in the same module, whose helpers it uses.

/// The value of the Ironwood output that [`built_shared_spend`] can add.
const BUILT_IRONWOOD_VALUE: u64 = 30_000;

/// Shared spends of 2, 3, 10 and 512 single-signer coins, built once for every test.
static BUILT_2: LazyLock<Built> = LazyLock::new(|| built_shared_spend(2, false));
static BUILT_3: LazyLock<Built> = LazyLock::new(|| built_shared_spend(3, false));
static BUILT_10: LazyLock<Built> = LazyLock::new(|| built_shared_spend(10, false));
static BUILT_512: LazyLock<Built> = LazyLock::new(|| built_shared_spend(512, false));

/// A transaction the common library's builder built and signed, decoded by the node.
struct Built {
    transaction: Transaction,
    coins: Vec<PqOutput>,
    /// The PQ signatures the builder asked for.
    signatures: usize,
}

impl Built {
    /// The coins the state holds for this spend's outpoints.
    fn utxos(&self) -> HashMap<OutPoint, Utxo> {
        utxos_of(&self.coins)
    }
}

/// The coins the state holds for a shared spend of `coins`, in input order.
fn utxos_of(coins: &[PqOutput]) -> HashMap<OutPoint, Utxo> {
    coins
        .iter()
        .enumerate()
        .map(|(index, coin)| (shared_outpoint(index), Utxo::new_pq(*coin, Height(1), false)))
        .collect()
}

/// The common library's outpoint for [`shared_outpoint`].
fn common_outpoint(index: usize) -> zcash_transparent::bundle::OutPoint {
    let outpoint = shared_outpoint(index);
    zcash_transparent::bundle::OutPoint::new(outpoint.hash.0, outpoint.index)
}

/// The commitment of a coin locked to [`single_signer`].
fn single_signer_commitment() -> [u8; 32] {
    *output::PqOutput::committing_to(PARAMETERS, &single_signer())
        .unwrap()
        .commitment()
}

/// A builder for a transaction at NU9 that spends `inputs` single-signer coins of
/// [`SHARED_COIN_VALUE`], added by public key, and asks them to share one authorization.
/// It pays one PQ output of `pq_value` and, if `ironwood`, an Ironwood output.
fn shared_builder(
    inputs: usize,
    ironwood: bool,
    pq_value: u64,
) -> zcash_primitives::transaction::builder::Builder<Network, ()> {
    use zcash_primitives::transaction::builder::{BuildConfig, Builder, BundlePadding};
    use zcash_protocol::{memo::MemoBytes, value::Zatoshis};

    let mut builder = Builder::new(
        network_with_nu9(),
        NU9_ACTIVATION.0.into(),
        BuildConfig::Standard {
            sapling_anchor: None,
            orchard_anchor: None,
            ironwood_anchor: ironwood.then(::orchard::Anchor::empty_tree),
            orchard_padding: BundlePadding::DEFAULT,
            ironwood_padding: BundlePadding::DEFAULT,
        },
    );
    let coin = zcash_primitives::transaction::v7::PqTxOut::new(
        Zatoshis::const_from_u64(SHARED_COIN_VALUE),
        PARAMETERS,
        single_signer_commitment(),
    );
    for index in 0..inputs {
        builder
            .add_transparent_pq_input_external::<std::convert::Infallible>(
                &KEY.public_key(),
                common_outpoint(index),
                coin,
            )
            .expect("the coin commits to the key's single-key script");
    }
    builder
        .share_pq_authorization()
        .expect("the inputs meet every condition of a shared authorization");
    builder
        .add_transparent_pq_output::<std::convert::Infallible>(
            PARAMETERS,
            &single_signer_commitment(),
            Zatoshis::from_u64(pq_value).unwrap(),
        )
        .expect("a v7 transaction can pay a PQ output");
    if ironwood {
        builder
            .add_ironwood_output::<std::convert::Infallible>(
                None,
                super::super::v7::orchard_address(),
                Zatoshis::const_from_u64(BUILT_IRONWOOD_VALUE),
                MemoBytes::empty(),
            )
            .expect("NU9 accepts Ironwood outputs");
    }
    builder
}

/// Builds a transaction at NU9 whose `inputs` single-signer coins share one authorization,
/// as [`shared_builder`] describes, paying the builder's ZIP 317 fee, and signs every
/// request the builder makes with [`KEY`].
fn built_shared_spend(inputs: usize, ironwood: bool) -> Built {
    use zcash_primitives::transaction::fees::zip317::FeeRule;

    let fee_rule = FeeRule::standard();
    let total = SHARED_COIN_VALUE * u64::try_from(inputs).unwrap()
        - if ironwood { BUILT_IRONWOOD_VALUE } else { 0 };
    // The fee depends on the outputs' sizes, not their values.
    let fee = shared_builder(inputs, ironwood, 0)
        .get_fee(&fee_rule)
        .expect("the fee rule prices every part")
        .into_u64();
    let mut unsigned = shared_builder(inputs, ironwood, total - fee)
        .build_for_pq_signing(
            &zcash_transparent::builder::TransparentSigningSet::new(),
            &[],
            &[],
            rand_10::rng(),
            &super::super::v7::ZeroSaplingProofs,
            &super::super::v7::ZeroSaplingProofs,
            &fee_rule,
        )
        .expect("the transaction balances to its ZIP 317 fee");
    let signatures: Vec<_> = unsigned
        .pq_signing_requests()
        .iter()
        .map(|request| {
            (
                request.id(),
                KEY.sign(request.digest(), request.signing_context()).unwrap(),
            )
        })
        .collect();
    let count = signatures.len();
    unsigned
        .apply_pq_signatures(signatures)
        .expect("each signature signs its request's digest");
    let built = unsigned.finish().expect("every request is signed");
    let mut bytes = Vec::new();
    built.transaction().write(&mut bytes).unwrap();
    Built {
        transaction: bytes.zcash_deserialize_into().unwrap(),
        coins: vec![pq_coin(SHARED_COIN_VALUE); inputs],
        signatures: count,
    }
}

fn v7_fields_mut(transaction: &mut Transaction) -> &mut V7Fields {
    let Transaction::V7 { v7_fields, .. } = transaction else {
        unreachable!("the builder builds v7 transactions")
    };
    v7_fields
}

/// `built` with its PQ inputs authorized one by one: each input carries a signature of
/// its own variant 0 digest and the committed script. The effects, and so the
/// transaction identifier, are those of `built`.
fn signed_individually(built: &Built) -> Transaction {
    let mut transaction = built.transaction.clone();
    v7_fields_mut(&mut transaction).pq_sighash_variant = transparent::PqSighashVariant::Individual;
    for index in 0..built.coins.len() {
        let digest = transaction
            .v7_pq_input_sighash(&[], &built.coins, HashType::ALL, index)
            .unwrap();
        let mut script = push(&KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap());
        script.extend(push(&single_signer().0));
        v7_fields_mut(&mut transaction).pq_inputs[index].unlock_script = Script::new(&script);
    }
    transaction
}

/// The bytes the PQ inputs of `transaction` occupy: each input's outpoint, sequence
/// number, `sighashInfo` and length-prefixed script.
fn pq_input_bytes(transaction: &Transaction) -> usize {
    transaction
        .pq_inputs()
        .iter()
        .map(|input| 36 + 4 + 2 + input.unlock_script.zcash_serialized_size())
        .sum()
}

/// The verifier's rejection of a transaction whose shared authorization breaks `error`.
fn shared_rejection(error: zcash_primitives::transaction::v7::SharedPqError) -> TransactionError {
    TransactionError::V7SharedPqAuthorization(error.to_string())
}

/// The verifier's rejection of a shared spend whose script check fails with `error`.
fn shared_script_rejection(
    error: zcash_primitives::transaction::v7::SharedPqError,
) -> TransactionError {
    TransactionError::Script(zakura_script::Error::Pq(
        zcash_primitives::transaction::pq::PqInputError::SharedAuthorization(error).to_string(),
    ))
}

/// The verifier's rejection of a PQ input whose spending script `error` stops.
fn pq_script_rejection(error: zcash_script::pq::Error) -> TransactionError {
    TransactionError::Script(zakura_script::Error::Pq(
        zcash_primitives::transaction::pq::PqInputError::Output(output::Error::Pq(error))
            .to_string(),
    ))
}

/// The verifier's rejection of a PQ input whose non-empty signature does not verify.
fn failed_pq_signature() -> TransactionError {
    pq_script_rejection(zcash_script::pq::Error::Script(
        zcash_script::script::Error::Interpreter(
            None,
            zcash_script::interpreter::Error::PqNullFail,
        ),
    ))
}

/// The builder signs 2 and 512 shared inputs once. Each spend verifies in a block with one
/// script check and counts one signature operation, and the 512-input spend is admitted
/// to the mempool with one script check too.
#[tokio::test]
async fn two_and_512_built_shared_inputs_verify_with_one_script_check() {
    let _init_guard = zakura_test::init();
    let network = network_with_nu9();
    for built in [&*BUILT_2, &*BUILT_512] {
        assert_eq!(built.signatures, 1);
        assert_eq!(
            built.transaction.pq_sighash_variant(),
            transparent::PqSighashVariant::Shared
        );
        let (block, jobs) = rayon_jobs(|| {
            verify_transaction(
                &built.transaction,
                built.utxos(),
                &network,
                NU9_ACTIVATION,
                DateTime::<Utc>::MAX_UTC,
            )
        });
        let block = block.expect("a built shared spend is valid under NU9");
        assert_eq!(jobs, [1, 1, 1], "{} inputs", built.coins.len());
        assert_eq!(block.sigops(), 1);
    }

    let (mempool, jobs) = rayon_jobs(|| {
        verify_mempool_with(
            &BUILT_512.transaction,
            BUILT_512.utxos(),
            &network,
            NU9_ACTIVATION,
        )
    });
    mempool.expect("a built 512-input shared spend is standard");
    assert_eq!(jobs, [1, 1, 1]);
}

/// One input cannot share an authorization and 513 inputs exceed the limit: the builder
/// refuses both, and the verifier rejects them before looking up any coin.
#[tokio::test]
async fn one_and_513_shared_inputs_are_rejected() {
    use zcash_primitives::transaction::v7::SharedPqError;

    let _init_guard = zakura_test::init();
    let network = network_with_nu9();

    for count in [1, 513] {
        let mut builder = zcash_primitives::transaction::builder::Builder::new(
            network_with_nu9(),
            NU9_ACTIVATION.0.into(),
            zcash_primitives::transaction::builder::BuildConfig::Standard {
                sapling_anchor: None,
                orchard_anchor: None,
                ironwood_anchor: None,
                orchard_padding: zcash_primitives::transaction::builder::BundlePadding::DEFAULT,
                ironwood_padding: zcash_primitives::transaction::builder::BundlePadding::DEFAULT,
            },
        );
        let coin = zcash_primitives::transaction::v7::PqTxOut::new(
            zcash_protocol::value::Zatoshis::const_from_u64(SHARED_COIN_VALUE),
            PARAMETERS,
            single_signer_commitment(),
        );
        for index in 0..count {
            builder
                .add_transparent_pq_input_external::<std::convert::Infallible>(
                    &KEY.public_key(),
                    common_outpoint(index),
                    coin,
                )
                .unwrap();
        }
        assert_eq!(
            builder.share_pq_authorization(),
            Err(SharedPqError::InputCount(count))
        );
        assert!(!builder.shares_pq_authorization());
    }

    let mut one = BUILT_2.transaction.clone();
    v7_fields_mut(&mut one).pq_inputs.truncate(1);
    assert_eq!(
        verify_without_lookups(&one, &network, NU9_ACTIVATION).await,
        Err(shared_rejection(SharedPqError::InputCount(1)))
    );

    let mut too_many = BUILT_512.transaction.clone();
    v7_fields_mut(&mut too_many).pq_inputs.push(PqInput {
        outpoint: shared_outpoint(512),
        sequence: BUILT_512.transaction.pq_inputs()[0].sequence,
        unlock_script: Script::new(&[]),
    });
    assert_eq!(
        verify_without_lookups(&too_many, &network, NU9_ACTIVATION).await,
        Err(shared_rejection(SharedPqError::InputCount(513)))
    );
}

/// Shared inputs must be the only transparent inputs, have equal sequence numbers, and
/// carry a script in the first input only. A built spend changed to break each condition
/// is rejected before any coin is looked up, naming the condition.
#[tokio::test]
async fn built_shared_spends_that_break_a_condition_are_rejected() {
    use zcash_primitives::transaction::v7::SharedPqError;

    let _init_guard = zakura_test::init();
    let network = network_with_nu9();
    let built = &BUILT_3.transaction;

    let mut legacy_input = built.clone();
    let Transaction::V7 { inputs, .. } = &mut legacy_input else {
        unreachable!("the builder builds v7 transactions")
    };
    inputs.push(Input::PrevOut {
        outpoint: LEGACY_OUTPOINT,
        unlock_script: Script::new(&[0x51]),
        sequence: 0,
    });

    let mut unequal_sequences = built.clone();
    v7_fields_mut(&mut unequal_sequences).pq_inputs[1].sequence ^= 1;

    let mut later_script = built.clone();
    let first_script = built.pq_inputs()[0].unlock_script.clone();
    v7_fields_mut(&mut later_script).pq_inputs[2].unlock_script = first_script;

    let mut empty_first = built.clone();
    v7_fields_mut(&mut empty_first).pq_inputs[0].unlock_script = Script::new(&[]);

    for (case, transaction, error) in [
        ("a legacy input", legacy_input, SharedPqError::LegacyInputs),
        (
            "unequal sequence numbers",
            unequal_sequences,
            SharedPqError::SequenceMismatch(1),
        ),
        (
            "a nonempty later script",
            later_script,
            SharedPqError::LaterScriptNotEmpty(2),
        ),
        (
            "an empty first script",
            empty_first,
            SharedPqError::EmptyFirstScript,
        ),
    ] {
        assert_eq!(
            verify_without_lookups(&transaction, &network, NU9_ACTIVATION).await,
            Err(shared_rejection(error)),
            "{case}"
        );
    }
}

/// The builder refuses a legacy input beside shared PQ inputs, and coins locked to
/// different keys.
#[test]
fn the_builder_refuses_a_legacy_input_or_different_locks() {
    use zcash_primitives::transaction::v7::SharedPqError;
    use zcash_protocol::value::Zatoshis;

    let _init_guard = zakura_test::init();
    let mut legacy = shared_builder_without_sharing();
    let key = secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).unwrap();
    let mut signing_set = zcash_transparent::builder::TransparentSigningSet::new();
    let pubkey = signing_set.add_key(key);
    let script: zcash_transparent::address::Script =
        zcash_transparent::address::TransparentAddress::from_pubkey(&pubkey)
            .script()
            .into();
    legacy
        .add_transparent_p2pkh_input(
            pubkey,
            zcash_transparent::bundle::OutPoint::new([1; 32], 0),
            zcash_transparent::bundle::TxOut::new(Zatoshis::const_from_u64(100_000), script),
        )
        .unwrap();
    assert_eq!(
        legacy.share_pq_authorization(),
        Err(SharedPqError::LegacyInputs)
    );

    let other = SigningKey::from_seed(crypto::KeyMode::Regular, &[8; crypto::SEED_BYTES]);
    let other_commitment = *output::PqOutput::committing_to(
        PARAMETERS,
        &single_key::body(PARAMETERS, &other.public_key()).unwrap(),
    )
    .unwrap()
    .commitment();
    let mut different_locks = shared_builder_without_sharing();
    different_locks
        .add_transparent_pq_input_external::<std::convert::Infallible>(
            &other.public_key(),
            common_outpoint(2),
            zcash_primitives::transaction::v7::PqTxOut::new(
                Zatoshis::const_from_u64(SHARED_COIN_VALUE),
                PARAMETERS,
                other_commitment,
            ),
        )
        .unwrap();
    assert_eq!(
        different_locks.share_pq_authorization(),
        Err(SharedPqError::CoinMismatch(2))
    );
}

/// A builder with two single-signer PQ inputs that has not asked them to share.
fn shared_builder_without_sharing(
) -> zcash_primitives::transaction::builder::Builder<Network, ()> {
    use zcash_primitives::transaction::builder::{BuildConfig, Builder, BundlePadding};

    let mut builder = Builder::new(
        network_with_nu9(),
        NU9_ACTIVATION.0.into(),
        BuildConfig::Standard {
            sapling_anchor: None,
            orchard_anchor: None,
            ironwood_anchor: None,
            orchard_padding: BundlePadding::DEFAULT,
            ironwood_padding: BundlePadding::DEFAULT,
        },
    );
    for index in 0..2 {
        builder
            .add_transparent_pq_input_external::<std::convert::Infallible>(
                &KEY.public_key(),
                common_outpoint(index),
                zcash_primitives::transaction::v7::PqTxOut::new(
                    zcash_protocol::value::Zatoshis::const_from_u64(SHARED_COIN_VALUE),
                    PARAMETERS,
                    single_signer_commitment(),
                ),
            )
            .unwrap();
    }
    builder
}

/// Every coin must have the first coin's commitment. A built spend whose last coin is
/// locked to another script fails its one script check.
#[tokio::test]
async fn coins_with_different_commitments_fail_the_shared_spend() {
    use zcash_primitives::transaction::v7::SharedPqError;

    let _init_guard = zakura_test::init();
    let mut coins = BUILT_3.coins.clone();
    coins[2] = coin_locked_to(&Code(vec![0x51, 0x51, 0x75]));

    assert_eq!(
        verify_transaction(
            &BUILT_3.transaction,
            utxos_of(&coins),
            &network_with_nu9(),
            NU9_ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await,
        Err(shared_script_rejection(SharedPqError::CoinMismatch(2)))
    );
}

/// A shared script must run at least one signature check with a nonempty signature. A
/// script that succeeds without one is rejected.
#[tokio::test]
async fn a_shared_script_that_runs_no_signature_check_is_rejected() {
    use zcash_primitives::transaction::v7::SharedPqError;

    let _init_guard = zakura_test::init();
    // `OP_1 OP_1 OP_DROP` leaves true on the stack without checking anything.
    let spend = SharedSpend::locked_to(NetworkUpgrade::Nu9, 3, &Code(vec![0x51, 0x51, 0x75]));

    assert_eq!(
        verify_transaction(
            &spend.transaction,
            spend.utxos(),
            &network_with_nu9(),
            NU9_ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await,
        Err(shared_script_rejection(SharedPqError::NoSignatureCheck))
    );
}

/// The same effects authorized input by input verify too, with one script check per input,
/// and keep the shared form's transaction identifier. The first input's individual
/// signature does not authorize the shared form: the verifier checks the shared digest
/// only and does not retry the input as individually authorized.
#[tokio::test]
async fn an_individual_signature_does_not_authorize_the_shared_form() {
    let _init_guard = zakura_test::init();
    let network = network_with_nu9();
    let shared = &*BUILT_3;
    let individual = signed_individually(shared);
    assert_eq!(individual.hash(), shared.transaction.hash());
    assert_ne!(individual.auth_digest(), shared.transaction.auth_digest());

    let (result, jobs) = rayon_jobs(|| {
        verify_transaction(
            &individual,
            shared.utxos(),
            &network,
            NU9_ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
    });
    result.expect("the individually signed form is valid");
    assert_eq!(jobs, [1, 3, 1]);

    let mut mixed = shared.transaction.clone();
    v7_fields_mut(&mut mixed).pq_inputs[0].unlock_script =
        individual.pq_inputs()[0].unlock_script.clone();
    let result = verify_transaction(
        &mixed,
        shared.utxos(),
        &network,
        NU9_ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await;
    assert_eq!(result, Err(failed_pq_signature()));
}

/// The relay policy accepts empty later scripts in a shared spend. In the same spend
/// authorized input by input, an empty script reveals no committed script, which makes
/// the input invalid, not just non-standard.
#[test]
fn empty_later_scripts_pass_relay_checks_only_when_shared() {
    let _init_guard = zakura_test::init();
    let shared = &*BUILT_3;
    assert_eq!(
        check::mempool_standard_pq_inputs(&shared.transaction, &shared.coins),
        Ok(())
    );

    let mut individual = shared.transaction.clone();
    v7_fields_mut(&mut individual).pq_sighash_variant = transparent::PqSighashVariant::Individual;
    assert_eq!(
        check::mempool_standard_pq_inputs(&individual, &shared.coins),
        Err(pq_script_rejection(zcash_script::pq::Error::MissingBody))
    );
}

/// The builder and the node count the same ZIP 317 actions for a shared spend: the
/// builder's fee is the ZIP's 5,000 zatoshis for each action the node counts. The PQ
/// inputs occupy the ZIP's figures: 7,989 bytes for 3 inputs, 8,290 bytes or 11 actions
/// for 10, and 29,876 bytes or 38 actions for 512.
#[test]
fn built_shared_spends_match_the_zip_317_figures() {
    const ZIP_317_MARGINAL_FEE: i64 = 5_000;

    let _init_guard = zakura_test::init();
    for (built, bytes, actions) in [
        (&*BUILT_3, 7_989, None),
        (&*BUILT_10, 8_290, Some(11)),
        (&*BUILT_512, 29_876, Some(38)),
    ] {
        let transaction = &built.transaction;
        let count = built.coins.len();
        assert_eq!(pq_input_bytes(transaction), bytes, "{count} inputs");
        let counted = zip317::conventional_actions(transaction);
        if let Some(actions) = actions {
            assert_eq!(counted, actions, "{count} inputs");
        }
        let stated_fee = transaction
            .v7_fields()
            .expect("the builder builds v7 transactions")
            .value_deltas
            .fee;
        assert_eq!(
            -i64::from(stated_fee),
            ZIP_317_MARGINAL_FEE * i64::from(counted),
            "{count} inputs"
        );
    }
}

/// A shared spend can pay an Ironwood output. The Ironwood signatures sign their own
/// per-signature digests as in any v7 transaction, while the one PQ signature signs the
/// shared digest, and the spend verifies.
///
/// Runs on the shared runtime because verifying the Ironwood proof can be what first starts
/// the global Halo2 verifier's batch worker. A per-test runtime would cancel that worker
/// when the test ends, and every later test that verifies a Halo2 proof would fail.
#[test]
fn a_shared_spend_with_an_ironwood_output_verifies() {
    let _init_guard = zakura_test::init();
    let built = built_shared_spend(2, true);
    assert_eq!(built.signatures, 1);
    assert!(built.transaction.has_ironwood_shielded_data());

    let response = zakura_test::MULTI_THREADED_RUNTIME
        .block_on(verify_transaction(
            &built.transaction,
            built.utxos(),
            &network_with_nu9(),
            NU9_ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        ))
        .expect("a shared spend that pays an Ironwood output is valid");
    assert_eq!(response.sigops(), 1);
}

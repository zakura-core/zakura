// Post-quantum (PQ) inputs that share one authorization, through the node's transaction
// verifier. Included after `pq.rs` in the same module, whose helpers it uses.

/// The height at which [`network_with_nu9`] activates NU9.
const NU9_ACTIVATION: Height = Height(12);

/// The fee every shared spend in these tests pays.
const SHARED_FEE: u64 = 50_000;

/// The value of each coin a shared spend spends.
const SHARED_COIN_VALUE: u64 = 100_000;

/// A Regtest chain that activates NU8 at [`ACTIVATION`] and NU9 at [`NU9_ACTIVATION`].
fn network_with_nu9() -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(ACTIVATION.0),
            nu9: Some(NU9_ACTIVATION.0),
            ..Default::default()
        },
        ..Default::default()
    })
}

/// A coin worth [`SHARED_COIN_VALUE`] locked to `body`.
fn coin_locked_to(body: &Code) -> PqOutput {
    PqOutput {
        value: SHARED_COIN_VALUE.try_into().unwrap(),
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment: *output::PqOutput::committing_to(PARAMETERS, body)
                .unwrap()
                .commitment(),
        },
    }
}

/// A v7 transaction whose PQ inputs share one authorization: no legacy inputs, equal
/// sequence numbers, the first input carrying the script and every later input an empty
/// one. It pays one PQ output and leaves [`SHARED_FEE`].
struct SharedSpend {
    transaction: Transaction,
    coins: Vec<PqOutput>,
}

impl SharedSpend {
    /// A shared spend of `inputs` single-signer coins in `network_upgrade`, whose first
    /// script reveals the committed script without a signature.
    fn unsigned(network_upgrade: NetworkUpgrade, inputs: usize) -> Self {
        Self::locked_to(network_upgrade, inputs, &single_signer())
    }

    /// A shared spend of `inputs` coins locked to `body` in `network_upgrade`, whose first
    /// script reveals `body` alone.
    fn locked_to(network_upgrade: NetworkUpgrade, inputs: usize, body: &Code) -> Self {
        let coins = vec![coin_locked_to(body); inputs];
        let total = SHARED_COIN_VALUE * u64::try_from(inputs).unwrap();
        let fee = i64::try_from(SHARED_FEE).unwrap();
        let mut pq_inputs: Vec<PqInput> = (0..inputs)
            .map(|index| PqInput {
                outpoint: shared_outpoint(index),
                sequence: 0,
                unlock_script: Script::new(&[]),
            })
            .collect();
        pq_inputs[0].unlock_script = Script::new(&push(&body.0));
        let transaction = Transaction::V7 {
            network_upgrade,
            inputs: Vec::new(),
            outputs: Vec::new(),
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: fee.try_into().unwrap(),
                    fee: (-fee).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs,
                pq_sighash_variant: transparent::PqSighashVariant::Shared,
                pq_outputs: vec![pq_coin(total - SHARED_FEE)],
            }),
        };
        Self { transaction, coins }
    }

    /// A shared spend of `inputs` single-signer coins under NU9, signed once with the
    /// shared digest.
    fn signed(inputs: usize) -> Self {
        let mut spend = Self::unsigned(NetworkUpgrade::Nu9, inputs);
        spend.sign();
        spend
    }

    /// Signs the shared digest, which every input's signature digest is, and installs the
    /// signature and the committed script in the first input.
    fn sign(&mut self) {
        let digest = self
            .transaction
            .v7_pq_input_sighash(&[], &self.coins, HashType::ALL, 0)
            .expect("the spent coins match the inputs");
        let signature = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
        let mut script = push(&signature);
        script.extend(push(&single_signer().0));
        self.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
        self.round_trip();
    }

    /// Exercises the node's transaction reader on the installed authorization.
    fn round_trip(&mut self) {
        self.transaction = self
            .transaction
            .zcash_serialize_to_vec()
            .unwrap()
            .as_slice()
            .zcash_deserialize_into::<Transaction>()
            .unwrap();
    }

    fn fields_mut(&mut self) -> &mut V7Fields {
        v7_fields_mut(&mut self.transaction)
    }

    /// The coins the state holds for this spend's outpoints.
    fn utxos(&self) -> HashMap<OutPoint, Utxo> {
        utxos_of(&self.coins)
    }

    fn cached(&self) -> CachedFfiTransaction {
        CachedFfiTransaction::new_for_network(
            Arc::new(self.transaction.clone()),
            Arc::new(Vec::new()),
            Arc::new(self.coins.clone()),
            &network_with_nu9(),
            NU9_ACTIVATION,
        )
        .unwrap()
    }
}

/// A block verification of `transaction` that has no coins to look up, so any state
/// lookup fails the request.
async fn verify_without_lookups(
    transaction: &Transaction,
    network: &Network,
    height: Height,
) -> Result<Response, TransactionError> {
    verify_transaction(
        transaction,
        HashMap::new(),
        network,
        height,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
}

/// Three inputs signed once verify in a block and in the mempool. The verifier runs one
/// script check for the whole spend, where three individually signed inputs take three,
/// and the spend counts one signature operation.
#[tokio::test]
async fn three_inputs_signed_once_verify_with_one_script_check() {
    let _init_guard = zakura_test::init();
    let spend = SharedSpend::signed(3);
    let network = network_with_nu9();

    // Sighash preparation, the one script check, then sigop counting.
    let (block, block_jobs) = rayon_jobs(|| {
        verify_transaction(
            &spend.transaction,
            spend.utxos(),
            &network,
            NU9_ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
    });
    let block = block.expect("a shared spend signed once is valid under NU9");
    assert_eq!(block_jobs, [1, 1, 1]);
    assert_eq!(block.sigops(), 1);
    let Response::Block { miner_fee, .. } = block else {
        panic!("block requests get block responses")
    };
    assert_eq!(miner_fee, Some(SHARED_FEE.try_into().unwrap()));

    // Mempool prechecks, sighash preparation, then the one script check.
    let (mempool, mempool_jobs) = rayon_jobs(|| {
        verify_mempool_with(&spend.transaction, spend.utxos(), &network, NU9_ACTIVATION)
    });
    let Response::Mempool { transaction, .. } =
        mempool.expect("a shared spend signed once is standard")
    else {
        panic!("mempool requests get mempool responses")
    };
    assert_eq!(mempool_jobs, [1, 1, 1]);
    assert_eq!(transaction.p2sh_sigop_count, 1);
}

/// Every input of a shared spend checks the first input's script against its own coin, so
/// a later coin locked to another script fails the spend.
#[test]
fn a_later_coin_with_another_lock_fails_the_shared_spend() {
    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::signed(3);
    let other = SigningKey::from_seed(crypto::KeyMode::Regular, &[8; crypto::SEED_BYTES]);
    spend.coins[2] = coin_locked_to(&single_key::body(PARAMETERS, &other.public_key()).unwrap());

    let expected = zcash_primitives::transaction::pq::PqInputError::SharedAuthorization(
        zcash_primitives::transaction::v7::SharedPqError::CoinMismatch(2),
    );
    assert_eq!(
        spend.cached().is_valid_pq(0),
        Err(zakura_script::Error::Pq(expected.to_string()))
    );
}

/// Shared authorization is an NU9 rule: before NU9 the verifier rejects it before it looks
/// up any coin.
#[tokio::test]
async fn a_shared_spend_before_nu9_is_rejected_before_any_lookup() {
    let _init_guard = zakura_test::init();
    let spend = SharedSpend::unsigned(NetworkUpgrade::Nu8, 3);

    assert_eq!(
        verify_without_lookups(&spend.transaction, &network(Some(ACTIVATION)), ACTIVATION).await,
        Err(TransactionError::V7SharedPqAuthorizationNotActive)
    );
}

/// A shared spend that breaks a condition the transaction decides by itself fails with
/// the shared authorization error, before any coin is looked up.
#[tokio::test]
async fn a_malformed_shared_spend_is_rejected_before_any_lookup() {
    let _init_guard = zakura_test::init();
    let network = network_with_nu9();

    let one_input = SharedSpend::unsigned(NetworkUpgrade::Nu9, 1);
    let mut unequal_sequences = SharedSpend::unsigned(NetworkUpgrade::Nu9, 3);
    unequal_sequences.fields_mut().pq_inputs[2].sequence = 1;
    let mut empty_first_script = SharedSpend::unsigned(NetworkUpgrade::Nu9, 3);
    empty_first_script.fields_mut().pq_inputs[0].unlock_script = Script::new(&[]);
    let mut later_script = SharedSpend::unsigned(NetworkUpgrade::Nu9, 3);
    later_script.fields_mut().pq_inputs[1].unlock_script = Script::new(&[0x00]);

    for (case, spend) in [
        ("a single input", one_input),
        ("unequal sequence numbers", unequal_sequences),
        ("an empty first script", empty_first_script),
        ("a later script holding OP_0", later_script),
    ] {
        let result = verify_without_lookups(&spend.transaction, &network, NU9_ACTIVATION).await;
        assert!(
            matches!(result, Err(TransactionError::V7SharedPqAuthorization(_))),
            "{case}: {result:?}"
        );
    }
}

/// Only the first input's script counts signature operations and is checked for
/// standardness; every later input's empty script counts nothing and is standard.
#[test]
fn only_the_first_shared_input_counts_signature_operations() {
    let _init_guard = zakura_test::init();
    let spend = SharedSpend::signed(3);
    assert_eq!(zakura_script::pq_sigop_count(&spend.transaction, &spend.coins), 1);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &spend.coins),
        Ok(())
    );
}

/// The ZIP's five inputs under a 2-of-3 policy: keys 1 and 3 sign, the 128-byte body has
/// three checking opcodes, and the 15,761-byte first script's budget of two caps its count
/// at two signature operations for the whole spend.
#[test]
fn the_two_of_three_example_counts_two_signature_operations() {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD};

    let _init_guard = zakura_test::init();
    let keys: Vec<SigningKey> = [7, 8, 9]
        .map(|seed| SigningKey::from_seed(crypto::KeyMode::Regular, &[seed; crypto::SEED_BYTES]))
        .into();
    let mut body = push(&keys[0].public_key());
    body.push(OP_CHECKPQSIG);
    body.extend(push(&keys[1].public_key()));
    body.push(OP_CHECKPQSIGADD);
    body.extend(push(&keys[2].public_key()));
    body.push(OP_CHECKPQSIGADD);
    body.extend([0x52, 0x9c]);
    assert_eq!(body.len(), 128);
    let body = Code(body);

    // Signature-sized arguments pay for the checks; counting does not verify them.
    let signature = vec![0x01; PARAMETERS.signature_bytes()];
    let mut script = push(&signature);
    script.push(0x00);
    script.extend(push(&signature));
    script.extend(push(&body.0));
    assert_eq!(script.len(), 15_761);

    let mut spend = SharedSpend::unsigned(NetworkUpgrade::Nu9, 5);
    spend.coins = vec![coin_locked_to(&body); 5];
    spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
    assert_eq!(zakura_script::pq_sigop_count(&spend.transaction, &spend.coins), 2);
}

impl SharedSpend {
    /// Gives coin `index` the value `value`, and moves the difference to the PQ output so
    /// that the transaction still balances. Sign afterwards.
    fn set_coin_value(&mut self, index: usize, value: u64) {
        let old = u64::from(self.coins[index].value);
        self.coins[index].value = value.try_into().unwrap();
        let output = &mut self.fields_mut().pq_outputs[0];
        let paid = u64::from(output.value) + value - old;
        output.value = paid.try_into().unwrap();
    }

    /// The shared digest, which every input's signature digest is.
    fn shared_digest(&self) -> [u8; 32] {
        self.transaction
            .v7_pq_input_sighash(&[], &self.coins, HashType::ALL, 0)
            .expect("the spent coins match the inputs")
            .0
    }

    /// Installs `script` as the first input's script.
    fn set_first_script(&mut self, script: Vec<u8>) {
        self.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
        self.round_trip();
    }
}

/// Verifies `transaction` in a block at `height` on [`network_with_nu9`], spending `coins`.
async fn verify_block_at(
    transaction: &Transaction,
    coins: HashMap<OutPoint, Utxo>,
    height: Height,
) -> Result<Response, TransactionError> {
    verify_transaction(
        transaction,
        coins,
        &network_with_nu9(),
        height,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
}

/// A shared spend whose first script fails is rejected: with one byte of the first
/// signature flipped, the signature does not verify in a block or in the mempool.
#[tokio::test]
async fn a_corrupted_shared_signature_is_rejected() {
    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::signed(3);
    let mut script = spend.transaction.pq_inputs()[0]
        .unlock_script
        .as_raw_bytes()
        .to_vec();
    // The signature push starts with three bytes of opcode and length.
    script[10] ^= 1;
    spend.set_first_script(script);

    for result in [
        verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION).await,
        verify_mempool_with(
            &spend.transaction,
            spend.utxos(),
            &network_with_nu9(),
            NU9_ACTIVATION,
        )
        .await,
    ] {
        assert_eq!(result, Err(failed_pq_signature()));
    }
}

/// A shared first script that runs no signature check fails, while the same coins spent
/// input by input, each revealing that script, are valid and count no signature
/// operations.
#[tokio::test]
async fn coins_that_need_no_signature_can_be_spent_only_individually() {
    use zcash_primitives::transaction::{pq::PqInputError, v7::SharedPqError};

    let _init_guard = zakura_test::init();
    // `OP_1 OP_1 OP_DROP` leaves true on the stack without checking anything.
    let body = Code(vec![0x51, 0x51, 0x75]);
    let shared = SharedSpend::locked_to(NetworkUpgrade::Nu9, 3, &body);
    assert_eq!(
        verify_block_at(&shared.transaction, shared.utxos(), NU9_ACTIVATION).await,
        Err(TransactionError::Script(zakura_script::Error::Pq(
            PqInputError::SharedAuthorization(SharedPqError::NoSignatureCheck).to_string()
        )))
    );

    let mut individual = SharedSpend::locked_to(NetworkUpgrade::Nu9, 3, &body);
    individual.fields_mut().pq_sighash_variant = transparent::PqSighashVariant::Individual;
    for input in &mut individual.fields_mut().pq_inputs {
        input.unlock_script = Script::new(&push(&body.0));
    }
    individual.round_trip();
    let response = verify_block_at(&individual.transaction, individual.utxos(), NU9_ACTIVATION)
        .await
        .expect("each input reveals its committed script");
    assert_eq!(response.sigops(), 0);
}

/// A transaction commits to its branch: the NU9 branch one block before NU9 and the NU8
/// branch at NU9 are the wrong branch, and a shared spend under the NU8 branch before NU9
/// is shared authorization before NU9. Blocks and the mempool agree.
#[tokio::test]
async fn shared_spends_need_the_nu9_branch_and_an_nu9_height() {
    let _init_guard = zakura_test::init();
    let before_nu9 = Height(NU9_ACTIVATION.0 - 1);
    let nu9_branch = SharedSpend::signed(3);
    let nu8_branch = SharedSpend::unsigned(NetworkUpgrade::Nu8, 3);

    for (case, spend, height, expected) in [
        (
            "the NU9 branch before NU9",
            &nu9_branch,
            before_nu9,
            TransactionError::WrongConsensusBranchId,
        ),
        (
            "the NU8 branch at NU9",
            &nu8_branch,
            NU9_ACTIVATION,
            TransactionError::WrongConsensusBranchId,
        ),
        (
            "the NU8 branch before NU9",
            &nu8_branch,
            before_nu9,
            TransactionError::V7SharedPqAuthorizationNotActive,
        ),
    ] {
        assert_eq!(
            verify_without_lookups(&spend.transaction, &network_with_nu9(), height).await,
            Err(expected.clone()),
            "block: {case}"
        );
        assert_eq!(
            verify_mempool_with(&spend.transaction, spend.utxos(), &network_with_nu9(), height)
                .await,
            Err(expected),
            "mempool: {case}"
        );
    }
}

/// Two inputs of a shared spend cannot spend one outpoint.
#[tokio::test]
async fn a_shared_spend_cannot_spend_one_outpoint_twice() {
    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::signed(3);
    spend.fields_mut().pq_inputs[2].outpoint = shared_outpoint(0);
    spend.round_trip();

    let result = verify_without_lookups(&spend.transaction, &network_with_nu9(), NU9_ACTIVATION)
        .await;
    assert!(
        matches!(result, Err(TransactionError::DuplicateTransparentSpend(_))),
        "{result:?}"
    );
}

/// A later input of a shared spend must spend a PQ coin, like the first.
#[tokio::test]
async fn a_later_shared_input_cannot_spend_a_legacy_coin() {
    let _init_guard = zakura_test::init();
    let spend = SharedSpend::signed(3);
    let mut coins = spend.utxos();
    coins.insert(
        shared_outpoint(2),
        Utxo::new(
            Output {
                value: SHARED_COIN_VALUE.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            },
            Height(1),
            false,
        ),
    );

    assert_eq!(
        verify_block_at(&spend.transaction, coins, NU9_ACTIVATION).await,
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 2 }),
    );
}

/// Shared coins may hold different values. The shared digest commits to each coin's
/// value in input order, so swapping the values of two later coins breaks the signature.
#[tokio::test]
async fn shared_coins_may_differ_in_value_but_not_in_order() {
    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::unsigned(NetworkUpgrade::Nu9, 3);
    spend.set_coin_value(1, 150_000);
    spend.set_coin_value(2, 120_000);
    spend.sign();
    verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION)
        .await
        .expect("shared coins may differ in value");

    let mut swapped = spend.coins.clone();
    swapped.swap(1, 2);
    let mut coins = spend.utxos();
    for (index, coin) in swapped.iter().enumerate() {
        coins.insert(shared_outpoint(index), Utxo::new_pq(*coin, Height(1), false));
    }
    assert_eq!(
        verify_block_at(&spend.transaction, coins, NU9_ACTIVATION).await,
        Err(failed_pq_signature())
    );
}

/// In a spend authorized input by input, an empty later script reveals no committed
/// script, so the mempool rejects it as invalid.
#[tokio::test]
async fn empty_later_scripts_are_invalid_in_an_individual_spend() {
    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::signed(3);
    spend.fields_mut().pq_sighash_variant = transparent::PqSighashVariant::Individual;
    spend.round_trip();

    let result = verify_mempool_with(
        &spend.transaction,
        spend.utxos(),
        &network_with_nu9(),
        NU9_ACTIVATION,
    )
    .await;
    assert_eq!(
        result,
        Err(pq_script_rejection(zcash_script::pq::Error::MissingBody))
    );
}

/// Reject different locks during payment preparation, before checking the proof.
/// The mempool ignores upgrade mismatches but penalizes invalid payments.
#[tokio::test]
async fn shared_payment_with_different_locks_is_an_invalid_payment() {
    use super::super::recovery_activation::{nu9_regtest, ACTIVATION};
    use zakura_chain::transaction::arbitrary::with_coins_of;

    let _init_guard = zakura_test::init();
    let network = nu9_regtest(Some(ACTIVATION));
    let mut spend = SharedSpend::signed(2);
    let payment =
        include_bytes!("../../../../zakura-chain/src/transaction/v7/tests/payment-2x2.bin");
    let bytes = with_coins_of(
        payment,
        &spend.transaction,
        i64::try_from(SHARED_FEE).unwrap(),
    );
    spend.transaction = bytes.zcash_deserialize_into().unwrap();
    assert!(spend.cached().prepared_payment().is_some());

    spend.coins[1] = coin_locked_to(&Code(vec![0x51, 0x51, 0x75]));
    assert_eq!(
        verify_mempool_with(&spend.transaction, spend.utxos(), &network, ACTIVATION).await,
        Err(TransactionError::InvalidRecoveryPayment)
    );
    assert_eq!(
        verify_transaction(
            &spend.transaction,
            spend.utxos(),
            &network,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await,
        Err(TransactionError::InvalidRecoveryPayment)
    );
}

/// A later coin locked to another script fails the shared spend through the verifier,
/// in a block and in the mempool.
#[tokio::test]
async fn a_later_coin_with_another_lock_fails_the_verifier() {
    use zcash_primitives::transaction::{pq::PqInputError, v7::SharedPqError};

    let _init_guard = zakura_test::init();
    let mut spend = SharedSpend::signed(3);
    spend.coins[2] = coin_locked_to(&Code(vec![0x51, 0x51, 0x75]));
    let expected = Err(TransactionError::Script(zakura_script::Error::Pq(
        PqInputError::SharedAuthorization(SharedPqError::CoinMismatch(2)).to_string(),
    )));

    assert_eq!(
        verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION).await,
        expected
    );
    assert_eq!(
        verify_mempool_with(
            &spend.transaction,
            spend.utxos(),
            &network_with_nu9(),
            NU9_ACTIVATION
        )
        .await,
        expected
    );
}

/// The threshold body `<K1> CHECKPQSIG <K2> CHECKPQSIGADD ... <m> NUMEQUAL` over `keys`.
fn threshold_body(keys: &[SigningKey], required: u8) -> Code {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD};

    let mut body = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        body.extend(push(&key.public_key()));
        body.push(if index == 0 {
            OP_CHECKPQSIG
        } else {
            OP_CHECKPQSIGADD
        });
    }
    // `OP_m OP_NUMEQUAL`.
    body.extend([0x50 + required, 0x9c]);
    Code(body)
}

/// Real threshold spends that share one authorization: keys 1 and 3 of a 2-of-3 and key 1
/// of a 1-of-2 sign the shared digest once. Each spend verifies in a block and in the
/// mempool, and counts its first script's signature operations: two and one.
#[tokio::test]
async fn threshold_shared_spends_verify_and_count_their_first_script() {
    let _init_guard = zakura_test::init();
    let keys: Vec<SigningKey> = [7, 8, 9]
        .map(|seed| SigningKey::from_seed(crypto::KeyMode::Regular, &[seed; crypto::SEED_BYTES]))
        .into();
    let network = network_with_nu9();

    // Stack arguments are pushed in reverse key order; `OP_0` abstains.
    for (case, keys, required, signers, sigops) in [
        ("2-of-3", &keys[..], 2, &[true, false, true][..], 2),
        ("1-of-2", &keys[..2], 1, &[true, false][..], 1),
    ] {
        let body = threshold_body(keys, required);
        let mut spend = SharedSpend::locked_to(NetworkUpgrade::Nu9, 5, &body);
        let digest = spend.shared_digest();
        let mut script = Vec::new();
        for (key, signs) in keys.iter().zip(signers).rev() {
            if *signs {
                script.extend(push(&key.sign(&digest, output::SIGNING_CONTEXT).unwrap()));
            } else {
                script.push(0x00);
            }
        }
        script.extend(push(&body.0));
        spend.set_first_script(script);

        let block = verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION)
            .await
            .unwrap_or_else(|error| panic!("{case}: {error:?}"));
        assert_eq!(block.sigops(), sigops, "{case}");
        verify_mempool_with(&spend.transaction, spend.utxos(), &network, NU9_ACTIVATION)
            .await
            .unwrap_or_else(|error| panic!("{case} in the mempool: {error:?}"));
    }
}

impl SharedSpend {
    /// Makes the spend leave `fee`, paying the rest to its PQ output. Sign afterwards.
    fn set_fee(&mut self, fee: u64) {
        let total: u64 = self.coins.iter().map(|coin| u64::from(coin.value)).sum();
        let fields = self.fields_mut();
        let fee = i64::try_from(fee).unwrap();
        fields.value_deltas.transparent = fee.try_into().unwrap();
        fields.value_deltas.fee = (-fee).try_into().unwrap();
        fields.pq_outputs[0].value = (total - u64::try_from(fee).unwrap()).try_into().unwrap();
    }
}

/// Ten shared inputs and one output cost seven actions after consolidation. Pricing
/// every byte at the scripted PQ weight would only charge six. The mempool requires
/// all seven actions to be paid, while blocks accept either fee.
#[tokio::test]
async fn shared_spends_pay_for_later_inputs_at_the_legacy_weight() {
    let _init_guard = zakura_test::init();
    let marginal_fee = zakura_chain::transaction::zip317::MARGINAL_FEE;
    for actions in [7, 6] {
        let mut spend = SharedSpend::unsigned(NetworkUpgrade::Nu9, 10);
        spend.set_fee(actions * marginal_fee);
        spend.sign();
        verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION)
            .await
            .expect("blocks do not check the conventional fee");

        let result = verify_mempool_with(
            &spend.transaction,
            spend.utxos(),
            &network_with_nu9(),
            NU9_ACTIVATION,
        )
        .await;
        if actions == 7 {
            let Ok(Response::Mempool { transaction, .. }) = result else {
                panic!("the mempool admits a spend paying its conventional fee: {result:?}");
            };
            assert_eq!(transaction.conventional_actions, 7);
            assert_eq!(transaction.unpaid_actions, 0);
        } else {
            assert_eq!(
                result,
                Err(TransactionError::Zip317(zip317::Error::UnpaidActions))
            );
        }
    }
}

/// A shared spend signed over a digest that still hashes the digests of the empty legacy
/// amount and script lists (S.3, S.4 or both) fails its signature check. The 67-byte
/// preimage the ZIP defines, rebuilt here from its fields, gives the digest the node checks.
#[tokio::test]
async fn a_shared_signature_over_the_legacy_input_digests_is_rejected() {
    let _init_guard = zakura_test::init();
    let blake2b = |personal: &[u8; 16], data: &[u8]| -> [u8; 32] {
        blake2b_simd::Params::new()
            .hash_length(32)
            .personal(personal)
            .hash(data)
            .as_bytes()
            .try_into()
            .expect("the hash is 32 bytes long")
    };
    let mut spend = SharedSpend::unsigned(NetworkUpgrade::Nu9, 3);
    let s2 = spend.transaction.hash().0;
    let coins: Vec<u8> = spend
        .coins
        .iter()
        .flat_map(|coin| {
            // The coin's value, format, scheme and commitment, as ZIP 248 encodes it.
            let mut bytes = u64::from(coin.value).to_le_bytes().to_vec();
            bytes.extend([coin.lock.parameters.format(), coin.lock.parameters.scheme()]);
            bytes.extend(coin.lock.commitment);
            bytes
        })
        .collect();
    let s4b = blake2b(b"ZTxPqSpentOutHsh", &coins);
    let digest_with = |legacy: &[[u8; 32]]| {
        // S.1, S.2, any legacy input digests, S.4b, then S.5 and S.6.
        let mut preimage = vec![0x01];
        preimage.extend(s2);
        for digest in legacy {
            preimage.extend(digest);
        }
        preimage.extend(s4b);
        preimage.extend([0x00, 0x00]);
        blake2b(b"ZcashSigHash_v7_", &preimage)
    };
    assert_eq!(digest_with(&[]), spend.shared_digest());

    let s3 = blake2b(b"ZTxTrAmountsHash", &[]);
    let s4 = blake2b(b"ZTxTrScriptsHash", &[]);
    for legacy in [&[s3, s4][..], &[s3], &[s4]] {
        let signature = KEY
            .sign(&digest_with(legacy), output::SIGNING_CONTEXT)
            .unwrap();
        let mut script = push(&signature);
        script.extend(push(&single_signer().0));
        spend.set_first_script(script);
        assert_eq!(
            verify_block_at(&spend.transaction, spend.utxos(), NU9_ACTIVATION).await,
            Err(failed_pq_signature()),
            "{} legacy input digests",
            legacy.len()
        );
    }
}

/// A later shared input may spend a coin that an earlier transaction of the same block
/// creates, while the first input's coin comes from the chain state.
#[tokio::test]
async fn a_later_shared_coin_may_come_from_earlier_in_the_block() {
    let _init_guard = zakura_test::init();
    let spend = SharedSpend::signed(3);
    let later = shared_outpoint(2);
    let mut chain_coins = spend.utxos();
    let block_coin = chain_coins
        .remove(&later)
        .expect("the spend has a third input");
    let state = service_fn(move |request| {
        let zakura_state::Request::AwaitUtxo(outpoint) = request else {
            panic!("unexpected state request: {request:?}")
        };
        let utxo = chain_coins[&outpoint].clone();
        async move { Ok::<_, BoxError>(zakura_state::Response::Utxo(utxo)) }
    });
    let mempool = service_fn(|_: zakura_node_services::mempool::Request| async {
        Err::<zakura_node_services::mempool::Response, BoxError>(
            "block verification must not query mempool".into(),
        )
    });
    let (sender, receiver) = tokio::sync::oneshot::channel();
    assert!(sender.send(mempool).is_ok());

    let response = Verifier::new(&network_with_nu9(), state, receiver)
        .oneshot(Request::Block {
            transaction_id: spend.transaction.unmined_id(),
            transaction: Arc::new(spend.transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::from([(
                later,
                transparent::OrderedUtxo::from_utxo(block_coin, 0),
            )])),
            known_outpoint_hashes: Arc::default(),
            parent_utxos: Arc::default(),
            height: NU9_ACTIVATION,
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await
        .expect("a coin created earlier in the block is spendable");
    assert_eq!(response.sigops(), 1);
}

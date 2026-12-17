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

/// The previous output of the shared spend's input at `index`.
fn shared_outpoint(index: usize) -> OutPoint {
    OutPoint {
        hash: Hash([0x5a; 32]),
        index: u32::try_from(index).unwrap(),
    }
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
        let Transaction::V7 { v7_fields, .. } = &mut self.transaction else {
            unreachable!("the fixtures are v7")
        };
        v7_fields
    }

    /// The coins the state holds for this spend's outpoints.
    fn utxos(&self) -> HashMap<OutPoint, Utxo> {
        self.coins
            .iter()
            .enumerate()
            .map(|(index, coin)| (shared_outpoint(index), Utxo::new_pq(*coin, Height(1), false)))
            .collect()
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

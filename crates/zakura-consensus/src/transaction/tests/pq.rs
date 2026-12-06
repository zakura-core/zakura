// Post-quantum (PQ) transparent payments in the v7 transparent bundle, through the node's real
// UTXO-bound transaction verifier. Included once per signature scheme; `crypto` and
// `PARAMETERS` name the scheme under test.
use self::crypto::SigningKey;

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

use chrono::{DateTime, Utc};
use tower::{service_fn, ServiceExt};
use zakura_chain::{
    block::Height,
    parameters::{
        testnet::{ConfiguredActivationHeights, RegtestParameters},
        Network, NetworkUpgrade,
    },
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        v7::{BundleKind, V7Fields, ValueDeltas},
        Hash, HashType, LockTime, Transaction,
    },
    transparent::{
        Input, OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters, Script, Utxo,
    },
};
use zakura_script::CachedFfiTransaction;
use zcash_protocol::consensus::NetworkType;
use zcash_script::script::Code;
use zcash_transparent::pq::{output, single_key};

use crate::{
    error::TransactionError,
    transaction::{check, Request, Response, Verifier},
    BoxError,
};

const ACTIVATION: Height = Height(10);

static KEY: LazyLock<SigningKey> =
    LazyLock::new(|| SigningKey::from_seed(crypto::KeyMode::Regular, &[7; crypto::SEED_BYTES]));

/// The context a signature for this scheme is made under on a Regtest chain.
fn context() -> &'static [u8] {
    output::signing_context(NetworkType::Regtest, PARAMETERS)
}

/// A Regtest chain with NU8 active from height 1, so v7 transactions are valid, and PQ
/// inputs and outputs from `activation`.
fn network(activation: Option<Height>) -> Network {
    Network::new_regtest(RegtestParameters {
        pq_activation_height: activation,
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(1),
            ..Default::default()
        },
        ..Default::default()
    })
}

/// Pushes `bytes` with the shortest opcode that can carry them, which PQ inputs must use.
fn push(bytes: &[u8]) -> Vec<u8> {
    let mut result = match bytes.len() {
        length @ 2..=0x4b => vec![u8::try_from(length).unwrap()],
        length @ 0x4c..=0xff => vec![0x4c, u8::try_from(length).unwrap()],
        length => {
            let mut prefix = vec![0x4d];
            prefix.extend_from_slice(&u16::try_from(length).unwrap().to_le_bytes());
            prefix
        }
    };
    result.extend_from_slice(bytes);
    result
}

/// The canonical script for one signer, which is what a wallet writes.
fn single_signer() -> Code {
    single_key::body(PARAMETERS, &KEY.public_key()).unwrap()
}

/// A PQ coin worth `value` locked to one signer.
fn pq_coin(value: u64) -> PqOutput {
    let commitment = *output::PqOutput::committing_to(PARAMETERS, &single_signer())
        .unwrap()
        .commitment();
    PqOutput {
        value: value.try_into().unwrap(),
        lock: PqLock::new(PqParameters::from(PARAMETERS), commitment),
    }
}

const LEGACY_OUTPOINT: OutPoint = OutPoint {
    hash: Hash([7; 32]),
    index: 0,
};
const PQ_OUTPOINT: OutPoint = OutPoint {
    hash: Hash([8; 32]),
    index: 3,
};

/// A v7 transaction that spends a legacy coin and a PQ coin side by side, pays two legacy
/// outputs and one PQ output, and is signed for its PQ input.
#[derive(Clone)]
struct Spend {
    transaction: Transaction,
    legacy_previous: Output,
    pq_previous: PqOutput,
}

impl Spend {
    fn signed() -> Self {
        let mut spend = Self::unsigned();
        let signature = spend.signature(&KEY, context());
        spend.install(&signature);
        spend
    }

    fn unsigned() -> Self {
        let legacy_previous = Output {
            value: 100_000u64.try_into().unwrap(),
            lock_script: Script::new(&[0x51]),
        };
        let pq_previous = pq_coin(100_000);
        let transaction = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: vec![Input::PrevOut {
                outpoint: LEGACY_OUTPOINT,
                unlock_script: Script::new(&[]),
                sequence: 0,
            }],
            outputs: vec![
                Output {
                    value: 85_000u64.try_into().unwrap(),
                    lock_script: Script::new(&[0x51]),
                };
                2
            ],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            // The legacy and PQ inputs spend 200_000 zatoshis, the legacy and PQ outputs
            // pay 180_000, and the fee is the 20_000 left.
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 20_000.try_into().unwrap(),
                    fee: (-20_000).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: PQ_OUTPOINT,
                    sequence: 0,
                    unlock_script: Script::new(&[]),
                }],
                pq_outputs: vec![pq_coin(10_000)],
            }),
        };
        Self {
            transaction,
            legacy_previous,
            pq_previous,
        }
    }

    /// Signs the PQ input's v7 digest as the node computes it.
    fn signature(&self, key: &SigningKey, context: &[u8]) -> Vec<u8> {
        let digest = self
            .transaction
            .v7_pq_input_sighash(
                std::slice::from_ref(&self.legacy_previous),
                std::slice::from_ref(&self.pq_previous),
                HashType::ALL,
                0,
            )
            .unwrap();
        let mut signature = key.sign(&digest.0, context).unwrap();
        signature.push(u8::try_from(HashType::ALL.bits()).unwrap());
        signature
    }

    /// Installs the PQ input's script: the signature, then the committed script.
    fn install(&mut self, signature: &[u8]) {
        let mut script = push(signature);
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

    fn cached(&self, height: Height) -> CachedFfiTransaction {
        CachedFfiTransaction::new_for_network(
            Arc::new(self.transaction.clone()),
            Arc::new(vec![self.legacy_previous.clone()]),
            Arc::new(vec![self.pq_previous]),
            &network(Some(ACTIVATION)),
            height,
        )
        .unwrap()
    }

    /// The coins the state holds for this spend's outpoints.
    fn coins(&self) -> HashMap<OutPoint, Utxo> {
        HashMap::from([
            (
                LEGACY_OUTPOINT,
                Utxo::new(self.legacy_previous.clone(), Height(1), false),
            ),
            (PQ_OUTPOINT, Utxo::new_pq(self.pq_previous, Height(1), false)),
        ])
    }
}

/// Verifies `spend` as part of a block at `height`, resolving its coins from `coins`
/// through the state service.
async fn verify_block_with(
    spend: &Spend,
    coins: HashMap<OutPoint, Utxo>,
    network: &Network,
    height: Height,
    time: DateTime<Utc>,
) -> Result<Response, TransactionError> {
    verify_transaction(&spend.transaction, coins, network, height, time).await
}

/// Verifies `transaction` as part of a block at `height`, resolving its coins from `coins`
/// through the state service.
async fn verify_transaction(
    transaction: &Transaction,
    coins: HashMap<OutPoint, Utxo>,
    network: &Network,
    height: Height,
    time: DateTime<Utc>,
) -> Result<Response, TransactionError> {
    let state = service_fn(move |request| {
        let zakura_state::Request::AwaitUtxo(outpoint) = request else {
            panic!("unexpected state request: {request:?}")
        };
        let utxo = coins[&outpoint].clone();
        async move { Ok::<_, BoxError>(zakura_state::Response::Utxo(utxo)) }
    });
    let mempool = service_fn(|_: zakura_node_services::mempool::Request| async {
        Err::<zakura_node_services::mempool::Response, BoxError>(
            "block verification must not query mempool".into(),
        )
    });
    let (sender, receiver) = tokio::sync::oneshot::channel();
    assert!(sender.send(mempool).is_ok());
    let verifier = Verifier::new(network, state, receiver);
    verifier
        .oneshot(Request::Block {
            transaction_id: transaction.unmined_id(),
            transaction: Arc::new(transaction.clone()).into(),
            known_utxos: Arc::new(HashMap::new()),
            known_outpoint_hashes: Arc::default(),
            parent_utxos: Arc::new(HashMap::new()),
            height,
            time,
        })
        .await
}

async fn verify_block(
    spend: &Spend,
    network: &Network,
    height: Height,
) -> Result<Response, TransactionError> {
    verify_block_with(spend, spend.coins(), network, height, DateTime::<Utc>::MAX_UTC).await
}

#[tokio::test]
async fn a_pq_spend_beside_a_legacy_spend_verifies_once_active() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    let response = verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION)
        .await
        .expect("a signed PQ spend is valid once the bundle is active");
    let Response::Block { miner_fee, .. } = response else {
        panic!("block requests get block responses")
    };
    assert_eq!(miner_fee, Some(20_000u64.try_into().unwrap()));
}

#[tokio::test]
async fn pq_entries_are_rejected_before_activation_and_without_one() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    for (network, height) in [
        (network(Some(ACTIVATION)), Height(ACTIVATION.0 - 1)),
        (network(None), ACTIVATION),
    ] {
        assert_eq!(
            verify_block(&spend, &network, height).await,
            Err(TransactionError::V7PqNotActive),
        );
        // The check runs before any spent coin is looked up, so the state holding none
        // of them makes no difference.
        assert_eq!(
            verify_block_with(&spend, HashMap::new(), &network, height, DateTime::<Utc>::MAX_UTC)
                .await,
            Err(TransactionError::V7PqNotActive),
        );
    }
}

#[tokio::test]
async fn the_mempool_accepts_pq_entries_from_the_activation_height() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    // The verifier looks up spent coins only after the activation check, so a state that
    // fails every lookup shows which side of the check the transaction is on.
    let verify_mempool = |height| {
        let state = service_fn(|_: zakura_state::Request| async {
            Err::<zakura_state::Response, BoxError>("state lookup".into())
        });
        Verifier::new_for_tests(&network(Some(ACTIVATION)), state).oneshot(Request::Mempool {
            transaction: spend.transaction.clone().into(),
            height,
        })
    };

    assert_eq!(
        verify_mempool(Height(ACTIVATION.0 - 1)).await,
        Err(TransactionError::V7PqNotActive),
    );
    assert!(matches!(
        verify_mempool(ACTIVATION).await,
        Err(TransactionError::StateUnavailable(_))
    ));
}

#[test]
fn public_networks_never_activate_pq_entries() {
    for network in [Network::Mainnet, Network::new_default_testnet()] {
        assert!(network.pq_activation_height().is_none());
        assert!(!zakura_script::pq_active(&network, Height(u32::MAX / 2)));
    }
    assert!(zakura_script::pq_active(&network(Some(ACTIVATION)), ACTIVATION));
}

#[tokio::test]
async fn a_signature_for_another_network_or_digest_fails() {
    let _init_guard = zakura_test::init();
    let mut other_network = Spend::unsigned();
    let signature = other_network.signature(
        &KEY,
        output::signing_context(NetworkType::Main, PARAMETERS),
    );
    other_network.install(&signature);

    let mut other_digest = Spend::unsigned();
    let signature = other_digest.signature(&KEY, context());
    other_digest.fields_mut().pq_inputs[0].sequence = 1;
    other_digest.install(&signature);

    for spend in [other_network, other_digest] {
        assert!(matches!(
            verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION).await,
            Err(TransactionError::Script(_))
        ));
    }
}

#[tokio::test]
async fn coins_are_spent_only_by_inputs_of_their_kind() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();

    let mut legacy_coin_for_pq_input = spend.coins();
    legacy_coin_for_pq_input.insert(
        PQ_OUTPOINT,
        Utxo::new(spend.legacy_previous.clone(), Height(1), false),
    );
    assert_eq!(
        verify_block_with(
            &spend,
            legacy_coin_for_pq_input,
            &network(Some(ACTIVATION)),
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await,
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 0 }),
    );

    let mut pq_coin_for_legacy_input = spend.coins();
    pq_coin_for_legacy_input.insert(
        LEGACY_OUTPOINT,
        Utxo::new_pq(pq_coin(100_000), Height(1), false),
    );
    assert_eq!(
        verify_block_with(
            &spend,
            pq_coin_for_legacy_input,
            &network(Some(ACTIVATION)),
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await,
        Err(TransactionError::LegacyInputSpendsPqCoin { input_index: 0 }),
    );
}

#[tokio::test]
async fn the_transparent_delta_must_count_the_spent_pq_coins() {
    let _init_guard = zakura_test::init();
    let mut spend = Spend::unsigned();
    // Move value from the transparent delta to the fee: the deltas still balance, but the
    // transparent delta no longer matches the legacy and PQ coins the inputs spend.
    let fields = spend.fields_mut();
    fields.value_deltas.transparent = 10_000.try_into().unwrap();
    fields.value_deltas.fee = (-10_000).try_into().unwrap();
    let signature = spend.signature(&KEY, context());
    spend.install(&signature);
    assert_eq!(
        verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION).await,
        Err(TransactionError::V7TransparentDeltaMismatch),
    );
}

#[tokio::test]
async fn a_transparent_delta_above_the_legacy_and_pq_coins_spent_is_rejected() {
    let _init_guard = zakura_test::init();
    let mut spend = Spend::unsigned();
    // The legacy and PQ coins are worth 200_000 and the outputs 180_000, so the delta is
    // 20_000. Claiming 30_000, balanced by a larger fee, would create 10_000 from nothing.
    let fields = spend.fields_mut();
    fields.value_deltas.transparent = 30_000.try_into().unwrap();
    fields.value_deltas.fee = (-30_000).try_into().unwrap();
    let signature = spend.signature(&KEY, context());
    spend.install(&signature);
    assert_eq!(
        verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION).await,
        Err(TransactionError::V7TransparentDeltaMismatch),
    );
}

/// A spend whose legacy input is final, so only the PQ input's sequence number can turn the
/// lock time on, signed after its sequence numbers and lock time are set.
fn locked_spend(pq_sequence: u32, lock_time: LockTime) -> Spend {
    let mut spend = Spend::unsigned();
    let Transaction::V7 {
        inputs,
        lock_time: spend_lock_time,
        ..
    } = &mut spend.transaction
    else {
        unreachable!("the fixtures are v7")
    };
    inputs[0].set_sequence(u32::MAX);
    *spend_lock_time = lock_time;
    spend.fields_mut().pq_inputs[0].sequence = pq_sequence;
    let signature = spend.signature(&KEY, context());
    spend.install(&signature);
    spend
}

#[test]
fn a_pq_input_sequence_number_turns_the_lock_time_on() {
    let lock_time = LockTime::Height(ACTIVATION);
    assert_eq!(locked_spend(0, lock_time).transaction.lock_time(), Some(lock_time));
    assert_eq!(locked_spend(u32::MAX, lock_time).transaction.lock_time(), None);
}

#[tokio::test]
async fn a_pq_input_enforces_a_lock_height() {
    let _init_guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    let locked = locked_spend(0, LockTime::Height(ACTIVATION));
    assert_eq!(
        verify_block(&locked, &network, ACTIVATION).await,
        Err(TransactionError::LockedUntilAfterBlockHeight(ACTIVATION)),
    );
    verify_block(&locked, &network, ACTIVATION.next().unwrap())
        .await
        .expect("the lock height has passed");

    // Every input is final, so the lock time does not apply.
    let unlocked = locked_spend(u32::MAX, LockTime::Height(ACTIVATION));
    verify_block(&unlocked, &network, ACTIVATION)
        .await
        .expect("final sequence numbers disable the lock time");
}

#[tokio::test]
async fn a_pq_input_enforces_a_lock_time() {
    let _init_guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    let unlock_time = DateTime::from_timestamp(LockTime::MIN_TIMESTAMP + 1_000, 0).unwrap();
    let verify_at = |spend: Spend, time: DateTime<Utc>| {
        let network = network.clone();
        async move {
            verify_block_with(&spend, spend.coins(), &network, ACTIVATION, time).await
        }
    };

    let locked = locked_spend(0, LockTime::Time(unlock_time));
    assert_eq!(
        verify_at(locked.clone(), unlock_time).await,
        Err(TransactionError::LockedUntilAfterBlockTime(unlock_time)),
    );
    verify_at(locked, unlock_time + chrono::Duration::seconds(1))
        .await
        .expect("the lock time has passed");

    // Every input is final, so the lock time does not apply.
    let unlocked = locked_spend(u32::MAX, LockTime::Time(unlock_time));
    verify_at(unlocked, unlock_time)
        .await
        .expect("final sequence numbers disable the lock time");
}

#[test]
fn legacy_constructor_rejects_a_transaction_that_spends_a_pq_coin() {
    let spend = Spend::signed();
    let error = CachedFfiTransaction::new(
        Arc::new(spend.transaction),
        Arc::new(vec![spend.legacy_previous]),
        NetworkUpgrade::Nu8,
    )
    .expect_err("a PQ spend requires its previous PQ output");
    assert_eq!(error, zakura_script::Error::PqIndex);
}

#[test]
fn pq_inputs_count_their_signature_checks_and_are_standard() {
    let spend = Spend::signed();
    let cached = spend.cached(ACTIVATION);
    // The legacy input spends a bare `OP_1`, which counts nothing; the PQ input runs one
    // signature check.
    assert_eq!(cached.p2sh_sigops(), 1);
    assert_eq!(cached.is_valid_pq(0), Ok(()));
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );

    // An input that does not reveal the committed script is not standard.
    let mut unrevealed = Spend::unsigned();
    unrevealed.fields_mut().pq_inputs[0].unlock_script = Script::new(&push(&[0x51; 4]));
    assert_eq!(
        check::mempool_standard_pq_inputs(&unrevealed.transaction, &[unrevealed.pq_previous]),
        Err(TransactionError::NonStandardInputs),
    );
}

#[test]
fn a_transparent_delta_needs_a_legacy_or_pq_input_or_output() {
    let mut spend = Spend::unsigned();
    let Transaction::V7 {
        inputs,
        outputs,
        v7_fields,
        ..
    } = &mut spend.transaction
    else {
        unreachable!()
    };
    inputs.clear();
    outputs.clear();
    v7_fields.pq_inputs.clear();
    v7_fields.pq_outputs.clear();
    assert_eq!(
        crate::transaction::zip248::check_bundles_and_deltas(
            &spend.transaction,
            NetworkUpgrade::Nu8,
            true
        ),
        Err(TransactionError::V7DeltaWithoutBundle(BundleKind::Transparent)),
    );
}

#[test]
fn a_threshold_pq_spend_counts_one_check_per_key() {
    let other = SigningKey::from_seed(crypto::KeyMode::Regular, &[8; crypto::SEED_BYTES]);
    // `<K1> CHECKPQSIG <K2> CHECKPQSIGADD 2 NUMEQUAL`: a 2-of-2.
    let mut body = push(&KEY.public_key());
    body.push(zcash_script::pq::OP_CHECKPQSIG);
    body.extend(push(&other.public_key()));
    body.push(zcash_script::pq::OP_CHECKPQSIGADD);
    body.extend([0x52, 0x9c]);
    let body = Code(body);
    let coin = PqOutput {
        value: 100_000u64.try_into().unwrap(),
        lock: PqLock::new(
            PqParameters::from(PARAMETERS),
            *output::PqOutput::committing_to(PARAMETERS, &body)
                .unwrap()
                .commitment(),
        ),
    };
    // Signature-sized arguments pay for both checks; counting does not verify them.
    let signature = vec![0x01; PARAMETERS.signature_bytes() + 1];
    let mut script = push(&signature);
    script.extend(push(&signature));
    script.extend(push(&body.0));
    let input = PqInput {
        outpoint: PQ_OUTPOINT,
        sequence: 0,
        unlock_script: Script::new(&script),
    };
    assert_eq!(zakura_script::pq_input_sigop_count(&input, &coin), 2);
}

#[tokio::test]
async fn a_mempool_pq_input_spending_an_unmined_pq_coin_is_rejected() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    let coins = spend.coins();
    // The legacy coin is in the best chain, and the PQ coin is not: it could only be an
    // unmined output in the mempool, which PQ inputs cannot spend yet.
    let state = service_fn(move |request| {
        let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
            panic!("mempool lookups must use UnspentBestChainUtxo")
        };
        let utxo = (outpoint == LEGACY_OUTPOINT).then(|| coins[&outpoint].clone());
        async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
    });
    // A mempool answer would fail differently, so the result shows it was never asked.
    let mempool = service_fn(|_: zakura_node_services::mempool::Request| async {
        Err::<zakura_node_services::mempool::Response, BoxError>(
            "a PQ input must not wait on the mempool".into(),
        )
    });
    let request = Request::Mempool {
        transaction: spend.transaction.clone().into(),
        height: ACTIVATION,
    };
    let result = Verifier::spent_utxos(
        request.transaction(),
        request,
        tower::timeout::Timeout::new(state, crate::transaction::UTXO_LOOKUP_TIMEOUT),
        Some(tower::timeout::Timeout::new(
            mempool,
            crate::transaction::MEMPOOL_OUTPUT_LOOKUP_TIMEOUT,
        )),
    )
    .await;
    assert!(matches!(
        result,
        Err(TransactionError::TransparentInputNotFound)
    ));
}

#[test]
fn a_pq_input_with_fifteen_checks_is_standard() {
    let spend = signed_spend_with_checks(15);
    assert_eq!(spend.cached(ACTIVATION).p2sh_sigops(), 15);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );
}

/// `spend` with two pushes of filler before its PQ input's script, so the script is `len`
/// bytes. The standardness gate does not run the script, so the filler need not be valid.
fn padded_to(mut spend: Spend, len: usize) -> Spend {
    let script = spend.fields_mut().pq_inputs[0]
        .unlock_script
        .as_raw_bytes()
        .to_vec();
    // Each filler push has a three-byte prefix, which needs 256 to 65,535 bytes of data.
    let filler = len - script.len();
    let first = filler / 2;
    let mut padded = push(&vec![0; first - 3]);
    padded.extend(push(&vec![0; filler - first - 3]));
    padded.extend(script);
    assert_eq!(padded.len(), len);
    spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&padded);
    spend.round_trip();
    spend
}

#[test]
fn the_mempool_bounds_a_pq_input_script_before_verifying_it() {
    let spend = padded_to(Spend::signed(), 127_243);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );
    let spend = padded_to(Spend::signed(), 127_244);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Err(TransactionError::NonStandardInputs),
    );
}

#[tokio::test]
async fn a_block_accepts_a_pq_input_above_the_relay_limit() {
    let _init_guard = zakura_test::init();
    let spend = signed_spend_with_checks(16);

    assert_eq!(spend.cached(ACTIVATION).p2sh_sigops(), 16);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Err(TransactionError::NonStandardInputs)
    );
    verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION)
        .await
        .expect("the activated block verifier accepts all sixteen valid signatures");
}

fn signed_spend_with_checks(checks: usize) -> Spend {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};

    let mut body = Vec::new();
    for _ in 1..checks {
        body.extend(push(&KEY.public_key()));
        body.push(OP_CHECKPQSIGVERIFY);
    }
    body.extend(push(&KEY.public_key()));
    body.push(OP_CHECKPQSIG);
    signed_spend_with_body(Code(body), checks)
}

/// A spend whose PQ coin commits to `body`, and whose PQ input pushes `signatures` copies
/// of one valid signature before the body.
fn signed_spend_with_body(body: Code, signatures: usize) -> Spend {
    let mut spend = Spend::unsigned();
    spend.pq_previous.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    let signature = push(&spend.signature(&KEY, context()));
    let mut script = signature.repeat(signatures);
    script.extend(push(&body.0));
    spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
    spend.round_trip();
    spend
}

/// Whether `result` is the failure of a PQ input that runs more signature checks than its
/// size pays for.
fn exceeds_check_budget(result: &Result<Response, TransactionError>) -> bool {
    matches!(
        result,
        Err(TransactionError::Script(zakura_script::Error::Pq(message)))
            if message.contains("PQ signature checks exceed the input's byte budget")
    )
}

#[tokio::test]
async fn a_block_enforces_twenty_checks_per_pq_input() {
    let _init_guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    verify_block(&signed_spend_with_checks(20), &network, ACTIVATION)
        .await
        .expect("twenty valid signatures pass the consensus check");
    let result = verify_block(&signed_spend_with_checks(21), &network, ACTIVATION).await;
    assert!(exceeds_check_budget(&result), "{result:?}");
}

/// A body that duplicates its one signature runs two checks, but the input script is
/// `L = 7_903` bytes long, which pays for `floor(L / 7_812) = 1` check.
#[tokio::test]
async fn a_copied_signature_pays_for_one_check() {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};
    const OP_DUP: u8 = 0x76;

    let _init_guard = zakura_test::init();
    // `OP_DUP <pk> OP_CHECKPQSIGVERIFY <pk> OP_CHECKPQSIG`
    let mut body = vec![OP_DUP];
    body.extend(push(&KEY.public_key()));
    body.push(OP_CHECKPQSIGVERIFY);
    body.extend(push(&KEY.public_key()));
    body.push(OP_CHECKPQSIG);
    let spend = signed_spend_with_body(Code(body), 1);
    assert_eq!(spend.transaction.pq_inputs()[0].unlock_script.as_raw_bytes().len(), 7_903);

    let result = verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION).await;
    assert!(exceeds_check_budget(&result), "{result:?}");
}

/// The consensus limit on a complete PQ input script, every argument and the revealed body
/// included: the draft ZIP's `MaxInputScriptBytes`, 174,080 bytes (170 KiB). This is the one
/// place the tests name the value. Re-pinning Common to another limit changes only this number.
const DECIDED_MAX_PQ_INPUT_SCRIPT_BYTES: usize = 174_080;

/// A block accepts a signed PQ input script of up to the decided limit and rejects one byte
/// more with the size error. Relay policy refuses all three sizes, which exceed its own
/// limit. The sizes derive from Common's limit, which must equal the decided one, so the
/// test fails when the locked Common dependency disagrees with the decision.
#[tokio::test]
async fn a_block_bounds_a_signed_pq_input_script_at_the_decided_limit() {
    use zcash_script::pq::{MAX_ARGUMENT_BYTES, MAX_INPUT_SCRIPT_BYTES};
    const OP_DROP: u8 = 0x75;

    assert_eq!(
        MAX_INPUT_SCRIPT_BYTES, DECIDED_MAX_PQ_INPUT_SCRIPT_BYTES,
        "the locked Common revision enforces the decided PQ input script limit"
    );
    let limit = MAX_INPUT_SCRIPT_BYTES;
    // A maximal argument, such as the signature, with its three-byte push prefix.
    let full_push = MAX_ARGUMENT_BYTES + 3;
    // The fewest filler arguments after the signature that reach one byte past the limit.
    let fillers = (limit + 1 - full_push).div_ceil(full_push);

    let _init_guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    // The body drops every filler argument, then checks the one genuine signature.
    let mut body = vec![OP_DROP; fillers];
    body.extend(single_signer().0);
    let body = Code(body);
    let mut spend = Spend::unsigned();
    spend.pq_previous.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    let signature = push(&spend.signature(&KEY, context()));
    assert_eq!(signature.len(), full_push);
    let revealed = push(&body.0);

    for size in [limit - 1, limit, limit + 1] {
        // The signature, fillers that share the remaining bytes evenly, then the body.
        let mut script = signature.clone();
        let filler_bytes = size - signature.len() - revealed.len();
        for index in 0..fillers {
            let pushed = filler_bytes / fillers + usize::from(index < filler_bytes % fillers);
            let argument = pushed - 3;
            assert!((0x100..=MAX_ARGUMENT_BYTES).contains(&argument));
            script.extend(push(&vec![0x33; argument]));
        }
        script.extend_from_slice(&revealed);
        assert_eq!(script.len(), size);
        spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
        spend.round_trip();

        assert_eq!(
            check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
            Err(TransactionError::NonStandardInputs),
            "relay policy refuses a {size}-byte PQ input script",
        );
        let result = verify_block(&spend, &network, ACTIVATION).await;
        if size <= limit {
            result.unwrap_or_else(|error| {
                panic!("a block accepts a signed {size}-byte PQ input script: {error:?}")
            });
        } else {
            let size_error = format!("PQ input exceeds {limit} bytes");
            assert!(
                matches!(&result, Err(TransactionError::Script(zakura_script::Error::Pq(message)))
                    if message.contains(&size_error)),
                "a block rejects a {size}-byte PQ input script by its size: {result:?}"
            );
        }
    }
}

/// A v7 transaction that `zcash_primitives` builds and signs, spending two P2PKH coins and
/// two PQ coins, with the coins it spends. Each pair shares a key and differs in value, so
/// only an input's signature digest ties it to its coin.
struct BuiltSpend {
    transaction: Transaction,
    legacy_previous: Vec<Output>,
    pq_previous: Vec<PqOutput>,
}

const BUILT_LEGACY: [(OutPoint, u64); 2] = [
    (
        OutPoint {
            hash: Hash([1; 32]),
            index: 0,
        },
        3_000_000,
    ),
    (
        OutPoint {
            hash: Hash([2; 32]),
            index: 1,
        },
        2_000_000,
    ),
];
const BUILT_PQ: [(OutPoint, u64); 2] = [
    (
        OutPoint {
            hash: Hash([3; 32]),
            index: 2,
        },
        5_000_000,
    ),
    (
        OutPoint {
            hash: Hash([4; 32]),
            index: 3,
        },
        4_000_000,
    ),
];

impl BuiltSpend {
    fn build() -> Self {
        use zcash_primitives::transaction::{
            builder::{BuildConfig, Builder, BundlePadding},
            fees::zip317::FeeRule,
            v7::PqTxOut,
        };
        use zcash_protocol::value::Zatoshis;
        use zcash_transparent::{
            address::{Script as CommonScript, TransparentAddress},
            builder::TransparentSigningSet,
            bundle::{OutPoint as CommonOutPoint, TxOut},
        };

        let network = network(Some(ACTIVATION));
        let mut signing_set = TransparentSigningSet::new();
        let pubkey = signing_set
            .add_key(secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).unwrap());
        let p2pkh: CommonScript = TransparentAddress::from_pubkey(&pubkey).script().into();
        let common_outpoint =
            |outpoint: &OutPoint| CommonOutPoint::new(outpoint.hash.0, outpoint.index);
        let pq_commitment = pq_coin(0).lock.commitment;

        // The builder that pays `paid` to a legacy output and 1_000_000 to a PQ output.
        let builder = |paid: u64| {
            let mut builder = Builder::new(
                network.clone(),
                ACTIVATION.0.into(),
                BuildConfig::Standard {
                    sapling_anchor: None,
                    orchard_anchor: None,
                    ironwood_anchor: None,
                    orchard_padding: BundlePadding::DEFAULT,
                    ironwood_padding: BundlePadding::DEFAULT,
                },
            );
            for (outpoint, value) in &BUILT_LEGACY {
                builder
                    .add_transparent_p2pkh_input(
                        pubkey,
                        common_outpoint(outpoint),
                        TxOut::new(Zatoshis::const_from_u64(*value), p2pkh.clone()),
                    )
                    .unwrap();
            }
            for (outpoint, value) in &BUILT_PQ {
                builder
                    .add_transparent_pq_input::<std::convert::Infallible>(
                        SigningKey::from_seed(crypto::KeyMode::Regular, &[7; crypto::SEED_BYTES]),
                        common_outpoint(outpoint),
                        PqTxOut::new(Zatoshis::const_from_u64(*value), PARAMETERS, pq_commitment),
                    )
                    .unwrap();
            }
            builder
                .add_transparent_output(
                    &TransparentAddress::PublicKeyHash([0; 20]),
                    Zatoshis::const_from_u64(paid),
                )
                .unwrap();
            builder
                .add_transparent_pq_output::<std::convert::Infallible>(
                    PARAMETERS,
                    &pq_commitment,
                    Zatoshis::const_from_u64(1_000_000),
                )
                .unwrap();
            builder
        };

        let fee_rule = FeeRule::standard();
        let fee = u64::from(builder(0).get_fee(&fee_rule).unwrap());
        let spent: u64 = BUILT_LEGACY
            .iter()
            .chain(&BUILT_PQ)
            .map(|(_, value)| value)
            .sum();
        let built = builder(spent - 1_000_000 - fee)
            .build(
                &signing_set,
                &[],
                &[],
                rand_10::rng(),
                &super::super::v7::ZeroSaplingProofs,
                &super::super::v7::ZeroSaplingProofs,
                &fee_rule,
            )
            .unwrap();
        let mut bytes = Vec::new();
        built.transaction().write(&mut bytes).unwrap();

        Self {
            transaction: bytes.zcash_deserialize_into().unwrap(),
            legacy_previous: BUILT_LEGACY
                .iter()
                .map(|(_, value)| Output {
                    value: (*value).try_into().unwrap(),
                    lock_script: Script::new(&p2pkh.0 .0),
                })
                .collect(),
            pq_previous: BUILT_PQ.iter().map(|(_, value)| pq_coin(*value)).collect(),
        }
    }

    /// The coins the state holds for this spend's outpoints.
    fn coins(&self) -> HashMap<OutPoint, Utxo> {
        let legacy = BUILT_LEGACY
            .iter()
            .zip(&self.legacy_previous)
            .map(|((outpoint, _), coin)| (*outpoint, Utxo::new(coin.clone(), Height(1), false)));
        let pq = BUILT_PQ
            .iter()
            .zip(&self.pq_previous)
            .map(|((outpoint, _), coin)| (*outpoint, Utxo::new_pq(*coin, Height(1), false)));
        legacy.chain(pq).collect()
    }

    /// The node's script verifier for `transaction`, given the coins its inputs spend in
    /// input order.
    fn cached(&self, transaction: Transaction) -> CachedFfiTransaction {
        let coins = self.coins();
        let legacy = transaction
            .inputs()
            .iter()
            .map(|input| coins[&input.outpoint().unwrap()].output.clone())
            .collect();
        let pq = transaction
            .pq_inputs()
            .iter()
            .map(|input| coins[&input.outpoint].pq_output().unwrap())
            .collect();
        CachedFfiTransaction::new_for_network(
            Arc::new(transaction),
            Arc::new(legacy),
            Arc::new(pq),
            &network(Some(ACTIVATION)),
            ACTIVATION,
        )
        .unwrap()
    }

    async fn verify(&self, transaction: &Transaction) -> Result<Response, TransactionError> {
        verify_transaction(
            transaction,
            self.coins(),
            &network(Some(ACTIVATION)),
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await
    }
}

#[tokio::test]
async fn signed_legacy_and_pq_inputs_verify_only_in_their_signed_order() {
    let _init_guard = zakura_test::init();
    let spend = BuiltSpend::build();
    assert_eq!(spend.transaction.inputs().len(), 2);
    assert_eq!(spend.transaction.pq_inputs().len(), 2);
    spend
        .verify(&spend.transaction)
        .await
        .expect("the builder signs every input of the transaction");

    // Each input spends the other coin of its kind, so the digest it was signed for
    // names the wrong coin.
    let mut legacy_swapped = spend.transaction.clone();
    let Transaction::V7 { inputs, .. } = &mut legacy_swapped else {
        unreachable!("the builder makes v7 transactions")
    };
    let outpoints = [inputs[0].outpoint().unwrap(), inputs[1].outpoint().unwrap()];
    inputs[0].set_outpoint(outpoints[1]);
    inputs[1].set_outpoint(outpoints[0]);
    let cached = spend.cached(legacy_swapped.clone());
    for index in 0..2 {
        assert!(cached.is_valid(index).is_err(), "legacy input {index}");
    }
    let result = spend.verify(&legacy_swapped).await;
    assert!(matches!(result, Err(TransactionError::Script(_))), "{result:?}");

    let mut pq_swapped = spend.transaction.clone();
    let Transaction::V7 { v7_fields, .. } = &mut pq_swapped else {
        unreachable!("the builder makes v7 transactions")
    };
    let pq_inputs = &mut v7_fields.pq_inputs;
    let outpoint = pq_inputs[0].outpoint;
    pq_inputs[0].outpoint = pq_inputs[1].outpoint;
    pq_inputs[1].outpoint = outpoint;
    let cached = spend.cached(pq_swapped.clone());
    for index in 0..2 {
        assert!(
            matches!(cached.is_valid_pq(index), Err(zakura_script::Error::Pq(_))),
            "PQ input {index}"
        );
    }
    let result = spend.verify(&pq_swapped).await;
    assert!(matches!(result, Err(TransactionError::Script(_))), "{result:?}");
}

/// Returns `unlock_script` with one byte of its first push, the signature, flipped. The byte
/// sits at `offset(length)` into a signature of `length` bytes, so the script still has the
/// same encoding and only the signature check can fail.
fn with_signature_byte_flipped(
    unlock_script: &Script,
    offset: impl FnOnce(usize) -> usize,
) -> Script {
    let mut bytes = unlock_script.as_raw_bytes().to_vec();
    let (header, length) = match bytes[0] {
        0x4c => (2, usize::from(bytes[1])),
        0x4d => (3, usize::from(u16::from_le_bytes([bytes[1], bytes[2]]))),
        length => (1, usize::from(length)),
    };
    // The last byte of the push is the sighash type, not part of the signature.
    let byte = header + offset(length - 1);
    bytes[byte] ^= 1;
    Script::new(&bytes)
}

#[tokio::test]
async fn every_legacy_and_pq_signature_is_checked() {
    let _init_guard = zakura_test::init();
    let spend = BuiltSpend::build();
    spend
        .verify(&spend.transaction)
        .await
        .expect("the builder signs every input of the transaction");

    let legacy_count = spend.transaction.inputs().len();
    let pq_count = spend.transaction.pq_inputs().len();
    assert_eq!((legacy_count, pq_count), (2, 2));

    for corrupted in 0..legacy_count + pq_count {
        let mut transaction = spend.transaction.clone();
        let Transaction::V7 {
            inputs, v7_fields, ..
        } = &mut transaction
        else {
            unreachable!("the builder makes v7 transactions")
        };
        if let Some(input) = inputs.get_mut(corrupted) {
            let Input::PrevOut { unlock_script, .. } = input else {
                unreachable!("the builder spends previous outputs")
            };
            // The last byte of a DER signature is the end of `s`, so flipping it keeps the
            // encoding.
            *unlock_script = with_signature_byte_flipped(unlock_script, |length| length - 1);
        } else {
            let input = &mut v7_fields.pq_inputs[corrupted - legacy_count];
            input.unlock_script =
                with_signature_byte_flipped(&input.unlock_script, |length| length / 2);
        }

        let cached = spend.cached(transaction.clone());
        for index in 0..legacy_count {
            assert_eq!(
                cached.is_valid(index).is_err(),
                index == corrupted,
                "legacy input {index} with input {corrupted} corrupted"
            );
        }
        for index in 0..pq_count {
            assert_eq!(
                cached.is_valid_pq(index).is_err(),
                legacy_count + index == corrupted,
                "PQ input {index} with input {corrupted} corrupted"
            );
        }
        let result = spend.verify(&transaction).await;
        assert!(
            matches!(result, Err(TransactionError::Script(_))),
            "input {corrupted} corrupted: {result:?}"
        );
    }
}

/// Pairs that no rules define at any height: another scheme of format 0, scheme 0,
/// another format, and the largest bytes.
const UNDEFINED_PAIRS: [(u8, u8); 4] = [(0, 2), (0, 0), (1, 1), (0xff, 0xff)];

/// `coin` with its format and scheme bytes replaced by `pair`.
fn with_pair(mut coin: PqOutput, (format, scheme): (u8, u8)) -> PqOutput {
    coin.lock.format = format;
    coin.lock.scheme = scheme;
    coin
}

/// [`Spend::signed`] with its PQ output's pair replaced by `pair`, signed after the change
/// and read back through the node's decoder.
fn spend_creating_pair(pair: (u8, u8)) -> Spend {
    let mut spend = Spend::unsigned();
    let output = &mut spend.fields_mut().pq_outputs[0];
    *output = with_pair(*output, pair);
    let signature = spend.signature(&KEY, context());
    spend.install(&signature);
    spend
}

/// [`Spend::signed`] spending a PQ coin whose pair is `pair`, signed against that coin.
fn spend_spending_pair(pair: (u8, u8)) -> Spend {
    let mut spend = Spend::unsigned();
    spend.pq_previous = with_pair(spend.pq_previous, pair);
    let signature = spend.signature(&KEY, context());
    spend.install(&signature);
    spend
}

/// The body verification class of a failure of the pair rule named `rule`: a durable
/// consensus failure, not a malformed or retryable body.
fn invalid_by(rule: &str) -> zakura_header_chain::BodyVerificationClass {
    zakura_header_chain::BodyVerificationClass::ConsensusInvalid(
        zakura_header_chain::BodyRuleId::new(rule),
    )
}

#[tokio::test]
async fn a_block_rejects_a_pq_output_whose_pair_is_undefined() {
    let _init_guard = zakura_test::init();
    for pair in UNDEFINED_PAIRS {
        // `install` read the transaction back, so it decodes with the pair it was built with.
        let spend = spend_creating_pair(pair);
        let output = spend.transaction.pq_outputs()[0];
        assert_eq!((output.lock.format, output.lock.scheme), pair);

        let error = verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION)
            .await
            .expect_err("the pair is undefined at every height");
        assert_eq!(
            error,
            TransactionError::PqOutputPairUndefined { pq_output_index: 0 },
            "{pair:?}"
        );
        assert_eq!(
            error.body_verification_class(),
            invalid_by("transaction.pq_output_pair_undefined"),
            "{pair:?}"
        );
        // The check needs no spent coin, so it runs before any is looked up.
        assert_eq!(
            verify_block_with(
                &spend,
                HashMap::new(),
                &network(Some(ACTIVATION)),
                ACTIVATION,
                DateTime::<Utc>::MAX_UTC
            )
            .await,
            Err(error),
            "{pair:?}"
        );
    }
}

#[tokio::test]
async fn a_block_rejects_a_spend_of_a_pq_coin_whose_pair_is_undefined() {
    let _init_guard = zakura_test::init();
    for pair in UNDEFINED_PAIRS {
        let spend = spend_spending_pair(pair);
        let error = verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION)
            .await
            .expect_err("the spent coin's pair is undefined at every height");
        assert_eq!(
            error,
            TransactionError::PqSpentCoinPairUndefined { pq_input_index: 0 },
            "{pair:?}"
        );
        assert_eq!(
            error.body_verification_class(),
            invalid_by("transaction.pq_spent_coin_pair_undefined"),
            "{pair:?}"
        );
    }
}

#[tokio::test]
async fn the_mempool_rejects_undefined_pq_pairs_at_the_next_height() {
    let _init_guard = zakura_test::init();

    // A state that fails every lookup shows that the output check runs before any spent
    // coin is looked up: the Bonsai output passes it and the lookup fails.
    let verify_without_coins = |spend: &Spend| {
        let state = service_fn(|_: zakura_state::Request| async {
            Err::<zakura_state::Response, BoxError>("state lookup".into())
        });
        Verifier::new_for_tests(&network(Some(ACTIVATION)), state).oneshot(Request::Mempool {
            transaction: spend.transaction.clone().into(),
            height: ACTIVATION,
        })
    };
    assert!(matches!(
        verify_without_coins(&Spend::signed()).await,
        Err(TransactionError::StateUnavailable(_))
    ));
    for pair in UNDEFINED_PAIRS {
        assert_eq!(
            verify_without_coins(&spend_creating_pair(pair)).await,
            Err(TransactionError::PqOutputPairUndefined { pq_output_index: 0 }),
            "{pair:?}"
        );
    }

    // The best chain holds both coins, with the PQ coin's raw pair.
    let verify_with_coins = |spend: &Spend| {
        let coins = spend.coins();
        let state = service_fn(move |request| {
            let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
                panic!("unexpected state request: {request:?}")
            };
            let utxo = coins.get(&outpoint).cloned();
            async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
        });
        Verifier::new_for_tests(&network(Some(ACTIVATION)), state).oneshot(Request::Mempool {
            transaction: spend.transaction.clone().into(),
            height: ACTIVATION,
        })
    };
    for pair in UNDEFINED_PAIRS {
        assert_eq!(
            verify_with_coins(&spend_spending_pair(pair)).await,
            Err(TransactionError::PqSpentCoinPairUndefined { pq_input_index: 0 }),
            "{pair:?}"
        );
    }
}

/// A network whose NU8 activates at `nu8`.
fn network_with_nu8_at(nu8: u32) -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(nu8),
            ..Default::default()
        },
        ..Default::default()
    })
}

/// The node checks pairs with the network and height it is given: of all 65,536 pairs,
/// only Bonsai is defined, and only from NU8. On a network that schedules no NU8, Bonsai
/// is undefined at every height.
#[test]
fn the_pair_checks_use_the_network_and_height() {
    let mut spend = Spend::signed();
    let network = network_with_nu8_at(13);
    for height in [12, 13, 14] {
        for format in 0..=u8::MAX {
            for scheme in 0..=u8::MAX {
                let defined = (format, scheme) == (0, 1) && height >= 13;
                let expected = |error| if defined { Ok(()) } else { Err(error) };
                let output = &mut spend.fields_mut().pq_outputs[0];
                *output = with_pair(*output, (format, scheme));
                let coin = with_pair(spend.pq_previous, (format, scheme));
                assert_eq!(
                    check::pq_output_pairs_are_defined(&spend.transaction, &network, Height(height)),
                    expected(TransactionError::PqOutputPairUndefined { pq_output_index: 0 }),
                    "{height} {format} {scheme}"
                );
                assert_eq!(
                    check::spent_pq_coin_pairs_are_defined(&[coin], &network, Height(height)),
                    expected(TransactionError::PqSpentCoinPairUndefined { pq_input_index: 0 }),
                    "{height} {format} {scheme}"
                );
            }
        }
    }
    let bonsai = Spend::signed();
    assert_eq!(
        check::pq_output_pairs_are_defined(&bonsai.transaction, &Network::Mainnet, Height(u32::MAX / 2)),
        Err(TransactionError::PqOutputPairUndefined { pq_output_index: 0 })
    );
}

/// The node's two pair checks reach Common's verdict, `TransactionData::check_pq_pairs`,
/// on the same transaction and coins, on both sides of NU8 and on a network without it.
#[test]
fn the_pair_checks_agree_with_common() {
    use zcash_primitives::transaction::{pq::PqPairError, v7::PqTxOut};

    let pairs = [(0, 1), (0, 2), (1, 1), (0xff, 0xff)];
    let networks = [
        (network_with_nu8_at(13), [12, 13, 14]),
        (Network::Mainnet, [1, 3_000_000, u32::MAX / 2]),
    ];
    for (network, heights) in networks {
        for height in heights.map(Height) {
            for second_output in pairs {
                for coin_pair in pairs {
                    let mut spend = Spend::unsigned();
                    let first = spend.fields_mut().pq_outputs[0];
                    spend
                        .fields_mut()
                        .pq_outputs
                        .push(with_pair(first, second_output));
                    let coin = with_pair(spend.pq_previous, coin_pair);

                    let node = check::pq_output_pairs_are_defined(
                        &spend.transaction,
                        &network,
                        height,
                    )
                    .and_then(|()| check::spent_pq_coin_pairs_are_defined(&[coin], &network, height));
                    let common = spend
                        .transaction
                        .to_librustzcash_data(NetworkUpgrade::Nu8)
                        .unwrap()
                        .check_pq_pairs(
                            &network,
                            height.into(),
                            &[PqTxOut::from_parts(
                                coin.value.try_into().unwrap(),
                                coin.lock.format,
                                coin.lock.scheme,
                                coin.lock.commitment,
                            )],
                        )
                        .map_err(|error| match error {
                            PqPairError::Output(pq_output_index) => {
                                TransactionError::PqOutputPairUndefined { pq_output_index }
                            }
                            PqPairError::SpentCoin(pq_input_index) => {
                                TransactionError::PqSpentCoinPairUndefined { pq_input_index }
                            }
                        });
                    assert_eq!(
                        node, common,
                        "{network:?} {height:?} {second_output:?} {coin_pair:?}"
                    );
                }
            }
        }
    }
}

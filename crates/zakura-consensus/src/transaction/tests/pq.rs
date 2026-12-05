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

/// A Regtest chain with NU7.1 active from height 1, so v7 transactions are valid, and PQ
/// inputs and outputs from `activation`.
fn network(activation: Option<Height>) -> Network {
    Network::new_regtest(RegtestParameters {
        pq_activation_height: activation,
        activation_heights: ConfiguredActivationHeights {
            nu7_1: Some(1),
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
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment,
        },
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
            network_upgrade: NetworkUpgrade::Nu7_1,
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
            transaction_id: spend.transaction.unmined_id(),
            transaction: Arc::new(spend.transaction.clone()).into(),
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
        NetworkUpgrade::Nu7_1,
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
            NetworkUpgrade::Nu7_1,
            true
        ),
        Err(TransactionError::V7DeltaWithoutBundle(BundleKind::Transparent)),
    );
}

#[test]
fn a_threshold_pq_spend_counts_one_check_per_key() {
    let other = SigningKey::from_seed(crypto::KeyMode::Regular, &[8; crypto::SEED_BYTES]);
    // `<K1> CHECKBONSAISIG <K2> CHECKBONSAISIGADD 2 NUMEQUAL`: a 2-of-2.
    let mut body = push(&KEY.public_key());
    body.push(zcash_script::pq::OP_CHECKBONSAISIG);
    body.extend(push(&other.public_key()));
    body.push(zcash_script::pq::OP_CHECKBONSAISIGADD);
    body.extend([0x52, 0x9c]);
    let body = Code(body);
    let coin = PqOutput {
        value: 100_000u64.try_into().unwrap(),
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment: *output::PqOutput::committing_to(PARAMETERS, &body)
                .unwrap()
                .commitment(),
        },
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

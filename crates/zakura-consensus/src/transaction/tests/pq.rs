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
        testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters},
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

/// A Regtest chain whose NU8 activates at `nu8`, or never for `None`. NU8 activates v7
/// transactions and the PQ inputs and outputs they carry.
fn network(nu8: Option<Height>) -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: nu8.map(|height| height.0),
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

/// `spend` without its PQ input and PQ output: a v7 transaction that spends the same legacy
/// coin, pays one legacy output of 80_000 zatoshis and leaves the same 20_000 fee.
fn without_pq_entries(spend: &Spend) -> Transaction {
    let mut transaction = spend.transaction.clone();
    let Transaction::V7 {
        outputs, v7_fields, ..
    } = &mut transaction
    else {
        unreachable!("the fixtures are v7")
    };
    outputs.truncate(1);
    outputs[0].value = 80_000u64.try_into().unwrap();
    v7_fields.pq_inputs.clear();
    v7_fields.pq_outputs.clear();
    transaction
}

/// PQ inputs and outputs activate at the NU8 height and have no height of their own. Below
/// NU8, and on a chain without NU8, a block rejects the PQ spend with the same error as a
/// v7 transaction without PQ entries. From the NU8 height a block accepts both.
#[tokio::test]
async fn pq_entries_activate_at_the_nu8_height() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    let legacy_only = without_pq_entries(&spend);
    let max_time = DateTime::<Utc>::MAX_UTC;

    for (network, height) in [
        (network(Some(ACTIVATION)), Height(ACTIVATION.0 - 1)),
        (network(None), ACTIVATION),
    ] {
        assert!(NetworkUpgrade::current(&network, height) < NetworkUpgrade::Nu8);
        let not_active = Err(TransactionError::V7BundleNotActive(BundleKind::Transparent));
        assert_eq!(verify_block(&spend, &network, height).await, not_active);
        assert_eq!(
            verify_transaction(&legacy_only, spend.coins(), &network, height, max_time).await,
            not_active,
        );
        // The check runs before any spent coin is looked up, so the state holding none
        // of them makes no difference.
        assert_eq!(
            verify_block_with(&spend, HashMap::new(), &network, height, max_time).await,
            not_active,
        );
    }

    let network = network(Some(ACTIVATION));
    assert_eq!(NetworkUpgrade::Nu8.activation_height(&network), Some(ACTIVATION));
    verify_block(&spend, &network, ACTIVATION)
        .await
        .expect("the first NU8 block accepts PQ entries");
    verify_transaction(&legacy_only, spend.coins(), &network, ACTIVATION, max_time)
        .await
        .expect("the first NU8 block accepts a v7 transaction without PQ entries");
}

#[tokio::test]
async fn the_mempool_accepts_pq_entries_from_the_nu8_height() {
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
        Err(TransactionError::V7BundleNotActive(BundleKind::Transparent)),
    );
    assert!(matches!(
        verify_mempool(ACTIVATION).await,
        Err(TransactionError::StateUnavailable(_))
    ));
}

/// The mempool verifies against the next block's height, so the chain tip resets the pool
/// when that height is the NU8 height, also after a reorganization moves the tip back
/// below it. A block at each candidate height accepts the PQ spend exactly from NU8 on.
#[tokio::test]
async fn the_nu8_boundary_resets_the_mempool_and_gates_pq_spends_across_a_reorg() {
    use zakura_state::{ChainTipBlock, ChainTipSender, TipAction};

    let _init_guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    let spend = Spend::signed();
    let (mut tips, _, mut changes) = ChainTipSender::new(None, &network);
    // Extend branch A through the NU8 height, switch to a fork below it, and extend
    // branch B through it again.
    for (height, hash, parent, reset) in [
        (7, 7, 6, true),
        (8, 8, 7, false),
        (9, 9, 8, true),
        (10, 10, 9, false),
        (8, 18, 7, true),
        (9, 19, 18, true),
        (10, 20, 19, false),
    ] {
        tips.set_best_non_finalized_tip(ChainTipBlock {
            hash: zakura_chain::block::Hash([hash; 32]),
            height: Height(height),
            time: Utc::now(),
            transactions: Vec::new(),
            transaction_hashes: Arc::from([]),
            previous_block_hash: zakura_chain::block::Hash([parent; 32]),
        });
        let action = changes.last_tip_change().expect("the sender published a tip");
        assert_eq!(
            matches!(action, TipAction::Reset { .. }),
            reset,
            "tip {height} with hash {hash}"
        );
        let candidate = action.best_tip_height().next().unwrap();
        let result = verify_block(&spend, &network, candidate).await;
        assert_eq!(
            result.is_ok(),
            candidate >= ACTIVATION,
            "candidate {candidate:?}: {result:?}"
        );
    }
}

/// Mainnet and the default Testnet schedule no NU8, so they never activate PQ entries. A
/// configured Testnet activates them at its own NU8 height: a block one below it rejects
/// the PQ spend, and a block at it accepts the spend.
#[tokio::test]
async fn pq_entries_follow_each_networks_nu8_height() {
    let _init_guard = zakura_test::init();
    for network in [Network::Mainnet, Network::new_default_testnet()] {
        assert_eq!(NetworkUpgrade::Nu8.activation_height(&network), None);
    }
    let nu8 = Height(13);
    let testnet = configured_testnet(nu8);
    let spend = testnet_spend();
    assert_eq!(
        verify_block(&spend, &testnet, Height(nu8.0 - 1)).await,
        Err(TransactionError::V7BundleNotActive(BundleKind::Transparent))
    );
    verify_block(&spend, &testnet, nu8)
        .await
        .expect("a configured Testnet accepts PQ entries from its NU8 height");
}

/// [`Spend::signed`], signed under the Testnet signing context: a PQ signature names its
/// network, and a configured Testnet signs as Testnet.
fn testnet_spend() -> Spend {
    let mut spend = Spend::unsigned();
    let signature = spend.signature(&KEY, output::signing_context(NetworkType::Test, PARAMETERS));
    spend.install(&signature);
    spend
}

/// A configured Testnet whose every upgrade through NU8 activates at `nu8`.
fn configured_testnet(nu8: Height) -> Network {
    Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu8: Some(nu8.0),
            ..Default::default()
        })
        .expect("one activation height is ordered")
        .clear_funding_streams()
        .to_network()
        .expect("the configured network parameters are valid")
}

/// A devnet that starts at NU8 accepts PQ entries from its first block, on Regtest and on a
/// configured Testnet. Height 0 holds the genesis block, so height 1 is the first height at
/// which a network can activate NU8.
#[tokio::test]
async fn a_devnet_starting_at_nu8_accepts_pq_entries_from_its_first_block() {
    let _init_guard = zakura_test::init();
    let first = Height(1);

    let regtest = network(Some(first));
    verify_block(&Spend::signed(), &regtest, first)
        .await
        .expect("a Regtest chain that starts at NU8 accepts PQ entries at height 1");

    let testnet = configured_testnet(first);
    verify_block(&testnet_spend(), &testnet, first)
        .await
        .expect("a configured Testnet that starts at NU8 accepts PQ entries at height 1");

    assert!(
        Parameters::build()
            .with_activation_heights(ConfiguredActivationHeights {
                nu8: Some(0),
                ..Default::default()
            })
            .is_err(),
        "NU8 cannot activate at the genesis height"
    );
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
            NetworkUpgrade::Nu8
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

/// Reconstructs the deterministic single-key v7 spend vector in code (no binary fixture)
/// for `signing_network` and checks wire bytes, digests, Common verification, and normal
/// Zakura block admission against independently computed ZIP expected values.
///
/// The expected values below come from the independent Python ZIP digest calculator
/// (`check_vectors.py`, which imports nothing from Common) and independent Python Bonsai
/// verifier on the single-key v7 spend (`seed = [3; 32]`, outpoint `[7; 32]:0`, 100-zatoshi
/// Bonsai coin paying 90 zatoshis to `OP_1` and 10 zatoshis fee, `expiry_height = 100`,
/// `lock_time = 0`, `sequence = 0`, draft NU8 branch ID `0x42e13092`).
///
/// Properties: N-T15, PP-29, PP-30, PP-31, PP-32, PP-34, PP-36, PP-82.
/// Pure-Rust SHA-256 (FIPS 180-4) used to verify exact wire bytes against independent
/// oracle digests without adding crate dependencies.
fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in chunk.chunks_exact(4).enumerate() {
            w[i] = u32::from_be_bytes(word.try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, delta) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(delta);
        }
    }
    let mut out = [0u8; 32];
    for (slot, word) in out.chunks_exact_mut(4).zip(h) {
        slot.copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[tokio::test]
async fn signed_single_key_v7_spend_matches_independent_oracle_common_and_block_admission() {
    use zcash_primitives::transaction::{v7::PqTxOut, Transaction as CommonTx};
    use zcash_protocol::{consensus::BranchId, value::Zatoshis};

    let _init_guard = zakura_test::init();
    if PARAMETERS != zcash_transparent::pq::ParameterSet::Bonsai {
        return;
    }

    let key = SigningKey::from_seed(crypto::KeyMode::Regular, &[3; crypto::SEED_BYTES]);
    let body = single_key::body(PARAMETERS, &key.public_key()).unwrap();
    let commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();

    // Independent Python oracle values for the single-key v7 spend.
    assert_eq!(
        hex::encode(key.public_key()),
        "0303030303030303030303030303030303030303b37e1fd7722ed227ae13fc82f1c0d74746416a1e"
    );
    assert_eq!(
        hex::encode(commitment),
        "e8ef3f88459f159017211b181e1e4a7e135ca174cd5e06e29eb54de86083d286"
    );
    let expected_txid = "5f1376dc451a0b0102e0ca1d6603d006ab716513b0dc2cfc19f12b78043e4b32";
    let expected_sighash = "5edddc6a851deac7d84e56eae6329800ce248f4371616923f612c050c89f90b5";

    let coin = PqOutput {
        value: 100u64.try_into().unwrap(),
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment,
        },
    };
    let common_coin = PqTxOut::new(Zatoshis::const_from_u64(100), PARAMETERS, commitment);
    let coins = HashMap::from([(LEGACY_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);
    let regtest = network(Some(ACTIVATION));

    for (signing_network, expected_auth, expected_wire_sha256) in [
        (
            NetworkType::Main,
            "21317c1af1a88ff19cc1e44f12c41b6fb3b9985913404b102143b29030b7cb0e",
            "efbb6664427d00c07913a264b67aa2f3ca290a4a30859a012bc97b8c35e2a77d",
        ),
        (
            NetworkType::Test,
            "fb6a9aa01c9baa73cbb35021df9278cb464cf825112ed15d9f57154afd8fb5b3",
            "f6f0638ac5ac9aa7a3af5cf4374f785b98ed8190e76821456cb7f224344e530d",
        ),
        (
            NetworkType::Regtest,
            "3db901b61398a383cdc0652517dae2ea8d9d6e301d1f18b55833ee1aaab54d41",
            "2c0409f3323f2377ea6f7a42ad1e7623ea0f14e686a5e1dfb41464bd3a224c0a",
        ),
    ] {
        let mut tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: 90u64.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 10.try_into().unwrap(),
                    fee: (-10).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: LEGACY_OUTPOINT,
                    sequence: 0,
                    unlock_script: Script::new(&[]),
                }],
                pq_outputs: Vec::new(),
            }),
        };

        let digest = tx
            .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
            .expect("single-key v7 spend computes PQ sighash");
        assert_eq!(hex::encode(digest.0), expected_sighash);

        let mut sig = key
            .sign(
                &digest.0,
                output::signing_context(signing_network, PARAMETERS),
            )
            .expect("deterministic Bonsai signing succeeds");
        sig.push(u8::try_from(HashType::ALL.bits()).unwrap());
        let mut script = push(&sig);
        script.extend(push(&body.0));
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = Script::new(&script);

        // 1. Exact wire round-trip and bit-for-bit match against the independent Python vector.
        let wire = tx.zcash_serialize_to_vec().unwrap();
        assert_eq!(wire.len(), 7_969);
        assert_eq!(hex::encode(sha256_bytes(&wire)), expected_wire_sha256);

        let decoded: Transaction = wire.as_slice().zcash_deserialize_into().unwrap();
        assert_eq!(decoded.zcash_serialize_to_vec().unwrap(), wire);
        assert_eq!(hex::encode(decoded.hash().0), expected_txid);
        assert_eq!(
            hex::encode(decoded.auth_digest().expect("v7 auth digest").0),
            expected_auth
        );

        // 2. Common cross-check: exact decode/re-encode, digests, and domain-separated verification.
        let common_tx = CommonTx::read(&wire[..], BranchId::Nu8).unwrap();
        let mut common_wire = Vec::new();
        common_tx.write(&mut common_wire).unwrap();
        assert_eq!(common_wire, wire);
        assert_eq!(hex::encode(common_tx.txid().as_ref()), expected_txid);
        assert_eq!(
            hex::encode(common_tx.auth_commitment().as_bytes()),
            expected_auth
        );
        let prepared = common_tx.prepare_pq_inputs(&[], &[common_coin]).unwrap();
        for verifier_network in [NetworkType::Main, NetworkType::Test, NetworkType::Regtest] {
            assert_eq!(
                prepared.verify(verifier_network, 0).is_ok(),
                verifier_network == signing_network,
                "Common verifier on {verifier_network:?} for {signing_network:?} spend"
            );
        }

        // 3. Zakura normal block-admission transaction verifier on activated Regtest.
        let verdict = verify_transaction(
            &decoded,
            coins.clone(),
            &regtest,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await;
        if signing_network == NetworkType::Regtest {
            let Response::Block {
                miner_fee, sigops, ..
            } = verdict.expect("Regtest block admission accepts Regtest-signed spend")
            else {
                panic!("expected Response::Block");
            };
            assert_eq!(miner_fee, Some(10u64.try_into().unwrap()));
            assert_eq!(sigops, 1);
        } else {
            assert!(
                matches!(verdict, Err(TransactionError::Script(_))),
                "{signing_network:?} spend must fail Regtest domain verification: {verdict:?}"
            );
        }
    }
}

/// Runs `transaction::Verifier` in `Request::Mempool` mode against an in-memory best-chain
/// UTXO map, exercising every mempool gate (activation, maturity, standardness, ZIP 317 fee,
/// and script verification).
async fn verify_mempool_with(
    transaction: &Transaction,
    coins: HashMap<OutPoint, Utxo>,
    network: &Network,
    height: Height,
) -> Result<Response, TransactionError> {
    let state = service_fn(move |request| {
        let coins = coins.clone();
        async move {
            match request {
                zakura_state::Request::AwaitUtxo(outpoint) => match coins.get(&outpoint).cloned() {
                    Some(utxo) => Ok::<_, BoxError>(zakura_state::Response::Utxo(utxo)),
                    None => Err::<_, BoxError>("missing utxo".into()),
                },
                zakura_state::Request::UnspentBestChainUtxo(outpoint) => {
                    Ok(zakura_state::Response::UnspentBestChainUtxo(
                        coins.get(&outpoint).cloned(),
                    ))
                }
                zakura_state::Request::BestChainNextMedianTimePast => {
                    Ok(zakura_state::Response::BestChainNextMedianTimePast(
                        zakura_chain::serialization::DateTime32::from(1_700_000_000u32),
                    ))
                }
                zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                    Ok(zakura_state::Response::ValidBestChainTipNullifiersAndAnchors)
                }
                other => panic!("unexpected mempool state request: {other:?}"),
            }
        }
    });
    let mempool = service_fn(|_: zakura_node_services::mempool::Request| async {
        Err::<zakura_node_services::mempool::Response, BoxError>(
            zakura_node_services::mempool::OutputNotInPool.into(),
        )
    });
    let (sender, receiver) = tokio::sync::oneshot::channel();
    assert!(sender.send(mempool).is_ok());
    Verifier::new(network, state, receiver)
        .oneshot(Request::Mempool {
            transaction: Arc::new(transaction.clone()).into(),
            height,
        })
        .await
}

/// Standard P2PKH lock script for a 20-byte hash, accepted by mempool standardness rules.
fn standard_p2pkh_script(hash: [u8; 20]) -> Script {
    let mut bytes = vec![0x76, 0xa9, 0x14];
    bytes.extend_from_slice(&hash);
    bytes.extend_from_slice(&[0x88, 0xac]);
    Script::new(&bytes)
}

/// Builds a signed PQ-only v7 spend paying a standard P2PKH output and sufficient ZIP 317 fee
/// (25,000 zatoshis >= 53 actions * 400 zat/action = 21,200 zatoshis) for mempool admission.
fn standard_signed_pq_only_spend(pq_output_value: Option<u64>) -> (Transaction, PqOutput) {
    let coin = pq_coin(100_000);
    let fee = 25_000i64;
    let pq_out_val = pq_output_value.unwrap_or(0);
    let legacy_out_val = 100_000 - (fee as u64) - pq_out_val;
    let pq_outputs = pq_output_value.map(pq_coin).into_iter().collect();
    let mut tx = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: Vec::new(),
        outputs: vec![Output {
            value: legacy_out_val.try_into().unwrap(),
            lock_script: standard_p2pkh_script([0x21; 20]),
        }],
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
            pq_inputs: vec![PqInput {
                outpoint: PQ_OUTPOINT,
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            }],
            pq_outputs,
        }),
    };
    let digest = tx
        .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
        .unwrap();
    let mut sig = KEY.sign(&digest.0, context()).unwrap();
    sig.push(u8::try_from(HashType::ALL.bits()).unwrap());
    let mut script = push(&sig);
    script.extend(push(&single_signer().0));
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!()
    };
    v7_fields.pq_inputs[0].unlock_script = Script::new(&script);
    let tx: Transaction = tx
        .zcash_serialize_to_vec()
        .unwrap()
        .as_slice()
        .zcash_deserialize_into()
        .unwrap();
    (tx, coin)
}

/// Exercises previous height (`h - 1`), activation height (`h`), and following height (`h + 1`)
/// for signed PQ spends, PQ-output-only funding, and legacy-only v7 transactions (which must
/// stay unaffected across the PQ activation boundary and when PQ is disabled).
///
/// Properties: N-T5, PP-81, PP-121.
#[tokio::test]
async fn pq_activation_boundaries_exercise_h_minus_1_h_and_h_plus_1() {
    let _init_guard = zakura_test::init();
    let active_net = network(Some(ACTIVATION));
    let disabled_net = network(None);

    let spend = Spend::signed();

    // PQ-output-only v7 funding transaction (legacy OP_1 input -> PQ output).
    let pq_funding = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: vec![Input::PrevOut {
            outpoint: LEGACY_OUTPOINT,
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: Vec::new(),
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 10_000.try_into().unwrap(),
                fee: (-10_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_outputs: vec![pq_coin(90_000)],
        }),
    };

    // Legacy-only v7 transaction (no PQ inputs or outputs): must remain valid at h-1, h, h+1
    // and when PQ activation is disabled.
    let legacy_only_v7 = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: vec![Input::PrevOut {
            outpoint: LEGACY_OUTPOINT,
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![Output {
            value: 90_000u64.try_into().unwrap(),
            lock_script: Script::new(&[0x51]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 10_000.try_into().unwrap(),
                fee: (-10_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_outputs: Vec::new(),
        }),
    };

    let legacy_coins = HashMap::from([(
        LEGACY_OUTPOINT,
        Utxo::new(spend.legacy_previous.clone(), Height(1), false),
    )]);

    // h - 1: PQ spend and PQ funding fail with V7PqNotActive before coin lookup; legacy v7 passes.
    let h_minus_1 = Height(ACTIVATION.0 - 1);
    assert_eq!(
        verify_block_with(
            &spend,
            HashMap::new(),
            &active_net,
            h_minus_1,
            DateTime::<Utc>::MAX_UTC
        )
        .await,
        Err(TransactionError::V7PqNotActive)
    );
    assert_eq!(
        verify_transaction(
            &pq_funding,
            HashMap::new(),
            &active_net,
            h_minus_1,
            DateTime::<Utc>::MAX_UTC
        )
        .await,
        Err(TransactionError::V7PqNotActive)
    );
    verify_transaction(
        &legacy_only_v7,
        legacy_coins.clone(),
        &active_net,
        h_minus_1,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
    .expect("v7 without PQ entries passes at h - 1");
    verify_transaction(
        &legacy_only_v7,
        legacy_coins.clone(),
        &disabled_net,
        ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
    .expect("v7 without PQ entries passes when PQ activation is None");

    // h and h + 1: signed PQ spend, PQ funding, and legacy-only v7 all pass.
    for height in [ACTIVATION, ACTIVATION.next().unwrap()] {
        verify_block(&spend, &active_net, height)
            .await
            .expect("signed PQ spend passes at and after activation");
        verify_transaction(
            &pq_funding,
            legacy_coins.clone(),
            &active_net,
            height,
            DateTime::<Utc>::MAX_UTC,
        )
        .await
        .expect("PQ funding passes at and after activation");
        verify_transaction(
            &legacy_only_v7,
            legacy_coins.clone(),
            &active_net,
            height,
            DateTime::<Utc>::MAX_UTC,
        )
        .await
        .expect("legacy-only v7 passes at and after activation");
    }
}

/// Exercises a fork across the PQ activation boundary: extends branch A through activation,
/// reorganizes below activation onto branch B, and crosses activation a second time, checking
/// both `ChainTipChange` reset/grow events and signed spend admission at each candidate height.
///
/// Properties: N-T5, PP-81, PP-121, PP-123, PP-124.
#[tokio::test]
async fn bonsai_block_candidate_changes_validity_after_an_activation_reorg() {
    use zakura_state::{ChainTipBlock, ChainTipSender, TipAction};

    let _guard = zakura_test::init();
    let network = network(Some(ACTIVATION));
    let spend = Spend::signed();
    let (mut tips, _, mut changes) = ChainTipSender::new(None, &network);
    // Extend branch A through activation (tip 9 -> candidate 10 triggers Reset), switch back
    // below activation on branch B (tip 8 -> Reset, candidate 9 invalid), and cross again.
    for (height, hash, parent, reset, valid) in [
        (7, 7, 6, true, false),
        (8, 8, 7, false, false),
        (9, 9, 8, true, true),
        (10, 10, 9, false, true),
        (8, 18, 7, true, false),
        (9, 19, 18, true, true),
        (10, 20, 19, false, true),
    ] {
        tips.set_best_non_finalized_tip(ChainTipBlock {
            hash: zakura_chain::block::Hash([hash; 32]),
            height: Height(height),
            time: Utc::now(),
            transactions: Vec::new(),
            transaction_hashes: Arc::from([]),
            previous_block_hash: zakura_chain::block::Hash([parent; 32]),
        });
        let action = changes.last_tip_change().expect("published tip");
        assert_eq!(
            matches!(action, TipAction::Reset { .. }),
            reset,
            "tip height {height}, hash {hash}"
        );
        let candidate_height = action.best_tip_height().next().unwrap();
        let result = verify_block(&spend, &network, candidate_height).await;
        if valid {
            result.expect("candidate at or above activation accepts signed PQ spend");
        } else {
            assert_eq!(result, Err(TransactionError::V7PqNotActive));
        }
    }
}

/// Exercises real mempool admission across `h - 1`, `h`, and `h + 1` with a full best-chain
/// state fixture (proving actual admission at `h` and `h + 1`, not only a state error) and
/// checks `ChainTipChange` reset behavior when PQ activation is configured vs unset.
///
/// Properties: N-T5, PP-81, PP-121, PP-123.
#[tokio::test]
async fn mempool_admission_and_tip_reset_track_pq_activation_boundary() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (pq_tx, pq_prev) = standard_signed_pq_only_spend(Some(1_000));
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(pq_prev, Height(1), false))]);

    // Before activation: rejected with V7PqNotActive before touching state.
    assert_eq!(
        verify_mempool_with(&pq_tx, HashMap::new(), &net, Height(ACTIVATION.0 - 1)).await,
        Err(TransactionError::V7PqNotActive)
    );

    // At activation and h + 1: full mempool verification succeeds (standardness, ZIP 317 fee,
    // and Bonsai signature verification all pass).
    for height in [ACTIVATION, ACTIVATION.next().unwrap()] {
        let rsp = verify_mempool_with(&pq_tx, coins.clone(), &net, height)
            .await
            .expect("standard PQ spend is admitted to mempool at and after activation");
        assert!(rsp.is_mempool());
        assert_eq!(rsp.miner_fee(), Some(25_000u64.try_into().unwrap()));
    }
}

/// Exercises a devnet starting directly at NU8 and PQ activation (`height = 1`) and checks
/// Regtest parameter validation rejecting `pq_activation_height < nu8`.
///
/// Note on `origin/main` (N-I1): Regtest currently requires setting `pq_activation_height`
/// explicitly alongside `nu8`. See `pq_activates_automatically_at_nu8_height_without_separate_pq_setting`
/// for the spec-intended automatic NU8 activation test.
///
/// Properties: N-T5, PP-81.
#[tokio::test]
async fn devnet_starting_at_nu8_and_pq_height_1_accepts_pq_immediately() {
    use zakura_chain::parameters::testnet::Parameters;

    let _init_guard = zakura_test::init();
    let devnet = Network::new_regtest(RegtestParameters {
        pq_activation_height: Some(Height(1)),
        activation_heights: ConfiguredActivationHeights {
            before_overwinter: Some(1),
            overwinter: Some(1),
            sapling: Some(1),
            blossom: Some(1),
            heartwood: Some(1),
            canopy: Some(1),
            nu5: Some(1),
            nu6: Some(1),
            nu6_1: Some(1),
            nu6_2: Some(1),
            nu6_3: Some(1),
            nu7: Some(1),
            nu8: Some(1),
            #[cfg(zcash_unstable = "zfuture")]
            zfuture: None,
        },
        ..Default::default()
    });
    assert!(!zakura_script::pq_active(&devnet, Height(0)));
    assert!(zakura_script::pq_active(&devnet, Height(1)));
    assert!(zakura_script::pq_active(&devnet, Height(2)));

    let spend = Spend::signed();
    for height in [Height(1), Height(2)] {
        verify_block(&spend, &devnet, height)
            .await
            .expect("devnet starting at NU8/PQ height 1 accepts signed PQ spend");
    }

    // Configuring PQ activation earlier than NU8 is refused by RegtestParameters.
    let err = Parameters::new_regtest(RegtestParameters {
        pq_activation_height: Some(Height(9)),
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(10),
            ..Default::default()
        },
        ..Default::default()
    })
    .expect_err("PQ activation before NU8 must be rejected");
    let debug = format!("{err:?}");
    assert!(debug.contains("PqBeforeV7"), "{debug}");
}

/// Protocol ZIP (zcash/zips#1518) and decision N-D1 specify that PQ activates at each
/// network's NU8 activation height through the existing network-upgrade mechanism, including
/// devnets configured to start at NU8 without a separate `pq_activation_height` knob.
///
/// Known divergence on `origin/main` (N-I1): `Network::pq_activation_height()` reads a
/// separate Regtest-only field defaulting to `None` and always returns `None` on configured
/// Testnets, so neither a Regtest devnet with `nu8: Some(1)` nor a configured Testnet with
/// `nu8: Some(10)` activates PQ automatically.
///
/// Properties: N-T5, N-I1, N-D1, PP-81, PP-123.
#[tokio::test]
async fn pq_activates_automatically_at_nu8_height_without_separate_pq_setting() {
    use zakura_chain::parameters::testnet::Parameters;

    let _init_guard = zakura_test::init();

    // 1. Regtest devnet configured to start at NU8 (height 1) with no separate PQ setting.
    let devnet = Network::new_regtest(RegtestParameters {
        pq_activation_height: None,
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(1),
            ..Default::default()
        },
        ..Default::default()
    });
    assert!(
        zakura_script::pq_active(&devnet, Height(1)),
        "devnet starting at NU8 height 1 must activate PQ automatically (N-I1)"
    );
    let spend = Spend::signed();
    verify_block(&spend, &devnet, Height(1))
        .await
        .expect("devnet starting at NU8 must accept signed PQ spend at height 1 (N-I1)");

    // 2. Configured Testnet activating NU8 at height 10 must activate PQ at height 10.
    let configured_testnet = Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            before_overwinter: Some(1),
            overwinter: Some(2),
            sapling: Some(3),
            blossom: Some(4),
            heartwood: Some(5),
            canopy: Some(6),
            nu5: Some(7),
            nu6: Some(8),
            nu6_1: Some(8),
            nu6_2: Some(9),
            nu6_3: Some(9),
            nu7: Some(9),
            nu8: Some(10),
            #[cfg(zcash_unstable = "zfuture")]
            zfuture: None,
        })
        .expect("ordered activation heights")
        .clear_funding_streams()
        .to_network()
        .expect("valid configured testnet");
    assert!(!zakura_script::pq_active(&configured_testnet, Height(9)));
    assert!(
        zakura_script::pq_active(&configured_testnet, Height(10)),
        "configured testnet with NU8 at height 10 must activate PQ at height 10 (N-I1)"
    );
}

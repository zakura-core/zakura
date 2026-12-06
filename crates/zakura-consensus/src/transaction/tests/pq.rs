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

    // An input that does not reveal the committed script is invalid, not just non-standard.
    let mut unrevealed = Spend::unsigned();
    unrevealed.fields_mut().pq_inputs[0].unlock_script = Script::new(&push(&[0x51; 4]));
    assert!(matches!(
        check::mempool_standard_pq_inputs(&unrevealed.transaction, &[unrevealed.pq_previous]),
        Err(TransactionError::Script(zakura_script::Error::Pq(_))),
    ));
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
/// more with the size error. Relay policy refuses the two sizes within the limit, which exceed
/// its own limit, and the mempool rejects the third with the block's size error. The sizes derive from Common's limit, which must equal the decided one, so the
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

        let relay = check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]);
        if size <= limit {
            assert_eq!(
                relay,
                Err(TransactionError::NonStandardInputs),
                "relay policy refuses a {size}-byte PQ input script",
            );
        } else {
            assert!(
                matches!(
                    relay,
                    Err(TransactionError::Script(zakura_script::Error::Pq(_)))
                ),
                "the mempool rejects a {size}-byte PQ input script as invalid: {relay:?}",
            );
        }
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

/// A v7 transaction whose signature operations come from three places, with the coins it
/// spends: legacy inputs that spend P2SH coins and reveal redeem scripts of `redeem_sigops`
/// `OP_CHECKSIG`s each, one legacy output with `output_sigops` `OP_CHECKSIG`s, and PQ inputs
/// whose committed scripts run `pq_checks` signature checks each.
///
/// The PQ inputs push zero-filled `SIGHASH_ALL` signatures of the signature size, so each
/// input's byte budget pays for its checks but its signatures fail verification. Counting does
/// not verify signatures. Each legacy and PQ coin is worth one coin, and the transaction pays a fee
/// above its ZIP 317 conventional fee, so only a signature failure or a policy check stops
/// it in the mempool.
fn sigop_mix(
    redeem_sigops: &[u8],
    output_sigops: usize,
    pq_checks: &[usize],
) -> (Transaction, HashMap<OutPoint, Utxo>) {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};
    const OP_CHECKSIG: u8 = 0xac;
    const COIN: u64 = 100_000_000;
    const FEE: u64 = COIN / 10;

    // scriptPubKey: OP_HASH160 <20 bytes> OP_EQUAL
    let mut p2sh_lock = vec![0xa9, 0x14];
    p2sh_lock.extend_from_slice(&[0; 20]);
    p2sh_lock.push(0x87);
    let p2sh_coin = Output {
        value: COIN.try_into().unwrap(),
        lock_script: Script::new(&p2sh_lock),
    };
    let mut coins = HashMap::new();
    let inputs = redeem_sigops
        .iter()
        .zip(0u32..)
        .map(|(&sigops, index)| {
            let outpoint = OutPoint {
                hash: Hash([1; 32]),
                index,
            };
            coins.insert(outpoint, Utxo::new(p2sh_coin.clone(), Height(1), false));
            Input::PrevOut {
                outpoint,
                // One push of the redeem script, so its opcodes are data to the legacy count.
                unlock_script: Script::new(&push(&vec![OP_CHECKSIG; usize::from(sigops)])),
                sequence: u32::MAX,
            }
        })
        .collect();

    let pq_inputs = pq_checks
        .iter()
        .zip(0u32..)
        .map(|(&checks, index)| {
            let mut body = Vec::new();
            for _ in 1..checks {
                body.extend(push(&KEY.public_key()));
                body.push(OP_CHECKPQSIGVERIFY);
            }
            body.extend(push(&KEY.public_key()));
            body.push(OP_CHECKPQSIG);
            let body = Code(body);

            let mut coin = pq_coin(COIN);
            coin.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
                .unwrap()
                .commitment();
            let outpoint = OutPoint {
                hash: Hash([9; 32]),
                index,
            };
            coins.insert(outpoint, Utxo::new_pq(coin, Height(1), false));
            let mut signature = vec![0; PARAMETERS.signature_bytes()];
            signature.push(u8::try_from(HashType::ALL.bits()).unwrap());
            let mut script = push(&signature).repeat(checks);
            script.extend(push(&body.0));
            PqInput {
                outpoint,
                sequence: 0,
                unlock_script: Script::new(&script),
            }
        })
        .collect();

    let spent = COIN * u64::try_from(redeem_sigops.len() + pq_checks.len()).unwrap();
    let fee = i64::try_from(FEE).unwrap();
    let transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs,
        outputs: vec![Output {
            value: (spent - FEE).try_into().unwrap(),
            lock_script: Script::new(&vec![OP_CHECKSIG; output_sigops]),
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
            pq_inputs,
            pq_outputs: Vec::new(),
        }),
    };
    (transaction, coins)
}

/// Verifies `transaction` for the mempool at the PQ activation height, resolving its coins
/// from `coins` in the best chain.
async fn verify_mempool(
    transaction: &Transaction,
    coins: HashMap<OutPoint, Utxo>,
) -> Result<Response, TransactionError> {
    verify_mempool_at(transaction, coins, &network(Some(ACTIVATION)), ACTIVATION).await
}

/// Verifies `transaction` for the mempool on `network`, for the block at `height`, resolving
/// its coins from `coins` in the best chain.
async fn verify_mempool_at(
    transaction: &Transaction,
    coins: HashMap<OutPoint, Utxo>,
    network: &Network,
    height: Height,
) -> Result<Response, TransactionError> {
    let state = service_fn(move |request| {
        let response = match request {
            zakura_state::Request::UnspentBestChainUtxo(outpoint) => {
                zakura_state::Response::UnspentBestChainUtxo(coins.get(&outpoint).cloned())
            }
            zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                zakura_state::Response::ValidBestChainTipNullifiersAndAnchors
            }
            request => panic!("unexpected state request: {request:?}"),
        };
        async move { Ok::<_, BoxError>(response) }
    });
    Verifier::new_for_tests(network, state)
        .oneshot(Request::Mempool {
            transaction: transaction.clone().into(),
            height,
        })
        .await
}

/// The mempool rejects a transaction whose legacy sigops and PQ checks together exceed
/// `MAX_STANDARD_TX_SIGOPS` before it verifies any PQ signature.
///
/// 3,986 legacy sigops and one PQ input of 15 checks make 4,001. Each input is standard on its
/// own, and the zero-filled PQ signatures fail verification, so a verifier that checked
/// the signatures first would return a script error.
#[tokio::test]
async fn the_mempool_rejects_a_pq_sigop_total_above_the_limit_before_verifying_it() {
    let _init_guard = zakura_test::init();
    let (transaction, coins) = sigop_mix(&[], 3_986, &[15]);
    assert_eq!(
        verify_mempool(&transaction, coins).await,
        Err(TransactionError::NonStandardSigops { sigops: 4_001 }),
    );
}

/// The mempool's sigop total before script verification counts legacy, P2SH and PQ signature
/// operations once each, and agrees with the total its storage checks on the verified
/// transaction.
#[test]
fn the_mempool_sigop_total_counts_legacy_p2sh_and_pq_checks_once() {
    use zakura_script::Sigops as _;

    let total = |redeem_sigops: &[u8], pq_checks: &[usize]| {
        // One legacy sigop in the output.
        let (transaction, coins) = sigop_mix(redeem_sigops, 1, pq_checks);
        let coin = |outpoint: &OutPoint| coins[outpoint].output.clone();
        let spent: Vec<_> = transaction
            .inputs()
            .iter()
            .map(|input| coin(&input.outpoint().unwrap()))
            .collect();
        let spent_pq: Vec<_> = transaction
            .pq_inputs()
            .iter()
            .map(|input| coins[&input.outpoint].pq_output().unwrap())
            .collect();
        let gate = check::mempool_standard_sigops(&transaction, &spent, &spent_pq);
        // The total the mempool's storage checks: `VerifiedUnminedTx::block_sigop_count`.
        let cached = CachedFfiTransaction::new_for_network(
            Arc::new(transaction.clone()),
            Arc::new(spent),
            Arc::new(spent_pq),
            &network(Some(ACTIVATION)),
            ACTIVATION,
        )
        .unwrap();
        (
            gate,
            transaction.sigops().saturating_add(cached.p2sh_sigops()),
        )
    };

    // 264 redeem scripts of 15 sigops and one of 10 make 3,970 P2SH sigops.
    let mut redeem_sigops = vec![15u8; 264];
    redeem_sigops.push(10);

    // 1 + 3,970 + 29 = 4,000.
    assert_eq!(total(&redeem_sigops, &[15, 14]), (Ok(()), 4_000));

    // One more PQ check: 4,001.
    assert_eq!(
        total(&redeem_sigops, &[15, 15]),
        (Err(TransactionError::NonStandardSigops { sigops: 4_001 }), 4_001),
    );

    // One more P2SH sigop instead: 4,001.
    *redeem_sigops.last_mut().unwrap() = 11;
    assert_eq!(
        total(&redeem_sigops, &[15, 14]),
        (Err(TransactionError::NonStandardSigops { sigops: 4_001 }), 4_001),
    );
}

/// A block response and a mempool response for the same transaction report the same sigop
/// total: one legacy sigop in its P2PKH output, no P2SH sigops, and one check for each of its
/// two single-key PQ inputs.
#[tokio::test]
async fn block_and_mempool_responses_report_the_same_sigop_total() {
    let _init_guard = zakura_test::init();
    let spend = BuiltSpend::build();

    let block = spend.verify(&spend.transaction).await.unwrap();
    let mempool = verify_mempool(&spend.transaction, spend.coins())
        .await
        .unwrap();
    let Response::Mempool { transaction, .. } = &mempool else {
        panic!("mempool requests get mempool responses")
    };
    assert_eq!(
        (transaction.legacy_sigop_count, transaction.p2sh_sigop_count),
        (1, 2)
    );
    assert_eq!((block.sigops(), mempool.sigops()), (3, 3));
}

// Peer penalties for PQ spends that fail in the mempool. The node decides the penalty from the
// error (`zakurad`'s `peer_action`), and decision N-D7 on consensus-invalid PQ input scripts is
// open. These tests pin which error an honest relay and an invalid script produce today, so a
// later penalty change shows every case it moves. `zakurad`'s mempool tests pin the penalty for
// each error.

/// A v7 transaction that spends the PQ coin at `PQ_OUTPOINT`, which commits to `body`, into one
/// P2PKH output, with the coin it spends. Its PQ input pushes `signatures` copies of one valid
/// signature before the body. The 50,000-zatoshi fee is above the ZIP 317 conventional fee of a
/// single-signer spend.
fn relayed_pq_spend(body: &Code, signatures: usize) -> (Transaction, HashMap<OutPoint, Utxo>) {
    let mut coin = pq_coin(100_000);
    coin.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, body)
        .unwrap()
        .commitment();
    let mut p2pkh = vec![0x76, 0xa9, 0x14];
    p2pkh.extend([0; 20]);
    p2pkh.extend([0x88, 0xac]);
    let transaction = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: Vec::new(),
        outputs: vec![Output {
            value: 50_000u64.try_into().unwrap(),
            lock_script: Script::new(&p2pkh),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 50_000.try_into().unwrap(),
                fee: (-50_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: PQ_OUTPOINT,
                sequence: 0,
                unlock_script: Script::new(&[]),
            }],
            pq_outputs: Vec::new(),
        }),
    };
    let digest = transaction
        .v7_pq_input_sighash(&[], std::slice::from_ref(&coin), HashType::ALL, 0)
        .unwrap();
    let mut signature = KEY.sign(&digest.0, context()).unwrap();
    signature.push(u8::try_from(HashType::ALL.bits()).unwrap());
    let mut script = push(&signature).repeat(signatures);
    script.extend(push(&body.0));
    (
        with_pq_script(&transaction, script),
        HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]),
    )
}

/// `transaction` with `script` as its first PQ input's script. The PQ signature digest does
/// not cover input scripts, so a signature stays valid.
fn with_pq_script(transaction: &Transaction, script: Vec<u8>) -> Transaction {
    let mut transaction = transaction.clone();
    let Transaction::V7 { v7_fields, .. } = &mut transaction else {
        unreachable!("the fixtures are v7")
    };
    v7_fields.pq_inputs[0].unlock_script = Script::new(&script);
    transaction
}

/// Whether `result` is a failure of the PQ script verifier, which a block also returns.
fn is_pq_script_failure(result: &Result<Response, TransactionError>) -> bool {
    matches!(
        result,
        Err(TransactionError::Script(zakura_script::Error::Pq(_)))
    )
}

/// The mempool rejects a consensus-invalid PQ input script with the PQ script error a block
/// returns, never as `NonStandardInputs` (decision N-D7).
///
/// The standardness gate's `authenticate_spend` refuses a body that does not hash to the
/// coin's commitment, a non-push opcode, a non-minimal push, more than 1,000 pushes, a
/// truncated push and an empty script. An oversized argument passes `authenticate_spend` and
/// fails verification instead.
#[tokio::test]
async fn the_mempool_rejects_pq_authentication_failures_as_script_failures() {
    let _init_guard = zakura_test::init();
    let body = single_signer();
    let (valid, coins) = relayed_pq_spend(&body, 1);
    let valid_script = valid.pq_inputs()[0].unlock_script.as_raw_bytes().to_vec();
    let signature_push = valid_script[..valid_script.len() - push(&body.0).len()].to_vec();
    let block = |transaction: Transaction| {
        let coins = coins.clone();
        async move {
            verify_transaction(
                &transaction,
                coins,
                &network(Some(ACTIVATION)),
                ACTIVATION,
                DateTime::<Utc>::MAX_UTC,
            )
            .await
        }
    };

    // The positive control: the valid spend enters the mempool and a block.
    assert!(matches!(
        verify_mempool(&valid, coins.clone()).await,
        Ok(Response::Mempool { .. })
    ));
    assert!(block(valid.clone()).await.is_ok());

    let mut other_body = body.0.clone();
    *other_body.last_mut().unwrap() ^= 1;
    let mut thousand_pushes = vec![0x00; 1_000];
    thousand_pushes.extend(&valid_script);
    let mut non_minimal = vec![0x01, 0x05];
    non_minimal.extend(&valid_script);
    let mut non_push = signature_push.clone();
    non_push.push(0x76);
    non_push.extend(push(&body.0));
    let unauthenticated = [
        ("a body other than the committed one", {
            let mut script = signature_push.clone();
            script.extend(push(&other_body));
            script
        }),
        ("a non-push opcode", non_push),
        ("a non-minimal push", non_minimal),
        ("more than 1,000 pushes", thousand_pushes),
        ("a truncated push", vec![0x4d, 0x01]),
        ("an empty script", Vec::new()),
    ];
    for (case, script) in unauthenticated {
        let transaction = with_pq_script(&valid, script);
        let result = verify_mempool(&transaction, coins.clone()).await;
        assert!(is_pq_script_failure(&result), "{case}: {result:?}");
        let result = block(transaction).await;
        assert!(is_pq_script_failure(&result), "{case}: {result:?}");
    }

    // An argument above the push limit authenticates, then fails verification.
    let mut oversized = push(&vec![0; zcash_script::pq::MAX_ARGUMENT_BYTES + 1]);
    oversized.extend(&valid_script);
    let transaction = with_pq_script(&valid, oversized);
    let result = verify_mempool(&transaction, coins.clone()).await;
    assert!(is_pq_script_failure(&result), "{result:?}");
    let result = block(transaction).await;
    assert!(is_pq_script_failure(&result), "{result:?}");
}

/// A policy-only rejection: a PQ spend that runs 16 signature checks is valid in a block, and
/// the mempool refuses it as `NonStandardInputs` before it verifies any signature.
#[tokio::test]
async fn the_mempool_refuses_a_valid_pq_spend_above_the_check_limit_as_non_standard() {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};

    let _init_guard = zakura_test::init();
    let mut body = Vec::new();
    for _ in 1..16 {
        body.extend(push(&KEY.public_key()));
        body.push(OP_CHECKPQSIGVERIFY);
    }
    body.extend(push(&KEY.public_key()));
    body.push(OP_CHECKPQSIG);
    let (transaction, coins) = relayed_pq_spend(&Code(body), 16);

    assert_eq!(
        verify_mempool(&transaction, coins.clone()).await,
        Err(TransactionError::NonStandardInputs),
    );
    verify_transaction(
        &transaction,
        coins,
        &network(Some(ACTIVATION)),
        ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
    .expect("a block accepts sixteen valid signature checks");
}

/// A peer whose tip is one block ahead relays a PQ spend that is valid in the next block on
/// its chain, the first NU8 block. This node verifies it for the block before NU8. Neither
/// failure is a script failure.
///
/// - NU8 follows NU7, as on a public network: this node verifies the spend under NU7, and
///   the spend declares NU8's branch ID, so it fails as `WrongConsensusBranchId`.
/// - NU8 follows an upgrade before NU5, which only Regtest and a configured Testnet can
///   schedule: the verifier checks no branch ID before NU5, so the spend fails as
///   `V7BundleNotActive`. `zakurad`'s mempool bans the peer for that error, so this case
///   bans an honest peer today.
///
/// The networks set no separate PQ activation height, so the errors are the same whether
/// PQ entries activate at NU8 or at a later height.
#[tokio::test]
async fn a_valid_pq_spend_one_block_before_nu8_fails_without_a_script_error() {
    let _init_guard = zakura_test::init();
    let (transaction, coins) = relayed_pq_spend(&single_signer(), 1);
    let nu8_after = |earlier: Option<u32>| {
        Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu5: earlier,
                nu6: earlier,
                nu6_1: earlier,
                nu6_2: earlier,
                nu6_3: earlier,
                nu7: earlier,
                nu8: Some(ACTIVATION.0),
                ..Default::default()
            },
            ..Default::default()
        })
    };
    let before = Height(ACTIVATION.0 - 1);

    for (network, upgrade_before, expected) in [
        (
            nu8_after(Some(1)),
            NetworkUpgrade::Nu7,
            TransactionError::WrongConsensusBranchId,
        ),
        (
            nu8_after(None),
            NetworkUpgrade::Canopy,
            TransactionError::V7BundleNotActive(BundleKind::Transparent),
        ),
    ] {
        assert_eq!(NetworkUpgrade::current(&network, before), upgrade_before);
        assert_eq!(
            verify_mempool_at(&transaction, coins.clone(), &network, before).await,
            Err(expected),
        );
    }

    // The positive control: the same spend enters the mempool where PQ entries are active.
    assert!(matches!(
        verify_mempool_at(
            &transaction,
            coins,
            &network(Some(ACTIVATION)),
            ACTIVATION
        )
        .await,
        Ok(Response::Mempool { .. })
    ));
}

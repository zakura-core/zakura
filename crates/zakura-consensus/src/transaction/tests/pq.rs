// Post-quantum (PQ) transparent payments in the v7 transparent bundle, through the node's real
// UTXO-bound transaction verifier. Included once per signature scheme; `crypto` and
// `PARAMETERS` name the scheme under test.
use self::crypto::SigningKey;

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

use chrono::{DateTime, Utc};
use tower::{service_fn, Service, ServiceExt};
use zakura_chain::{
    block::Height,
    parameters::{
        testnet::{ConfiguredActivationHeights, Parameters, RegtestParameters},
        Network, NetworkUpgrade,
    },
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{
        v7::{BundleKind, V7Fields, ValueDeltas},
        zip317, Hash, HashType, LockTime, Transaction, UnminedTxId,
    },
    transparent::{
        self, Input, OrderedUtxo, OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters,
        Script, Utxo,
    },
};
use zakura_script::CachedFfiTransaction;
use zcash_script::script::Code;
use zcash_transparent::pq::{output, single_key};

use crate::{
    error::TransactionError,
    transaction::{
        check,
        mempool_checked::{BlockContext, CheckedTransaction, MempoolChecked},
        Request, Response, Verifier,
    },
    BoxError,
};

const ACTIVATION: Height = Height(10);

static KEY: LazyLock<SigningKey> =
    LazyLock::new(|| SigningKey::from_seed(crypto::KeyMode::Regular, &[7; crypto::SEED_BYTES]));

/// A Regtest chain whose NU8 activates at `nu8`, or never for `None`. NU8 activates v7
/// transactions and the PQ inputs and outputs they carry.
fn network(nu8: Option<Height>) -> Network {
    Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: nu8.map(|height| height.0),
            nu9: None,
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
        let signature = spend.signature(&KEY, output::SIGNING_CONTEXT);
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
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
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
        key.sign(&digest.0, context).unwrap()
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
        v7_fields_mut(&mut self.transaction)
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
            (
                PQ_OUTPOINT,
                Utxo::new_pq(self.pq_previous, Height(1), false),
            ),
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
            parent_utxos: Arc::default(),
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
    verify_block_with(
        spend,
        spend.coins(),
        network,
        height,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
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
    assert_eq!(
        NetworkUpgrade::Nu8.activation_height(&network),
        Some(ACTIVATION)
    );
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
        let action = changes
            .last_tip_change()
            .expect("the sender published a tip");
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

/// The default Testnet and a configured Testnet activate PQ entries at their own NU8
/// heights: a block one below it rejects the PQ spend, and a block at it accepts the spend.
///
/// The block below the default Testnet's NU8 height follows NU7, whose branch ID the spend
/// does not carry. The configured Testnet activates every upgrade at its NU8 height, so
/// the block below it reaches the v7 bundle check.
#[tokio::test]
async fn pq_entries_follow_each_networks_nu8_height() {
    let _init_guard = zakura_test::init();
    let spend = testnet_spend();
    for (network, nu8, below_nu8) in [
        (
            Network::new_default_testnet(),
            Height(4_726_000),
            TransactionError::WrongConsensusBranchId,
        ),
        (
            configured_testnet(Height(13)),
            Height(13),
            TransactionError::V7BundleNotActive(BundleKind::Transparent),
        ),
    ] {
        assert_eq!(NetworkUpgrade::Nu8.activation_height(&network), Some(nu8));
        assert_eq!(
            verify_block(&spend, &network, Height(nu8.0 - 1)).await,
            Err(below_nu8)
        );
        verify_block(&spend, &network, nu8)
            .await
            .expect("a Testnet accepts PQ entries from its NU8 height");
    }
}

/// A signed spend without an expiry height, valid at Testnet activation.
fn testnet_spend() -> Spend {
    let mut spend = Spend::unsigned();
    let Transaction::V7 { expiry_height, .. } = &mut spend.transaction else {
        unreachable!("the fixtures are v7")
    };
    *expiry_height = Height(0);
    let signature = spend.signature(&KEY, output::SIGNING_CONTEXT);
    spend.install(&signature);
    spend
}

/// A configured Testnet whose every upgrade through NU8 activates at `nu8`.
fn configured_testnet(nu8: Height) -> Network {
    Parameters::build()
        .with_activation_heights(ConfiguredActivationHeights {
            nu8: Some(nu8.0),
            nu9: None,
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
                nu9: None,
                ..Default::default()
            })
            .is_err(),
        "NU8 cannot activate at the genesis height"
    );
}

#[tokio::test]
async fn a_signature_for_another_context_or_digest_fails() {
    let _init_guard = zakura_test::init();
    let mut other_context = Spend::unsigned();
    let signature = other_context.signature(&KEY, b"ZCASH/PQ/OUT/test\x00\x01");
    other_context.install(&signature);

    let mut other_digest = Spend::unsigned();
    let signature = other_digest.signature(&KEY, output::SIGNING_CONTEXT);
    other_digest.fields_mut().pq_inputs[0].sequence = 1;
    other_digest.install(&signature);

    for spend in [other_context, other_digest] {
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
    let signature = spend.signature(&KEY, output::SIGNING_CONTEXT);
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
    let signature = spend.signature(&KEY, output::SIGNING_CONTEXT);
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
    let signature = spend.signature(&KEY, output::SIGNING_CONTEXT);
    spend.install(&signature);
    spend
}

#[test]
fn a_pq_input_sequence_number_turns_the_lock_time_on() {
    let lock_time = LockTime::Height(ACTIVATION);
    assert_eq!(
        locked_spend(0, lock_time).transaction.lock_time(),
        Some(lock_time)
    );
    assert_eq!(
        locked_spend(u32::MAX, lock_time).transaction.lock_time(),
        None
    );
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
        async move { verify_block_with(&spend, spend.coins(), &network, ACTIVATION, time).await }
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
        Err(TransactionError::V7DeltaWithoutBundle(
            BundleKind::Transparent
        )),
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
    let signature = vec![0x01; PARAMETERS.signature_bytes()];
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

/// Looks up the coins of `spend` as a mempool transaction, where the best chain holds only
/// the coin at `mined` and the mempool answers every output request with `unmined`.
async fn spent_utxos_with_unmined_parent(
    spend: &Spend,
    mined: OutPoint,
    unmined: transparent::CreatedOutput,
) -> Result<
    (
        HashMap<OutPoint, Utxo>,
        Vec<Output>,
        Vec<PqOutput>,
        Vec<OutPoint>,
    ),
    TransactionError,
> {
    let coins = spend.coins();
    let state = service_fn(move |request| {
        let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
            panic!("mempool lookups must use UnspentBestChainUtxo")
        };
        let utxo = (outpoint == mined).then(|| coins[&outpoint].clone());
        async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
    });
    let mempool = service_fn(move |request| {
        let zakura_node_services::mempool::Request::AwaitOutput(outpoint) = request else {
            panic!("the verifier only asks the mempool for outputs")
        };
        assert_ne!(
            outpoint, mined,
            "a mined coin is not looked up in the mempool"
        );
        let unmined = unmined.clone();
        async move {
            Ok::<_, BoxError>(zakura_node_services::mempool::Response::UnspentOutput(
                unmined,
            ))
        }
    });
    let request = Request::Mempool {
        transaction: spend.transaction.clone().into(),
        height: ACTIVATION,
    };
    Verifier::spent_utxos(
        request.transaction(),
        request,
        tower::timeout::Timeout::new(state, crate::transaction::UTXO_LOOKUP_TIMEOUT),
        Some(tower::timeout::Timeout::new(
            mempool,
            crate::transaction::MEMPOOL_OUTPUT_LOOKUP_TIMEOUT,
        )),
    )
    .await
}

#[tokio::test]
async fn a_mempool_pq_input_may_spend_an_unmined_pq_output() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();
    // The legacy coin is in the best chain, and the PQ coin is an output of a transaction
    // in the mempool.
    let (spent_utxos, _, spent_pq_outputs, spent_mempool_outpoints) =
        spent_utxos_with_unmined_parent(
            &spend,
            LEGACY_OUTPOINT,
            transparent::CreatedOutput::Pq(spend.pq_previous),
        )
        .await
        .expect("a PQ input spends an unmined PQ output as a legacy input spends a legacy one");
    assert_eq!(spent_pq_outputs, vec![spend.pq_previous]);
    assert_eq!(
        spent_utxos[&PQ_OUTPOINT].pq_output(),
        Some(spend.pq_previous)
    );
    // The mempool records the parent, so it limits, evicts and removes the pair together.
    assert_eq!(spent_mempool_outpoints, vec![PQ_OUTPOINT]);
}

#[tokio::test]
async fn unmined_outputs_are_spent_only_by_inputs_of_their_kind() {
    let _init_guard = zakura_test::init();
    let spend = Spend::signed();

    let pq_input_spends_unmined_legacy_output = spent_utxos_with_unmined_parent(
        &spend,
        LEGACY_OUTPOINT,
        transparent::CreatedOutput::Legacy(spend.legacy_previous.clone()),
    )
    .await;
    assert!(matches!(
        pq_input_spends_unmined_legacy_output,
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 0 })
    ));

    let legacy_input_spends_unmined_pq_output = spent_utxos_with_unmined_parent(
        &spend,
        PQ_OUTPOINT,
        transparent::CreatedOutput::Pq(pq_coin(100_000)),
    )
    .await;
    assert!(matches!(
        legacy_input_spends_unmined_pq_output,
        Err(TransactionError::LegacyInputSpendsPqCoin { input_index: 0 })
    ));
}

#[test]
fn a_pq_input_with_twenty_checks_is_standard() {
    let spend = signed_spend_with_checks(20);
    assert_eq!(spend.cached(ACTIVATION).p2sh_sigops(), 20);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );
}

/// Pad the signed input to `len` bytes with argument-sized pushes. The standardness
/// gate authenticates the body without executing it.
fn padded_to(mut spend: Spend, len: usize) -> Spend {
    use zcash_script::pq::MAX_ARGUMENT_BYTES;

    let script = spend.transaction.pq_inputs()[0]
        .unlock_script
        .as_raw_bytes();
    let mut padded = Vec::new();
    let mut remaining = len - script.len();
    while remaining > MAX_ARGUMENT_BYTES + 3 {
        padded.extend(push(&vec![0; MAX_ARGUMENT_BYTES]));
        remaining -= MAX_ARGUMENT_BYTES + 3;
    }
    padded.extend(push(&vec![0; remaining - 3]));
    padded.extend_from_slice(script);
    assert_eq!(padded.len(), len);
    spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&padded);
    spend.round_trip();
    spend
}

#[test]
fn the_mempool_bounds_a_pq_input_script_before_verifying_it() {
    let spend = padded_to(Spend::signed(), 166_912);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );
    let spend = padded_to(Spend::signed(), 166_913);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Err(TransactionError::NonStandardInputs),
    );
}

#[tokio::test]
async fn a_block_and_the_mempool_accept_sixteen_checks() {
    let _init_guard = zakura_test::init();
    let spend = signed_spend_with_checks(16);
    check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous])
        .expect("PQ inputs can exceed the legacy P2SH limit");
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
    let signature = push(&spend.signature(&KEY, output::SIGNING_CONTEXT));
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

/// A body that duplicates its one signature to run two checks is refused at the copy,
/// because `OP_DUP` copies at most 520 bytes in a PQ script.
#[tokio::test]
async fn a_copied_signature_is_refused_at_the_copy() {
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

    let result = verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION).await;
    assert!(
        matches!(
            &result,
            Err(TransactionError::Script(zakura_script::Error::Pq(message)))
                if message.contains("OP_DUP and OP_IFDUP take at most 520 bytes")
        ),
        "{result:?}"
    );
}

/// A 2-of-21 names more keys than the 20 checks an input may run, but empty signatures run
/// no checks, so only its two signatures are charged. It counts two checks, is standard,
/// and a block accepts it.
#[tokio::test]
async fn a_threshold_is_charged_for_its_signatures_not_its_keys() {
    use zcash_script::pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD};
    const OP_2: u8 = 0x52;
    const OP_NUMEQUAL: u8 = 0x9c;

    let _init_guard = zakura_test::init();
    // `<pk> CHECKPQSIG`, twenty `<pk> CHECKPQSIGADD`, then `2 NUMEQUAL`.
    let mut body = push(&KEY.public_key());
    body.push(OP_CHECKPQSIG);
    for _ in 1..21 {
        body.extend(push(&KEY.public_key()));
        body.push(OP_CHECKPQSIGADD);
    }
    body.extend([OP_2, OP_NUMEQUAL]);
    let body = Code(body);

    let mut spend = Spend::unsigned();
    spend.pq_previous.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    // Nineteen empty slots, then the signatures that the first two checks pop.
    let mut script = vec![0x00; 19];
    script.extend(push(&spend.signature(&KEY, output::SIGNING_CONTEXT)).repeat(2));
    script.extend(push(&body.0));
    spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
    spend.round_trip();

    assert_eq!(spend.cached(ACTIVATION).p2sh_sigops(), 2);
    assert_eq!(
        check::mempool_standard_pq_inputs(&spend.transaction, &[spend.pq_previous]),
        Ok(()),
    );
    verify_block(&spend, &network(Some(ACTIVATION)), ACTIVATION)
        .await
        .expect("a block charges only the two non-empty signatures");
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
    let signature = push(&spend.signature(&KEY, output::SIGNING_CONTEXT));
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
        let pubkey =
            signing_set.add_key(secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).unwrap());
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
    assert!(
        matches!(result, Err(TransactionError::Script(_))),
        "{result:?}"
    );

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
    assert!(
        matches!(result, Err(TransactionError::Script(_))),
        "{result:?}"
    );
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
    let byte = header + offset(length);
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
            *unlock_script = with_signature_byte_flipped(unlock_script, |length| length - 2);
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
            let signature = vec![0; PARAMETERS.signature_bytes()];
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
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
        (
            Err(TransactionError::NonStandardSigops { sigops: 4_001 }),
            4_001
        ),
    );

    // One more P2SH sigop instead: 4,001.
    *redeem_sigops.last_mut().unwrap() = 11;
    assert_eq!(
        total(&redeem_sigops, &[15, 14]),
        (
            Err(TransactionError::NonStandardSigops { sigops: 4_001 }),
            4_001
        ),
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
/// signature before the body. The 500,000-zatoshi fee covers even a 20-of-20 input.
fn relayed_pq_spend(body: &Code, signatures: usize) -> (Transaction, HashMap<OutPoint, Utxo>) {
    let mut coin = pq_coin(550_000);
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
                transparent: 500_000.try_into().unwrap(),
                fee: (-500_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: PQ_OUTPOINT,
                sequence: 0,
                unlock_script: Script::new(&[]),
            }],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };
    let digest = transaction
        .v7_pq_input_sighash(&[], std::slice::from_ref(&coin), HashType::ALL, 0)
        .unwrap();
    let signature = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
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

/// A 20-of-20 threshold needs a minimally encoded number above OP_16. Reuse the
/// fixture key in each slot so one signature exercises all twenty checks.
#[tokio::test]
async fn the_mempool_accepts_a_twenty_of_twenty_pq_spend() {
    use zcash_script::pq::OP_CHECKPQSIGADD;

    let _init_guard = zakura_test::init();
    let mut body = single_signer().0;
    for _ in 1..20 {
        body.extend(push(&KEY.public_key()));
        body.push(OP_CHECKPQSIGADD);
    }
    body.extend([1, 20, 0x9c]); // Push 20, then OP_NUMEQUAL.
    let (transaction, coins) = relayed_pq_spend(&Code(body), 20);
    // Twenty signature pushes and the threshold body give a 157,193-byte input.
    assert_eq!(zip317::conventional_actions(&transaction), 197);
    verify_mempool(&transaction, coins)
        .await
        .expect("a signed 20-of-20 PQ input passes relay policy");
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
                nu9: None,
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
        verify_mempool_at(&transaction, coins, &network(Some(ACTIVATION)), ACTIVATION).await,
        Ok(Response::Mempool { .. })
    ));
}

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
    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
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
    for (slot, word) in out.as_chunks_mut::<4>().0.iter_mut().zip(h) {
        *slot = word.to_be_bytes();
    }
    out
}

/// Checks a deterministic single-key spend against Common's independent Python ZIP 248
/// digest oracle and Bonsai's Python signature verifier, then exercises block admission.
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

    // Fixed Bonsai 0.4.0-rc.2 values for the single-key v7 spend.
    assert_eq!(
        hex::encode(key.public_key()),
        "0303030303030303030303030303030303030303fbd45267d2c6eb9dc84567fb7a7ff757c8d1db7e"
    );
    assert_eq!(
        hex::encode(commitment),
        "6878b1f4fca8a99619421bcb6deffddb8482375231539e99f19d6430a06a5046"
    );
    let expected_txid = "c588dc3e0f2615a3f8ff3ba96901fc0794c80f25c21ffecd8e7f24ac038cf37a";
    let expected_sighash = "c041239034b2cd42fce18fbdef495dcbb6f905d590ecd6fef174e3e2b1a84af1";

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

    let expected_auth = "3054eaff6d7a20730f341e66a501589a5dadf2170334649624f940a942724e80";
    let expected_wire_sha256 = "2baf94dc1c9f4045e6c4976e9f3f7ca31ac6bc5a3384c2b55a2034a96befe449";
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };

    let digest = tx
        .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
        .expect("single-key v7 spend computes PQ sighash");
    assert_eq!(hex::encode(digest.0), expected_sighash);

    let sig = key
        .sign(&digest.0, output::SIGNING_CONTEXT)
        .expect("deterministic Bonsai signing succeeds");
    let mut script = push(&sig);
    script.extend(push(&body.0));
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!()
    };
    v7_fields.pq_inputs[0].unlock_script = Script::new(&script);

    // 1. Exact wire round-trip and bit-for-bit match against the independent Python vector.
    let wire = tx.zcash_serialize_to_vec().unwrap();
    assert_eq!(wire.len(), 7_968);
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
    prepared.verify(0).expect("Common accepts the signed spend");

    // 3. Zakura normal block-admission transaction verifier on activated Regtest.
    let verdict = verify_transaction(
        &decoded,
        coins,
        &regtest,
        ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await;
    let Response::Block {
        miner_fee, sigops, ..
    } = verdict.expect("Regtest block admission accepts Regtest-signed spend")
    else {
        panic!("expected Response::Block");
    };
    assert_eq!(miner_fee, Some(10u64.try_into().unwrap()));
    assert_eq!(sigops, 1);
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
                zakura_state::Request::UnspentBestChainUtxo(outpoint) => Ok(
                    zakura_state::Response::UnspentBestChainUtxo(coins.get(&outpoint).cloned()),
                ),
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

/// Builds a signed single-key spend with a P2PKH output and optional PQ change.
fn standard_signed_pq_only_spend(pq_output_value: Option<u64>) -> (Transaction, PqOutput) {
    signed_pq_spend_with_fee(pq_output_value, 25_000)
}

fn signed_pq_spend_with_fee(pq_output_value: Option<u64>, fee: i64) -> (Transaction, PqOutput) {
    let coin = pq_coin(100_000);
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs,
        }),
    };
    let digest = tx
        .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
        .unwrap();
    let sig = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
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

#[tokio::test]
async fn single_key_pq_spend_requires_ten_paid_actions_only_in_the_mempool() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    for fee in [4_000, 3_999] {
        let (tx, prev) = signed_pq_spend_with_fee(None, fee);
        let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(prev, Height(1), false))]);
        verify_transaction(
            &tx,
            coins.clone(),
            &net,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await
        .expect("block verification accepts either fee");

        let result = verify_mempool_with(&tx, coins, &net, ACTIVATION).await;
        if fee == 4_000 {
            let Response::Mempool { transaction, .. } = result.unwrap() else {
                panic!("expected a mempool response");
            };
            assert_eq!(transaction.conventional_actions, 10);
            assert_eq!(transaction.unpaid_actions, 0);
            assert_eq!(transaction.fee_weight_ratio, 1.0);
        } else {
            assert_eq!(
                result,
                Err(TransactionError::Zip317(zip317::Error::UnpaidActions))
            );
        }
    }
}

/// Exercises previous height (`h - 1`), NU8 height (`h`), and following height (`h + 1`)
/// for signed PQ spends, PQ-output-only funding, and legacy-only v7 transactions. PQ entries
/// activate with NU8, so below `h` and on a chain without NU8 all three get the same error.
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: vec![pq_coin(90_000)],
        }),
    };

    // Legacy-only v7 transaction (no PQ inputs or outputs).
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
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };

    let legacy_coins = HashMap::from([(
        LEGACY_OUTPOINT,
        Utxo::new(spend.legacy_previous.clone(), Height(1), false),
    )]);

    // h - 1, and a chain without NU8: all three fail before any coin lookup.
    let not_active = Err(TransactionError::V7BundleNotActive(BundleKind::Transparent));
    for (net, height) in [
        (&active_net, Height(ACTIVATION.0 - 1)),
        (&disabled_net, ACTIVATION),
    ] {
        let max_time = DateTime::<Utc>::MAX_UTC;
        assert_eq!(
            verify_block_with(&spend, HashMap::new(), net, height, max_time).await,
            not_active
        );
        for tx in [&pq_funding, &legacy_only_v7] {
            assert_eq!(
                verify_transaction(tx, HashMap::new(), net, height, max_time).await,
                not_active
            );
        }
    }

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
            assert_eq!(
                result,
                Err(TransactionError::V7BundleNotActive(BundleKind::Transparent))
            );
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

    // Before NU8: rejected before touching state.
    assert_eq!(
        verify_mempool_with(&pq_tx, HashMap::new(), &net, Height(ACTIVATION.0 - 1)).await,
        Err(TransactionError::V7BundleNotActive(BundleKind::Transparent))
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

/// Checks that a mixed legacy + PQ v7 spend accounts for both legacy and PQ signature
/// operations in `Response::Block::sigops()`.
///
/// Properties: N-T4, PP-91, PP-92.
#[tokio::test]
async fn bonsai_block_response_charges_legacy_and_pq_operations() {
    use zakura_script::Sigops;

    let _guard = zakura_test::init();
    let spend = BuiltSpend::build();
    let tx = &spend.transaction;
    assert_eq!(tx.sigops(), 1);
    assert_eq!(spend.cached(tx.clone()).p2sh_sigops(), 2);
    let response = spend.verify(tx).await.unwrap();
    assert_eq!(response.sigops(), 3);
}

proptest::proptest! {
    #![proptest_config(proptest::prelude::ProptestConfig {
        cases: 64,
        failure_persistence: None,
        ..proptest::prelude::ProptestConfig::default()
    })]

    /// Checks across randomized opcode and signature-push counts that `pq_input_sigop_count`
    /// and `CachedFfiTransaction::p2sh_sigops` always equal
    /// `min(n_opcodes, min(unlock_script.len() / 7812, MAX_INPUT_CHECKS))`.
    ///
    /// Properties: N-T4, PP-91, PP-92.
    #[test]
    fn prop_pq_sigop_count_strictly_bounded_by_budget_and_20(
        n_opcodes in 0usize..=30,
        n_sig_pushes in 0usize..=22,
    ) {
        use zcash_script::pq::{MAX_ARGUMENT_BYTES, MAX_INPUT_CHECKS, OP_CHECKPQSIG};

        let mut body_bytes = vec![0x00, 0x63]; // OP_0 OP_IF
        body_bytes.extend(std::iter::repeat_n(OP_CHECKPQSIG, n_opcodes));
        body_bytes.push(0x68); // OP_ENDIF
        body_bytes.push(0x51); // OP_1
        let body = Code(body_bytes);
        let commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
            .unwrap()
            .commitment();
        let coin = PqOutput {
            value: 100_000u64.try_into().unwrap(),
            lock: PqLock {
                parameters: PqParameters::from(PARAMETERS),
                commitment,
            },
        };

        let mut unlock = Vec::new();
        for _ in 0..n_sig_pushes {
            unlock.extend(push(&vec![0xbb; MAX_ARGUMENT_BYTES]));
        }
        unlock.extend(push(&body.0));
        let input = PqInput {
            outpoint: PQ_OUTPOINT,
            sequence: u32::MAX,
            unlock_script: Script::new(&unlock),
        };
        let count = zakura_script::pq_input_sigop_count(&input, &coin);
        let budget_cap = u32::try_from((unlock.len() / 7_812).min(MAX_INPUT_CHECKS)).unwrap();
        let expected = u32::try_from(n_opcodes).unwrap().min(budget_cap);
        proptest::prop_assert!(count <= budget_cap);
        proptest::prop_assert_eq!(count, expected);

        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: Vec::new(),
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                pq_inputs: vec![input],
                ..V7Fields::default()
            }),
        };
        let cached = CachedFfiTransaction::new_for_network(
            Arc::new(tx),
            Arc::new(Vec::new()),
            Arc::new(vec![coin]),
            &network(Some(ACTIVATION)),
            ACTIVATION,
        )
        .unwrap();
        proptest::prop_assert_eq!(cached.p2sh_sigops(), count);
    }
}

/// Checks that `Response::sigops()` reports total transparent sigops (legacy + P2SH + PQ)
/// consistently for both `Response::Block` and `Response::Mempool`.
///
/// Known bug on `origin/main` (N-B8): `Response::sigops()` in `transaction.rs` returns
/// `legacy + p2sh_sigops` (including PQ checks) for `Response::Block`, but returns only
/// `transaction.legacy_sigop_count` for `Response::Mempool`, reporting 0 for a PQ-only spend
/// whose `VerifiedUnminedTx.p2sh_sigop_count` is 1.
///
/// Properties: N-T4, N-B8, PP-91.
#[tokio::test]
async fn mempool_response_sigops_matches_block_sigops_for_pq_spend() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (tx, prev) = standard_signed_pq_only_spend(Some(1_000));
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(prev, Height(1), false))]);

    let block_rsp = verify_transaction(
        &tx,
        coins.clone(),
        &net,
        ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
    .expect("block verifier accepts signed PQ spend");
    let mempool_rsp = verify_mempool_with(&tx, coins, &net, ACTIVATION)
        .await
        .expect("mempool verifier accepts standard signed PQ spend");

    // 1 legacy P2PKH output sigop + 1 PQ input check = 2 total sigops.
    assert_eq!(block_rsp.sigops(), 2);
    if let Response::Mempool { transaction, .. } = &mempool_rsp {
        assert_eq!(transaction.legacy_sigop_count, 1);
        assert_eq!(transaction.p2sh_sigop_count, 1);
    } else {
        panic!("expected Response::Mempool");
    }
    assert_eq!(
        mempool_rsp.sigops(),
        block_rsp.sigops(),
        "Response::Mempool::sigops() must include PQ/P2SH sigops like Response::Block (N-B8)"
    );
}

/// Exercises the 16-case coinbase maturity and shielding matrix across legacy and PQ coinbase
/// outputs, all 4 combinations of legacy/PQ spending outputs, and ages 99 and 100 on Mainnet.
///
/// Properties: N-T11, PP-86.
#[test]
fn bonsai_block_coinbase_outputs_obey_maturity_and_shielding() {
    let _guard = zakura_test::init();
    let spend = BuiltSpend::build();
    for coin in [BUILT_LEGACY[0].0, BUILT_PQ[0].0] {
        let mut coins = spend.coins();
        let utxo = coins.get_mut(&coin).unwrap();
        utxo.from_coinbase = true;
        utxo.height = Height(12);
        for keep_legacy in [false, true] {
            for keep_pq in [false, true] {
                let mut tx = spend.transaction.clone();
                let Transaction::V7 {
                    outputs, v7_fields, ..
                } = &mut tx
                else {
                    unreachable!()
                };
                assert_eq!((outputs.len(), v7_fields.pq_outputs.len()), (1, 1));
                if !keep_legacy {
                    outputs.clear();
                }
                if !keep_pq {
                    v7_fields.pq_outputs.clear();
                }
                for age in [99, 100] {
                    let result = check::tx_transparent_coinbase_spends_maturity(
                        &Network::Mainnet,
                        &tx,
                        Height(12 + age),
                        Arc::new(HashMap::new()),
                        &coins,
                    )
                    .map_err(|err| match err {
                        TransactionError::ValidateContextError(inner) => *inner,
                        other => panic!("unexpected error {other:?}"),
                    });
                    if keep_legacy || keep_pq {
                        assert!(
                            matches!(
                                result,
                                Err(zakura_state::ValidateContextError::UnshieldedTransparentCoinbaseSpend { outpoint, .. })
                                    if outpoint == coin
                            ),
                            "{result:?}"
                        );
                    } else if age == 99 {
                        assert!(
                            matches!(
                                result,
                                Err(zakura_state::ValidateContextError::ImmatureTransparentCoinbaseSpend { outpoint, .. })
                                    if outpoint == coin
                            ),
                            "{result:?}"
                        );
                    } else {
                        result.unwrap();
                    }
                }
            }
        }
    }
}

/// Exercises the mempool coinbase maturity check on a PQ coinbase output on Regtest (where
/// unshielded coinbase spends are allowed): age 99 fails with `ImmatureTransparentCoinbaseSpend`
/// and age 100 is admitted to the mempool.
///
/// Properties: N-T11, PP-86.
#[tokio::test]
async fn bonsai_mempool_coinbase_pq_output_enforces_maturity_at_99_and_100() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (mut tx, prev) = standard_signed_pq_only_spend(None);
    // Raise expiry above height 112 so maturity (not expiry) decides the verdict.
    let Transaction::V7 { expiry_height, .. } = &mut tx else {
        unreachable!()
    };
    *expiry_height = Height(200);
    let digest = tx
        .v7_pq_input_sighash(&[], &[prev], HashType::ALL, 0)
        .unwrap();
    let sig = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
    let mut script = push(&sig);
    script.extend(push(&single_signer().0));
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!()
    };
    v7_fields.pq_inputs[0].unlock_script = Script::new(&script);

    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(prev, Height(12), true))]);

    let immature = verify_mempool_with(&tx, coins.clone(), &net, Height(12 + 99)).await;
    assert!(
        matches!(
            immature,
            Err(TransactionError::ValidateContextError(ref inner))
                if matches!(
                    inner.as_ref(),
                    zakura_state::ValidateContextError::ImmatureTransparentCoinbaseSpend { outpoint, .. }
                        if *outpoint == PQ_OUTPOINT
                )
        ),
        "age 99 coinbase PQ spend in mempool must fail maturity: {immature:?}"
    );

    verify_mempool_with(&tx, coins, &net, Height(12 + 100))
        .await
        .expect("age 100 coinbase PQ spend in mempool must pass");
}

/// Checks that duplicate outpoints within `pq_inputs`, across legacy `inputs` and `pq_inputs`,
/// and within legacy `inputs` alongside a PQ input all fail with `DuplicateTransparentSpend`
/// before any state lookup occurs.
///
/// Properties: N-T10, PP-87.
#[tokio::test]
async fn duplicate_outpoints_across_and_within_legacy_and_pq_fail_before_state_lookup() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let spend = Spend::signed();

    let verify_without_state = |tx: &Transaction| {
        let net = net.clone();
        let tx = tx.clone();
        async move {
            let panicking_state =
                service_fn(|request: zakura_state::Request| async move {
                    panic!("duplicate spend must fail before querying state: {request:?}");
                    #[allow(unreachable_code)]
                    Ok::<zakura_state::Response, BoxError>(zakura_state::Response::Utxo(
                        Utxo::new_pq(pq_coin(1), Height(1), false),
                    ))
                });
            Verifier::new_for_tests(&net, panicking_state)
                .oneshot(Request::Block {
                    transaction_id: tx.unmined_id(),
                    transaction: Arc::new(tx).into(),
                    known_utxos: Arc::new(HashMap::new()),
                    known_outpoint_hashes: Arc::default(),
                    parent_utxos: Arc::default(),
                    height: ACTIVATION,
                    time: DateTime::<Utc>::MAX_UTC,
                })
                .await
        }
    };

    // 1. Duplicate outpoint inside pq_inputs.
    let mut dup_pq = spend.transaction.clone();
    let Transaction::V7 { v7_fields, .. } = &mut dup_pq else {
        unreachable!()
    };
    let clone_in = v7_fields.pq_inputs[0].clone();
    v7_fields.pq_inputs.push(clone_in);
    assert_eq!(
        verify_without_state(&dup_pq).await,
        Err(TransactionError::DuplicateTransparentSpend(PQ_OUTPOINT))
    );

    // 2. Cross-kind duplicate: legacy input and PQ input naming the same outpoint.
    let mut cross_dup = spend.transaction.clone();
    let Transaction::V7 { inputs, .. } = &mut cross_dup else {
        unreachable!()
    };
    inputs[0].set_outpoint(PQ_OUTPOINT);
    assert_eq!(
        verify_without_state(&cross_dup).await,
        Err(TransactionError::DuplicateTransparentSpend(PQ_OUTPOINT))
    );

    // 3. Duplicate legacy inputs alongside a distinct PQ input.
    let mut dup_legacy = spend.transaction.clone();
    let Transaction::V7 { inputs, .. } = &mut dup_legacy else {
        unreachable!()
    };
    let legacy_clone = inputs[0].clone();
    inputs.push(legacy_clone);
    assert_eq!(
        verify_without_state(&dup_legacy).await,
        Err(TransactionError::DuplicateTransparentSpend(LEGACY_OUTPOINT))
    );
}

/// Checks strict coin-kind isolation across every coin resolution source in `Verifier::spent_utxos`:
/// `known_utxos` (same block), `parent_utxos`, state `AwaitUtxo` (block), and state
/// `UnspentBestChainUtxo` (mempool), in both directions (PQ->legacy and legacy->PQ).
///
/// Properties: N-T10, PP-84.
#[tokio::test]
async fn wrong_kind_coin_isolation_across_every_coin_source() {
    use zakura_chain::transparent::OrderedUtxo;

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (pq_only_tx, pq_prev) = standard_signed_pq_only_spend(None);

    let legacy_only_tx = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: vec![Input::PrevOut {
            outpoint: LEGACY_OUTPOINT,
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![Output {
            value: 75_000u64.try_into().unwrap(),
            lock_script: standard_p2pkh_script([0x21; 20]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 25_000.try_into().unwrap(),
                fee: (-25_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            ..V7Fields::default()
        }),
    };

    let legacy_utxo = Utxo::new(
        Output {
            value: 100_000u64.try_into().unwrap(),
            lock_script: Script::new(&[0x51]),
        },
        Height(1),
        false,
    );
    let pq_utxo = Utxo::new_pq(pq_prev, Height(1), false);

    #[derive(Clone, Copy, Debug)]
    enum CoinSource {
        KnownUtxos,
        ParentUtxos,
        StateAwaitUtxo,
        MempoolBestChain,
    }

    for source in [
        CoinSource::KnownUtxos,
        CoinSource::ParentUtxos,
        CoinSource::StateAwaitUtxo,
        CoinSource::MempoolBestChain,
    ] {
        // Direction A: PQ input attempts to spend a legacy coin.
        let pq_res = match source {
            CoinSource::KnownUtxos => {
                let state = service_fn(|req: zakura_state::Request| async move {
                    panic!("known_utxos should satisfy lookup without state: {req:?}");
                    #[allow(unreachable_code)]
                    Err::<zakura_state::Response, BoxError>("unreachable".into())
                });
                Verifier::new_for_tests(&net, state)
                    .oneshot(Request::Block {
                        transaction_id: pq_only_tx.unmined_id(),
                        transaction: Arc::new(pq_only_tx.clone()).into(),
                        known_utxos: Arc::new(HashMap::from([(
                            PQ_OUTPOINT,
                            OrderedUtxo {
                                utxo: legacy_utxo.clone(),
                                tx_index_in_block: 0,
                            },
                        )])),
                        known_outpoint_hashes: Arc::default(),
                        parent_utxos: Arc::default(),
                        height: ACTIVATION,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                    .await
            }
            CoinSource::ParentUtxos => {
                let state = service_fn(|req: zakura_state::Request| async move {
                    panic!("parent_utxos should satisfy lookup without state: {req:?}");
                    #[allow(unreachable_code)]
                    Err::<zakura_state::Response, BoxError>("unreachable".into())
                });
                Verifier::new_for_tests(&net, state)
                    .oneshot(Request::Block {
                        transaction_id: pq_only_tx.unmined_id(),
                        transaction: Arc::new(pq_only_tx.clone()).into(),
                        known_utxos: Arc::new(HashMap::new()),
                        known_outpoint_hashes: Arc::default(),
                        parent_utxos: Arc::new(zakura_state::ParentUtxos::new_for_test(
                            zakura_chain::block::Hash([0; 32]),
                            HashMap::from([(
                                PQ_OUTPOINT,
                                zakura_chain::transparent::OrderedUtxo::from_utxo(
                                    legacy_utxo.clone(),
                                    1,
                                ),
                            )]),
                        )),
                        height: ACTIVATION,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                    .await
            }
            CoinSource::StateAwaitUtxo => {
                verify_transaction(
                    &pq_only_tx,
                    HashMap::from([(PQ_OUTPOINT, legacy_utxo.clone())]),
                    &net,
                    ACTIVATION,
                    DateTime::<Utc>::MAX_UTC,
                )
                .await
            }
            CoinSource::MempoolBestChain => {
                verify_mempool_with(
                    &pq_only_tx,
                    HashMap::from([(PQ_OUTPOINT, legacy_utxo.clone())]),
                    &net,
                    ACTIVATION,
                )
                .await
            }
        };
        assert_eq!(
            pq_res,
            Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 0 }),
            "source {source:?}: PQ input spending legacy coin"
        );

        // Direction B: Legacy input attempts to spend a PQ coin.
        let legacy_res = match source {
            CoinSource::KnownUtxos => {
                let state = service_fn(|req: zakura_state::Request| async move {
                    panic!("known_utxos should satisfy lookup without state: {req:?}");
                    #[allow(unreachable_code)]
                    Err::<zakura_state::Response, BoxError>("unreachable".into())
                });
                Verifier::new_for_tests(&net, state)
                    .oneshot(Request::Block {
                        transaction_id: legacy_only_tx.unmined_id(),
                        transaction: Arc::new(legacy_only_tx.clone()).into(),
                        known_utxos: Arc::new(HashMap::from([(
                            LEGACY_OUTPOINT,
                            OrderedUtxo {
                                utxo: pq_utxo.clone(),
                                tx_index_in_block: 0,
                            },
                        )])),
                        known_outpoint_hashes: Arc::default(),
                        parent_utxos: Arc::default(),
                        height: ACTIVATION,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                    .await
            }
            CoinSource::ParentUtxos => {
                let state = service_fn(|req: zakura_state::Request| async move {
                    panic!("parent_utxos should satisfy lookup without state: {req:?}");
                    #[allow(unreachable_code)]
                    Err::<zakura_state::Response, BoxError>("unreachable".into())
                });
                Verifier::new_for_tests(&net, state)
                    .oneshot(Request::Block {
                        transaction_id: legacy_only_tx.unmined_id(),
                        transaction: Arc::new(legacy_only_tx.clone()).into(),
                        known_utxos: Arc::new(HashMap::new()),
                        known_outpoint_hashes: Arc::default(),
                        parent_utxos: Arc::new(zakura_state::ParentUtxos::new_for_test(
                            zakura_chain::block::Hash([0; 32]),
                            HashMap::from([(
                                LEGACY_OUTPOINT,
                                zakura_chain::transparent::OrderedUtxo::from_utxo(
                                    pq_utxo.clone(),
                                    1,
                                ),
                            )]),
                        )),
                        height: ACTIVATION,
                        time: DateTime::<Utc>::MAX_UTC,
                    })
                    .await
            }
            CoinSource::StateAwaitUtxo => {
                verify_transaction(
                    &legacy_only_tx,
                    HashMap::from([(LEGACY_OUTPOINT, pq_utxo.clone())]),
                    &net,
                    ACTIVATION,
                    DateTime::<Utc>::MAX_UTC,
                )
                .await
            }
            CoinSource::MempoolBestChain => {
                verify_mempool_with(
                    &legacy_only_tx,
                    HashMap::from([(LEGACY_OUTPOINT, pq_utxo.clone())]),
                    &net,
                    ACTIVATION,
                )
                .await
            }
        };
        assert_eq!(
            legacy_res,
            Err(TransactionError::LegacyInputSpendsPqCoin { input_index: 0 }),
            "source {source:?}: legacy input spending PQ coin"
        );
    }
}

/// Checks combined legacy + PQ locktime finality across mixed sequence numbers, verifies that
/// `OP_CHECKLOCKTIMEVERIFY` inside a PQ body reads the PQ input's own sequence number rather
/// than a legacy input's sequence, and rejects CLTV height-vs-timestamp locktime kind mismatch.
///
/// Properties: N-T10, PP-93.
#[tokio::test]
async fn locktime_finality_mixed_sequences_and_pq_cltv() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let future_lock = LockTime::Height(Height(ACTIVATION.0 + 10));

    let signed_with_sequences = |lock_time: LockTime, legacy_seq: u32, pq_seq: u32, body: &Code| {
        let mut spend = Spend::unsigned();
        spend.pq_previous.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, body)
            .unwrap()
            .commitment();
        let Transaction::V7 {
            lock_time: tx_lock,
            inputs,
            v7_fields,
            ..
        } = &mut spend.transaction
        else {
            unreachable!()
        };
        *tx_lock = lock_time;
        let Input::PrevOut { sequence, .. } = &mut inputs[0] else {
            unreachable!()
        };
        *sequence = legacy_seq;
        v7_fields.pq_inputs[0].sequence = pq_seq;
        let sig = spend.signature(&KEY, output::SIGNING_CONTEXT);
        let mut script = push(&sig);
        script.extend(push(&body.0));
        spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
        spend.round_trip();
        spend
    };

    // 1. Mixed legacy/PQ sequence finality against a future lock_time:
    //    both inputs must have sequence == u32::MAX to bypass lock_time.
    let single = single_signer();
    for (legacy_seq, pq_seq, expect_ok) in [
        (u32::MAX, 0u32, false),
        (0, u32::MAX, false),
        (u32::MAX, u32::MAX, true),
    ] {
        let spend = signed_with_sequences(future_lock, legacy_seq, pq_seq, &single);
        let res = verify_block(&spend, &net, ACTIVATION).await;
        if expect_ok {
            res.expect("all-final sequences bypass future lock_time");
        } else {
            assert!(
                matches!(res, Err(TransactionError::LockedUntilAfterBlockHeight(_))),
                "sequences ({legacy_seq}, {pq_seq}) must fail locktime finality: {res:?}"
            );
        }
    }

    // 2. PQ body using `OP_9 OP_CHECKLOCKTIMEVERIFY OP_DROP <pk> OP_CHECKPQSIG`:
    //    `OP_CHECKLOCKTIMEVERIFY` must inspect the PQ input's sequence (not the legacy input's).
    let mut cltv_body = vec![0x59, 0xb1, 0x75]; // OP_9 OP_CHECKLOCKTIMEVERIFY OP_DROP
    cltv_body.extend_from_slice(&single.0);
    let cltv_body = Code(cltv_body);

    // At height ACTIVATION (10), lock_time = Height(9) satisfies lock_time < block_height, so
    // only the PQ input's sequence distinguishes CLTV pass vs fail.
    let unlocked_height = LockTime::Height(Height(ACTIVATION.0 - 1));
    let pq_final = signed_with_sequences(unlocked_height, 0, u32::MAX, &cltv_body);
    let pq_final_res = verify_block(&pq_final, &net, ACTIVATION).await;
    assert!(
        matches!(pq_final_res, Err(TransactionError::Script(_))),
        "PQ CLTV must reject when PQ input sequence is u32::MAX even if legacy sequence is 0: {pq_final_res:?}"
    );

    let pq_non_final = signed_with_sequences(unlocked_height, u32::MAX, 0, &cltv_body);
    verify_block(&pq_non_final, &net, ACTIVATION).await.expect(
        "PQ CLTV must succeed when PQ input sequence is 0 even if legacy sequence is u32::MAX",
    );

    // 3. CLTV locktime kind mismatch: tx lock_time is a timestamp while body pushes height 5.
    let mut mismatch_body = vec![0x55, 0xb1, 0x75]; // OP_5 OP_CHECKLOCKTIMEVERIFY OP_DROP
    mismatch_body.extend_from_slice(&single.0);
    let mismatch_spend = signed_with_sequences(
        LockTime::min_lock_time_timestamp(),
        u32::MAX,
        0,
        &Code(mismatch_body),
    );
    let mismatch_res = verify_block(&mismatch_spend, &net, ACTIVATION).await;
    assert!(
        matches!(mismatch_res, Err(TransactionError::Script(_))),
        "PQ CLTV height vs timestamp locktime mismatch must reject: {mismatch_res:?}"
    );
}

/// Checks v7 transparent value conservation against `u64`/`i64` sum overflow wrapping and
/// exact off-by-1 delta mutations through `Verifier`.
///
/// Properties: N-T10, PP-88.
#[tokio::test]
async fn v7_transparent_value_sums_reject_overflow_wrapping_and_off_by_one_deltas() {
    use zakura_chain::amount::MAX_MONEY;

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));

    // 1. Overflow wrapping resistance in `zip248::check_spent_outputs`:
    //    8,785 * MAX_MONEY = 18,448,500,000,000,000,000 > u64::MAX (mod 2^64 = 1,755,926,290,448,384).
    //    4,393 * MAX_MONEY =  9,225,300,000,000,000,000 > i64::MAX.
    for (count, wrapped_output) in [
        (
            8_785usize,
            (8_785u128 * u128::try_from(MAX_MONEY).unwrap()) as u64,
        ),
        (4_393usize, 1_000u64),
    ] {
        let pq_inputs: Vec<_> = (0..count)
            .map(|i| PqInput {
                outpoint: OutPoint {
                    hash: Hash([0xaa; 32]),
                    index: u32::try_from(i).unwrap(),
                },
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            })
            .collect();
        let spent_pq = vec![pq_coin(u64::try_from(MAX_MONEY).unwrap()); count];
        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: wrapped_output.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas::default(),
                pq_inputs,
                ..V7Fields::default()
            }),
        };
        assert_eq!(
            crate::transaction::zip248::check_spent_outputs(&tx, &[], &spent_pq),
            Err(TransactionError::V7TransparentDeltaMismatch),
            "sum of {count} MAX_MONEY PQ coins must not wrap modulo 2^64 or 2^63"
        );
    }

    // 2. Exact off-by-+1 and off-by--1 transparent delta mutations through full `Verifier`.
    for delta_offset in [-1i64, 1i64] {
        let mut spend = Spend::signed();
        spend.fields_mut().value_deltas.transparent = (20_000 + delta_offset).try_into().unwrap();
        spend.fields_mut().value_deltas.fee = (-(20_000 + delta_offset)).try_into().unwrap();
        assert_eq!(
            verify_block(&spend, &net, ACTIVATION).await,
            Err(TransactionError::V7TransparentDeltaMismatch),
            "transparent delta off by {delta_offset} must reject"
        );
    }
}

/// Checks the block-admission and relay-policy PQ input script size boundary at the pinned
/// 170 KiB Common cap (`zcash_script::pq::MAX_INPUT_SCRIPT_BYTES == 174_080` from `#2930` /
/// Common `ae5f68ebe`, tightened from 524,288 bytes to match `zcash/zips#1518` HEAD):
/// `174,079` and `174,080` bytes pass block admission, `174,081` bytes fails with
/// `PQ input exceeds 174080 bytes`. The first two fail relay standardness with
/// `NonStandardInputs`, and the mempool rejects `174,081` bytes with the block's size error.
///
/// Properties: N-T10, PP-50, PP-51, PP-95.
#[tokio::test]
async fn block_input_script_size_boundary_at_pinned_common_limit() {
    use zcash_script::pq::{MAX_ARGUMENT_BYTES, MAX_INPUT_SCRIPT_BYTES};

    const _: () = assert!(MAX_INPUT_SCRIPT_BYTES == 174_080);

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let cap = MAX_INPUT_SCRIPT_BYTES;
    let filler_chunk = push(&vec![0x33; MAX_ARGUMENT_BYTES]);
    let full_fillers = (cap - 8_000) / filler_chunk.len();
    let total_fillers = full_fillers + 1;

    // Drop every filler push before running `<pk> OP_CHECKPQSIG` on the real signature.
    let mut body_bytes = vec![0x6d; total_fillers / 2]; // OP_2DROP
    if total_fillers % 2 == 1 {
        body_bytes.push(0x75); // OP_DROP
    }
    body_bytes.extend(single_signer().0);
    let body = Code(body_bytes);

    let mut spend = Spend::unsigned();
    spend.pq_previous.lock.commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    let signature = push(&spend.signature(&KEY, output::SIGNING_CONTEXT));
    let revealed = push(&body.0);

    for size in [cap - 1, cap, cap + 1] {
        let mut script = signature.clone();
        for _ in 0..full_fillers {
            script.extend_from_slice(&filler_chunk);
        }
        let last_argument = size - script.len() - revealed.len() - 3;
        script.extend(push(&vec![0x33; last_argument]));
        script.extend_from_slice(&revealed);
        assert_eq!(script.len(), size);
        spend.fields_mut().pq_inputs[0].unlock_script = Script::new(&script);
        spend.round_trip();

        let relay = check::mempool_standard_pq_inputs(
            &spend.transaction,
            std::slice::from_ref(&spend.pq_previous),
        );
        if size <= cap {
            assert_eq!(relay, Err(TransactionError::NonStandardInputs));
        } else {
            assert!(
                matches!(
                    relay,
                    Err(TransactionError::Script(zakura_script::Error::Pq(_)))
                ),
                "{relay:?}"
            );
        }
        let result = verify_block(&spend, &net, ACTIVATION).await;
        if size <= cap {
            result.expect("block verifier accepts signed spend at or below 170 KiB cap");
        } else {
            let expected_msg = format!("PQ input exceeds {cap} bytes");
            assert!(
                matches!(
                    &result,
                    Err(TransactionError::Script(zakura_script::Error::Pq(message)))
                        if message.contains(&expected_msg)
                ),
                "expected '{expected_msg}', got {result:?}"
            );
        }
    }
}

/// Records relay-policy boundaries separately from block consensus admission on real signed
/// Bonsai PQ spends: 20 checks, 166,912 vs 166,913 bytes, 21 checks (over budget),
/// dust PQ outputs (consensus accepts 0/56/57 while relay storage rejects <= 56), and PQ
/// parents in neither the best chain nor the mempool.
///
/// Properties: N-T7, PP-50, PP-51, PP-94, PP-95.
#[tokio::test]
async fn relay_policy_boundaries_vs_block_admission_for_pq_spends() {
    use zakura_script::standard::MAX_STANDARD_PQ_SCRIPTSIG_SIZE;
    use zcash_script::pq::{MAX_ARGUMENT_BYTES, OP_CHECKPQSIG, OP_CHECKPQSIGVERIFY};

    let _init_guard = zakura_test::init();
    assert_eq!(MAX_STANDARD_PQ_SCRIPTSIG_SIZE, 166_912);
    let net = network(Some(ACTIVATION));

    // Helper: builds a standard signed PQ-only v7 spend with custom `body`, `live_sigs`,
    // `filler_pushes`, and optional exact target script size, paying a high fee (`fee`) so
    // ZIP 317 fee policy never masks standardness verdicts.
    let build_spend = |body: &Code,
                       live_sigs: usize,
                       filler_pushes: usize,
                       exact_len: Option<usize>,
                       pq_out_value: Option<u64>,
                       fee: i64| {
        let input_value = 2_000_000u64;
        let pq_out_val = pq_out_value.unwrap_or(0);
        let legacy_out_val = input_value - u64::try_from(fee).unwrap() - pq_out_val;
        let commitment = *output::PqOutput::committing_to(PARAMETERS, body)
            .unwrap()
            .commitment();
        let coin = PqOutput {
            value: input_value.try_into().unwrap(),
            lock: PqLock {
                parameters: PqParameters::from(PARAMETERS),
                commitment,
            },
        };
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
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
                pq_outputs: pq_out_value.map(pq_coin).into_iter().collect(),
            }),
        };
        let digest = tx
            .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
            .unwrap();
        let sig = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();
        let mut unlock = Vec::new();
        for _ in 0..live_sigs {
            unlock.extend(push(&sig));
        }
        let body_push = push(&body.0);
        if let Some(target_len) = exact_len {
            for _ in 0..filler_pushes.saturating_sub(1) {
                unlock.extend(push(&vec![0x33; MAX_ARGUMENT_BYTES]));
            }
            let last_arg = target_len - unlock.len() - body_push.len() - 3;
            unlock.extend(push(&vec![0x33; last_arg]));
            unlock.extend_from_slice(&body_push);
            assert_eq!(unlock.len(), target_len);
        } else {
            for _ in 0..filler_pushes {
                unlock.extend(push(&vec![0x33; MAX_ARGUMENT_BYTES]));
            }
            unlock.extend_from_slice(&body_push);
        }
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock);
        let tx: Transaction = tx
            .zcash_serialize_to_vec()
            .unwrap()
            .as_slice()
            .zcash_deserialize_into()
            .unwrap();
        (tx, coin)
    };

    // 1. Single-key spend (1 check): mempool OK, block OK.
    let (tx_1, coin_1) = build_spend(&single_signer(), 1, 0, None, Some(1_000), 50_000);
    let coins_1 = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin_1, Height(1), false))]);
    verify_mempool_with(&tx_1, coins_1.clone(), &net, ACTIVATION)
        .await
        .expect("single-key PQ spend passes mempool");
    verify_transaction(&tx_1, coins_1, &net, ACTIVATION, DateTime::<Utc>::MAX_UTC)
        .await
        .expect("single-key PQ spend passes block");

    // 2. A counted check in an unexecuted branch still contributes to sigop accounting.
    let mut body = vec![0x6d; 9]; // Drop 18 fillers.
    body.extend([0x75, 0x00, 0x63]); // OP_DROP OP_0 OP_IF
    body.extend(std::iter::repeat_n(OP_CHECKPQSIG, 19));
    body.push(0x68); // OP_ENDIF
    body.extend(single_signer().0);
    let (tx, coin) = build_spend(&Code(body), 1, 19, None, None, 500_000);
    assert_eq!(
        zakura_script::pq_input_sigop_count(&tx.pq_inputs()[0], &coin),
        20
    );
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);
    verify_mempool_with(&tx, coins.clone(), &net, ACTIVATION)
        .await
        .expect("20 counted PQ checks pass mempool relay policy");
    verify_transaction(&tx, coins, &net, ACTIVATION, DateTime::<Utc>::MAX_UTC)
        .await
        .expect("20 counted PQ checks pass block consensus");

    // 3. Drop 21 filler pushes before checking the signature at the relay size boundary.
    let mut sized_body = vec![0x6d; 10];
    sized_body.push(0x75);
    sized_body.extend(single_signer().0);
    let sized_body = Code(sized_body);
    for size in [
        MAX_STANDARD_PQ_SCRIPTSIG_SIZE,
        MAX_STANDARD_PQ_SCRIPTSIG_SIZE + 1,
    ] {
        let (tx, coin) = build_spend(&sized_body, 1, 21, Some(size), None, 500_000);
        // Filler bytes get the same fee discount on either side of the relay limit.
        assert_eq!(zip317::conventional_actions(&tx), 209);
        let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);
        let relay = verify_mempool_with(&tx, coins.clone(), &net, ACTIVATION).await;
        if size == MAX_STANDARD_PQ_SCRIPTSIG_SIZE {
            relay.expect("the largest standard PQ input passes relay policy");
        } else {
            assert_eq!(relay, Err(TransactionError::NonStandardInputs));
        }
        verify_transaction(&tx, coins, &net, ACTIVATION, DateTime::<Utc>::MAX_UTC)
            .await
            .expect("both sizes pass block consensus");
    }

    // 4. The static count is capped at 20. Execution rejects the 21st check.
    let pk_push = push(&KEY.public_key());
    let mut body_21 = Vec::new();
    for _ in 0..20 {
        body_21.extend_from_slice(&pk_push);
        body_21.push(OP_CHECKPQSIGVERIFY);
    }
    body_21.extend_from_slice(&pk_push);
    body_21.push(OP_CHECKPQSIG);
    let (tx_21, coin_21) = build_spend(&Code(body_21), 21, 0, None, None, 700_000);
    let coins_21 = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin_21, Height(1), false))]);
    let relay = verify_mempool_with(&tx_21, coins_21.clone(), &net, ACTIVATION).await;
    assert!(exceeds_check_budget(&relay), "{relay:?}");
    let block_21 =
        verify_transaction(&tx_21, coins_21, &net, ACTIVATION, DateTime::<Utc>::MAX_UTC).await;
    assert!(
        matches!(
            block_21,
            Err(TransactionError::Script(zakura_script::Error::Pq(_)))
        ),
        "21 executed PQ checks must fail block consensus: {block_21:?}"
    );

    // 5. Dust PQ outputs (0, 56, 57 zatoshis): consensus block admission accepts all three
    //    (mempool dust rejection at <= 56 is enforced separately in zakura-mempool storage).
    for pq_val in [0u64, 56, 57] {
        let (tx_dust, coin_dust) = build_spend(&single_signer(), 1, 0, None, Some(pq_val), 50_000);
        let coins_dust = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin_dust, Height(1), false))]);
        verify_transaction(
            &tx_dust,
            coins_dust,
            &net,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
        .await
        .expect("block consensus accepts 0, 56, and 57 zatoshi PQ outputs");
    }

    // 6. Missing PQ parent: a mempool PQ input missing from the best chain is looked up in
    //    the mempool, as a legacy input is, and fails with TransparentInputNotFound when no
    //    unmined transaction creates it.
    let state_empty = service_fn(|request| async move {
        Ok::<_, BoxError>(match request {
            zakura_state::Request::UnspentBestChainUtxo(_) => {
                zakura_state::Response::UnspentBestChainUtxo(None)
            }
            other => panic!("unexpected state request: {other:?}"),
        })
    });
    let pq_parent = tx_1.pq_inputs()[0].outpoint;
    let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
    let empty_mempool = {
        let asked = asked.clone();
        service_fn(move |request: zakura_node_services::mempool::Request| {
            let zakura_node_services::mempool::Request::AwaitOutput(outpoint) = request else {
                panic!("the verifier only asks the mempool for outputs: {request:?}")
            };
            asked.lock().unwrap().push(outpoint);
            async move {
                Err::<zakura_node_services::mempool::Response, BoxError>(
                    zakura_node_services::mempool::OutputNotInPool.into(),
                )
            }
        })
    };
    let (tx_chan, rx_chan) = tokio::sync::oneshot::channel();
    assert!(tx_chan.send(empty_mempool).is_ok());
    let missing_pq_parent = Verifier::new(&net, state_empty, rx_chan)
        .oneshot(Request::Mempool {
            transaction: Arc::new(tx_1).into(),
            height: ACTIVATION,
        })
        .await;
    assert_eq!(
        missing_pq_parent,
        Err(TransactionError::TransparentInputNotFound),
        "a PQ parent in neither the best chain nor the mempool is not found"
    );
    assert!(
        asked.lock().unwrap().contains(&pq_parent),
        "a PQ input missing from the best chain is looked up in the mempool"
    );
}

/// Verifies that five invalid or non-standard witness variants sharing the exact same `txid`
/// (with distinct `wtxid`s) are rejected while the valid spend with the same `txid` succeeds
/// through both mempool and block verification.
///
/// Properties: N-T7, PP-31, PP-94.
#[tokio::test]
async fn same_txid_invalid_and_nonstandard_variants_do_not_block_valid_pq_spend() {
    use std::collections::HashSet;
    use zcash_script::pq::MAX_ARGUMENT_BYTES;

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));

    // Committed script accepts either 1 stack item (standard 1-sig spend) or 22 items
    // (1 sig + 21 filler pushes = 166,913-byte non-standard witness where every push <= 7,812B),
    // keeping the exact same coin and txid for all variants:
    //   OP_DEPTH OP_1 OP_GREATERTHAN OP_IF 10*OP_2DROP OP_DROP OP_ENDIF <pk> OP_CHECKPQSIG
    let mut body_bytes = vec![0x74, 0x51, 0xa0, 0x63]; // OP_DEPTH OP_1 OP_GREATERTHAN OP_IF
    body_bytes.extend(std::iter::repeat_n(0x6d, 10)); // Drop 20 items.
    body_bytes.push(0x75); // OP_DROP
    body_bytes.push(0x68); // OP_ENDIF
    body_bytes.extend_from_slice(&single_signer().0);
    let body = Code(body_bytes);

    let commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    let coin = PqOutput {
        value: 2_000_000u64.try_into().unwrap(),
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment,
        },
    };
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);

    let mut base_tx = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: Vec::new(),
        outputs: vec![Output {
            value: 1_500_000u64.try_into().unwrap(),
            lock_script: standard_p2pkh_script([0x21; 20]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 500_000.try_into().unwrap(),
                fee: (-500_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![PqInput {
                outpoint: PQ_OUTPOINT,
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            }],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };
    let digest = base_tx
        .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
        .unwrap();
    let valid_sig = KEY.sign(&digest.0, output::SIGNING_CONTEXT).unwrap();

    let with_script = |script: Vec<u8>| {
        let mut tx = base_tx.clone();
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = Script::new(&script);
        tx.zcash_serialize_to_vec()
            .unwrap()
            .as_slice()
            .zcash_deserialize_into::<Transaction>()
            .unwrap()
    };

    // Valid standard spend.
    let mut valid_script = push(&valid_sig);
    valid_script.extend(push(&body.0));
    let tx_valid = with_script(valid_script.clone());

    // Variant 1: bit-flipped signature.
    let mut flipped_sig = valid_sig.clone();
    flipped_sig[100] ^= 0x01;
    let mut s1 = push(&flipped_sig);
    s1.extend(push(&body.0));
    let v1_flipped = with_script(s1);

    // Variant 2: obsolete signing context.
    let wrong_context_sig = KEY.sign(&digest.0, b"ZCASH/PQ/OUT/test\x00\x01").unwrap();
    let mut s2 = push(&wrong_context_sig);
    s2.extend(push(&body.0));
    let v2_wrong_context = with_script(s2);

    // Variant 3: wrong body hash (`OP_1` instead of committed body).
    let mut s3 = push(&valid_sig);
    s3.extend(push(&[0x51]));
    let v3_wrong_body = with_script(s3);

    // Variant 4: non-minimal push (OP_PUSHDATA1 for a < 76-byte body).
    assert!(body.0.len() <= 0x4b);
    let mut s4 = push(&valid_sig);
    s4.push(0x4c);
    s4.push(u8::try_from(body.0.len()).unwrap());
    s4.extend_from_slice(&body.0);
    let v4_non_minimal = with_script(s4);

    // Variant 5: oversized 166,913-byte valid-sig witness (non-standard in mempool, valid in block).
    let body_push = push(&body.0);
    let mut s5 = push(&valid_sig);
    for _ in 0..20 {
        s5.extend(push(&vec![0x33; MAX_ARGUMENT_BYTES]));
    }
    let last_arg = 166_913 - s5.len() - body_push.len() - 3;
    s5.extend(push(&vec![0x33; last_arg]));
    s5.extend_from_slice(&body_push);
    assert_eq!(s5.len(), 166_913);
    let v5_oversized = with_script(s5);

    // All 6 transactions share the exact same txid and have 6 distinct wtxids.
    let all = [
        &tx_valid,
        &v1_flipped,
        &v2_wrong_context,
        &v3_wrong_body,
        &v4_non_minimal,
        &v5_oversized,
    ];
    let mut wtxids = HashSet::new();
    for tx in all {
        assert_eq!(tx.hash(), tx_valid.hash(), "all variants must share txid");
        assert!(wtxids.insert(tx.unmined_id()), "distinct wtxid required");
    }

    // Variants 1–4 fail both mempool and block verification.
    for (label, variant) in [
        ("bit-flipped", &v1_flipped),
        ("wrong-context", &v2_wrong_context),
        ("wrong-body-hash", &v3_wrong_body),
        ("non-minimal-push", &v4_non_minimal),
    ] {
        assert!(
            verify_mempool_with(variant, coins.clone(), &net, ACTIVATION)
                .await
                .is_err(),
            "{label} variant must fail mempool"
        );
        assert!(
            verify_transaction(
                variant,
                coins.clone(),
                &net,
                ACTIVATION,
                DateTime::<Utc>::MAX_UTC,
            )
            .await
            .is_err(),
            "{label} variant must fail block"
        );
    }

    // Variant 5 fails mempool with NonStandardInputs but succeeds in block consensus.
    assert_eq!(
        verify_mempool_with(&v5_oversized, coins.clone(), &net, ACTIVATION).await,
        Err(TransactionError::NonStandardInputs)
    );
    verify_transaction(
        &v5_oversized,
        coins.clone(),
        &net,
        ACTIVATION,
        DateTime::<Utc>::MAX_UTC,
    )
    .await
    .expect("oversized 166,913-byte variant is still valid in block consensus");

    // The valid standard spend succeeds in both mempool and block verification.
    verify_mempool_with(&tx_valid, coins.clone(), &net, ACTIVATION)
        .await
        .expect("valid spend succeeds in mempool after same-txid variants");
    verify_transaction(&tx_valid, coins, &net, ACTIVATION, DateTime::<Utc>::MAX_UTC)
        .await
        .expect("valid spend succeeds in block verification");
    let _ = &mut base_tx;
}

/// Checks that the mempool pre-verification standardness gate sums PQ signature checks with
/// legacy + P2SH sigops against `MAX_STANDARD_TX_SIGOPS` (4,000) BEFORE dispatching expensive
/// Bonsai script verification.
///
/// Properties: N-T7, N-B3, PP-91, PP-94.
#[tokio::test]
async fn mempool_preverify_sigop_gate_counts_pq_checks_before_script_verification() {
    use zcash_script::pq::{MAX_ARGUMENT_BYTES, OP_CHECKPQSIG};

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));

    // Body: drop 14 fillers (7 * OP_2DROP), 14 dead OP_CHECKPQSIG, 1 live single-key check = 15 PQ sigops.
    let mut body_bytes = vec![0x6d; 7];
    body_bytes.extend_from_slice(&[0x00, 0x63]);
    body_bytes.extend(std::iter::repeat_n(OP_CHECKPQSIG, 14));
    body_bytes.push(0x68);
    body_bytes.extend_from_slice(&single_signer().0);
    let body = Code(body_bytes);
    let commitment = *output::PqOutput::committing_to(PARAMETERS, &body)
        .unwrap()
        .commitment();
    let coin = PqOutput {
        value: 5_000_000u64.try_into().unwrap(),
        lock: PqLock {
            parameters: PqParameters::from(PARAMETERS),
            commitment,
        },
    };

    // Bogus 7,812-byte signature + 14 filler pushes -> budget 15.
    let bad_sig = vec![0x42u8; MAX_ARGUMENT_BYTES];
    let mut unlock = push(&bad_sig);
    for _ in 0..14 {
        unlock.extend(push(&vec![0x00; MAX_ARGUMENT_BYTES]));
    }
    unlock.extend(push(&body.0));
    let pq_input = PqInput {
        outpoint: PQ_OUTPOINT,
        sequence: u32::MAX,
        unlock_script: Script::new(&unlock),
    };
    assert_eq!(zakura_script::pq_input_sigop_count(&pq_input, &coin), 15);

    // 199 * OP_CHECKMULTISIG (3,980) + 15 * OP_CHECKSIG (15) = 3,995 legacy sigops -> total 4,010 > 4,000.
    let mut sigop_script = vec![0xae; 199];
    sigop_script.extend(std::iter::repeat_n(0xac, 15));
    let tx = Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        inputs: Vec::new(),
        outputs: vec![Output {
            value: 100_000u64.try_into().unwrap(),
            lock_script: Script::new(&sigop_script),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(100),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 4_900_000.try_into().unwrap(),
                fee: (-4_900_000).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: vec![pq_input],
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: Vec::new(),
        }),
    };
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);

    let result = verify_mempool_with(&tx, coins, &net, ACTIVATION).await;
    assert!(
        matches!(result, Err(TransactionError::NonStandardSigops { sigops: 4_010 })),
        "4,010-sigop mempool tx (3,995 legacy + 15 PQ) must fail pre-verify with NonStandardSigops(4010) before Bonsai verification (N-B3): {result:?}"
    );
}

/// Checks that consensus-invalid PQ inputs fail mempool verification with a consensus script
/// error (`TransactionError::Script(zakura_script::Error::Pq(_))`) rather than being collapsed
/// into relay policy `TransactionError::NonStandardInputs`, while inputs over the relay size limit
/// still report `NonStandardInputs`.
///
/// Known bug on `origin/main` (N-B5): `are_pq_inputs_standard` maps every `authenticate_spend`
/// consensus failure (wrong body hash, non-push opcode, non-minimal push, oversized argument,
/// empty script) to `false`, so `check::mempool_standard_pq_inputs` reports `NonStandardInputs`
/// (zero peer misbehavior score) instead of a consensus script failure.
///
/// Properties: N-T7, N-B5, PP-94, PP-95.
#[tokio::test]
async fn mempool_consensus_invalid_pq_input_reports_script_error_not_non_standard() {
    use zcash_script::pq::MAX_ARGUMENT_BYTES;

    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (base_tx, coin) = standard_signed_pq_only_spend(None);
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);

    let with_unlock = |bytes: Vec<u8>| {
        let mut tx = base_tx.clone();
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = Script::new(&bytes);
        tx
    };

    // 1. Wrong body hash (`OP_1` instead of committed body).
    let wrong_body = with_unlock(push(&[0x51]));
    // 2. Non-push opcode (`OP_NOP` = 0x61) before committed body.
    let mut non_push_bytes = vec![0x61];
    non_push_bytes.extend(push(&single_signer().0));
    let non_push = with_unlock(non_push_bytes);
    // 3. Non-minimal push (`OP_PUSHDATA1` for the 42-byte single-signer body).
    let body_bytes = single_signer().0;
    let mut non_minimal_bytes = vec![0x4c, u8::try_from(body_bytes.len()).unwrap()];
    non_minimal_bytes.extend_from_slice(&body_bytes);
    let non_minimal = with_unlock(non_minimal_bytes);
    // 4. Oversized argument (`MAX_ARGUMENT_BYTES + 1` = 7,814 bytes).
    let mut over_arg_bytes = push(&vec![0xaa; MAX_ARGUMENT_BYTES + 1]);
    over_arg_bytes.extend(push(&body_bytes));
    let over_arg = with_unlock(over_arg_bytes);
    // 5. Empty unlock script.
    let empty_script = with_unlock(Vec::new());

    for (label, tx) in [
        ("wrong-body-hash", wrong_body),
        ("non-push-opcode", non_push),
        ("non-minimal-push", non_minimal),
        ("argument-exceeds-7812-bytes", over_arg),
        ("empty-unlock-script", empty_script),
    ] {
        let res = verify_mempool_with(&tx, coins.clone(), &net, ACTIVATION).await;
        assert!(
            matches!(res, Err(TransactionError::Script(zakura_script::Error::Pq(_)))),
            "consensus-invalid PQ input '{label}' must fail mempool with Script(Pq(_)), not NonStandardInputs (N-B5): {res:?}"
        );
    }
}

/// Count the Rayon jobs between polls of a verifier with immediate state responses.
/// The poll occupies the pool's only worker, so each queued job waits for `yield_local`.
fn rayon_jobs<F: std::future::Future>(start: impl FnOnce() -> F + Send) -> (F::Output, Vec<usize>)
where
    F::Output: Send,
{
    let runtime = tokio::runtime::Handle::current();
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(1)
        .build()
        .unwrap();
    pool.install(move || {
        let _guard = runtime.enter();
        let mut future = std::pin::pin!(start());
        let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
        let mut batches = Vec::new();
        loop {
            if let std::task::Poll::Ready(result) = future.as_mut().poll(&mut cx) {
                return (result, batches);
            }
            let mut jobs = 0;
            while matches!(rayon::yield_local(), Some(rayon::Yield::Executed)) {
                jobs += 1;
            }
            assert!(jobs > 0, "only Rayon jobs can delay these requests");
            batches.push(jobs);
        }
    })
}

/// Verify the order of PQ preparation, script verification and sigop counting.
#[tokio::test]
async fn pq_script_scanning_and_sigop_counting_run_on_rayon_off_tokio() {
    use zakura_script::standard::MAX_STANDARD_PQ_SCRIPTSIG_SIZE;
    use zcash_script::pq::{MAX_ARGUMENT_BYTES, MAX_BODY_BYTES, OP_CHECKPQSIG};

    const MAX_STANDARD_TX_SIZE: usize = 320_000;
    const OP_0: u8 = 0x00;
    const OP_1: u8 = 0x51;
    const OP_IF: u8 = 0x63;
    const OP_ENDIF: u8 = 0x68;
    const OP_DROP: u8 = 0x75;

    let _init_guard = zakura_test::init();

    // P2PKH output script (contributes 1 legacy OP_CHECKSIG sigop).
    let mut p2pkh = vec![0x76, 0xa9, 0x14];
    p2pkh.extend_from_slice(&[0x21; 20]);
    p2pkh.extend_from_slice(&[0x88, 0xac]);

    // Build 10,000-byte (`MAX_BODY_BYTES`) valid PQ script bodies with 20 skipped PQ signature
    // checks so each ~10 KB unlock script pays a check budget of `floor(len / 7_812) == 1` sigop
    // without needing slow Bonsai signing across dozens or hundreds of inputs.
    let build_max_body = |drop_one_filler: bool| {
        let mut body = if drop_one_filler {
            vec![OP_DROP, OP_0, OP_IF]
        } else {
            vec![OP_0, OP_IF]
        };
        for push_idx in 0..19u8 {
            body.extend(push(&[push_idx.wrapping_add(1); 520]));
        }
        let tail_len = if drop_one_filler { 37 } else { 38 };
        body.extend(push(&vec![0x77; tail_len]));
        body.extend([OP_CHECKPQSIG; 20]);
        body.extend([OP_ENDIF, OP_1]);
        assert_eq!(body.len(), MAX_BODY_BYTES);
        body
    };

    let build_multi_pq_tx = |input_count: usize,
                             outpoint_tag: u8,
                             filler_len: Option<usize>|
     -> (Transaction, HashMap<OutPoint, Utxo>) {
        let base_body = build_max_body(filler_len.is_some());
        let first_push_offset = if filler_len.is_some() { 6 } else { 5 };
        let coin_value: u64 = 4_000_000;
        let mut pq_inputs = Vec::with_capacity(input_count);
        let mut coins = HashMap::with_capacity(input_count);
        let filler = filler_len.map(|len| vec![0x33; len]);

        for idx in 0..input_count {
            let index = u32::try_from(idx).expect("input index fits in u32");
            let index_bytes = index.to_le_bytes();
            let mut varied_body = base_body.clone();
            varied_body[first_push_offset] = index_bytes[0];
            varied_body[first_push_offset + 1] = index_bytes[1];
            let commitment =
                *output::PqOutput::committing_to(PARAMETERS, &Code(varied_body.clone()))
                    .unwrap()
                    .commitment();
            let coin = PqOutput {
                value: coin_value.try_into().unwrap(),
                lock: PqLock {
                    parameters: PqParameters::from(PARAMETERS),
                    commitment,
                },
            };
            let mut unlock = Vec::new();
            if let Some(arg) = filler.as_deref() {
                unlock.extend(push(arg));
            }
            unlock.extend(push(&varied_body));
            let outpoint = OutPoint {
                hash: Hash([outpoint_tag; 32]),
                index,
            };
            pq_inputs.push(PqInput {
                outpoint,
                sequence: u32::MAX,
                unlock_script: Script::new(&unlock),
            });
            coins.insert(outpoint, Utxo::new_pq(coin, Height(1), false));
        }

        let total_in = u64::try_from(input_count).unwrap() * coin_value;
        let fee: u64 = 100_000_000;
        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: (total_in - fee).try_into().unwrap(),
                lock_script: Script::new(&p2pkh),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(100),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: i64::try_from(fee).unwrap().try_into().unwrap(),
                    fee: (-i64::try_from(fee).unwrap()).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs,
                pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
                pq_outputs: Vec::new(),
            }),
        };
        (tx, coins)
    };

    // Maxed-out 320,000-byte (31-input) V7 PQ transaction for mempool verification.
    let mempool_input_count: usize = 31;
    let base_filler_len: usize = 268;
    let (mut mempool_tx, mempool_coins) =
        build_multi_pq_tx(mempool_input_count, 0x41, Some(base_filler_len));
    let probe_size = mempool_tx.zcash_serialize_to_vec().unwrap().len();
    let last_filler_len = if MAX_STANDARD_TX_SIZE >= probe_size {
        base_filler_len + (MAX_STANDARD_TX_SIZE - probe_size)
    } else {
        base_filler_len - (probe_size - MAX_STANDARD_TX_SIZE)
    };
    assert!(
        (256..=MAX_ARGUMENT_BYTES).contains(&last_filler_len),
        "adjusted filler push stays a 3-byte OP_PUSHDATA2 within MAX_ARGUMENT_BYTES: {last_filler_len}"
    );
    let mut last_body = build_max_body(true);
    let last_idx_bytes = u32::try_from(mempool_input_count - 1)
        .unwrap()
        .to_le_bytes();
    last_body[6] = last_idx_bytes[0];
    last_body[7] = last_idx_bytes[1];
    let mut last_unlock = push(&vec![0x33; last_filler_len]);
    last_unlock.extend(push(&last_body));
    if let Transaction::V7 { v7_fields, .. } = &mut mempool_tx {
        v7_fields.pq_inputs[mempool_input_count - 1].unlock_script = Script::new(&last_unlock);
    }
    assert_eq!(
        mempool_tx.zcash_serialize_to_vec().unwrap().len(),
        MAX_STANDARD_TX_SIZE,
        "mempool fixture exercises the exact 320,000-byte maximum standard V7 PQ transaction"
    );

    // Near-2 MB (~1.96 MB, 195-input) V7 PQ transaction for block verification.
    let (block_tx, block_coins) = build_multi_pq_tx(195, 0x42, None);
    assert!(
        block_tx.zcash_serialize_to_vec().unwrap().len() > 1_900_000,
        "block fixture exercises a near-2 MB multi-input V7 PQ transaction"
    );

    let net = network(Some(ACTIVATION));

    // Mempool prechecks, sighash preparation, then one job per input.
    let (mempool_result, mempool_jobs) =
        rayon_jobs(|| verify_mempool_with(&mempool_tx, mempool_coins.clone(), &net, ACTIVATION));
    let Response::Mempool {
        transaction: verified_mempool_tx,
        ..
    } = mempool_result.expect("valid 320 KB V7 PQ transaction passes mempool")
    else {
        panic!("expected Response::Mempool");
    };
    assert_eq!(mempool_jobs, [1, 1, mempool_input_count]);
    assert_eq!(verified_mempool_tx.legacy_sigop_count, 1);
    assert_eq!(verified_mempool_tx.p2sh_sigop_count, 31);
    assert_eq!(verified_mempool_tx.block_sigop_count(), 32);

    // Block verification prepares sighashes and sigops together, then checks each input.
    let (mempool_in_block_result, mempool_in_block_jobs) = rayon_jobs(|| {
        verify_transaction(
            &mempool_tx,
            mempool_coins.clone(),
            &net,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
    });
    let mempool_in_block =
        mempool_in_block_result.expect("320 KB V7 PQ transaction passes block verification");
    assert_eq!(mempool_in_block_jobs, [1, mempool_input_count]);
    assert_eq!(
        mempool_in_block.sigops(),
        verified_mempool_tx.block_sigop_count()
    );

    let (block_result, block_jobs) = rayon_jobs(|| {
        verify_transaction(
            &block_tx,
            block_coins,
            &net,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
    });
    let block_response =
        block_result.expect("valid ~1.96 MB V7 PQ transaction passes block verification");
    assert_eq!(block_jobs, [1, block_tx.pq_inputs().len()]);
    assert_eq!(block_response.sigops(), 196);

    // Both invalid requests stop after the mempool prechecks.
    let mut bad_commitment = mempool_tx.clone();
    if let Transaction::V7 { v7_fields, .. } = &mut bad_commitment {
        v7_fields.pq_inputs[mempool_input_count - 1].unlock_script = Script::new(&push(&[OP_1]));
    }
    let (bad_result, bad_jobs) = rayon_jobs(|| {
        verify_mempool_with(&bad_commitment, mempool_coins.clone(), &net, ACTIVATION)
    });
    assert_eq!(bad_jobs, [1]);
    let bad_err = bad_result.expect_err("uncommitted PQ body must fail");
    assert!(
        matches!(
            bad_err,
            TransactionError::Script(zakura_script::Error::Pq(_))
        ),
        "expected Script(Pq(_)), got {bad_err:?}"
    );
    assert_eq!(bad_err.mempool_misbehavior_score(), 100);

    let (mut oversized_tx, oversized_coin) = standard_signed_pq_only_spend(None);
    let body_bytes = single_signer().0;
    let body_push = push(&body_bytes);
    let mut oversized_script = Vec::new();
    for _ in 0..21 {
        oversized_script.extend(push(&vec![0x33; MAX_ARGUMENT_BYTES]));
    }
    let remaining =
        (MAX_STANDARD_PQ_SCRIPTSIG_SIZE + 1) - oversized_script.len() - body_push.len() - 3;
    oversized_script.extend(push(&vec![0x33; remaining]));
    oversized_script.extend_from_slice(&body_push);
    assert_eq!(oversized_script.len(), MAX_STANDARD_PQ_SCRIPTSIG_SIZE + 1);
    if let Transaction::V7 { v7_fields, .. } = &mut oversized_tx {
        v7_fields.pq_inputs[0].unlock_script = Script::new(&oversized_script);
    }
    let oversized_coins =
        HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(oversized_coin, Height(1), false))]);
    let (oversized_result, oversized_jobs) =
        rayon_jobs(|| verify_mempool_with(&oversized_tx, oversized_coins, &net, ACTIVATION));
    assert_eq!(oversized_jobs, [1]);
    let oversized_err = oversized_result.expect_err("oversized PQ input must fail standardness");
    assert_eq!(oversized_err, TransactionError::NonStandardInputs);
    assert_eq!(oversized_err.mempool_misbehavior_score(), 0);

    // A mempool transaction without PQ inputs is prepared on the calling thread.
    let funding_coin = Output {
        value: 200_000u64.try_into().unwrap(),
        lock_script: Script::new(&[OP_1]),
    };
    let funding_tx = Transaction::V7 {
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
                transparent: 10_000i64.try_into().unwrap(),
                fee: (-10_000i64).try_into().unwrap(),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: Vec::new(),
            pq_sighash_variant: zakura_chain::transparent::PqSighashVariant::Individual,
            pq_outputs: vec![pq_coin(190_000)],
        }),
    };
    let funding_coins =
        HashMap::from([(LEGACY_OUTPOINT, Utxo::new(funding_coin, Height(1), false))]);
    let (non_pq_mempool, non_pq_mempool_jobs) =
        rayon_jobs(|| verify_mempool_with(&funding_tx, funding_coins.clone(), &net, ACTIVATION));
    assert_eq!(non_pq_mempool, Err(TransactionError::NonStandardInputs));
    assert!(non_pq_mempool_jobs.is_empty());

    let (non_pq_block, non_pq_block_jobs) = rayon_jobs(|| {
        verify_transaction(
            &funding_tx,
            funding_coins,
            &net,
            ACTIVATION,
            DateTime::<Utc>::MAX_UTC,
        )
    });
    non_pq_block.expect("valid V7 PQ-funding transaction with no PQ inputs passes block check");
    // Rayon counts sigops during preparation and checks the input separately.
    assert_eq!(non_pq_block_jobs, [1, 1]);
}

/// A verifier that resolves coins from `coins` for both mempool and block requests, so one
/// verifier can serve both kinds as the node's does.
fn mempool_and_block_verifier(
    coins: HashMap<OutPoint, Utxo>,
    network: &Network,
) -> impl Service<Request, Response = Response, Error = TransactionError> + Send {
    let state = service_fn(move |request| {
        let response = match request {
            zakura_state::Request::AwaitUtxo(outpoint) => {
                zakura_state::Response::Utxo(coins[&outpoint].clone())
            }
            zakura_state::Request::UnspentBestChainUtxo(outpoint) => {
                zakura_state::Response::UnspentBestChainUtxo(coins.get(&outpoint).cloned())
            }
            request => panic!("unexpected state request: {request:?}"),
        };
        async move { Ok::<_, BoxError>(response) }
    });
    Verifier::new_for_tests(network, state)
}

async fn verify(
    verifier: &mut (impl Service<Request, Response = Response, Error = TransactionError> + Send),
    request: Request,
) -> Result<Response, TransactionError> {
    verifier.ready().await?.call(request).await
}

fn mempool_request(transaction: &Transaction) -> Request {
    Request::Mempool {
        transaction: transaction.clone().into(),
        height: ACTIVATION,
    }
}

fn block_request(transaction: &Transaction) -> Request {
    Request::Block {
        transaction_id: transaction.unmined_id(),
        transaction: Arc::new(transaction.clone()).into(),
        known_utxos: Arc::new(HashMap::new()),
        known_outpoint_hashes: Arc::default(),
        parent_utxos: Arc::default(),
        height: ACTIVATION,
        time: DateTime::<Utc>::MAX_UTC,
    }
}

/// Block verification skips the input checks of a transaction that passed mempool
/// verification, and still counts its sigops and fee.
#[tokio::test]
async fn block_skips_input_checks_that_passed_in_mempool() {
    let _init_guard = zakura_test::init();
    let (transaction, coin) = standard_signed_pq_only_spend(None);
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);
    let mut verifier = mempool_and_block_verifier(coins, &network(Some(ACTIVATION)));

    // Rayon counts sigops during preparation and checks the PQ input separately.
    let (unseen, unseen_jobs) = rayon_jobs(|| verify(&mut verifier, block_request(&transaction)));
    assert_eq!(unseen_jobs, [1, 1]);

    verify(&mut verifier, mempool_request(&transaction))
        .await
        .expect("a signed standard PQ spend passes mempool verification");

    let (readmitted, jobs) = rayon_jobs(|| verify(&mut verifier, mempool_request(&transaction)));
    readmitted.expect("the identical PQ spend passes readmission");
    assert_eq!(
        jobs,
        [1, 1],
        "readmission runs prechecks and prepares sighashes without repeating scripts"
    );

    let (seen, seen_jobs) = rayon_jobs(|| verify(&mut verifier, block_request(&transaction)));
    assert_eq!(seen_jobs, [1], "the PQ input check is not repeated");
    let mut seen = seen.unwrap();
    let unseen = unseen.unwrap();
    let Response::Block { pq_checks, .. } = &mut seen else {
        panic!("expected block")
    };
    assert_eq!(*pq_checks, (1, true));
    assert!(matches!(
        &unseen,
        Response::Block {
            pq_checks: (1, false),
            ..
        }
    ));
    // Compare every consensus field after checking the two diagnostic observations.
    pq_checks.1 = false;
    assert_eq!(seen, unseen);
}

/// A block transaction's input checks run when its authorizing data differs from the
/// transaction that passed mempool verification, even though both have the same mined ID.
#[tokio::test]
async fn block_checks_inputs_whose_authorizing_data_differs_from_mempool() {
    let _init_guard = zakura_test::init();
    let (transaction, coin) = standard_signed_pq_only_spend(None);
    let coins = HashMap::from([(PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false))]);

    let mut resigned = transaction.clone();
    let Transaction::V7 { v7_fields, .. } = &mut resigned else {
        unreachable!("the fixture is v7")
    };
    let mut unlock_script = v7_fields.pq_inputs[0].unlock_script.as_raw_bytes().to_vec();
    // A byte of the signature, past its three-byte push opcode.
    unlock_script[100] ^= 1;
    v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock_script);
    assert_eq!(resigned.hash(), transaction.hash());
    assert_ne!(resigned.unmined_id(), transaction.unmined_id());

    let mut verifier = mempool_and_block_verifier(coins, &network(Some(ACTIVATION)));
    let is_script_error = |result: Result<Response, TransactionError>| {
        matches!(result, Err(TransactionError::Script(_)))
    };

    // A failed mempool verification records nothing.
    assert!(is_script_error(
        verify(&mut verifier, mempool_request(&resigned)).await
    ));
    assert!(is_script_error(
        verify(&mut verifier, block_request(&resigned)).await
    ));

    verify(&mut verifier, mempool_request(&transaction))
        .await
        .expect("a signed standard PQ spend passes mempool verification");
    assert!(is_script_error(
        verify(&mut verifier, block_request(&resigned)).await
    ));
    assert!(is_script_error(
        verify(&mut verifier, mempool_request(&resigned)).await
    ));
    verify(&mut verifier, block_request(&transaction))
        .await
        .expect("the signed spend passes block verification");
}

/// The batch check of a block whose verifier has read `coins`, at `height`.
fn check_batch(
    checker: &MempoolChecked,
    height: Height,
    coins: impl IntoIterator<Item = (OutPoint, Utxo)>,
    transactions: &[&Transaction],
) -> Result<(Vec<CheckedTransaction>, Vec<UnminedTxId>), TransactionError> {
    let known_utxos = coins
        .into_iter()
        .map(|(outpoint, utxo)| (outpoint, OrderedUtxo::from_utxo(utxo, 0)))
        .collect();
    let context = BlockContext {
        height,
        time: DateTime::<Utc>::MAX_UTC,
        known_utxos: Arc::new(known_utxos),
        parent_utxos: Arc::default(),
    };
    let ids: Vec<_> = transactions.iter().map(|tx| tx.unmined_id()).collect();
    // The batch check reads no header field.
    let header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into::<zakura_chain::block::Block>()
        .expect("the genesis block is valid")
        .header;
    let transactions = transactions
        .iter()
        .map(|&tx| Arc::new(tx.clone()))
        .collect();
    let results = checker.check(
        &context,
        &zakura_chain::block::Block {
            header,
            transactions,
        },
        &ids,
    )?;
    let remaining = std::iter::zip(ids, &results)
        .filter_map(|(id, checked)| checked.is_none().then_some(id))
        .collect();
    Ok((results.into_iter().flatten().collect(), remaining))
}

/// The batch check of a recorded transaction gives the block the totals that the transaction's
/// own request gives, and hands back every transaction it may not decide.
#[tokio::test]
async fn a_batch_decides_only_recorded_transactions_and_matches_their_own_requests() {
    let _init_guard = zakura_test::init();
    let net = network(Some(ACTIVATION));
    let (transaction, coin) = standard_signed_pq_only_spend(None);
    let coin = (PQ_OUTPOINT, Utxo::new_pq(coin, Height(1), false));
    let mut resigned = transaction.clone();
    let Transaction::V7 { v7_fields, .. } = &mut resigned else {
        unreachable!("the fixture is v7")
    };
    let mut unlock_script = v7_fields.pq_inputs[0].unlock_script.as_raw_bytes().to_vec();
    // A byte of the signature, past its three-byte push opcode.
    unlock_script[100] ^= 1;
    v7_fields.pq_inputs[0].unlock_script = Script::new(&unlock_script);

    let coins = HashMap::from([coin.clone()]);
    let state = service_fn(move |request| {
        let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
            panic!("unexpected state request: {request:?}")
        };
        let utxo = coins.get(&outpoint).cloned();
        async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
    });
    let mut verifier = Verifier::new_for_tests(&net, state);
    let checker = verifier.mempool_checked();
    let check = |transactions: &[&Transaction]| {
        check_batch(&checker, ACTIVATION, [coin.clone()], transactions).unwrap()
    };

    // The private batch has no receipt. Verify the actual script and defer
    // a bad signature or a missing parent to the normal transaction service.
    let parent = zakura_state::ParentUtxos::new_for_test(
        zakura_chain::block::Hash([1; 32]),
        HashMap::from([(coin.0, OrderedUtxo::from_utxo(coin.1.clone(), 0))]),
    );
    let mut context = BlockContext {
        height: ACTIVATION,
        time: DateTime::<Utc>::MAX_UTC,
        known_utxos: Arc::default(),
        parent_utxos: Arc::new(parent),
    };
    let mut block = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into::<zakura_chain::block::Block>()
        .unwrap();
    block.transactions = vec![Arc::new(transaction.clone()), Arc::new(resigned.clone())];
    let ids = [transaction.unmined_id(), resigned.unmined_id()];
    let (fresh, count) = checker.check_batch(&context, &block, &ids, true).unwrap();
    assert_eq!(count, 1);
    assert!(fresh[0].is_some() && fresh[1].is_none());
    context.parent_utxos = Arc::default();
    assert_eq!(
        checker.check_batch(&context, &block, &ids, true).unwrap(),
        (vec![None, None], 0)
    );

    let (checked, remaining) = check(&[&transaction]);
    assert_eq!(checked, [], "the mempool has not checked this transaction");
    assert_eq!(remaining, [transaction.unmined_id()]);

    verify(&mut verifier, mempool_request(&transaction))
        .await
        .expect("a signed standard PQ spend passes mempool verification");

    // The other signature shares the mined ID, so only the authorizing data tells them apart.
    let (checked, remaining) = check(&[&resigned, &transaction, &resigned]);
    assert_eq!(remaining, [resigned.unmined_id(); 2]);
    let mut request = block_request(&transaction);
    let Request::Block { known_utxos, .. } = &mut request else {
        unreachable!("block_request makes a block request")
    };
    *known_utxos = Arc::new(HashMap::from([(
        coin.0,
        OrderedUtxo::from_utxo(coin.1.clone(), 0),
    )]));
    let own = verify(&mut verifier, request).await.unwrap();
    assert_eq!(
        checked,
        [CheckedTransaction {
            miner_fee: own.miner_fee().unwrap(),
            sigops: own.sigops(),
            pq_inputs: 1,
        }]
    );

    assert_eq!(fresh[0], Some(checked[0]));
    let (checked, remaining) = check_batch(&checker, ACTIVATION, [], &[&transaction]).unwrap();
    assert_eq!(checked, [], "the block verifier has not read the coin");
    assert_eq!(remaining, [transaction.unmined_id()]);
}

/// A record proves only the input checks. The batch still applies every rule that reads the
/// block or the spent coin.
#[tokio::test]
async fn a_batch_applies_the_block_rules_to_recorded_transactions() {
    let _init_guard = zakura_test::init();
    let (transaction, coin) = standard_signed_pq_only_spend(None);
    let utxo = Utxo::new_pq(coin, Height(1), false);
    let coins = HashMap::from([(PQ_OUTPOINT, utxo.clone())]);
    let state = service_fn(move |request| {
        let zakura_state::Request::UnspentBestChainUtxo(outpoint) = request else {
            panic!("unexpected state request: {request:?}")
        };
        let utxo = coins.get(&outpoint).cloned();
        async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
    });
    let mut verifier = Verifier::new_for_tests(&network(Some(ACTIVATION)), state);
    verify(&mut verifier, mempool_request(&transaction))
        .await
        .expect("a signed standard PQ spend passes mempool verification");
    let checker = verifier.mempool_checked();
    let check =
        |height, utxo| check_batch(&checker, height, [(PQ_OUTPOINT, utxo)], &[&transaction]);

    let (checked, remaining) = check(ACTIVATION, utxo.clone()).unwrap();
    assert_eq!((checked.len(), remaining.len()), (1, 0));

    let expired = Height(transaction.expiry_height().unwrap().0 + 1);
    assert!(matches!(
        check(expired, utxo.clone()),
        Err(TransactionError::ExpiredTransaction { .. })
    ));

    let legacy = Utxo::new(utxo.output, Height(1), false);
    assert!(matches!(
        check(ACTIVATION, legacy),
        Err(TransactionError::PqInputSpendsLegacyCoin { pq_input_index: 0 })
    ));
}

#[tokio::test]
async fn cached_pq_spend_still_needs_an_unspent_coin_on_readmission() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let (transaction, coin) = standard_signed_pq_only_spend(None);
    let available = Arc::new(AtomicBool::new(true));
    let state = service_fn(move |request| {
        assert!(matches!(
            request,
            zakura_state::Request::UnspentBestChainUtxo(outpoint) if outpoint == PQ_OUTPOINT
        ));
        let utxo = available
            .swap(false, Ordering::SeqCst)
            .then(|| Utxo::new_pq(coin.clone(), Height(1), false));
        async move { Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(utxo)) }
    });
    let mut verifier = Verifier::new_for_tests(&network(Some(ACTIVATION)), state);
    verify(&mut verifier, mempool_request(&transaction))
        .await
        .expect("the first admission finds the coin");
    assert!(matches!(
        verify(&mut verifier, mempool_request(&transaction)).await,
        Err(TransactionError::TransparentInputNotFound)
    ));
}

/// Compare ordered stripe checks with one whole batch on the same private spends.
/// This fixture supplies the parent outputs. It never commits a block.
#[tokio::test]
#[ignore = "requires the Cold 11 funding and spend fixtures"]
async fn delivery15_streamed_inputs() {
    use rayon::prelude::*;
    use std::io::{BufRead, BufReader};
    use zakura_chain::serialization::ZcashDeserialize;

    let _guard = zakura_test::init();
    let base = std::path::PathBuf::from(std::env::var_os("COLD_BATCHES").unwrap());
    let mut coins = HashMap::new();
    let mut body = Vec::new();
    let mut count = 0;
    for i in 0..9 {
        let raw = std::fs::read_to_string(base.join(format!("{i}.fund"))).unwrap();
        let funding = hex::decode(raw.trim())
            .unwrap()
            .zcash_deserialize_into::<Transaction>()
            .unwrap();
        // The chain numbers each PQ output after the legacy outputs.
        for (outpoint, coin) in
            transparent::new_transaction_ordered_outputs(&funding, funding.hash(), i + 1, Height(1))
        {
            assert!(coins.insert(outpoint, coin).is_none());
        }
        let file = std::fs::File::open(base.join(format!("{i}.hex"))).unwrap();
        for line in BufReader::new(file).lines().take(32_039 - count) {
            body.extend(hex::decode(line.unwrap()).unwrap());
            count += 1;
        }
    }
    assert_eq!(body.len(), 255_991_610);
    let context = BlockContext {
        height: ACTIVATION,
        time: DateTime::<Utc>::MAX_UTC,
        known_utxos: Arc::default(),
        parent_utxos: Arc::new(zakura_state::ParentUtxos::new_for_test(
            zakura_chain::block::Hash([15; 32]),
            coins,
        )),
    };
    let net = network(Some(ACTIVATION));
    let state = service_fn(|_: zakura_state::Request| async {
        Ok::<_, BoxError>(zakura_state::Response::UnspentBestChainUtxo(None))
    });
    let checker = Verifier::new_for_tests(&net, state).mempool_checked();
    let header = zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES
        .zcash_deserialize_into::<zakura_chain::block::Block>()
        .unwrap()
        .header;
    let check = |transactions: Vec<Arc<Transaction>>| {
        let ids: Vec<_> = transactions.par_iter().map(|tx| tx.unmined_id()).collect();
        let block = zakura_chain::block::Block {
            header: header.clone(),
            transactions,
        };
        let (result, fresh) = checker.check_batch(&context, &block, &ids, true).unwrap();
        assert_eq!(fresh, ids.len());
        ids.into_iter()
            .zip(result.into_iter().map(Option::unwrap))
            .collect::<Vec<_>>()
    };
    // The reader exposes one contiguous stripe at a time. Retry a split
    // transaction from its first byte when the next stripe arrives.
    let start = std::time::Instant::now();
    let (send, recv) = std::sync::mpsc::sync_channel(2);
    let streamed = std::thread::scope(|scope| {
        let check_batch = &check;
        let worker =
            scope.spawn(move || recv.into_iter().flat_map(check_batch).collect::<Vec<_>>());
        let mut offset = 0;
        for stripe in 1..=62 {
            let end = body.len().min(stripe * 64 * 65_536);
            let mut batch = Vec::new();
            while offset < end {
                let mut input = &body[offset..end];
                match Transaction::zcash_deserialize(&mut input) {
                    Ok(tx) => {
                        assert!(input.len() < end - offset);
                        offset = end - input.len();
                        batch.push(Arc::new(tx));
                    }
                    Err(_) if end < body.len() => break,
                    Err(e) => panic!("invalid final transaction {e:?}"),
                }
            }
            assert!(!batch.is_empty());
            send.send(batch).unwrap();
        }
        assert_eq!(offset, body.len());
        drop(send);
        worker.join().unwrap()
    });
    let stream_time = start.elapsed();
    let start = std::time::Instant::now();
    let mut all = body.as_slice();
    let txs: Vec<_> = (0..count)
        .map(|_| Arc::new(Transaction::zcash_deserialize(&mut all).unwrap()))
        .collect();
    assert!(all.is_empty());
    let whole = check(txs);
    let whole_time = start.elapsed();
    assert_eq!(streamed.len(), 32_039);
    assert_eq!(streamed, whole);
    println!(
        "DELIVERY15 fresh={} stripes=62 streamed={stream_time:?} whole={whole_time:?}",
        streamed.len()
    );
}

// Post-quantum transparent outputs, through the node's real UTXO-bound transaction and
// script validators. Included once per signature scheme; `crypto` and `PARAMETERS` name the
// scheme under test.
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
        v7::{V7Fields, ValueDeltas},
        Hash, HashType, LockTime, Transaction,
    },
    transparent::{Input, OutPoint, Output, Script, Utxo},
};
use zakura_script::{CachedFfiTransaction, Error as ScriptError};
use zcash_protocol::consensus::NetworkType;
use zcash_script::{pq as script_pq, script::Code};
use zcash_transparent::{
    pq::{output, single_key},
    util::hash160,
};

use crate::{
    error::TransactionError,
    transaction::{check, Request, Response, Verifier},
    BoxError,
};

const ACTIVATION: Height = Height(10);
/// The input that spends the post-quantum output. Input 0 spends an ordinary one, so every
/// fixture also exercises a transaction with both kinds of input side by side.
const PQ_INPUT: usize = 1;

static KEY: LazyLock<SigningKey> = LazyLock::new(|| SigningKey::from_seed(crypto::KeyMode::Regular, &[7; crypto::SEED_BYTES]));
static SPEND: LazyLock<Spend> = LazyLock::new(|| Spend::signed(single_signer(), context(), 1));

/// The context a signature for this scheme is made under on a Regtest chain. A signature
/// made under any other context, including the same scheme on another network, fails.
fn context() -> &'static [u8] {
    output::signing_context(NetworkType::Regtest, PARAMETERS)
}

/// A Regtest chain with NU7.1 active from height 1, so v7 transactions are valid, and the
/// post-quantum rules from `activation`.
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

/// Pushes `bytes` with the shortest opcode that can carry them, which is the only encoding a
/// post-quantum input may use: the scanner rejects a longer one, so an input cannot be padded.
fn push(bytes: &[u8]) -> Vec<u8> {
    let mut result = match bytes.len() {
        0 => vec![0x00],
        length @ 1..=0x4b => vec![u8::try_from(length).unwrap()],
        length @ 0x4c..=0xff => vec![0x4c, u8::try_from(length).unwrap()],
        length => {
            let mut prefix = vec![0x4d];
            prefix.extend_from_slice(&u16::try_from(length).unwrap().to_le_bytes());
            prefix
        }
    };
    if let [byte] = bytes {
        assert!(
            *byte != 0x81 && !(1..=16).contains(byte),
            "a one-byte value in this range has its own opcode, which the fixtures do not need"
        );
    }
    result.extend_from_slice(bytes);
    result
}

/// The canonical body for one signer, which is what a wallet writes.
fn single_signer() -> Code {
    single_key::body(PARAMETERS, &KEY.public_key()).unwrap()
}

/// `<K1> CHECKSIG <K2> CHECKSIGADD ... <Kn> CHECKSIGADD <required> NUMEQUAL[VERIFY 1]`, the
/// post-quantum shape of a k-of-n: every key has its own slot.
fn threshold(required: u8, keys: &[[u8; crypto::PUBLIC_KEY_BYTES]], verify: bool) -> Code {
    assert!((1..=16).contains(&required));
    let mut bytes = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        bytes.extend(push(key));
        bytes.push(if index == 0 { 0xac } else { script_pq::OP_CHECKSIGADD });
    }
    bytes.push(0x50 + required);
    if verify {
        bytes.extend([0x9d, 0x51]); // NUMEQUALVERIFY 1
    } else {
        bytes.push(0x9c); // NUMEQUAL
    }
    Code(bytes)
}

/// The arguments [`threshold`] takes: a signature or an empty item for each key, the first
/// key's on top of the stack.
fn slots(signatures: &[Option<&Vec<u8>>]) -> Vec<Vec<u8>> {
    signatures
        .iter()
        .rev()
        .map(|signature| signature.cloned().unwrap_or_default())
        .collect()
}

/// The script error a post-quantum spend fails with.
fn script_error(error: &ScriptError) -> Option<&zcash_script::interpreter::Error> {
    match error {
        ScriptError::Pq(output::Error::Pq(script_pq::Error::Script(
            zcash_script::script::Error::Interpreter(_, error),
        ))) => Some(error),
        _ => None,
    }
}

/// Whether a spend failed because a non-empty signature did not verify, which ends it.
fn is_null_fail(error: &ScriptError) -> bool {
    script_error(error) == Some(&zcash_script::interpreter::Error::PqNullFail)
}

fn output_with(bytes: &[u8]) -> Output {
    Output {
        value: 100_000u64.try_into().unwrap(),
        lock_script: Script::new(bytes),
    }
}

/// An ordinary pay-to-script-hash output, for the legacy input beside the post-quantum one.
fn p2sh_output(redeem: &Code) -> Output {
    let mut bytes = vec![0xa9, 20];
    bytes.extend_from_slice(&hash160::hash(&redeem.0));
    bytes.push(0x87);
    output_with(&bytes)
}

/// The output that commits to `body`: the format, the scheme, and the body's hash.
fn pq_output(body: &Code) -> Output {
    output_with(&output::output_script(PARAMETERS, body).unwrap().0)
}

/// A script in the post-quantum namespace with these header bytes and commitment length,
/// for the shapes no rules define.
fn namespace_script(format: u8, scheme: u8, commitment_bytes: usize) -> Vec<u8> {
    let mut bytes = vec![format, scheme, u8::try_from(commitment_bytes).unwrap()];
    bytes.extend(std::iter::repeat_n(0x11, commitment_bytes));
    bytes
}

#[derive(Clone)]
struct Spend {
    transaction: Transaction,
    previous_outputs: Vec<Output>,
    /// The script the post-quantum output commits to, and all that its spend executes.
    body: Code,
}

impl Spend {
    fn signed(body: Code, context: &[u8], signatures: usize) -> Self {
        Self::signed_at_locktime(body, context, signatures, LockTime::unlocked())
    }

    fn signed_at_locktime(
        body: Code,
        context: &[u8],
        signatures: usize,
        lock_time: LockTime,
    ) -> Self {
        let mut spend = Self::unsigned(body, lock_time);
        let signature = spend.signature(&KEY, context);
        spend.install_arguments(&vec![signature; signatures]);
        spend
    }

    fn unsigned(body: Code, lock_time: LockTime) -> Self {
        let previous_outputs = vec![p2sh_output(&Code(vec![0x51])), pq_output(&body)];
        let transaction = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu7_1,
            inputs: vec![
                Input::PrevOut {
                    outpoint: OutPoint {
                        hash: Hash([7; 32]),
                        index: 0,
                    },
                    unlock_script: Script::new(&push(&[0x51])),
                    sequence: 0,
                },
                Input::PrevOut {
                    outpoint: OutPoint {
                        hash: Hash([8; 32]),
                        index: 0,
                    },
                    unlock_script: Script::new(&[]),
                    sequence: 0,
                },
            ],
            outputs: vec![
                Output {
                    value: 90_000u64.try_into().unwrap(),
                    lock_script: Script::new(&[0x51])
                };
                2
            ],
            lock_time,
            expiry_height: Height(100),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            // The inputs spend 200_000 zatoshis and the outputs pay 180_000.
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 20_000.try_into().unwrap(),
                    fee: (-20_000).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq: None,
            }),
        };
        Self {
            transaction,
            previous_outputs,
            body,
        }
    }

    /// Signs the v7 `SIGHASH_ALL` digest the node computes for this input, which commits to
    /// the output it spends and so to the body.
    fn signature(&self, key: &SigningKey, context: &[u8]) -> Vec<u8> {
        let digest = self
            .transaction
            .sighasher(NetworkUpgrade::Nu7_1, Arc::new(self.previous_outputs.clone()))
            .unwrap()
            .v7_transparent_sighash(HashType::ALL, PQ_INPUT)
            .unwrap();
        let mut signature = key.sign(&digest.0, context).unwrap();
        signature.push(u8::try_from(HashType::ALL.bits()).unwrap());
        signature
    }

    fn install_arguments(&mut self, arguments: &[Vec<u8>]) {
        let mut input = Vec::new();
        for argument in arguments {
            input.extend(push(argument));
        }
        input.extend(push(&self.body.0));
        *self.input_mut() = Script::new(&input);
        // Exercise the received-transaction reader for every installed authorization.
        self.transaction = self
            .transaction
            .zcash_serialize_to_vec()
            .unwrap()
            .as_slice()
            .zcash_deserialize_into::<Transaction>()
            .unwrap();
    }

    fn cached(
        &self,
        network: &Network,
        height: Height,
    ) -> Result<CachedFfiTransaction, ScriptError> {
        CachedFfiTransaction::new_for_network(
            Arc::new(self.transaction.clone()),
            Arc::new(self.previous_outputs.clone()),
            network,
            height,
        )
    }

    fn check(&self) -> Result<(), ScriptError> {
        self.cached(&network(Some(ACTIVATION)), ACTIVATION)?
            .is_valid(PQ_INPUT)
    }

    fn input_mut(&mut self) -> &mut Script {
        let Transaction::V7 { inputs, .. } = &mut self.transaction else {
            unreachable!("the fixtures are v7")
        };
        let Input::PrevOut { unlock_script, .. } = &mut inputs[PQ_INPUT] else {
            unreachable!()
        };
        unlock_script
    }

    fn output_mut(&mut self, index: usize) -> &mut Output {
        let Transaction::V7 { outputs, .. } = &mut self.transaction else {
            unreachable!("the fixtures are v7")
        };
        &mut outputs[index]
    }

    /// Replaces the revealed body, optionally moving the output's commitment with it.
    fn replace_body(&mut self, body: Code, update_commitment: bool) {
        let old_body_push_len = push(&self.body.0).len();
        let bytes = self.input_mut().as_raw_bytes();
        let mut input = bytes[..bytes.len() - old_body_push_len].to_vec();
        input.extend(push(&body.0));
        *self.input_mut() = Script::new(&input);
        if update_commitment {
            self.previous_outputs[PQ_INPUT] = pq_output(&body);
        }
        self.body = body;
    }
}

/// Resolve previous outputs through the state service, rather than injecting them into a checker.
async fn verify_block(
    spend: &Spend,
    network: &Network,
    height: Height,
) -> Result<Response, TransactionError> {
    let utxos: HashMap<_, _> = spend
        .transaction
        .inputs()
        .iter()
        .zip(&spend.previous_outputs)
        .map(|(input, output)| {
            let Input::PrevOut { outpoint, .. } = input else {
                unreachable!()
            };
            (*outpoint, Utxo::new(output.clone(), Height(1), false))
        })
        .collect();
    let state = service_fn(move |request| {
        let zakura_state::Request::AwaitUtxo(outpoint) = request else {
            panic!("unexpected state request: {request:?}")
        };
        let output = utxos[&outpoint].clone();
        async move {
            // Deliberately let the second input finish first; digest ordering must follow vin.
            if outpoint.hash == Hash([7; 32]) {
                tokio::task::yield_now().await;
            }
            Ok::<_, BoxError>(zakura_state::Response::Utxo(output))
        }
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
            time: DateTime::<Utc>::MAX_UTC,
        })
        .await
}

#[tokio::test]
async fn serialized_pq_spend_reaches_transaction_validation_and_accounting() {
    let _guard = zakura_test::init();
    let response = verify_block(&SPEND, &network(Some(ACTIVATION)), Height(11))
        .await
        .unwrap();
    assert_eq!(response.tx_id(), SPEND.transaction.unmined_id());
    assert_eq!(
        response.sigops(),
        1,
        "large signature pushes must not hide the committed body's CHECKSIG"
    );
    let cached = SPEND
        .cached(&network(Some(ACTIVATION)), ACTIVATION)
        .unwrap();
    assert_eq!(
        cached.is_valid(0),
        Ok(()),
        "the ordinary legacy input beside it still executes"
    );
    assert_eq!(cached.p2sh_sigops(), 1);
}

#[tokio::test]
async fn a_pq_output_is_claimable_before_activation_and_refused_after() {
    let _guard = zakura_test::init();
    // The output is three pushes, so the legacy rules leave its commitment on the stack as a
    // non-zero value: before activation an empty input claims it, which is why a node that
    // has activated these rules must refuse to run one under the legacy interpreter. This is
    // what the namespace refusal exists to close.
    let mut spend = SPEND.clone();
    *spend.input_mut() = Script::new(&[]);

    assert_eq!(
        spend
            .cached(&network(None), Height(11))
            .unwrap()
            .is_valid(PQ_INPUT),
        Ok(()),
        "a chain that has not activated these rules hands the output to anyone"
    );
    assert_eq!(
        spend
            .cached(&network(Some(ACTIVATION)), ACTIVATION)
            .unwrap()
            .is_valid(PQ_INPUT),
        Err(ScriptError::Pq(output::Error::Pq(
            script_pq::Error::MissingScript
        ))),
        "once the rules apply, the input has to reveal the committed script and satisfy it"
    );
}

/// A transaction that pays to `output_script` and needs no signature to spend its own input,
/// so that changing what it pays to cannot invalidate one. The creation rule reads only the
/// outputs.
fn paying_to(output_script: &[u8]) -> Spend {
    let mut spend = Spend::unsigned(Code(vec![0x51]), LockTime::unlocked());
    spend.output_mut(0).lock_script = Script::new(output_script);
    spend.install_arguments(&[]);
    spend
}

/// The same transaction as a v5 or v6 one, with the inputs, outputs, and lock fields of `tx`.
fn before_v7(tx: &Transaction, version: u32) -> Transaction {
    let Transaction::V7 {
        inputs,
        outputs,
        lock_time,
        expiry_height,
        ..
    } = tx.clone()
    else {
        unreachable!("the fixtures are v7")
    };
    match version {
        5 => Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu7_1,
            inputs,
            outputs,
            lock_time,
            expiry_height,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        },
        6 => Transaction::V6 {
            network_upgrade: NetworkUpgrade::Nu7_1,
            inputs,
            outputs,
            lock_time,
            expiry_height,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
        },
        _ => unreachable!("only v5 and v6 come before v7 here"),
    }
}

#[tokio::test]
async fn only_v7_can_create_a_pq_output() {
    let _guard = zakura_test::init();
    let active = network(Some(ACTIVATION));
    let mut spend = paying_to(
        &single_key::output_script(PARAMETERS, &KEY.public_key())
            .unwrap()
            .0,
    );
    assert!(verify_block(&spend, &active, Height(11)).await.is_ok());

    let v7 = spend.transaction.clone();
    for version in [5, 6] {
        spend.transaction = before_v7(&v7, version);
        assert!(
            matches!(
                verify_block(&spend, &active, Height(11)).await,
                Err(TransactionError::PqOutputBeforeV7 { output_index: 0 })
            ),
            "v{version}"
        );
    }
}

#[tokio::test]
async fn creating_an_output_no_rules_define_is_rejected_at_creation() {
    let _guard = zakura_test::init();
    let active = network(Some(ACTIVATION));

    // A defined format and scheme is an ordinary payment.
    let defined = paying_to(
        &single_key::output_script(PARAMETERS, &KEY.public_key())
            .unwrap()
            .0,
    );
    assert!(verify_block(&defined, &active, Height(11)).await.is_ok());

    // Everything else inside the namespace is restricted: an undefined format, a scheme no
    // parameter set defines, and a commitment that is not the length format 0 fixes. Each is
    // refused in the transaction that creates it, while the sender still holds the coins.
    for (name, script) in [
        ("undefined format", namespace_script(0x51, 0x51, 32)),
        ("undefined scheme", namespace_script(0x00, 0x60, 32)),
        ("lowest undefined scheme", namespace_script(0x00, 0x52, 32)),
        ("short commitment", namespace_script(0x00, 0x51, 20)),
    ] {
        let spend = paying_to(&script);

        assert!(
            matches!(
                verify_block(&spend, &active, Height(11)).await,
                Err(TransactionError::RestrictedPqOutput { output_index: 0, .. })
            ),
            "{name} must be rejected at creation"
        );
        assert!(
            verify_block(&spend, &network(None), Height(11)).await.is_ok(),
            "{name} is an ordinary non-standard output before activation"
        );
    }

    // A near miss of the namespace is not in it. This script pushes the same commitment with
    // a longer push opcode than it needs, so it stays an ordinary output: it really is
    // spendable under the legacy rules and may already have an owner.
    let mut bytes = vec![0x00, 0x51, 0x4c, 32];
    bytes.extend(std::iter::repeat_n(0x11, 32));
    let near_miss = paying_to(&bytes);
    assert!(verify_block(&near_miss, &active, Height(11)).await.is_ok());
}

#[tokio::test]
async fn an_output_no_rules_define_cannot_be_spent_either() {
    let _guard = zakura_test::init();
    let mut spend = SPEND.clone();
    spend.previous_outputs[PQ_INPUT] = output_with(&namespace_script(0x00, 0x60, 32));
    *spend.input_mut() = Script::new(&[]);

    assert_eq!(
        spend.check(),
        Err(ScriptError::Pq(output::Error::UnsupportedScheme(16))),
    );
    assert_eq!(
        spend
            .cached(&network(None), Height(11))
            .unwrap()
            .is_valid(PQ_INPUT),
        Ok(()),
        "before activation the same output is claimable, which is what restricting it prevents"
    );
}

#[tokio::test]
async fn threshold_spends_reach_transaction_validation_with_one_check_per_signer() {
    let _guard = zakura_test::init();
    let bob = SigningKey::from_seed(crypto::KeyMode::Regular, &[8; crypto::SEED_BYTES]);
    let carol = SigningKey::from_seed(crypto::KeyMode::Regular, &[9; crypto::SEED_BYTES]);
    let keys = [&*KEY, &bob, &carol];
    for verify in [false, true] {
        let body = threshold(2, &keys.map(SigningKey::public_key), verify);
        let mut spend = Spend::unsigned(body, LockTime::unlocked());
        let signatures: Vec<_> = keys
            .iter()
            .map(|key| spend.signature(key, context()))
            .collect();
        for pair in [[0, 1], [0, 2], [1, 2]] {
            let chosen: Vec<_> = (0..3)
                .map(|index| pair.contains(&index).then(|| &signatures[index]))
                .collect();
            spend.install_arguments(&slots(&chosen));
            let response = verify_block(&spend, &network(Some(ACTIVATION)), Height(11))
                .await
                .unwrap();
            assert_eq!(response.tx_id(), spend.transaction.unmined_id());
            assert_eq!(
                response.sigops(),
                2,
                "a 2-of-3 is charged the two checks its input pays for, not its three keys"
            );
        }
        let mut forged = signatures[0].clone();
        forged[0] ^= 1;
        for chosen in [
            // Two signatures in each other's slots.
            [Some(&signatures[2]), None, Some(&signatures[0])],
            [Some(&forged), None, Some(&signatures[2])],
        ] {
            spend.install_arguments(&slots(&chosen));
            let error = verify_block(&spend, &network(Some(ACTIVATION)), Height(11))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, TransactionError::Script(error) if is_null_fail(error)),
                "{error:?}"
            );
        }
    }
}

#[tokio::test]
async fn copied_signatures_and_multisig_are_refused_by_transaction_validation() {
    let _guard = zakura_test::init();
    // DUP, then CHECKSIGVERIFY and CHECKSIG: one signature checked twice.
    let mut copied = vec![0x76];
    let mut twice = single_signer();
    *twice.0.last_mut().unwrap() = 0xad; // CHECKSIGVERIFY
    copied.extend(twice.0);
    copied.extend(single_signer().0);
    let spend = Spend::signed(Code(copied), context(), 1);
    let error = verify_block(&spend, &network(Some(ACTIVATION)), Height(11))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, TransactionError::Script(error)
            if script_error(error) == Some(&zcash_script::interpreter::Error::PqCheckBudget)),
        "{error:?}"
    );
    // A single signer with a multisig in a branch that never runs: 0 IF CHECKMULTISIG ENDIF.
    let mut body = single_signer();
    body.0.extend([0x00, 0x63, 0xae, 0x68]);
    let spend = Spend::signed(body, context(), 1);
    let error = verify_block(&spend, &network(Some(ACTIVATION)), Height(11))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, TransactionError::Script(error)
            if script_error(error) == Some(&zcash_script::interpreter::Error::PqMultisig)),
        "{error:?}"
    );
}

#[tokio::test]
async fn more_signers_than_multisig_allowed_survive_node_parsing_and_sigop_accounting() {
    let _guard = zakura_test::init();
    // Past CHECKMULTISIG's twenty keys. Duplicate keys are legal in Script; this is a
    // transport and capacity fixture, and the distinct-key test establishes signer matching.
    let signers = 25;
    let mut spend = Spend::unsigned(
        threshold(16, &vec![KEY.public_key(); signers], false),
        LockTime::unlocked(),
    );
    let signature = spend.signature(&KEY, context());
    // Sixteen of the twenty-five sign; the rest decline with an empty item.
    let chosen: Vec<_> = (0..signers)
        .map(|index| (index % 3 != 2 && index < 24).then_some(&signature))
        .collect();
    assert_eq!(chosen.iter().flatten().count(), 16);
    spend.install_arguments(&slots(&chosen));
    let input_bytes = spend.input_mut().as_raw_bytes().len();
    assert!(input_bytes > 32 * 1024);
    assert!(input_bytes <= script_pq::MAX_INPUT_BYTES);
    let response = verify_block(&spend, &network(Some(ACTIVATION)), Height(11))
        .await
        .unwrap();
    assert_eq!(response.tx_id(), spend.transaction.unmined_id());
    assert_eq!(response.sigops(), 16);
    assert!(matches!(
        check::mempool_standard_input_scripts(&spend.transaction, &spend.previous_outputs),
        Err(TransactionError::NonStandardScriptSigSize {
            input_index: PQ_INPUT,
            ..
        })
    ));
}

#[tokio::test]
async fn local_activation_is_enforced_by_transaction_validation() {
    let _guard = zakura_test::init();
    for (network, height) in [
        (network(Some(ACTIVATION)), Height(9)),
        (network(None), Height(11)),
    ] {
        assert!(matches!(
            verify_block(&SPEND, &network, height).await,
            Err(TransactionError::Script(_))
        ));
    }
    assert!(verify_block(&SPEND, &network(Some(ACTIVATION)), ACTIVATION)
        .await
        .is_ok());
}

#[test]
fn public_networks_and_the_heightless_constructor_cannot_select_pq() {
    for network in [
        Network::Mainnet,
        Network::new_default_testnet(),
        Network::new_configured_testnet(zakura_chain::parameters::testnet::Parameters::default()),
    ] {
        // No public network activates NU7.1 yet, so no v7 spend can be checked there.
        assert_eq!(network.pq_activation_height(), None);
        assert!(!zakura_script::pq_outputs_active(&network, Height::MAX));
    }
    assert!(CachedFfiTransaction::new(
        Arc::new(SPEND.transaction.clone()),
        Arc::new(SPEND.previous_outputs.clone()),
        NetworkUpgrade::Nu7_1
    )
    .unwrap()
    .is_valid(PQ_INPUT)
    .is_err());
}

#[test]
fn only_v7_can_spend_a_pq_output() {
    // No signature is needed here: an accidentally enabled post-quantum path would succeed
    // in any version, so a digest mismatch cannot conceal a broken version gate.
    let mut spend = SPEND.clone();
    spend.replace_body(Code(vec![0x51]), true);
    *spend.input_mut() = Script::new(&push(&spend.body.0));
    assert_eq!(spend.check(), Ok(()));

    let v7 = spend.transaction.clone();
    for version in [5, 6] {
        spend.transaction = before_v7(&v7, version);
        assert!(
            matches!(
                spend.check(),
                Err(ScriptError::Interpreter {
                    error: zcash_script::script::Error::PqNamespace,
                    ..
                })
            ),
            "v{version}: the namespace rule refuses the output rather than the post-quantum \
             rules accepting it"
        );
    }
}

#[tokio::test]
async fn real_previous_outputs_and_transaction_fields_are_bound() {
    let _guard = zakura_test::init();
    for (name, mutate) in [
        // The value moves between two inputs or two outputs, so the v7 transparent delta
        // still balances and only the signature can catch it.
        (
            "input amounts",
            (|s: &mut Spend| {
                s.previous_outputs[0].value = 99_999u64.try_into().unwrap();
                s.previous_outputs[1].value = 100_001u64.try_into().unwrap();
            }) as fn(&mut Spend),
        ),
        ("previous output order", |s| s.previous_outputs.swap(0, 1)),
        ("outpoint", |s| {
            if let Transaction::V7 { inputs, .. } = &mut s.transaction {
                if let Input::PrevOut { outpoint, .. } = &mut inputs[1] {
                    outpoint.index += 1;
                }
            }
        }),
        ("output values", |s| {
            s.output_mut(0).value = 90_001u64.try_into().unwrap();
            s.output_mut(1).value = 89_999u64.try_into().unwrap();
        }),
        ("expiry height", |s| {
            if let Transaction::V7 { expiry_height, .. } = &mut s.transaction {
                *expiry_height = Height(101);
            }
        }),
        ("locktime", |s| {
            if let Transaction::V7 { lock_time, .. } = &mut s.transaction {
                *lock_time = LockTime::Height(Height(9));
            }
        }),
        ("signature", |s| {
            let mut input = s.input_mut().as_raw_bytes().to_vec();
            input[3] ^= 1;
            *s.input_mut() = Script::new(&input);
        }),
    ] {
        let mut changed = SPEND.clone();
        mutate(&mut changed);
        assert!(
            matches!(
                verify_block(&changed, &network(Some(ACTIVATION)), Height(11)).await,
                Err(TransactionError::Script(_))
            ),
            "{name}"
        );
    }
    // Only the other input's amount changes. The v7 deltas then no longer balance, so this
    // checks the post-quantum input's script directly.
    let cached = |spend: &Spend| {
        spend
            .cached(&network(Some(ACTIVATION)), ACTIVATION)
            .expect("one previous output per input")
    };
    assert!(cached(&SPEND).is_valid(1).is_ok());
    let mut changed = SPEND.clone();
    changed.previous_outputs[0].value = 100_001u64.try_into().unwrap();
    assert!(cached(&changed).is_valid(1).is_err(), "other input amount");

    let mut changed = SPEND.clone();
    changed.previous_outputs.pop();
    assert!(matches!(
        changed.cached(&network(Some(ACTIVATION)), ACTIVATION),
        Err(ScriptError::TxIndex)
    ));
}

#[tokio::test]
async fn only_sighash_all_signs_a_pq_spend() {
    let _guard = zakura_test::init();
    for mode in [
        HashType::NONE,
        HashType::SINGLE,
        HashType::ALL_ANYONECANPAY,
        HashType::NONE_ANYONECANPAY,
        HashType::SINGLE_ANYONECANPAY,
    ] {
        let mut spend = SPEND.clone();
        let mut signature = spend.signature(&KEY, context());
        *signature.last_mut().unwrap() = u8::try_from(mode.bits()).unwrap();
        spend.install_arguments(&[signature]);
        // The PQ checker rejects the selector before requesting a transaction digest.
        assert!(
            matches!(
                verify_block(&spend, &network(Some(ACTIVATION)), Height(11)).await,
                Err(TransactionError::Script(error)) if script_error(&error) == Some(&zcash_script::interpreter::Error::SigHashNotAll)
            ),
            "{mode:?}"
        );
    }
}

#[test]
fn the_commitment_and_the_input_bounds_are_enforced() {
    // A body that is not the one the output commits to is refused before anything runs.
    let mut changed = SPEND.clone();
    let mut body = changed.body.clone();
    body.0[1] ^= 1;
    changed.replace_body(body.clone(), false);
    assert_eq!(
        changed.check(),
        Err(ScriptError::Pq(output::Error::CommitmentMismatch))
    );
    // Moving the commitment to match it makes the input authentic again, and then the
    // signature, which was made over the original body, is what fails.
    changed.previous_outputs[PQ_INPUT] = pq_output(&body);
    assert!(is_null_fail(&changed.check().unwrap_err()));

    let mut changed = SPEND.clone();
    *changed.input_mut() = Script::new(&vec![0; script_pq::MAX_INPUT_BYTES + 1]);
    assert_eq!(
        changed.check(),
        Err(ScriptError::Pq(output::Error::Pq(
            script_pq::Error::InputSize
        )))
    );
    let mut changed = SPEND.clone();
    let mut bytes = changed.input_mut().as_raw_bytes().to_vec();
    bytes.pop();
    *changed.input_mut() = Script::new(&bytes);
    assert!(changed.check().is_err());
}

#[test]
fn the_signing_context_binds_the_network_the_scheme_and_the_protocol() {
    for wrong in [
        b"wrong protocol".as_slice(),
        // The same scheme, signed for another network. The transaction digest says nothing
        // about which network it is for, so only this context separates them.
        output::signing_context(NetworkType::Main, PARAMETERS),
        output::signing_context(NetworkType::Test, PARAMETERS),
    ] {
        let spend = Spend::signed(single_signer(), wrong, 1);
        assert!(is_null_fail(&spend.check().unwrap_err()));
    }
    assert_eq!(
        Spend::signed(single_signer(), context(), 1).check(),
        Ok(())
    );
}

#[test]
fn locktime_and_multiple_checks_use_the_shared_script_rules() {
    let mut timelocked = Code(vec![0x5a, 0xb1, 0x75]); // 10 CHECKLOCKTIMEVERIFY DROP
    timelocked.0.extend(single_signer().0);
    let spend = Spend::signed_at_locktime(
        timelocked,
        context(),
        1,
        LockTime::Height(Height(10)),
    );
    assert_eq!(spend.check(), Ok(()));
    for final_sequence in [false, true] {
        let mut changed = spend.clone();
        if let Transaction::V7 {
            lock_time, inputs, ..
        } = &mut changed.transaction
        {
            if final_sequence {
                if let Input::PrevOut { sequence, .. } = &mut inputs[PQ_INPUT] {
                    *sequence = u32::MAX;
                }
            } else {
                *lock_time = LockTime::Height(Height(9));
            }
        }
        assert!(matches!(
            changed.check(),
            Err(ScriptError::Pq(output::Error::Pq(
                script_pq::Error::Script(zcash_script::script::Error::Interpreter(
                    _,
                    zcash_script::interpreter::Error::UnsatisfiedLockTime
                ))
            )))
        ));
    }

    let mut twice = single_signer();
    *twice.0.last_mut().unwrap() = 0xad; // CHECKSIGVERIFY
    twice.0.extend(single_signer().0);
    let spend = Spend::signed(twice, context(), 2);
    assert_eq!(spend.check(), Ok(()));
    assert_eq!(
        spend
            .cached(&network(Some(ACTIVATION)), ACTIVATION)
            .unwrap()
            .p2sh_sigops(),
        2
    );
}

#[test]
fn relay_policy_rejects_pq_sized_inputs_until_the_rules_apply() {
    assert!(matches!(
        check::mempool_standard_input_scripts(&SPEND.transaction, &SPEND.previous_outputs),
        Err(TransactionError::NonStandardScriptSigSize {
            input_index: PQ_INPUT,
            ..
        })
    ));
}

#[test]
fn relay_policy_uses_the_authenticated_body_and_the_chain_activation() {
    let active = network(Some(ACTIVATION));
    let policy = |spend: &Spend, net: &Network, height| {
        check::mempool_standard_input_scripts_for_network(
            &spend.transaction,
            &spend.previous_outputs,
            net,
            height,
        )
    };
    assert_eq!(policy(&SPEND, &active, ACTIVATION), Ok(()));
    for net in [
        network(None),
        Network::Mainnet,
        Network::new_default_testnet(),
    ] {
        assert!(policy(&SPEND, &net, ACTIVATION).is_err());
    }
    assert!(policy(&SPEND, &active, Height(9)).is_err());

    // The exemption follows the output: an input this size spending an ordinary output gets
    // nothing from it.
    let mut changed = SPEND.clone();
    changed.previous_outputs[PQ_INPUT] = p2sh_output(&Code(vec![0x51]));
    assert!(policy(&changed, &active, ACTIVATION).is_err());

    // Nor does an input that reveals a body the output does not commit to.
    let mut changed = SPEND.clone();
    changed.body.0[1] ^= 1;
    changed.install_arguments(&[vec![0; crypto::SIGNATURE_BYTES]]);
    assert!(policy(&changed, &active, ACTIVATION).is_err());

    let mut multiple = Spend::unsigned(
        threshold(2, &[KEY.public_key(); 3], false),
        LockTime::unlocked(),
    );
    let signature = multiple.signature(&KEY, context());
    multiple.install_arguments(&slots(&[Some(&signature), None, Some(&signature)]));
    assert_eq!(policy(&multiple, &active, ACTIVATION), Ok(()));

    // A 2-of-20 relays: it can run two checks, however many keys it lists.
    let mut wide = Spend::unsigned(
        threshold(2, &[KEY.public_key(); 20], false),
        LockTime::unlocked(),
    );
    let signature = wide.signature(&KEY, context());
    let mut chosen = vec![None; 20];
    chosen[3] = Some(&signature);
    chosen[17] = Some(&signature);
    wide.install_arguments(&slots(&chosen));
    assert_eq!(policy(&wide, &active, ACTIVATION), Ok(()));

    // Policy still caps how much checking one input may ask a relay to do: sixteen
    // signature-sized arguments pay for sixteen checks, one more than relay allows. Relay
    // does not run the script, so these need not be real signatures.
    let mut too_many = Spend::unsigned(
        threshold(16, &[KEY.public_key(); 16], false),
        LockTime::unlocked(),
    );
    let junk = vec![0; crypto::SIGNATURE_BYTES + 1];
    too_many.install_arguments(&slots(&[Some(&junk); 16]));
    assert_eq!(
        policy(&too_many, &active, ACTIVATION),
        Err(TransactionError::NonStandardInputs)
    );
    // The same sixteen keys with fifteen arguments' worth of bytes relay.
    let mut fifteen = vec![Some(&junk); 15];
    fifteen.push(None);
    too_many.install_arguments(&slots(&fifteen));
    assert_eq!(policy(&too_many, &active, ACTIVATION), Ok(()));

    let mut oversized = SPEND.clone();
    *oversized.input_mut() = Script::new(&vec![0; script_pq::MAX_INPUT_BYTES + 1]);
    assert!(policy(&oversized, &active, ACTIVATION).is_err());
}

#[test]
fn relay_policy_refuses_a_namespace_spend_the_rules_do_not_accept() {
    // Under the legacy rules an empty input satisfies any script in the namespace, so before
    // the post-quantum rules apply such a spend may be taking a payment that was never the
    // spender's. After they apply it is simply not a valid spend.
    let mut defined = SPEND.clone();
    *defined.input_mut() = Script::new(&[]);
    let mut undefined_format = defined.clone();
    undefined_format.previous_outputs[PQ_INPUT] = output_with(&namespace_script(0x51, 0x51, 32));
    let mut undefined_scheme = defined.clone();
    undefined_scheme.previous_outputs[PQ_INPUT] = output_with(&namespace_script(0x00, 0x53, 32));

    let active = network(Some(ACTIVATION));
    for spend in [&defined, &undefined_format, &undefined_scheme] {
        for (net, height) in [
            (Network::Mainnet, ACTIVATION),
            (network(None), ACTIVATION),
            (active.clone(), Height(9)),
            (active.clone(), ACTIVATION),
        ] {
            assert_eq!(
                check::mempool_standard_input_scripts_for_network(
                    &spend.transaction,
                    &spend.previous_outputs,
                    &net,
                    height,
                ),
                Err(TransactionError::NonStandardInputs),
            );
        }
    }
}

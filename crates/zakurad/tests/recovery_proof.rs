//! Recovers Ironwood notes that a Regtest node mined, with a real recovery proof.
//!
//! The wallet side uses Zakura Common, and gets everything about the chain from the RPCs of the node.
//! The node side verifies the proof with Common, and checks the anchor and the nullifiers against the
//! state that the node leaves behind.

use std::{
    fs::File,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use incrementalmerkletree::{frontier::CommitmentTree, witness::IncrementalWitness};
use orchard::{
    circuit::{
        ironwood_joinsplit::JoinSplitWitness, KeyCommitment, KeyCommitmentExtra, KeySwitchAuthKey,
        KeySwitchValidityKey, LegacyLeaf, RecoveryAnchor, RecoveryPath,
    },
    hardware_wallet::{bonsai_viewing_key, TrapdoorSecret},
    keys::{Diversifier, FullViewingKey, Scope, SpendAuthorizingKey, SpendingKey},
    tree::MerkleHashOrchard,
    value::NoteValue,
    Note,
};
use sapling_crypto::prover::mock::{MockOutputProver, MockSpendProver};
use serde_json::{json, Value};
use tower::ServiceExt;
use zcash_address::unified::{self, Encoding};
use zcash_primitives::transaction::{
    builder::{BuildConfig, Builder, BundlePadding},
    fees::zip317::FeeRule,
    v7::{
        ironwood_joinsplit::{
            self, Authorization, Effects, JoinSplit, KeySwitchAuthorization, Kind,
        },
        Envelope, Header,
    },
    Transaction,
};
use zcash_protocol::{
    consensus::{BranchId, NetworkType},
    local_consensus::LocalNetwork,
    memo::MemoBytes,
    value::Zatoshis,
};
use zcash_transparent::builder::TransparentSigningSet;

use zakura_chain::{
    amount::Amount,
    block::{Block, Height},
    parameters::{
        subsidy::FundingStreamReceiver,
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredFundingStreamRecipient,
            ConfiguredFundingStreams, ConfiguredLockboxDisbursement, RegtestParameters,
        },
        Network, NetworkUpgrade,
    },
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Node, RecoveryPool},
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    shielded_pool::ShieldedPool,
    transaction::{v7::RecoveryKind, Transaction as NodeTransaction},
};
use zakura_network::config::CacheDir;
use zakura_node_services::rpc_client::RpcRequestClient;
use zakura_state::{ReadRequest, ReadStateService, RecoverySpend, RecoverySpendError};
use zakurad::config::ZakuradConfig;

/// The ZIP 317 fee of a transaction with one Ironwood spend and one Ironwood output.
const FEE: u64 = 10_000;

/// The height at which recovery activates.
const ACTIVATION: Height = Height(5);

/// How long the node may take to start, or to answer.
const NODE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long all proofs may take together.
const PROOF_TIMEOUT: Duration = Duration::from_secs(300);

#[tokio::test(flavor = "multi_thread")]
async fn mined_notes_are_recovered_once() {
    // The last block of the chain is the first one with recovery. The proofs are for the block after it.
    let net = network(Some(ACTIVATION));
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().expect("a temporary directory is created");
    let config = node_config(&net, dir.path(), &wallet.address());

    // Every block pays its reward to a note of the wallet. The wallet spends the third one in the
    // usual way, before there is a recovery.
    let node = RunningNode::start(&config, dir.path()).await;
    node.call("generate", json!([4])).await;
    let spent = wallet.notes(&node).await[2].clone();
    let transaction = wallet.spend(&node, &spent).await;
    node.call("sendrawtransaction", json!([hex::encode(transaction)]))
        .await;
    node.call("generate", json!([1])).await;
    let tip = Height(5);
    let blocks = node.blocks().await;
    assert_eq!(blocks.len(), 5);
    assert_eq!(blocks[4].transactions.len(), 2, "the spend is mined");

    let notes = wallet.notes(&node).await;
    // The block reward of the last block comes before the notes of the spend, so its path also needs
    // later leaves of the same block.
    let reward = &notes[4];
    assert_eq!(reward.height, tip);
    assert!(reward.index_in_block + 1 < blocks[4].ironwood_note_commitments().count());

    // The last block whose root is not valid any more.
    let too_old_height = Height(3);
    let old_tree = node.recovery_tree(too_old_height).await;
    let tree = node.recovery_tree(tip).await;

    // The chain has no Orchard notes. Its Orchard tree is final from the block before activation on.
    for (height, is_final) in [(3, false), (4, true), (5, true)] {
        let trees = node.recovery_trees(Height(height)).await;
        assert_eq!(trees["orchard"]["size"].as_u64(), is_final.then_some(0));
        assert!(trees["orchard"]["root"].is_null(), "there is no root");
    }

    // The paths come from the running node. The proofs don't need it.
    let good = [
        recovery_input(&node, &notes[0], tip).await,
        recovery_input(&node, reward, tip).await,
    ];
    let too_old = [
        recovery_input(&node, &notes[0], too_old_height).await,
        recovery_input(&node, &notes[1], too_old_height).await,
    ];
    let twice = [
        recovery_input(&node, &notes[2], tip).await,
        recovery_input(&node, &notes[3], tip).await,
    ];
    node.stop();

    let (sender, proofs) = mpsc::channel();
    thread::spawn(move || {
        let good = wallet.switch_keys(&tree, good);
        let too_old = wallet.switch_keys(&old_tree, too_old);
        let twice = wallet.switch_keys(&tree, twice);
        sender.send((good, too_old, twice))
    });
    let (good, too_old, twice) = proofs
        .recv_timeout(PROOF_TIMEOUT)
        .expect("the proofs are made in time");

    // The same verifier accepts all three proofs. State determines which notes can be spent.
    let transaction = good;
    let good = verified_spend(&transaction);
    let too_old = verified_spend(&too_old);
    let twice = verified_spend(&twice);
    // The same chain on other networks. This copies the database before anything has it open. The second
    // proof is only too old: it fits if recovery activates right after its block.
    let not_active = Err(RecoverySpendError::NotActive);
    for (activation, statement, expected) in [
        (Some(Height(4)), &too_old, Ok(())),
        (Some(Height(6)), &good, Ok(())),
        (Some(Height(7)), &good, not_active.clone()),
        (None, &good, not_active),
    ] {
        let dir = tempfile::tempdir().expect("a temporary directory is created");
        let mut copy = config.clone();
        copy.state.cache_dir = dir.path().join("state");
        copy_dir(&config.state.cache_dir, &copy.state.cache_dir);
        let state = open_state(&copy, &network(activation)).await;
        assert_eq!(check(&state, statement).await, expected, "{activation:?}");
    }

    // The first valid root is the one at the end of the block before activation.
    let state = open_state(&config, &net).await;
    assert_eq!(check(&state, &good).await, Ok(()));
    assert_eq!(
        check(&state, &too_old).await,
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Ironwood
        })
    );
    assert!(matches!(
        check(&state, &twice).await,
        Err(RecoverySpendError::AlreadySpent(_))
    ));

    // The Ironwood authorization starts with the anchor. Replace it without reproving.
    let (header, deltas, effects, mut auth) =
        Envelope::read(transaction.as_slice()).unwrap().into_parts();
    auth[0].data[..32].copy_from_slice(&[7; 32]);
    let mut bytes = Vec::new();
    Envelope::new(header, deltas, effects, auth)
        .unwrap()
        .write(&mut bytes)
        .unwrap();
    let altered = decode(&bytes);
    let recovery = altered.checked_recovery().unwrap().unwrap();
    assert!(!recovery.verify(None).unwrap());
    let wrong_root = RecoverySpend::Ironwood {
        anchor: Node::from_bytes([7; 32]),
        nullifiers: altered.ironwood_nullifiers().copied().collect(),
    };
    assert_eq!(
        check(&state, &wrong_root).await,
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Ironwood
        })
    );
}

fn decode(mut bytes: &[u8]) -> NodeTransaction {
    let tx = NodeTransaction::zcash_deserialize_bounded(&mut bytes).unwrap();
    assert!(bytes.is_empty());
    tx
}

fn verified_spend(bytes: &[u8]) -> RecoverySpend {
    let tx = decode(bytes);
    let recovery = tx.checked_recovery().unwrap().unwrap();
    assert!(recovery.verify(None).unwrap());
    let RecoveryKind::KeySwitch {
        ironwood,
        orchard: None,
    } = recovery.kind()
    else {
        panic!("expected a switch funded only by Ironwood")
    };
    RecoverySpend::Ironwood {
        anchor: Node::from_bytes(ironwood.anchor()),
        nullifiers: tx.ironwood_nullifiers().copied().collect(),
    }
}

/// Ask the state of the stopped node whether these notes can be spent.
async fn check(state: &ReadStateService, spend: &RecoverySpend) -> Result<(), RecoverySpendError> {
    state
        .clone()
        .oneshot(ReadRequest::CheckRecoverySpend(spend.clone()))
        .await
        .map(|_| ())
        .map_err(|error| {
            *error
                .downcast::<RecoverySpendError>()
                .expect("the state only refuses the proof")
        })
}

/// Opens the state that a stopped node left behind, with its blocks that are not final yet.
async fn open_state(config: &ZakuradConfig, net: &Network) -> ReadStateService {
    // The genesis block is the last checkpoint. Newer blocks are only restored after that one.
    let state = zakura_state::init(config.state.clone(), net, Height::MIN, 0)
        .await
        .expect("the state of the stopped node opens");
    let read_state = state.read_state.clone();
    // The restored blocks need the whole service, so it lives as long as the test.
    std::mem::forget(state);
    read_state
}

/// Copies the files in `from` to a new directory `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("the directory is writable");
    for entry in std::fs::read_dir(from).expect("the directory is readable") {
        let entry = entry.expect("the directory is readable");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("the file can be copied");
        }
    }
}

/// One note of the wallet, and where it is on the chain.
#[derive(Clone)]
struct WalletNote {
    note: Note,
    height: Height,
    /// The number of Ironwood notes in the block before this one.
    index_in_block: usize,
}

struct Wallet {
    key: SpendingKey,
}

impl Wallet {
    fn new() -> Self {
        Self {
            key: SpendingKey::from_bytes([7; 32]).expect("this is a valid key"),
        }
    }

    fn receiver(&self) -> orchard::Address {
        FullViewingKey::from(&self.key).address(Diversifier::from_bytes([0; 11]), Scope::External)
    }

    /// The address that the node mines to.
    fn address(&self) -> String {
        let receiver = unified::Receiver::Orchard(self.receiver().to_raw_address_bytes());
        unified::Address::try_from_items(
            unified::Revision::R0,
            vec![unified::Uitem::Data(receiver)],
        )
        .expect("one receiver makes an address")
        .encode(&NetworkType::Regtest)
    }

    /// Finds the wallet's notes in the blocks of `node`.
    async fn notes(&self, node: &RunningNode) -> Vec<WalletNote> {
        let viewing_key = FullViewingKey::from(&self.key).to_ivk(Scope::External);
        let mut notes = Vec::new();
        for (block, height) in node.blocks().await.iter().zip(1..) {
            let mut earlier = 0;
            for transaction in &block.transactions {
                let bytes = transaction
                    .zcash_serialize_to_vec()
                    .expect("a decoded transaction can be written");
                let transaction = Transaction::read(bytes.as_slice(), BranchId::Nu6_3)
                    .expect("Common reads the transactions of the node");
                let Some(bundle) = transaction.ironwood_bundle() else {
                    continue;
                };
                for (index, _, note, _, _) in
                    bundle.decrypt_outputs_with_keys(std::slice::from_ref(&viewing_key))
                {
                    notes.push(WalletNote {
                        note,
                        height: Height(height),
                        index_in_block: earlier + index,
                    });
                }
                earlier += bundle.actions().len();
            }
        }
        notes
    }

    /// Spends `note` to the wallet itself, in the way that works before recovery.
    async fn spend(&self, node: &RunningNode, note: &WalletNote) -> Vec<u8> {
        let blocks = node.blocks().await;
        let mut tree = CommitmentTree::<MerkleHashOrchard, 32>::empty();
        let mut witness: Option<IncrementalWitness<MerkleHashOrchard, 32>> = None;
        for (block, height) in blocks.iter().zip(1..) {
            for (index, commitment) in block.ironwood_note_commitments().enumerate() {
                let node = MerkleHashOrchard::from_bytes(&commitment.into())
                    .expect("a commitment is a field element");
                if let Some(witness) = &mut witness {
                    witness.append(node).expect("the tree has room");
                    continue;
                }
                tree.append(node).expect("the tree has room");
                if (Height(height), index) == (note.height, note.index_in_block) {
                    witness = IncrementalWitness::from_tree(tree.clone());
                }
            }
        }
        let witness = witness.expect("the note is on the chain");

        let first_block = Some(1.into());
        let net = LocalNetwork {
            overwinter: first_block,
            sapling: first_block,
            blossom: first_block,
            heartwood: first_block,
            canopy: first_block,
            nu5: first_block,
            nu6: first_block,
            nu6_1: first_block,
            nu6_2: first_block,
            nu6_3: first_block,
            nu7: None,
            nu8: None,
            nu9: None,
        };
        let next_height = u32::try_from(blocks.len()).expect("the chain is short") + 1;
        let mut builder = Builder::new(
            net,
            next_height.into(),
            BuildConfig::Standard {
                sapling_anchor: None,
                orchard_anchor: None,
                ironwood_anchor: Some(witness.root().into()),
                orchard_padding: BundlePadding::DEFAULT,
                ironwood_padding: BundlePadding::DEFAULT,
            },
        );
        let path = witness.path().expect("the witness has a path");
        builder
            .add_ironwood_spend::<std::convert::Infallible>(
                FullViewingKey::from(&self.key),
                note.note,
                path.into(),
            )
            .expect("the note can be spent");
        builder
            .add_ironwood_output::<std::convert::Infallible>(
                None,
                self.receiver(),
                Zatoshis::from_u64(note.note.value().inner() - FEE).expect("this is an amount"),
                MemoBytes::empty(),
            )
            .expect("the output is valid");
        let built = builder
            .build(
                &TransparentSigningSet::new(),
                &[],
                &[SpendAuthorizingKey::from(&self.key)],
                rand_10::rng(),
                &MockSpendProver,
                &MockOutputProver,
                &FeeRule::standard(),
            )
            .expect("the transaction builds");

        let mut bytes = Vec::new();
        built
            .transaction()
            .write(&mut bytes)
            .expect("writing to memory works");
        bytes
    }

    /// Switch two mined notes to the wallet's Bonsai address, padding the other eight inputs.
    fn switch_keys(
        &self,
        tree: &IronwoodRecoveryTree,
        notes: [(Note, RecoveryPath); 2],
    ) -> Vec<u8> {
        let rng = &mut rand_10::rng();
        let old = FullViewingKey::from(&self.key);
        // Common's regular Bonsai public key for Wallet::new(). Switching
        // proves ownership of the old notes and needs only the destination key.
        let public_key =
            hex::decode("bc8428a48e27018c5ad669893b9f26db4af37a3efd27ea30b223e03e7ad717cd4dc3838f")
                .unwrap()
                .try_into()
                .unwrap();
        let new = bonsai_viewing_key(&old, &public_key).unwrap();
        let fee = ironwood_joinsplit::minimum_fee(&[10], 0).unwrap();
        let recipient = new.address(Diversifier::from_bytes([0; 11]), Scope::Internal);
        let [first, second] = notes.each_ref().map(|(note, _)| note.value().inner());
        let outputs =
            [first - u64::from(fee), second].map(|value| (recipient, NoteValue::from_raw(value)));
        let inputs = std::array::from_fn(|i| {
            notes
                .get(i)
                .cloned()
                .unwrap_or_else(|| JoinSplitWitness::<10, 2>::dummy_input(&old, rng))
        });
        let anchor = RecoveryAnchor::from_bytes(tree.root().unwrap().to_bytes());
        let witness =
            JoinSplitWitness::<10, 2>::new(old.clone(), anchor, inputs, outputs, &mut *rng)
                .unwrap();
        let ovk = new.to_ovk(Scope::Internal);
        let (joinsplit, payloads) =
            JoinSplit::encrypt(&witness, [(Some(&ovk), [0; 512]); 2], rng).unwrap();

        let extra = KeyCommitmentExtra::for_key_switch(&joinsplit.nullifiers[0]);
        let trapdoor = TrapdoorSecret::from_spending_key(&self.key).trapdoor(&extra);
        let kind = Kind::KeySwitch {
            commitment: KeyCommitment::derive(&old, &extra, &trapdoor).to_bytes(),
            orchard: vec![],
        };
        let header = Header {
            consensus_branch_id: NetworkUpgrade::Nu9.branch_id().unwrap().into(),
            expiry_height: 200,
        };
        let effects = Effects::new(header, fee, kind, vec![joinsplit], payloads).unwrap();
        let sighash = effects.sighash();
        let approval = KeySwitchAuthKey::new()
            .unwrap()
            .prove(&self.key, &extra, &trapdoor, &sighash)
            .unwrap();
        let validity = KeySwitchValidityKey::new()
            .unwrap()
            .prove(&witness, &extra, &trapdoor, sighash)
            .unwrap();
        let switch = effects
            .authorize(Authorization {
                anchor: anchor.to_bytes(),
                proofs: vec![validity],
                key_switch: Some(KeySwitchAuthorization {
                    proof: approval.as_bytes().to_vec(),
                    orchard: None,
                }),
            })
            .unwrap();
        let mut bytes = Vec::new();
        switch.write(&mut bytes).unwrap();
        bytes
    }
}

/// Returns the path of `note` in the recovery tree at the end of the block at `height`.
///
/// It starts from the frontier that the node returns for the block before the note, as a wallet would.
async fn recovery_input(
    node: &RunningNode,
    note: &WalletNote,
    height: Height,
) -> (Note, RecoveryPath) {
    let blocks = node.blocks().await;
    let leaves = |height: usize| -> Vec<_> {
        blocks[height - 1]
            .transactions
            .iter()
            .flat_map(|transaction| Ironwood::leaves(transaction))
            .collect()
    };
    let note_height = usize::try_from(note.height.0).expect("the chain is short");
    let last_height = usize::try_from(height.0).expect("the chain is short");

    let mut tree = node
        .recovery_tree(
            note.height
                .previous()
                .expect("the first block has height 1"),
        )
        .await;
    let in_block = leaves(note_height);
    let (up_to_note, after_note) = in_block.split_at(note.index_in_block + 1);
    tree.append(up_to_note).expect("the tree has room");
    let mut witness = tree.witness_last().expect("the tree has the note");
    witness.append(after_note);
    for height in note_height + 1..=last_height {
        witness.append(&leaves(height));
    }

    let path = witness.path();
    // A sibling on the right has no hash until a note comes below it.
    let siblings: Vec<Option<[u8; 32]>> = path
        .siblings()
        .iter()
        .map(|sibling| sibling.map(|node| node.to_bytes()))
        .collect();
    let siblings = siblings.try_into().expect("the tree has 32 levels");
    let path = RecoveryPath::new(path.position(), LegacyLeaf::from(&note.note), siblings)
        .expect("the path has every sibling on the left");
    (note.note, path)
}

/// A Regtest network that has the Ironwood pool from the first block on, and where recovery activates at
/// `activation`.
fn network(activation: Option<Height>) -> Network {
    let mut parameters = testnet::Parameters::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu6_3: Some(1),
            ..Default::default()
        },
        // The first block also activates NU6.1, so it must pay out a part of the lockbox. This
        // funding stream puts enough into the lockbox in the same block.
        funding_streams: Some(vec![ConfiguredFundingStreams {
            height_range: Some(Height(1)..Height(1_000)),
            recipients: Some(vec![ConfiguredFundingStreamRecipient {
                receiver: FundingStreamReceiver::Deferred,
                numerator: 1,
                addresses: None,
            }]),
        }]),
        lockbox_disbursements: Some(vec![ConfiguredLockboxDisbursement {
            address: "t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8".to_string(),
            amount: Amount::new(1_500_000),
        }]),
        ..Default::default()
    })
    .expect("the parameters are valid");
    if let Some(activation) = activation {
        parameters = parameters
            .with_recovery_activation_height(activation)
            .expect("these are Regtest parameters");
    }
    Network::new_configured_testnet(parameters)
}

/// The config of a node that mines to `miner_address`, and builds the recovery trees.
fn node_config(net: &Network, dir: &Path, miner_address: &str) -> ZakuradConfig {
    // The port is free when the node starts, unless another program takes it in between.
    let rpc_addr = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("there is a free port");

    let mut config = ZakuradConfig::default();
    config.network.network = net.clone();
    config.network.listen_addr = "127.0.0.1:0".parse().expect("this is an address");
    config.network.initial_testnet_peers = Default::default();
    config.network.zakura.bootstrap_peers = Vec::new();
    config.network.zakura.listen_addr = Some("127.0.0.1:0".parse().expect("this is an address"));
    config.network.cache_dir = CacheDir::IsEnabled(false);
    config.rpc.listen_addr = Some(rpc_addr);
    config.rpc.enable_cookie_auth = false;
    config.mempool.debug_enable_at_height = Some(0);
    config.mining.miner_address = Some(miner_address.parse().expect("this is an address"));
    config.consensus.checkpoint_sync = false;
    config.state.cache_dir = dir.join("state");
    config.state.recovery_trees = true;
    // Keeps every block that is not final when the node stops.
    config.state.debug_skip_non_finalized_state_backup_task = true;
    config
}

/// A node in another process.
struct RunningNode {
    process: Child,
    rpc: RpcRequestClient,
    log: PathBuf,
}

impl RunningNode {
    async fn start(config: &ZakuradConfig, dir: &Path) -> Self {
        let config_path = dir.join("zakura.toml");
        std::fs::write(
            &config_path,
            toml::to_string(config).expect("the config can be written"),
        )
        .expect("the directory is writable");
        let log_path = dir.join("node.log");
        let log = File::create(&log_path).expect("the directory is writable");
        let process = Command::new(env!("CARGO_BIN_EXE_zakurad"))
            .arg("--config")
            .arg(config_path)
            .arg("start")
            .stdout(log.try_clone().expect("the log can be shared"))
            .stderr(log)
            .stdin(Stdio::null())
            .spawn()
            .expect("the node starts");

        let rpc_addr = config
            .rpc
            .listen_addr
            .expect("the config has an RPC address");
        let mut node = Self {
            process,
            rpc: RpcRequestClient::new_with_timeout(rpc_addr, NODE_TIMEOUT),
            log: log_path,
        };
        let deadline = Instant::now() + NODE_TIMEOUT;
        // The node has a best block as soon as it has committed the genesis block.
        while node
            .rpc
            .json_result_from_call::<Value>("getbestblockhash", "[]")
            .await
            .is_err()
        {
            let status = node.process.try_wait().expect("the status is readable");
            assert!(
                status.is_none() && Instant::now() < deadline,
                "the node does not answer: {}",
                node.log()
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        node
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.rpc
            .json_result_from_call(method, params.to_string())
            .await
            .unwrap_or_else(|error| panic!("{method}: {error}\n{}", self.log()))
    }

    /// Returns every block after genesis.
    async fn blocks(&self) -> Vec<Block> {
        let tip = self.call("getblockcount", json!([])).await;
        let mut blocks = Vec::new();
        for height in 1..=tip.as_u64().expect("the height is a number") {
            let block = self.call("getblock", json!([height.to_string(), 0])).await;
            blocks.push(
                hex::decode(block.as_str().expect("the block is text"))
                    .expect("the block is hex")
                    .zcash_deserialize_into()
                    .expect("the block of the node is valid"),
            );
        }
        blocks
    }

    /// Returns what the node has of the recovery trees at the end of the block at `height`.
    async fn recovery_trees(&self, height: Height) -> Value {
        self.call("z_getrecoverytreestate", json!([height.0.to_string()]))
            .await
    }

    /// Returns the Ironwood recovery tree at the end of the block at `height`.
    async fn recovery_tree(&self, height: Height) -> IronwoodRecoveryTree {
        let response = self.recovery_trees(height).await;
        let pool = &response["ironwood"];
        let frontier = pool["frontier"].as_str().expect("the node has the tree");
        let frontier = hex::decode(frontier).expect("the frontier is hex");
        let tree = IronwoodRecoveryTree::from_bytes(&frontier).expect("the frontier is a tree");
        let root = tree.root().map(|root| hex::encode(root.to_bytes()));
        assert_eq!(pool["root"].as_str(), root.as_deref());
        assert_eq!(pool["size"], tree.size());
        tree
    }

    /// Returns what the node logged, to explain a failure.
    fn log(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Kills the node, and waits until its database is free.
    fn stop(mut self) {
        self.process.kill().expect("the node runs");
        self.process.wait().expect("the node ends");
    }
}

impl Drop for RunningNode {
    fn drop(&mut self) {
        // This only matters if the test failed. Otherwise the node already ended.
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

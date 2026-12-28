//! Recovers Ironwood notes that a Regtest node mined, with a real recovery proof.
//!
//! The wallet side uses Zakura Common, and gets everything about the chain from the RPCs of the node.
//! The node side verifies the proof with Common, and checks the anchor and the nullifiers against the
//! state that the node leaves behind. For a key switch and the payment after it, the running node does all
//! of that itself and mines them.

use std::{
    fs::File,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};

use bonsai_reference::{KeyMode, SigningKey};
use incrementalmerkletree::{frontier::CommitmentTree, witness::IncrementalWitness};
use orchard::{
    circuit::{
        ironwood_joinsplit::{
            BonsaiAuthorization, BonsaiJoinSplitKey, JoinSplitWitness, SpendingKeyJoinSplitInput,
            SpendingKeyJoinSplitKey, SpendingKeyJoinSplitProof, SpendingKeyJoinSplitStatement,
            SpendingKeyJoinSplitWitness,
        },
        KeyCommitment, KeyCommitmentExtra, KeySwitchAuthKey, KeySwitchOrchardKey,
        KeySwitchOrchardWitness, KeySwitchValidityKey, LegacyLeaf, OrchardRecoveryTree,
        RecoveryAnchor, RecoveryPath,
    },
    hardware_wallet::{bonsai_viewing_key, DeviceSecrets, BONSAI_V2},
    keys::{Diversifier, FullViewingKey, Scope, SpendAuthorizingKey, SpendingKey},
    note_encryption::CompactAction,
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
        bonsai_joinsplit::{
            self, Authorization, Effects, JoinSplit, KeySwitchAuthorization, Kind, OrchardSpend,
        },
        BundleData, Envelope, Header,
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
    block::{Block, ChainHistoryBlockTxAuthCommitmentHash, Height},
    ironwood,
    parameters::{
        subsidy::FundingStreamReceiver,
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredFundingStreamRecipient,
            ConfiguredFundingStreams, ConfiguredLockboxDisbursement, RegtestParameters,
        },
        Network, NetworkUpgrade,
    },
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Node, RecoveryPool},
    serialization::{BytesInDisplayOrder, ZcashDeserializeInto, ZcashSerialize},
    shielded_pool::ShieldedPool,
};
use zakura_network::config::CacheDir;
use zakura_node_services::rpc_client::RpcRequestClient;
use zakura_rpc::{
    client::{BlockTemplateResponse, BlockTemplateTimeSource},
    proposal_block_from_template,
};
use zakura_state::{ReadRequest, ReadStateService, RecoverySpend, RecoverySpendError};
use zakurad::config::ZakuradConfig;

/// The digest of the transaction that the proofs are part of. There is no transaction format yet.
const SIGHASH: [u8; 32] = [0x5a; 32];

/// The ZIP 317 fee of a transaction with one Ironwood spend and one Ironwood output.
const FEE: u64 = 10_000;

/// A Regtest address that gets lockbox funds and mining rewards.
const TRANSPARENT_ADDRESS: &str = "t2RnBRiqrN1nW4ecZs1Fj3WWjNdnSs4kiX8";

/// The height at which recovery activates.
const ACTIVATION: Height = Height(5);

/// How long the node may take to start, or to answer.
const NODE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long all proofs may take together.
const PROOF_TIMEOUT: Duration = Duration::from_secs(300);

/// The restored node must agree with a wallet replaying the pre-activation chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_funding_chain_matches_raw_replay_at_activation() {
    use orchard::{circuit::RecoveryTree, note::Rho};

    let tip = Height(258);
    let activation = tip.next().unwrap();
    let net = recovery_network(Some(activation), Some(activation.0));
    let address = Wallet::new().address();
    let source = tempfile::tempdir().unwrap();
    let config = node_config(&net, source.path(), &address);
    let node = RunningNode::start(&config, source.path()).await;
    for count in [50, 50, 50, 50, 50, 8] {
        node.call("generate", json!([count])).await;
    }

    // Read the serialized transactions with Common, independently of the node's frontier.
    let blocks = node.blocks().await;
    assert_eq!(blocks.len(), tip.0 as usize);
    let tip_hash = blocks.last().unwrap().hash();
    let mut leaves = Vec::new();
    for block in &blocks {
        for tx in &block.transactions {
            let bytes = tx.zcash_serialize_to_vec().unwrap();
            let parsed = Transaction::read(bytes.as_slice(), BranchId::Nu6_3).unwrap();
            if let Some(bundle) = parsed.ironwood_bundle() {
                for action in bundle.actions().iter() {
                    let rho = Rho::from_bytes(&action.nullifier().to_bytes()).unwrap();
                    leaves.push(LegacyLeaf::from_parts(*action.cmx(), rho));
                }
            }
        }
    }
    let count = leaves.len() as u64;
    assert!(count >= 256);
    let root = RecoveryTree::build(leaves).unwrap().anchor().to_bytes();
    let check_tree = |tree: IronwoodRecoveryTree| {
        assert_eq!(tree.size(), count);
        assert_eq!(tree.root().unwrap().to_bytes(), root);
    };
    check_tree(node.recovery_tree(tip).await);
    node.stop();

    let dir = tempfile::tempdir().unwrap();
    // Ordinary Ironwood closes at activation, so the coinbase there needs a transparent receiver.
    let copy = node_config(&net, dir.path(), TRANSPARENT_ADDRESS);
    copy_dir(&config.state.cache_dir, &copy.state.cache_dir);
    let restored = RunningNode::start(&copy, dir.path()).await;
    assert_eq!(
        restored.call("getblockcount", json!([])).await,
        json!(tip.0)
    );
    assert_eq!(
        restored.call("getbestblockhash", json!([])).await,
        json!(tip_hash.to_string())
    );
    check_tree(restored.recovery_tree(tip).await);
    restored.call("generate", json!([1])).await;
    assert_eq!(
        restored.call("getblockcount", json!([])).await,
        json!(activation.0)
    );
    check_tree(restored.recovery_tree(tip).await);
    check_tree(restored.recovery_tree(activation).await);
    restored.stop();
}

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
        let key = SpendingKeyJoinSplitKey::<2>::new().expect("the statement compiles");
        let good = wallet.recover(&key, &tree, good);
        let too_old = wallet.recover(&key, &old_tree, too_old);
        let twice = wallet.recover(&key, &tree, twice);
        sender.send((key, good, too_old, twice))
    });
    let (key, good, too_old, twice) = proofs
        .recv_timeout(PROOF_TIMEOUT)
        .expect("the proofs are made in time");

    // All three are proofs of true statements. Only the chain can tell that two must be refused.
    for (statement, proof) in [&good, &too_old, &twice] {
        assert!(key.verify(statement, &SIGHASH, proof));
    }
    // The same chain on other networks. This copies the database before anything has it open. The second
    // proof is only too old: it fits if recovery activates right after its block.
    let not_active = Err(RecoverySpendError::NotActive);
    for (activation, statement, expected) in [
        (Some(Height(4)), &too_old.0, Ok(())),
        (Some(Height(6)), &good.0, Ok(())),
        (Some(Height(7)), &good.0, not_active.clone()),
        (None, &good.0, not_active),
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
    assert_eq!(check(&state, &good.0).await, Ok(()));
    assert_eq!(
        check(&state, &too_old.0).await,
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Ironwood
        })
    );
    assert!(matches!(
        check(&state, &twice.0).await,
        Err(RecoverySpendError::AlreadySpent(_))
    ));

    // A root that is not in the chain fails both checks.
    let (statement, proof) = good;
    let mut wrong_root = statement.clone();
    wrong_root.anchor = anchor(Node::from_bytes([7; 32]));
    assert!(!key.verify(&wrong_root, &SIGHASH, &proof));
    assert_eq!(
        check(&state, &wrong_root).await,
        Err(RecoverySpendError::UnknownAnchor {
            pool: ShieldedPool::Ironwood
        })
    );

    // The proof fixes every public input, so nothing that the chain checks can be swapped.
    let other = &twice.0;
    let changed: [(&str, SpendingKeyJoinSplitStatement<2>); 4] = [
        ("an older root", {
            let mut changed = statement.clone();
            changed.anchor = too_old.0.anchor;
            changed
        }),
        ("the nullifier of another note", {
            let mut changed = statement.clone();
            changed.nullifiers[0] = other.nullifiers[1];
            changed
        }),
        ("the commitment of another output", {
            let mut changed = statement.clone();
            changed.commitments[1] = other.commitments[1];
            changed
        }),
        ("one more zatoshi", {
            let mut changed = statement.clone();
            changed.value_balance = 3;
            changed
        }),
    ];
    for (change, statement) in changed {
        assert!(!key.verify(&statement, &SIGHASH, &proof), "{change}");
    }
    assert!(
        !key.verify(&statement, &[0; 32], &proof),
        "another transaction"
    );
    assert!(key.verify(&statement, &SIGHASH, &proof));
}

/// A wallet moves its old Ironwood and Orchard notes to addresses that commit to its Bonsai key, and
/// then pays with them. It sends both transactions to a node that mines them.
#[tokio::test(flavor = "multi_thread")]
async fn old_notes_switch_keys_and_pay() {
    // Orchard notes can only be mined before Ironwood opens.
    let net = network_with(
        ConfiguredActivationHeights {
            nu6_2: Some(1),
            nu6_3: Some(2),
            nu9: Some(ACTIVATION.0),
            ..Default::default()
        },
        Some(ACTIVATION),
    );
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().expect("a temporary directory is created");
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;
    node.mine_orchard_note(&net).await;
    node.call("generate", json!([3])).await;

    // The key switch has one Ironwood note in each of its two JoinSplits, and one Orchard note.
    let tip = Height(4);
    let ironwood = wallet.notes(&node).await;
    assert_eq!(
        ironwood[0].height,
        Height(2),
        "Ironwood opens after Orchard"
    );
    let (orchard_tree, orchard_position) = wallet.orchard_note(&node).await;
    let trees = node.recovery_trees(tip).await;
    let orchard_root = hex::encode(orchard_tree.anchor().to_bytes());
    assert_eq!(trees["orchard"]["root"].as_str(), Some(&*orchard_root));
    let root = node.recovery_tree(tip).await.root();
    let anchor_at_tip = anchor(root.expect("the tree has the notes"));
    let inputs = [
        recovery_path(&node, &ironwood[0], tip).await,
        recovery_path(&node, &ironwood[2], tip).await,
    ];
    let inputs = [
        (ironwood[0].note, inputs[0].clone()),
        (ironwood[2].note, inputs[1].clone()),
    ];
    let (switch, notes) = tokio::task::block_in_place(|| {
        wallet.switch_keys(anchor_at_tip, inputs, &orchard_tree, orchard_position)
    });
    // It spends the same notes. The node refuses those before it checks a proof, so it can keep
    // the proofs of the first.
    let switch_again = edited(&switch, |header, _| header.expiry_height += 1);

    // The Ironwood proofs come last.
    let damaged = edited(&switch, |_, proofs| {
        let ironwood = proofs.last_mut().expect("there are proofs");
        let middle = ironwood.data.len() / 2;
        ironwood.data[middle] ^= 1;
    });
    let refusal = node.refusal(&damaged).await;
    assert!(refusal.contains("consensus validation"), "{refusal}");
    let mined = node.mine(&switch).await;
    let height = Height(5);
    let refusal = node.refusal(&switch_again).await;
    assert!(refusal.contains("error in state service"), "{refusal}");
    let info = node.call("getblockchaininfo", json!([])).await;
    let pools = info["valuePools"].as_array().expect("there are pools");
    let orchard = pools.iter().find(|pool| pool["id"] == "orchard");
    let orchard = orchard.expect("Orchard is a pool");
    assert_eq!(orchard["chainValueZat"], 0, "its only note left the pool");

    // The payment spends the first output of each JoinSplit. The node put them in its tree.
    let coinbase_notes = mined.transactions[0].ironwood_note_commitments().count();
    let mut inputs = Vec::new();
    for (note, index) in notes.into_iter().zip([0, 2]) {
        let new_note = WalletNote {
            note,
            height,
            index_in_block: coinbase_notes + index,
        };
        inputs.push((note, recovery_path(&node, &new_note, height).await));
    }
    let root = node.recovery_tree(height).await.root();
    let anchor_after = anchor(root.expect("the tree has the notes"));
    let inputs = inputs.try_into().expect("there are two notes");
    let payment = tokio::task::block_in_place(|| wallet.pay(anchor_after, inputs));
    node.mine(&payment).await;
    node.stop();
}

/// Asks the state of a node whether `statement` fits its chain.
async fn check(
    state: &ReadStateService,
    statement: &SpendingKeyJoinSplitStatement<2>,
) -> Result<(), RecoverySpendError> {
    let spend = RecoverySpend::Ironwood {
        anchor: Node::from_bytes(statement.anchor.to_bytes()),
        nullifiers: statement
            .nullifiers
            .iter()
            .map(|nullifier| {
                ironwood::Nullifier::try_from(nullifier.to_bytes())
                    .expect("Common and Zakura encode nullifiers in the same way")
            })
            .collect(),
    };

    state
        .clone()
        .oneshot(ReadRequest::CheckRecoverySpend(spend))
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

    /// The address that the node mines to. It uses the transparent receiver before Ironwood opens.
    fn address(&self) -> String {
        let receivers = [
            unified::Receiver::Orchard(self.receiver().to_raw_address_bytes()),
            unified::Receiver::P2pkh([7; 20]),
        ];
        unified::Address::try_from_items(
            unified::Revision::R0,
            receivers.map(unified::Uitem::Data).to_vec(),
        )
        .expect("these receivers make an address")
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

    /// Returns the recovery tree of the Orchard notes on the chain, and the position of the wallet's
    /// only one.
    async fn orchard_note(&self, node: &RunningNode) -> (OrchardRecoveryTree, u32) {
        let viewing_key = FullViewingKey::from(&self.key).to_ivk(Scope::External);
        let mut actions: Vec<CompactAction> = Vec::new();
        let mut position = None;
        for block in node.blocks().await {
            for transaction in &block.transactions {
                let bytes = transaction
                    .zcash_serialize_to_vec()
                    .expect("a decoded transaction can be written");
                let transaction = Transaction::read(bytes.as_slice(), BranchId::Nu6_2)
                    .expect("Common reads the transactions of the node");
                let Some(bundle) = transaction.orchard_bundle() else {
                    continue;
                };
                for (index, ..) in
                    bundle.decrypt_outputs_with_keys(std::slice::from_ref(&viewing_key))
                {
                    assert_eq!(position.replace(actions.len() + index), None);
                }
                actions.extend(bundle.actions().iter().map(CompactAction::from));
            }
        }
        let position = position.expect("the first block pays the wallet in Orchard");
        (
            OrchardRecoveryTree::build(&actions).expect("the pool has notes"),
            u32::try_from(position).expect("the chain is short"),
        )
    }

    /// The Bonsai key of the wallet, and the viewing key of the addresses that commit to it.
    fn bonsai_key(&self) -> (SigningKey, FullViewingKey) {
        let mut secrets = DeviceSecrets::derive(&self.key);
        let signer = SigningKey::from_seed(
            KeyMode::Regular,
            &mut secrets.bonsai_secret,
            secrets.bonsai_public_seed,
        );
        let viewing_key =
            bonsai_viewing_key(&FullViewingKey::from(&self.key), &signer.public_key())
                .expect("this key has an address");
        (signer, viewing_key)
    }

    /// Moves two Ironwood notes and an Orchard note to the new key. Returns the notes with their value.
    fn switch_keys(
        &self,
        anchor: RecoveryAnchor,
        inputs: [(Note, RecoveryPath); 2],
        orchard_tree: &OrchardRecoveryTree,
        orchard_position: u32,
    ) -> (Transaction, [Note; 2]) {
        let rng = &mut rand_10::rng();
        let old = FullViewingKey::from(&self.key);
        let (_, new) = self.bonsai_key();
        let paths = [orchard_tree
            .path(orchard_position)
            .expect("the tree has the note")];
        let orchard =
            KeySwitchOrchardWitness::new(old.clone(), orchard_tree.anchor(), &paths, &mut *rng)
                .expect("the wallet owns the note");
        let spend = OrchardSpend::new(&orchard).expect("the balance is an amount");
        let fee = bonsai_joinsplit::minimum_fee(&[10, 10], 1).expect("these are its sizes");

        // The first JoinSplit takes the value from Orchard and pays the fee.
        let [first, second] = inputs.each_ref().map(|(note, _)| note.value().inner());
        let values = [
            first + u64::from(spend.value_balance) - u64::from(fee),
            second,
        ];
        let witnesses = [0, 1].map(|index| {
            let inputs = std::array::from_fn(|i| match i {
                0 => inputs[index].clone(),
                _ => JoinSplitWitness::<10, 2>::dummy_input(&old, rng),
            });
            let outputs = [values[index], 0].map(|value| {
                let address = new.address(Diversifier::from_bytes([0; 11]), Scope::Internal);
                (address, NoteValue::from_raw(value))
            });
            JoinSplitWitness::<10, 2>::new(old.clone(), anchor, inputs, outputs, &mut *rng)
                .expect("the wallet owns the notes, and their paths lead to the root of the node")
        });
        let ovk = new.to_ovk(Scope::Internal);
        let (mut joinsplits, mut payloads) = (Vec::new(), Vec::new());
        for witness in &witnesses {
            let (joinsplit, output_payloads) =
                JoinSplit::encrypt(witness, [(Some(&ovk), [0; 512]); 2], rng)
                    .expect("the balance is an amount");
            joinsplits.push(joinsplit);
            payloads.extend(output_payloads);
        }

        let extra = KeyCommitmentExtra::for_key_switch(&joinsplits[0].nullifiers[0]);
        let secrets = DeviceSecrets::derive(&self.key);
        let trapdoor = secrets.trapdoor_secret.trapdoor(&extra);
        let kind = Kind::KeySwitch {
            commitment: KeyCommitment::derive(&old, &extra, &trapdoor).to_bytes(),
            orchard: vec![spend],
        };
        let effects = Effects::new(header(), fee, kind, joinsplits, payloads)
            .expect("the transaction is balanced");
        let sighash = effects.sighash();
        let approval = KeySwitchAuthKey::new()
            .and_then(|key| key.prove(&self.key, &extra, &trapdoor, &sighash))
            .expect("the statement is true");
        let validity = KeySwitchValidityKey::new().expect("the statement compiles");
        let proofs = witnesses.each_ref().map(|witness| {
            let proof = validity.prove(witness, &extra, &trapdoor, sighash);
            proof.expect("the statement is true")
        });
        let orchard = KeySwitchOrchardKey::new()
            .and_then(|key| key.prove(&orchard, &extra, &trapdoor, sighash))
            .expect("the statement is true");
        let switch = effects.authorize(Authorization {
            anchor: anchor.to_bytes(),
            proofs: proofs.to_vec(),
            key_switch: Some(KeySwitchAuthorization {
                proof: approval.as_bytes().to_vec(),
                orchard: Some((orchard_tree.anchor().to_bytes(), vec![orchard])),
            }),
        });
        (
            switch.expect("every proof is there"),
            witnesses
                .each_ref()
                .map(|witness| witness.output_notes()[0]),
        )
    }

    /// Pays the value of `inputs` to the wallet itself, with a signature of its Bonsai key.
    fn pay(&self, anchor: RecoveryAnchor, inputs: [(Note, RecoveryPath); 2]) -> Transaction {
        let rng = &mut rand_10::rng();
        let (signer, viewing_key) = self.bonsai_key();
        let fee = bonsai_joinsplit::minimum_fee(&[2], 0).expect("this is its size");
        let total: u64 = inputs.iter().map(|(note, _)| note.value().inner()).sum();
        let address = viewing_key.address(Diversifier::from_bytes([1; 11]), Scope::External);
        let outputs = [total - u64::from(fee) - 1, 1];
        let outputs = outputs.map(|value| (address, NoteValue::from_raw(value)));
        let witness = JoinSplitWitness::<2>::new(viewing_key, anchor, inputs, outputs, &mut *rng)
            .expect("the wallet owns the notes, and their paths lead to the root of the node");
        let (joinsplit, payloads) = JoinSplit::encrypt(&witness, [(None, [0; 512]); 2], rng)
            .expect("the balance is an amount");
        let effects = Effects::new(header(), fee, Kind::Payment, vec![joinsplit], payloads)
            .expect("the transaction is balanced");
        let sighash = effects.sighash();
        let signature = BonsaiAuthorization {
            public_key: signer.public_key(),
            signature: signer
                .sign(&sighash, BONSAI_V2.context)
                .expect("the context is short"),
        };
        let proof = BonsaiJoinSplitKey::<2>::new()
            .and_then(|key| key.prove(&signature, &witness, sighash))
            .expect("the statement is true");
        effects
            .authorize(Authorization {
                anchor: anchor.to_bytes(),
                proofs: vec![proof],
                key_switch: None,
            })
            .expect("the proof is there")
    }

    /// Moves the value of `inputs` to new notes, with a recovery proof for the root of `tree`.
    fn recover(
        &self,
        key: &SpendingKeyJoinSplitKey<2>,
        tree: &IronwoodRecoveryTree,
        inputs: [(Note, SpendingKeyJoinSplitInput); 2],
    ) -> (SpendingKeyJoinSplitStatement<2>, SpendingKeyJoinSplitProof) {
        let outputs = inputs.each_ref().map(|(note, _)| {
            (
                self.receiver(),
                NoteValue::from_raw(note.value().inner() - 1),
            )
        });
        let witness = SpendingKeyJoinSplitWitness::new(
            self.key,
            anchor(tree.root().expect("the tree has the notes")),
            inputs.map(|(_, input)| input),
            outputs,
            rand_10::rng(),
        )
        .expect("the wallet owns the notes, and their paths lead to the root of the node");
        assert_eq!(witness.statement().value_balance, 2);

        let proof = key
            .prove(&witness, &SIGHASH)
            .expect("the statement is true");
        (
            witness.statement().clone(),
            SpendingKeyJoinSplitProof::from_bytes(proof.as_bytes().to_vec()),
        )
    }
}

fn anchor(root: Node<Ironwood>) -> RecoveryAnchor {
    RecoveryAnchor::from_bytes(root.to_bytes())
}

/// The header of the transactions that switch keys and pay.
///
/// `key-switch.bin` and `bonsai-payment.bin` in the v7 tests of `zakura-chain` are such transactions,
/// recorded from [`old_notes_switch_keys_and_pay`]. They must not expire at the heights of the tests.
fn header() -> Header {
    let branch = NetworkUpgrade::Nu9.branch_id();
    Header {
        consensus_branch_id: branch.expect("NU9 has a branch ID").into(),
        expiry_height: 200,
    }
}

/// Returns `note` as an input that the spending key authorizes. See [`recovery_path`].
async fn recovery_input(
    node: &RunningNode,
    note: &WalletNote,
    height: Height,
) -> (Note, SpendingKeyJoinSplitInput) {
    let path = recovery_path(node, note, height).await;
    (note.note, SpendingKeyJoinSplitInput::new(note.note, path))
}

/// Returns the path of `note` in the recovery tree at the end of the block at `height`.
///
/// It starts from the frontier that the node returns for the block before the note, as a wallet would.
async fn recovery_path(node: &RunningNode, note: &WalletNote, height: Height) -> RecoveryPath {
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
    RecoveryPath::new(path.position(), LegacyLeaf::from(&note.note), siblings)
        .expect("the path has every sibling on the left")
}

/// A Regtest network that has the Ironwood pool from the first block on, and where recovery activates at
/// `activation`.
fn network(activation: Option<Height>) -> Network {
    recovery_network(activation, None)
}

fn recovery_network(activation: Option<Height>, nu9: Option<u32>) -> Network {
    let activation_heights = ConfiguredActivationHeights {
        nu6_3: Some(1),
        nu9,
        ..Default::default()
    };
    network_with(activation_heights, activation)
}

/// A Regtest network with these network upgrades, and where recovery activates at `activation`.
fn network_with(
    activation_heights: ConfiguredActivationHeights,
    activation: Option<Height>,
) -> Network {
    let mut parameters = testnet::Parameters::new_regtest(RegtestParameters {
        activation_heights,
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
            address: TRANSPARENT_ADDRESS.to_string(),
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

/// The parameters of `sendrawtransaction` for `transaction`.
fn encode(transaction: &Transaction) -> Value {
    json!([hex::encode(to_bytes(transaction))])
}

/// The v7 encoding of `transaction`.
fn to_bytes(transaction: &Transaction) -> Vec<u8> {
    let mut bytes = Vec::new();
    transaction
        .write(&mut bytes)
        .expect("writing to memory works");
    bytes
}

/// Returns `transaction` after `edit` changes its header or its proofs.
fn edited(
    transaction: &Transaction,
    edit: impl FnOnce(&mut Header, &mut [BundleData]),
) -> Transaction {
    let envelope = Envelope::read(&to_bytes(transaction)[..]).expect("it is a v7 transaction");
    let (mut header, deltas, effects, mut proofs) = envelope.into_parts();
    edit(&mut header, &mut proofs);
    let envelope = Envelope::new(header, deltas, effects, proofs).expect("the maps are the same");
    Transaction::from_v7_envelope_with_recovery(envelope).expect("the edit keeps the structure")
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

    /// Mines the first block, whose coinbase pays the [`Wallet`] in Orchard.
    ///
    /// Common only proves Orchard bundles from Ironwood on, so this is the recorded coinbase of the
    /// ZIP 248 tests. It fits the subsidy and the lockbox of [`network_with`].
    async fn mine_orchard_note(&self, net: &Network) {
        let template = self.call("getblocktemplate", json!([])).await;
        let template: BlockTemplateResponse =
            serde_json::from_value(template).expect("this is a template");
        let mut block =
            proposal_block_from_template(&template, BlockTemplateTimeSource::default(), net)
                .expect("the template makes a block");
        let coinbase = include_str!("common/zip248/orchard_coinbase.txt").trim();
        block.transactions[0] = hex::decode(coinbase)
            .expect("the coinbase is hex")
            .zcash_deserialize_into()
            .expect("the coinbase is valid");
        let commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &template.default_roots().chain_history_root(),
            &block.auth_data_root(),
        );
        let header = Arc::make_mut(&mut block.header);
        header.merkle_root = block.transactions.iter().collect();
        header.commitment_bytes = commitment.bytes_in_serialized_order().into();
        let bytes = block
            .zcash_serialize_to_vec()
            .expect("a block can be written");
        let response = self.call("submitblock", json!([hex::encode(bytes)])).await;
        assert_eq!(response, Value::Null, "the node accepts the block");
    }

    /// Sends `transaction` to the node and has it mined in the next block.
    async fn mine(&self, transaction: &Transaction) -> Block {
        let id = self.call("sendrawtransaction", encode(transaction)).await;
        assert_eq!(id, json!(transaction.txid().to_string()));
        self.call("generate", json!([1])).await;
        let block = self.blocks().await.pop().expect("there is a block");
        assert_eq!(block.transactions.len(), 2, "the transaction is mined");
        assert_eq!(json!(block.transactions[1].hash().to_string()), id);
        block
    }

    /// Returns why the node refuses `transaction`.
    async fn refusal(&self, transaction: &Transaction) -> String {
        self.rpc
            .json_result_from_call::<Value>("sendrawtransaction", encode(transaction).to_string())
            .await
            .expect_err("the node refuses the transaction")
            .to_string()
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

//! Recovers Ironwood notes that a Regtest node mined, with a real PQ shielded proof.
//!
//! The wallet side uses Zakura Common, and gets everything about the chain from the RPCs of the node.
//! The node side verifies the proof with Common, and checks the anchor and the nullifiers against the
//! state that the node leaves behind.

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
        ironwood_joinsplit::{BonsaiAuthorization, BonsaiJoinSplitKey, JoinSplitWitness},
        KeyCommitment, KeyCommitmentExtra, KeySwitchAuthKey, KeySwitchOrchardKey,
        KeySwitchOrchardWitness, KeySwitchValidityKey, LegacyLeaf, OrchardRecoveryTree,
        RecoveryAnchor, RecoveryPath,
    },
    hardware_wallet::{bonsai_viewing_key, payment_message, DeviceSecrets, BONSAI_V2},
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
    pq::{single_key_script_sig, single_key_script_sig_len},
    sighash::SignableInput,
    v7::{
        ironwood_joinsplit::{
            Authorization, Effects, JoinSplit, JoinSplitKind, KeySwitchAuthorization,
            UnsignedTransparent,
        },
        orchard_key_switch::OrchardSpend,
        pq_shielded::{FeeInputs, Operation},
        BundleData, Envelope, Header, PqParts, PqTxIn, PqTxOut,
    },
    Transaction,
};
use zcash_protocol::{
    consensus::{BranchId, NetworkType},
    local_consensus::LocalNetwork,
    memo::MemoBytes,
    value::Zatoshis,
    TxId,
};
use zcash_transparent::{
    address::{Script, TransparentAddress},
    builder::{TransparentBuilder, TransparentSigningSet, Unauthorized},
    bundle::{OutPoint, TxOut},
    pq::{
        bonsai as vault,
        output::{PqOutput, SIGNING_CONTEXT},
        single_key, ParameterSet,
    },
};

use zakura_chain::{
    amount::Amount,
    block::{Block, ChainHistoryBlockTxAuthCommitmentHash, Height},
    parameters::{
        subsidy::FundingStreamReceiver,
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredCheckpoints,
            ConfiguredFundingStreamRecipient, ConfiguredFundingStreams,
            ConfiguredLockboxDisbursement, RegtestParameters,
        },
        Network, NetworkUpgrade,
    },
    recovery_tree::{Ironwood, IronwoodRecoveryTree, Node, RecoveryPool},
    serialization::{BytesInDisplayOrder, ZcashDeserializeInto, ZcashSerialize},
    shielded_pool::ShieldedPool,
    transaction::{v7::PqShieldedOperation, Transaction as NodeTransaction},
};
use zakura_network::config::CacheDir;
use zakura_node_services::rpc_client::RpcRequestClient;
use zakura_rpc::{
    client::{BlockTemplateResponse, BlockTemplateTimeSource},
    proposal_block_from_template,
};
use zakura_state::{ReadRequest, ReadStateService, RecoverySpend, RecoverySpendError};
use zakurad::config::ZakuradConfig;

#[path = "pq_shielded_proof/histories.rs"]
mod histories;

/// The ZIP 317 fee of a transaction with one Ironwood spend and one Ironwood output.
const FEE: u64 = 10_000;

/// The value of the [`Wallet::coins`] together.
const COIN_VALUE: i64 = 3_000_000;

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
        recovery_input(&node, &ironwood[0], tip).await,
        recovery_input(&node, &ironwood[2], tip).await,
    ];
    let (switch, notes) = tokio::task::block_in_place(|| {
        wallet.switch_with_orchard(anchor_at_tip, inputs, &orchard_tree, orchard_position)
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
    let refusal = node.refusal(&switch_again).await;
    assert!(
        refusal.contains("invalid recovery spend on the parent chain"),
        "{refusal}"
    );
    let orchard = node.pool("orchard").await;
    assert_eq!(orchard, 0, "its only note left the pool");

    // The first outputs of the two switches are at positions zero and two.
    let (root, inputs) = payment_inputs(&node, &mined, notes, [0, 2]).await;
    let (payment, notes, _) = tokio::task::block_in_place(|| wallet.pay::<2>(root, inputs, None));
    let mined = node.mine(&payment).await;
    let (root, [input, _]) = payment_inputs(&node, &mined, notes, [0, 1]).await;
    pay_coins_and_shield_them(&node, &wallet, root, input).await;
    node.stop();
}

/// Spend the new notes from an Ironwood-only switch, then spend three of the five
/// payment outputs in a single transaction that needs both payment keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ironwood_switch_funds_five_and_mixed_payments() {
    let net = recovery_network(Some(ACTIVATION), Some(ACTIVATION.0));
    let wallet = Wallet::new();
    let dir = tempfile::tempdir().unwrap();
    let config = node_config(&net, dir.path(), &wallet.address());
    let node = RunningNode::start(&config, dir.path()).await;
    let tip = ACTIVATION.previous().unwrap();
    node.call("generate", json!([tip.0])).await;
    let notes = wallet.notes(&node).await;
    let tree = node.recovery_tree(tip).await;
    let inputs = [
        recovery_input(&node, &notes[1], tip).await,
        recovery_input(&node, &notes[2], tip).await,
    ];
    let (switch, notes) =
        tokio::task::block_in_place(|| wallet.switch_keys(anchor(tree.root().unwrap()), inputs));
    assert!(matches!(
        switch.pq_shielded(),
        Some(Operation::KeySwitch { orchard: None, .. })
    ));
    let mined = node.mine(&switch).await;
    let (root, inputs) = payment_inputs(&node, &mined, notes, [0, 1]).await;
    let (five, notes, _) = tokio::task::block_in_place(|| wallet.pay::<5>(root, inputs, None));
    let mined = node.mine(&five).await;
    let (root, [first, second, third]) =
        payment_inputs(&node, &mined, [notes[0], notes[1], notes[2]], [0, 1, 2]).await;
    let (mixed, notes, _) =
        tokio::task::block_in_place(|| wallet.pay::<5>(root, [first, second], Some(third)));
    let mined = node.mine(&mixed).await;
    assert_eq!(mined.transactions[1].ironwood_note_commitments().count(), 7);
    let (root, [input]) = payment_inputs(&node, &mined, [notes[0]], [0]).await;
    payments_with_transparent_change(&node, &wallet, root, input).await;
    node.stop();
}

/// Spend and replace a legacy coin in each payment. The last payment also spends
/// and replaces the PQ transparent coin from the original funding transaction.
async fn payments_with_transparent_change(
    node: &RunningNode,
    wallet: &Wallet,
    root: RecoveryAnchor,
    input: (Note, RecoveryPath),
) {
    let coins = wallet.coins();
    let (funding, notes) = tokio::task::block_in_place(|| wallet.pay_coins(root, input, &coins));
    let mut block = node.mine(&funding).await;
    let mut legacy = funding.txid();
    let (_, key) = wallet.coin_keys();
    let mut notes = notes.to_vec();
    for (mixed, with_pq) in [(false, false), (true, false), (true, true)] {
        let (root, inputs) = payment_inputs(node, &block, [notes[0], notes[1]], [0, 1]).await;
        let extra = if mixed {
            let (_, [third]) = payment_inputs(node, &block, [notes[2]], [2]).await;
            Some(third)
        } else {
            None
        };
        let spend = CoinSpend {
            legacy: Some((OutPoint::new(*legacy.as_ref(), 0), &coins.0)),
            pq: with_pq.then(|| (OutPoint::new(*funding.txid().as_ref(), 1), &coins.1, &key)),
            return_coins: true,
        };
        let (payment, _, outputs) = tokio::task::block_in_place(|| {
            wallet.pay_spending_coins::<5>(root, inputs, extra, spend)
        });
        block = node.mine(&payment).await;
        let tx = &block.transactions[1];
        assert_eq!(
            tx.ironwood_note_commitments().count(),
            if mixed { 7 } else { 5 }
        );
        assert_eq!(tx.inputs().len(), 1);
        assert_eq!(tx.outputs().len(), 1);
        assert_eq!(tx.pq_inputs().len(), usize::from(with_pq));
        assert_eq!(tx.pq_outputs().len(), usize::from(with_pq));
        legacy = payment.txid();
        notes = outputs.to_vec();
    }
}

/// Resolve paths from the mined block, including any coinbase commitments.
async fn payment_inputs<const N: usize>(
    node: &RunningNode,
    mined: &Block,
    notes: [Note; N],
    indices: [usize; N],
) -> (RecoveryAnchor, [(Note, RecoveryPath); N]) {
    let height = mined.coinbase_height().unwrap();
    let offset = mined.transactions[0].ironwood_note_commitments().count();
    let mut inputs = Vec::new();
    for (note, index) in notes.into_iter().zip(indices) {
        let new_note = WalletNote {
            note,
            height,
            index_in_block: offset + index,
        };
        inputs.push(recovery_input(node, &new_note, height).await);
    }
    let root = node.recovery_tree(height).await.root().unwrap();
    (
        anchor(root),
        inputs.try_into().expect("one path for each mined note"),
    )
}

/// Pays from `input` to a transparent address and to a vault, and shields both coins again.
///
/// Before that, the node refuses a transaction that spends the coins with a damaged signature, with
/// a wrong value or twice. After a rollback it mines both transactions in one block.
async fn pay_coins_and_shield_them(
    node: &RunningNode,
    wallet: &Wallet,
    anchor: RecoveryAnchor,
    input: (Note, RecoveryPath),
) {
    let coins = wallet.coins();
    let payment = tokio::task::block_in_place(|| wallet.pay_coins(anchor, input, &coins).0);
    let before = node.pool("transparent").await;
    // One 2×2 JoinSplit and 76 output bytes cost 160 + 3 actions on Regtest.
    assert_eq!(
        decode(&to_bytes(&payment))
            .v7_fee_delta()
            .unwrap()
            .zatoshis(),
        -65_200
    );
    let paid = node.mine(&payment).await;
    // The coinbase pays the miner in this pool as well.
    let reward = |block: &Block| -> i64 {
        let outputs = block.transactions[0].outputs().iter();
        outputs.map(|output| i64::from(output.value)).sum()
    };
    let with_coins = before + reward(&paid) + COIN_VALUE;
    assert_eq!(node.pool("transparent").await, with_coins);

    // These have different dummy notes, so they only share the coins.
    let shield = |coins: &(TxOut, PqTxOut)| {
        tokio::task::block_in_place(|| wallet.shield(anchor, payment.txid(), coins))
    };
    let (first, scripts, _) = shield(&coins);
    let (second, ..) = shield(&coins);
    for script in scripts.map(|script| script.0 .0) {
        // The start of each script is its signature.
        let damaged = edited(&first, |_, auth| {
            let data = &mut auth[0].data;
            let start = data.windows(script.len()).position(|bytes| bytes == script);
            data[start.expect("the bundle has the script") + 20] ^= 1;
        });
        let refusal = node.refusal(&damaged).await;
        assert!(refusal.contains("script"), "{refusal}");
    }
    let (coin, vault_coin) = coins;
    let more = (coin.value() + Zatoshis::const_from_u64(1)).expect("this is an amount");
    let too_much = (TxOut::new(more, coin.script_pubkey().clone()), vault_coin);
    let refusal = node.refusal(&shield(&too_much).0).await;
    assert!(refusal.contains("transparent"), "{refusal}");

    // The proof signs the coins too, so it does not fit any others.
    let made = &paid.transactions[1];
    let spend = decode(&to_bytes(&first));
    let proof_fits = |outputs: &[_], pq_outputs: &[_]| {
        let checked = spend.checked_pq_shielded().expect("the fields are signed");
        checked
            .expect("it is a payment")
            .verify_with_coins(None, outputs, pq_outputs)
            .expect("the verifier has its keys")
    };
    assert!(proof_fits(made.outputs(), made.pq_outputs()));
    assert!(!proof_fits(&[], &[]));
    let mut other = made.pq_outputs().to_vec();
    other[0].value = Amount::try_from(1).expect("this is an amount");
    assert!(!proof_fits(made.outputs(), &other));

    // The mempool only takes one spend of the coins.
    // The legacy and vault inputs together cost eleven more actions.
    assert_eq!(spend.v7_fee_delta().unwrap().zatoshis(), -68_400);
    node.send(&first).await;
    let refusal = node.refusal(&second).await;
    assert!(
        refusal.contains("in the mempool has already spent"),
        "{refusal}"
    );
    let shielded = node.generate_block().await;
    assert_eq!(
        node.pool("transparent").await,
        with_coins + reward(&shielded) - COIN_VALUE
    );

    // Without those blocks, neither the coins nor their spend exist.
    node.call("invalidateblock", json!([paid.hash().to_string()]))
        .await;
    assert_eq!(node.pool("transparent").await, before);
    node.send(&payment).await;
    node.send(&second).await;
    let block = node.generate_block().await;
    let mined = block.transactions[1..]
        .iter()
        .map(|tx| tx.hash().to_string());
    let sent = [&payment, &second].map(|transaction| transaction.txid().to_string());
    assert!(
        mined.eq(sent),
        "the block has the coins and then their spend"
    );
    assert_eq!(
        node.pool("transparent").await,
        before + reward(&block),
        "both coins are spent again"
    );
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
        let good = to_bytes(&wallet.switch_keys(anchor(tree.root().unwrap()), good).0);
        let too_old = to_bytes(
            &wallet
                .switch_keys(anchor(old_tree.root().unwrap()), too_old)
                .0,
        );
        let twice = to_bytes(&wallet.switch_keys(anchor(tree.root().unwrap()), twice).0);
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
    let checked = altered.checked_pq_shielded().unwrap().unwrap();
    assert!(!checked.verify(None).unwrap());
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
    let checked = tx.checked_pq_shielded().unwrap().unwrap();
    assert!(checked.verify(None).unwrap());
    let PqShieldedOperation::KeySwitch {
        ironwood,
        orchard: None,
    } = checked.operation()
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

/// Coins and estimated script lengths for the unsigned payment.
struct PaymentCoins<'a> {
    bundle: UnsignedTransparent,
    legacy_scripts: &'a [usize],
    pq_scripts: &'a [usize],
}

/// Coins to shield or return unchanged in a payment.
struct CoinSpend<'a> {
    legacy: Option<(OutPoint, &'a TxOut)>,
    pq: Option<(OutPoint, &'a PqTxOut, &'a vault::SigningKey)>,
    return_coins: bool,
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
    fn switch_with_orchard(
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
        let fee = FeeInputs::KeySwitch {
            joinsplits: 2,
            orchard_spends: 1,
        }
        .minimum_fee()
        .expect("these are its sizes");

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
            JoinSplitWitness::<10, 2>::new(old.clone(), None, anchor, inputs, outputs, &mut *rng)
                .expect("the wallet owns the notes, and their paths lead to the root of the node")
        });
        let ovk = new.to_ovk(Scope::Internal);
        let (joinsplits, witnesses): (Vec<_>, Vec<_>) = witnesses
            .into_iter()
            .map(|witness| {
                JoinSplit::encrypt(witness, [(Some(&ovk), [0; 512]); 2], rng)
                    .expect("the outputs encrypt")
            })
            .unzip();
        let extra = KeyCommitmentExtra::for_key_switch(&witnesses[0].nullifiers()[0]);
        let secrets = DeviceSecrets::derive(&self.key);
        let trapdoor = secrets.trapdoor_secret.trapdoor(&extra);
        let kind = JoinSplitKind::KeySwitch {
            commitment: KeyCommitment::derive(&old, &extra, &trapdoor).to_bytes(),
            orchard: vec![spend],
        };
        let effects =
            Effects::new(header(), fee, kind, joinsplits).expect("the transaction is balanced");
        let sighash = effects.sighash();
        let approval = KeySwitchAuthKey::new()
            .and_then(|key| key.prove(&self.key, &extra, &trapdoor, &sighash))
            .expect("the statement is true");
        let validity = KeySwitchValidityKey::new().expect("the statement compiles");
        let proofs = witnesses.iter().map(|witness| {
            let proof = validity.prove(witness, &extra, &trapdoor, sighash);
            proof.expect("the statement is true")
        });
        let orchard = KeySwitchOrchardKey::new()
            .and_then(|key| key.prove(&orchard, &extra, &trapdoor, sighash))
            .expect("the statement is true");
        let switch = effects.authorize(Authorization {
            anchor: anchor.to_bytes(),
            proofs: proofs.collect(),
            key_switch: Some(KeySwitchAuthorization {
                proof: approval.as_bytes().to_vec(),
                orchard: Some((orchard_tree.anchor().to_bytes(), vec![orchard])),
            }),
        });
        (
            switch.expect("every proof is there"),
            std::array::from_fn(|i| witnesses[i].output_notes()[0]),
        )
    }

    /// The keys of the wallet's transparent address and of its vault.
    fn coin_keys(&self) -> (secp256k1::SecretKey, vault::SigningKey) {
        let key = secp256k1::SecretKey::from_secret_bytes([5; 32]).expect("this is a valid key");
        let seed = [6; vault::SEED_BYTES];
        (
            key,
            vault::SigningKey::from_seed(vault::KeyMode::Regular, &seed),
        )
    }

    /// A coin of each of them.
    fn coins(&self) -> (TxOut, PqTxOut) {
        let (key, vault_key) = self.coin_keys();
        let address = TransparentAddress::from_pubkey(&key.public_key());
        let body = single_key::body(ParameterSet::Bonsai, &vault_key.public_key())
            .expect("this key has the length of its scheme");
        let vault =
            PqOutput::committing_to(ParameterSet::Bonsai, &body).expect("the body is short");
        let value = Zatoshis::const_from_u64;
        (
            TxOut::new(value(1_000_000), address.script().into()),
            PqTxOut::new(value(2_000_000), vault.parameters(), *vault.commitment()),
        )
    }

    /// An input of [`Self::prove_payment`] without value.
    fn dummy_input(&self) -> (Note, RecoveryPath) {
        JoinSplitWitness::<2>::dummy_input(&self.bonsai_key().1, &mut rand_10::rng())
    }

    /// Pay two notes back to the wallet, optionally adding a 2×2 JoinSplit
    /// that spends a third note under the same signature. The third note comes back last.
    fn pay<const N: usize>(
        &self,
        anchor: RecoveryAnchor,
        inputs: [(Note, RecoveryPath); 2],
        extra: Option<(Note, RecoveryPath)>,
    ) -> (Transaction, [Note; N], Option<Note>) {
        let (effects, authorization, notes, more) = self.prove_payment(anchor, inputs, extra, None);
        let payment = effects.authorize(authorization);
        (payment.expect("each JoinSplit has a proof"), notes, more)
    }

    /// Prove what [`Self::pay`] pays. `transparent` comes with the value of the coins it spends
    /// less that of the ones it makes, and the first JoinSplit makes up the difference.
    fn prove_payment<const N: usize>(
        &self,
        anchor: RecoveryAnchor,
        inputs: [(Note, RecoveryPath); 2],
        extra: Option<(Note, RecoveryPath)>,
        transparent: Option<PaymentCoins<'_>>,
    ) -> (Effects, Authorization, [Note; N], Option<Note>) {
        let rng = &mut rand_10::rng();
        let (signer, viewing_key) = self.bonsai_key();
        let two = usize::from(N == 2) + usize::from(extra.is_some());
        let five = usize::from(N == 5);
        let mut total: u64 = inputs.iter().map(|(note, _)| note.value().inner()).sum();
        let quote = match &transparent {
            Some(coins) => {
                total = total
                    .checked_add_signed(i64::from(coins.bundle.value_balance()))
                    .expect("the notes pay for the coins");
                coins
                    .bundle
                    .payment_fee_inputs(two, five, coins.legacy_scripts, coins.pq_scripts)
                    .expect("one script length per coin")
            }
            None => FeeInputs::Payment { two, five },
        };
        let fee = quote.minimum_fee().expect("the fee fits");
        let address = viewing_key.address(Diversifier::from_bytes([1; 11]), Scope::External);
        let remaining = total - u64::from(fee);
        let share = remaining / N as u64;
        let outputs = std::array::from_fn(|i| {
            let value = if i == 0 {
                share + remaining % N as u64
            } else {
                share
            };
            (address, NoteValue::from_raw(value))
        });
        let inputs = std::array::from_fn(|i| {
            inputs
                .get(i)
                .cloned()
                .unwrap_or_else(|| JoinSplitWitness::<N>::dummy_input(&viewing_key, rng))
        });
        let witness = JoinSplitWitness::<N>::new(
            viewing_key.clone(),
            None,
            anchor,
            inputs,
            outputs,
            &mut *rng,
        )
        .unwrap();
        let (joinsplit, witness) = JoinSplit::encrypt(witness, [(None, [0; 512]); N], rng).unwrap();
        let mut joinsplits = vec![joinsplit];
        let extra = extra.map(|input| {
            let value = input.0.value();
            let dummy = JoinSplitWitness::<2>::dummy_input(&viewing_key, rng);
            let two = JoinSplitWitness::<2>::new(
                viewing_key,
                None,
                anchor,
                [input, dummy],
                [(address, value), (address, NoteValue::ZERO)],
                &mut *rng,
            )
            .unwrap();
            let (part, two) = JoinSplit::encrypt(two, [(None, [0; 512]); 2], rng).unwrap();
            joinsplits.push(part);
            two
        });
        let effects = match transparent {
            None => Effects::new(header(), fee, JoinSplitKind::Payment, joinsplits),
            Some(coins) => Effects::with_transparent(header(), fee, joinsplits, coins.bundle),
        };
        let effects = effects.expect("the transaction is balanced");
        let sighash = effects.sighash();
        // The same signer owns all inputs, including both JoinSplits in a mixed payment.
        let first_extra = u16::try_from(N).expect("a JoinSplit has two or five inputs");
        let inputs = 0..first_extra + if extra.is_some() { 2 } else { 0 };
        let message = payment_message(&sighash, &inputs);
        let signature = BonsaiAuthorization {
            inputs,
            public_key: signer.public_key(),
            signature: signer
                .sign(&message, BONSAI_V2.context)
                .expect("the context is short"),
        };
        let mut proofs = vec![BonsaiJoinSplitKey::<N>::new()
            .and_then(|key| key.prove(&signature, &witness, sighash, 0))
            .unwrap()];
        let more = extra.as_ref().map(|two| two.output_notes()[0]);
        if let Some(two) = extra {
            proofs.push(
                BonsaiJoinSplitKey::<2>::new()
                    .and_then(|key| key.prove(&signature, &two, sighash, first_extra))
                    .unwrap(),
            );
        }
        let authorization = Authorization {
            anchor: anchor.to_bytes(),
            proofs,
            key_switch: None,
        };
        (effects, authorization, *witness.output_notes(), more)
    }

    /// Makes the coins, with the value of `input`. Also returns the notes with what is left.
    fn pay_coins(
        &self,
        anchor: RecoveryAnchor,
        input: (Note, RecoveryPath),
        (coin, vault_coin): &(TxOut, PqTxOut),
    ) -> (Transaction, [Note; 2]) {
        let address = coin.recipient_address().expect("it is a P2PKH coin");
        let mut builder = TransparentBuilder::empty();
        builder
            .add_output(&address, coin.value())
            .expect("the address is supported");
        let pq = PqParts::from_parts(vec![], vec![*vault_coin]);
        let transparent = UnsignedTransparent::new::<Unauthorized>(builder.build(), Some(pq), &[])
            .expect("there are no inputs");
        let inputs = [input, self.dummy_input()];
        let (effects, authorization, notes, _) = self.prove_payment::<2>(
            anchor,
            inputs,
            None,
            Some(PaymentCoins {
                bundle: transparent,
                legacy_scripts: &[],
                pq_scripts: &[],
            }),
        );
        let payment = effects.authorize(authorization);
        (payment.expect("the proof is there"), notes)
    }

    /// Spends the coins that the transaction `id` made, and no note. Also returns the scripts that
    /// sign for them, and the notes that it makes.
    fn shield(
        &self,
        anchor: RecoveryAnchor,
        id: TxId,
        (coin, vault_coin): &(TxOut, PqTxOut),
    ) -> (Transaction, [Script; 2], [Note; 2]) {
        let (_, vault_key) = self.coin_keys();
        let vault_coin = (vault_coin, &vault_key);
        let (shield, scripts, notes) =
            self.spend_coins(anchor, id, Some(coin), vault_coin, self.dummy_input());
        let scripts = scripts.try_into().expect("each coin has a script");
        (shield, scripts, notes)
    }

    /// Spends every coin that the transaction `id` made, together with `note`: a post-quantum one,
    /// and before it perhaps one of the wallet's transparent address.
    fn spend_coins(
        &self,
        anchor: RecoveryAnchor,
        id: TxId,
        coin: Option<&TxOut>,
        (vault_coin, vault_key): (&PqTxOut, &vault::SigningKey),
        note: (Note, RecoveryPath),
    ) -> (Transaction, Vec<Script>, [Note; 2]) {
        let outpoint = |index| OutPoint::new(*id.as_ref(), index);
        // PQ outputs follow all legacy outputs.
        let spend = CoinSpend {
            legacy: coin.map(|coin| (outpoint(0), coin)),
            pq: Some((outpoint(u32::from(coin.is_some())), vault_coin, vault_key)),
            return_coins: false,
        };
        self.pay_spending_coins(anchor, [note, self.dummy_input()], None, spend)
    }

    fn pay_spending_coins<const N: usize>(
        &self,
        anchor: RecoveryAnchor,
        inputs: [(Note, RecoveryPath); 2],
        extra: Option<(Note, RecoveryPath)>,
        spend: CoinSpend<'_>,
    ) -> (Transaction, Vec<Script>, [Note; N]) {
        let mut keys = TransparentSigningSet::new();
        let public_key = keys.add_key(self.coin_keys().0);
        let mut builder = TransparentBuilder::empty();
        if let Some((outpoint, coin)) = spend.legacy {
            builder
                .add_p2pkh_input(public_key, outpoint, coin.clone())
                .expect("the key is the coin's");
            if spend.return_coins {
                builder
                    .add_output(&coin.recipient_address().unwrap(), coin.value())
                    .unwrap();
            }
        }
        let bundle = builder.build();
        let pq_coin = spend.pq.as_ref().map(|(_, coin, _)| **coin);
        let pq = spend.pq.as_ref().map(|(outpoint, coin, _)| {
            let input = PqTxIn::from_parts(outpoint.clone(), (), u32::MAX);
            let outputs = if spend.return_coins {
                vec![**coin]
            } else {
                vec![]
            };
            PqParts::from_parts(vec![input], outputs)
        });
        let transparent = UnsignedTransparent::new(bundle.clone(), pq, pq_coin.as_slice())
            .expect("every input has its coin");

        let signer = spend.pq.map(|(_, _, key)| {
            let body = single_key::body(ParameterSet::Bonsai, &key.public_key())
                .expect("this key has the length of its scheme");
            (key, body)
        });
        let script_len = signer
            .as_ref()
            .map(|(_, body)| single_key_script_sig_len(ParameterSet::Bonsai, body.0.len()));
        // A compressed key and a low-S signature, including pushes and sighash type.
        let legacy_scripts = bundle.as_ref().map(|_| 107);
        let (effects, authorization, notes, _) = self.prove_payment::<N>(
            anchor,
            inputs,
            extra,
            Some(PaymentCoins {
                bundle: transparent,
                legacy_scripts: legacy_scripts.as_slice(),
                pq_scripts: script_len.as_slice(),
            }),
        );
        let digests = effects.signature_hashes().expect("it is a payment");
        let mut scripts = Vec::new();
        if let Some(bundle) = bundle {
            let signed = bundle.apply_signatures(
                |input| {
                    let digest = digests.signature_hash(&SignableInput::Transparent(input));
                    *digest.expect("the input exists").as_ref()
                },
                &keys,
            );
            let signed = signed.expect("the wallet has the key");
            scripts.push(signed.vin[0].script_sig().clone());
        }
        if let Some((key, body)) = signer {
            let digest = digests.pq_signature_hash(0).expect("the input exists");
            let signature = key
                .sign(digest.as_ref(), SIGNING_CONTEXT)
                .expect("the context is short");
            scripts.push(single_key_script_sig(&signature, &body.0));
        }
        let shield = effects.authorize_with_transparent(authorization, scripts.clone());
        (
            shield.expect("every proof and script is there"),
            scripts,
            notes,
        )
    }

    /// Switch two mined notes to the wallet's Bonsai address, padding the other eight inputs.
    fn switch_keys(
        &self,
        anchor: RecoveryAnchor,
        notes: [(Note, RecoveryPath); 2],
    ) -> (Transaction, [Note; 2]) {
        let rng = &mut rand_10::rng();
        let old = FullViewingKey::from(&self.key);
        let (_, new) = self.bonsai_key();
        let fee = FeeInputs::KeySwitch {
            joinsplits: 1,
            orchard_spends: 0,
        }
        .minimum_fee()
        .unwrap();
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
        let witness =
            JoinSplitWitness::<10, 2>::new(old.clone(), None, anchor, inputs, outputs, &mut *rng)
                .unwrap();
        let ovk = new.to_ovk(Scope::Internal);
        let (joinsplit, witness) =
            JoinSplit::encrypt(witness, [(Some(&ovk), [0; 512]); 2], rng).unwrap();

        let extra = KeyCommitmentExtra::for_key_switch(&witness.nullifiers()[0]);
        let trapdoor = DeviceSecrets::derive(&self.key)
            .trapdoor_secret
            .trapdoor(&extra);
        let kind = JoinSplitKind::KeySwitch {
            commitment: KeyCommitment::derive(&old, &extra, &trapdoor).to_bytes(),
            orchard: vec![],
        };
        let effects = Effects::new(header(), fee, kind, vec![joinsplit]).unwrap();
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
        (switch, *witness.output_notes())
    }
}

fn anchor(root: Node<Ironwood>) -> RecoveryAnchor {
    RecoveryAnchor::from_bytes(root.to_bytes())
}

/// The header of the transactions that switch keys and pay.
fn header() -> Header {
    let branch = NetworkUpgrade::Nu9.branch_id();
    Header {
        consensus_branch_id: branch.expect("NU9 has a branch ID").into(),
        expiry_height: 200,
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
    checkpointed_network(activation_heights, activation, None)
}

/// [`network_with`], where a new node takes the blocks up to the last checkpoint by their hashes.
fn checkpointed_network(
    activation_heights: ConfiguredActivationHeights,
    activation: Option<Height>,
    checkpoints: Option<ConfiguredCheckpoints>,
) -> Network {
    let mut parameters = testnet::Parameters::new_regtest(RegtestParameters {
        activation_heights,
        checkpoints,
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
    Transaction::from_v7_envelope_with_pq_shielded(envelope).expect("the edit keeps the structure")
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
        // Nextest supplies the relocated binary path when running tests from an archive.
        let executable = std::env::var("CARGO_BIN_EXE_zakurad")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_zakurad").to_owned());
        let process = Command::new(executable)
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
        let coinbase = include_str!("common/zip248/orchard_coinbase.txt");
        self.mine_recorded(net, coinbase).await;
    }

    /// Mines the first block with a recorded coinbase.
    async fn mine_recorded(&self, net: &Network, coinbase: &str) {
        let coinbase = hex::decode(coinbase.trim())
            .expect("the coinbase is hex")
            .zcash_deserialize_into()
            .expect("the coinbase is valid");
        let bytes = self.next_block(net, vec![Arc::new(coinbase)]).await;
        let response = self.call("submitblock", json!([hex::encode(bytes)])).await;
        assert_eq!(response, Value::Null, "the node accepts the block");
    }

    /// Returns the encoding of a block with these transactions on the best block of the node.
    async fn next_block(&self, net: &Network, transactions: Vec<Arc<NodeTransaction>>) -> Vec<u8> {
        let template = self.call("getblocktemplate", json!([])).await;
        let template: BlockTemplateResponse =
            serde_json::from_value(template).expect("this is a template");
        let mut block =
            proposal_block_from_template(&template, BlockTemplateTimeSource::default(), net)
                .expect("the template makes a block");
        block.transactions = transactions;
        let commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &template.default_roots().chain_history_root(),
            &block.auth_data_root(),
        );
        let header = Arc::make_mut(&mut block.header);
        header.merkle_root = block.transactions.iter().collect();
        header.commitment_bytes = commitment.bytes_in_serialized_order().into();
        block
            .zcash_serialize_to_vec()
            .expect("a block can be written")
    }

    /// Sends `transaction` to the mempool of the node, and returns its ID.
    async fn send(&self, transaction: &Transaction) -> Value {
        let quote = transaction
            .pq_shielded()
            .unwrap()
            .fee_inputs()
            .unwrap()
            .minimum_fee()
            .unwrap();
        let decoded = decode(&to_bytes(transaction));
        let relay_fee = zakura_chain::transaction::zip317::conventional_fee(&decoded);
        assert_eq!(u64::from(quote), u64::from(relay_fee));
        assert_eq!(
            decoded.v7_fee_delta().unwrap().zatoshis(),
            -(u64::from(quote) as i64)
        );
        let id = self.call("sendrawtransaction", encode(transaction)).await;
        assert_eq!(id, json!(transaction.txid().to_string()));
        id
    }

    /// Sends `transaction` to the node and has it mined in the next block.
    async fn mine(&self, transaction: &Transaction) -> Block {
        let id = self.send(transaction).await;
        let block = self.generate_block().await;
        assert_eq!(block.transactions.len(), 2, "the transaction is mined");
        assert_eq!(json!(block.transactions[1].hash().to_string()), id);
        block
    }

    /// Mines the next block and returns it.
    async fn generate_block(&self) -> Block {
        self.call("generate", json!([1])).await;
        self.blocks().await.pop().expect("there is a block")
    }

    /// Returns why the node refuses `transaction`.
    async fn refusal(&self, transaction: &Transaction) -> String {
        self.rpc
            .json_result_from_call::<Value>("sendrawtransaction", encode(transaction).to_string())
            .await
            .expect_err("the node refuses the transaction")
            .to_string()
    }

    /// Returns the value of the pool with this name.
    async fn pool(&self, id: &str) -> i64 {
        let info = self.call("getblockchaininfo", json!([])).await;
        let pools = info["valuePools"].as_array().expect("there are pools");
        let pool = pools.iter().find(|pool| pool["id"] == id);
        let pool = pool.expect("the node has this pool");
        pool["chainValueZat"].as_i64().expect("it is an amount")
    }

    /// Returns every block after genesis.
    async fn blocks(&self) -> Vec<Block> {
        let mut blocks = Vec::new();
        for height in 1..=self.height().await {
            blocks.push(self.block(height).await);
        }
        blocks
    }

    /// Returns the height of the best block.
    async fn height(&self) -> usize {
        let height = self.call("getblockcount", json!([])).await;
        let height = height.as_u64().expect("the height is a number");
        usize::try_from(height).expect("the chain is short")
    }

    async fn block(&self, height: usize) -> Block {
        let block = self.call("getblock", json!([height.to_string(), 0])).await;
        hex::decode(block.as_str().expect("the block is text"))
            .expect("the block is hex")
            .zcash_deserialize_into()
            .expect("the block of the node is valid")
    }

    /// Waits until the node has the block at `height`.
    async fn reaches(&self, height: usize) {
        let deadline = Instant::now() + NODE_TIMEOUT;
        while self.height().await < height {
            assert!(Instant::now() < deadline, "the node stops early");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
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

//! Random histories of PQ shielded transactions, with real proofs, on a running node.
//!
//! The wallet moves its old notes to its Bonsai key, pays with them, makes coins and shields them.
//! It also has either an Orchard note, which moves with the others, or two Sapling notes, which
//! become a coin first. Meanwhile blocks are mined, removed and brought back, and the node restarts. It also spends notes
//! twice, damages proofs and sends old transactions again. A node that takes the blocks by their
//! checkpoints must then agree with the first one.
//!
//! A [`History`] says what the node must answer. It knows which notes and coins each transaction
//! was made to spend, and computes the roots of the recovery tree with Common. So it takes nothing
//! from the node except the coinbase transactions.
//!
//! Every history has a seed, which a failure prints. Set `PQ_HISTORY_SEED` to run that one, and
//! `PQ_HISTORY_STEPS` for its length.

// The steps before a failure say what the wallet did, and a broken assumption stops the test.
#![allow(clippy::print_stderr, clippy::unwrap_in_result)]

use std::collections::{BTreeMap, BTreeSet};

use orchard::{
    circuit::{ClosedPoolPath, RecoveryTree, SaplingRecoveryKey, SaplingRecoveryWitness},
    zip32::ChildIndex,
};
use sapling_crypto::note_encryption::{
    try_sapling_note_decryption, PreparedIncomingViewingKey, Zip212Enforcement,
};
use zakura_chain::recovery_tree::{RecoveryTree as PoolTree, Sapling, CLOSED_POOL_DEPTH};
use zcash_primitives::transaction::v7::sapling_withdrawal;

use super::*;

/// The first block with PQ shielded transactions. The blocks before it, except the first, each give
/// the wallet an Ironwood note.
const START: Height = Height(8);

/// A note with less cannot pay for every kind of transaction.
const ENOUGH: u64 = 10_000_000;

/// The most blocks that a reorganization removes.
const MAX_REMOVED: usize = 3;

/// How far apart the checkpoints are. The node only takes 16 blocks at a time from `submitblock`,
/// and needs all of them up to a checkpoint.
const CHECKPOINT_SPACING: usize = 8;

/// The histories that run without a seed. Together they take every [`Step`].
///
/// They also fail if the node stops checking or saving the spent notes of any pool, takes any proof or
/// any root, refuses an earlier root, or keeps notes spent after their block is gone. Check that again
/// when you change what a seed does.
const SEEDS: [u64; 4] = [1, 3, 4, 7];

const STEPS: usize = 24;

/// The value of each of the two Sapling notes in the recorded coinbase.
const SAPLING_VALUE: u64 = 100_000;

impl Wallet {
    /// Makes a coin of the vault from one or both Sapling notes of the recorded `coinbase`, and pays
    /// `extra` zatoshis above the usual fee. Also returns the value of the coin.
    fn withdraw(
        &self,
        coinbase: &NodeTransaction,
        notes: &[usize],
        extra: u64,
    ) -> (Transaction, u64) {
        // The coinbase pays both notes to the first account of this key.
        let made = coinbase
            .zcash_serialize_to_vec()
            .expect("a decoded transaction can be written");
        let made = Transaction::read(&made[..], BranchId::Nu6_2);
        let made = made.expect("Common reads the transactions of the node");
        let made = made.sapling_bundle().expect("it makes Sapling notes");
        let parent = sapling_crypto::zip32::ExtendedSpendingKey::master(&[9; 32]);
        let child = parent.derive_child(ChildIndex::hardened(1));
        let viewing_key = child.to_diversifiable_full_viewing_key();
        let viewing_key = PreparedIncomingViewingKey::new(&viewing_key.to_ivk(Scope::External));
        let mut inputs = notes.iter().map(|&index| {
            let (note, ..) = try_sapling_note_decryption(
                &viewing_key,
                &made.shielded_outputs()[index],
                Zip212Enforcement::On,
            )
            .expect("the note is for this key");
            assert_eq!(note.value().inner(), SAPLING_VALUE);
            // A leaf has the commitment, the ephemeral key and the start of the ciphertext.
            let leaf = Sapling::leaves(coinbase).nth(index);
            let leaf = leaf.expect("the coinbase makes this note");
            assert_eq!(leaf[..32], note.cmu().to_bytes());
            let path = ClosedPoolPath {
                position: index as u32,
                epk: leaf[32..64].try_into().expect("it has 32 bytes"),
                ciphertext: leaf[64..].try_into().expect("it has 52 bytes"),
                siblings: sapling_path(coinbase, index),
            };
            (note, Scope::External, path)
        });
        let mut tree = PoolTree::<Sapling, CLOSED_POOL_DEPTH>::default();
        let leaves: Vec<_> = Sapling::leaves(coinbase).collect();
        tree.append(&leaves).expect("the tree has space");
        let root = tree.root().expect("the pool has notes").to_bytes();

        let mut input = || inputs.next().expect("there is a note");
        let witness = if notes.len() == 1 {
            SaplingRecoveryWitness::single(&parent, 1, root, input(), rand_10::rng())
        } else {
            SaplingRecoveryWitness::new(&parent, 1, root, [input(), input()])
        };
        let witness = witness.expect("the wallet has the notes");
        let fee = FeeInputs::SaplingWithdrawal.minimum_fee();
        let fee = u64::from(fee.expect("the fee fits")) + extra;
        let value = SAPLING_VALUE * notes.len() as u64 - fee;
        let fee = Zatoshis::from_u64(fee).expect("this is an amount");
        let coin = self.vault_coin(value);
        let effects = sapling_withdrawal::Effects::new(header(), witness.effects(), coin, fee)
            .expect("the transaction is balanced");
        let limit =
            orchard::PreQuantumSpendLimit::from_zatoshis(0).expect("zero is a valid spend limit");
        let proof = SaplingRecoveryKey::compile()
            .and_then(|key| key.prove(&witness, limit, effects.sighash()))
            .expect("the proof is true");
        let withdrawal = effects.authorize(proof).expect("the proof is there");
        (withdrawal, value)
    }

    /// A coin of the vault.
    fn vault_coin(&self, value: u64) -> PqTxOut {
        let (_, coin) = self.coins();
        let value = Zatoshis::from_u64(value).expect("this is an amount");
        PqTxOut::new(value, coin.parameters(), *coin.commitment())
    }
}

/// The path of a Sapling note of `coinbase`, which has every note of the pool.
fn sapling_path(
    coinbase: &NodeTransaction,
    index: usize,
) -> [Option<[u8; 32]>; CLOSED_POOL_DEPTH as usize] {
    let leaves: Vec<_> = Sapling::leaves(coinbase).collect();
    let (before, after) = leaves.split_at(index + 1);
    let mut tree = PoolTree::<Sapling, CLOSED_POOL_DEPTH>::default();
    tree.append(before).expect("the tree has space");
    let mut path = tree.witness_last().expect("the tree has the note");
    path.append(after);
    let path = path.path();
    let siblings = path.siblings().iter();
    let siblings: Vec<_> = siblings
        .map(|sibling| sibling.map(|node| node.to_bytes()))
        .collect();
    siblings.try_into().expect("the path has every level")
}

/// Transactions the wallet can build.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum TransactionKind {
    /// Two old Ironwood notes move to the Bonsai key.
    Switch,
    /// Two old Ironwood notes and the Orchard note move to the Bonsai key.
    SwitchWithOrchard,
    /// One or both Sapling notes become a post-quantum coin.
    Withdraw,
    /// A payment with one JoinSplit of two inputs and two outputs.
    PayTwo,
    /// A payment with one JoinSplit of five inputs and five outputs.
    PayFive,
    /// A payment with one JoinSplit of each size.
    PayMixed,
    /// A payment to a transparent address and a vault.
    MakeCoins,
    /// Both of those coins become notes again.
    Shield,
    /// The coin from Sapling becomes a note, together with a note of the Bonsai key.
    ShieldWithdrawn,
}

/// What can happen next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Transaction(TransactionKind),
    /// A spend of something that is already spent, with its own proof.
    SpendAgain,
    /// A spend that proves its notes against the root of an earlier block.
    EarlierRoot,
    /// A true spend with one bit of a proof changed.
    DamageProof,
    /// A transaction that was sent before, whatever became of it.
    SendAgain,
    Mine,
    /// The last blocks are removed.
    RollBack,
    /// The last blocks are removed and brought back.
    Reconsider,
    /// The last block on another parent of the same height.
    Transplant,
    Restart,
}

impl Step {
    /// Every step, with how often it is taken.
    const WEIGHTS: [(Self, usize); 18] = [
        (Self::Transaction(TransactionKind::Switch), 3),
        (Self::Transaction(TransactionKind::SwitchWithOrchard), 3),
        (Self::Transaction(TransactionKind::Withdraw), 3),
        (Self::Transaction(TransactionKind::PayTwo), 2),
        (Self::Transaction(TransactionKind::PayFive), 2),
        (Self::Transaction(TransactionKind::PayMixed), 2),
        (Self::Transaction(TransactionKind::MakeCoins), 3),
        (Self::Transaction(TransactionKind::Shield), 4),
        (Self::Transaction(TransactionKind::ShieldWithdrawn), 4),
        (Self::SpendAgain, 3),
        (Self::EarlierRoot, 2),
        (Self::DamageProof, 1),
        (Self::SendAgain, 3),
        (Self::Mine, 8),
        (Self::RollBack, 4),
        (Self::Reconsider, 1),
        (Self::Transplant, 6),
        (Self::Restart, 1),
    ];
}

/// The choices of a history, the same ones for the same seed (SplitMix64).
struct Choices(u64);

impl Choices {
    fn below(&mut self, end: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % end as u64) as usize
    }

    /// Takes `count` different items, or none if there are fewer.
    fn take<T: Copy>(&mut self, mut from: Vec<T>, count: usize) -> Option<Vec<T>> {
        (from.len() >= count).then(|| {
            (0..count)
                .map(|_| from.swap_remove(self.below(from.len())))
                .collect()
        })
    }
}

/// Something that a transaction can spend.
enum Money {
    /// An Ironwood note of the key that the wallet had before.
    Old(Note),
    /// An Ironwood note of the Bonsai key.
    New(Note),
    /// The Orchard note, with its value.
    Orchard(u64),
    /// The Sapling note at this index in the first block.
    Sapling(usize),
    /// The [`Wallet::coins`] that this transaction made.
    Coins(TxId),
    /// The coin that this withdrawal from Sapling made, with its value.
    Withdrawn(TxId, u64),
}

/// An index into [`History::money`].
type MoneyId = usize;

/// An index into [`History::sent`].
type SentId = usize;

/// A transaction that the wallet made, and what it was made for.
struct Sent {
    transaction: Transaction,
    spends: Vec<MoneyId>,
    makes: Vec<MoneyId>,
    /// The Ironwood root that its proofs are for. A withdrawal has only the Sapling root, which no
    /// block changes any more.
    root: Option<[u8; 32]>,
    /// Whether its proofs hold.
    proven: bool,
}

/// A block of the best chain.
struct Mined {
    block: Block,
    /// The transactions after the coinbase.
    sent: Vec<SentId>,
    /// What the coinbase pays to transparent outputs.
    reward: i64,
    /// The Ironwood notes that it makes.
    leaves: Vec<LegacyLeaf>,
}

impl Mined {
    fn new(block: Block, sent: Vec<SentId>) -> Self {
        let outputs = block.transactions[0].outputs().iter();
        let reward = outputs.map(|output| i64::from(output.value)).sum();
        let leaves = block
            .transactions
            .iter()
            .flat_map(|tx| leaves(tx))
            .collect();
        Self {
            block,
            sent,
            reward,
            leaves,
        }
    }

    fn hash(&self) -> String {
        self.block.hash().to_string()
    }
}

/// The Ironwood notes that `transaction` makes, as Common reads them.
fn leaves(transaction: &NodeTransaction) -> Vec<LegacyLeaf> {
    use orchard::note::Rho;

    let bytes = transaction
        .zcash_serialize_to_vec()
        .expect("a decoded transaction can be written");
    let transaction = match Envelope::read(&bytes[..]) {
        Ok(envelope) => Transaction::from_v7_envelope_with_pq_shielded(envelope),
        Err(_) => Transaction::read(&bytes[..], BranchId::Nu6_3),
    };
    let transaction = transaction.expect("Common reads the transactions of the node");
    if let Some(joinsplits) = transaction.ironwood_joinsplits() {
        let outputs = joinsplits.outputs();
        return outputs
            .map(|made| LegacyLeaf::from_parts(*made.output.cmx(), made.rho))
            .collect();
    }
    let actions = transaction.ironwood_bundle().into_iter();
    actions
        .flat_map(|bundle| bundle.actions().iter())
        .map(|action| {
            let rho = Rho::from_bytes(&action.nullifier().to_bytes());
            LegacyLeaf::from_parts(*action.cmx(), rho.expect("a nullifier is a field element"))
        })
        .collect()
}

struct Funds {
    created: BTreeSet<MoneyId>,
    spent: BTreeSet<MoneyId>,
}

struct History {
    node: Option<RunningNode>,
    wallet: Wallet,
    net: Network,
    config: ZakuradConfig,
    dir: tempfile::TempDir,
    choices: Choices,
    money: Vec<Money>,
    /// What the wallet had before its first PQ shielded transaction. If it has an Orchard note, that
    /// is the first.
    funds: Vec<MoneyId>,
    /// Where its Orchard note is, if it has one.
    orchard: Option<(OrchardRecoveryTree, u32)>,
    /// The value of the transparent pool before the first block.
    transparent: i64,
    sent: Vec<Sent>,
    /// The best chain from height 1.
    chain: Vec<Mined>,
    /// The transactions that wait for the next block.
    pool: Vec<SentId>,
    taken: BTreeSet<Step>,
}

fn activation_heights() -> ConfiguredActivationHeights {
    // Orchard notes can only be mined before Ironwood opens.
    ConfiguredActivationHeights {
        nu6_2: Some(1),
        nu6_3: Some(2),
        nu9: Some(START.0),
        ..Default::default()
    }
}

impl History {
    async fn start(seed: u64) -> Self {
        let net = network_with(activation_heights(), Some(START));
        let wallet = Wallet::new();
        let dir = tempfile::tempdir().expect("a temporary directory is created");
        let config = node_config(&net, dir.path(), &wallet.address());
        let node = RunningNode::start(&config, dir.path()).await;
        // Both recorded coinbases are for the first block.
        let mut choices = Choices(seed);
        let sapling = choices.below(2) == 0;
        if sapling {
            let coinbase = include_str!("../common/zip248/sapling_coinbase.txt");
            node.mine_recorded(&net, coinbase).await;
        } else {
            node.mine_orchard_note(&net).await;
        }
        node.call("generate", json!([START.0 - 2])).await;

        let (orchard, mut money) = if sapling {
            (None, vec![Money::Sapling(0), Money::Sapling(1)])
        } else {
            let value = node.pool("orchard").await;
            let value = value.try_into().expect("it is positive");
            let orchard = wallet.orchard_note(&node).await;
            (Some(orchard), vec![Money::Orchard(value)])
        };
        money.extend((wallet.notes(&node).await.into_iter()).map(|found| Money::Old(found.note)));
        let chain: Vec<_> = (node.blocks().await.into_iter())
            .map(|block| Mined::new(block, vec![]))
            .collect();
        assert_eq!(chain.len(), START.0 as usize - 1);
        let rewards: i64 = chain.iter().map(|mined| mined.reward).sum();
        let transparent = node.pool("transparent").await - rewards;
        let history = Self {
            node: Some(node),
            wallet,
            net,
            config,
            dir,
            choices,
            funds: (0..money.len()).collect(),
            money,
            orchard,
            transparent,
            sent: vec![],
            chain,
            pool: vec![],
            taken: BTreeSet::new(),
        };
        history.agrees(history.node()).await;
        history
    }

    fn node(&self) -> &RunningNode {
        self.node.as_ref().expect("the node runs")
    }

    fn mined(&self) -> impl Iterator<Item = &Sent> {
        let ids = self.chain.iter().flat_map(|mined| &mined.sent);
        ids.map(|&id| &self.sent[id])
    }

    fn waiting(&self) -> impl Iterator<Item = &Sent> {
        self.pool.iter().map(|&id| &self.sent[id])
    }

    fn confirmed_funds(&self) -> Funds {
        let mut created = self.funds.iter().copied().collect::<BTreeSet<_>>();
        let mut spent = BTreeSet::new();
        for sent in self.mined() {
            created.extend(&sent.makes);
            spent.extend(&sent.spends);
        }
        Funds { created, spent }
    }

    /// Pending spends reserve their inputs. Only coins can be spent in the same
    /// block that creates them, because notes need a confirmed root.
    fn next_block_funds(&self) -> Funds {
        let mut funds = self.confirmed_funds();
        for waiting in self.waiting() {
            funds
                .created
                .extend(waiting.makes.iter().filter(|&&id| self.is_coins(id)));
            funds.spent.extend(&waiting.spends);
        }
        funds
    }

    /// The Ironwood notes at the end of the block at `height`.
    fn tree(&self, height: usize) -> RecoveryTree {
        let blocks = &self.chain[..height];
        RecoveryTree::build(blocks.iter().flat_map(|mined| mined.leaves.iter().copied()))
            .expect("the wallet has notes")
    }

    /// The roots that a transaction in the next block can use.
    fn roots(&self) -> BTreeSet<[u8; 32]> {
        (START.0 as usize - 1..=self.chain.len())
            .map(|height| self.tree(height).anchor().to_bytes())
            .collect()
    }

    /// Why the next block cannot have `sent`, after the transactions that wait for it.
    fn objection(&self, id: SentId) -> Option<&'static str> {
        let sent = &self.sent[id];
        let Funds { created, spent } = self.next_block_funds();
        if !sent.proven {
            Some("a proof is damaged")
        } else if sent.spends.iter().any(|id| spent.contains(id)) {
            Some("it spends something again")
        } else if sent.spends.iter().any(|id| !created.contains(id)) {
            Some("it spends something that does not exist")
        } else if sent.root.is_some_and(|root| !self.roots().contains(&root)) {
            Some("its root is not of this chain")
        } else {
            None
        }
    }

    fn is_coins(&self, id: MoneyId) -> bool {
        matches!(self.money[id], Money::Coins(_) | Money::Withdrawn(..))
    }

    /// Sends a transaction, and returns the answer of the node.
    async fn answer(&self, id: SentId) -> Result<(), String> {
        let transaction = encode(&self.sent[id].transaction).to_string();
        let answer = (self.node().rpc)
            .json_result_from_call::<Value>("sendrawtransaction", transaction)
            .await;
        answer.map(|_| ()).map_err(|error| error.to_string())
    }

    /// Sends a transaction, and checks the answer of the node.
    async fn send(&mut self, id: SentId) {
        let objection = self.objection(id);
        let answer = self.answer(id).await;
        eprintln!("  transaction {id}: {}", objection.unwrap_or("good"));
        match (objection, answer) {
            (None, Ok(_)) => self.pool.push(id),
            (Some(_), Err(_)) => {}
            (None, Err(error)) => panic!("the node refuses a good transaction: {error}"),
            (Some(reason), Ok(_)) => panic!("the node takes a transaction although {reason}"),
        }
    }

    /// Checks what waits in the node for the next block.
    ///
    /// Every 75 seconds the node sends again what it got by RPC and is not in a block, so a
    /// transaction can return after a reorganization. It must be good now.
    async fn agrees_on_waiting(&mut self) {
        let waiting = self.node().call("getrawmempool", json!([])).await;
        let waiting = waiting.as_array().expect("it is a list").iter();
        let mut returned: BTreeSet<SentId> = waiting
            .map(|txid| {
                let mut sent = self.sent.iter();
                sent.position(|sent| json!(sent.transaction.txid().to_string()) == *txid)
                    .expect("the wallet sent it")
            })
            .collect();
        for id in &self.pool {
            assert!(returned.remove(id), "transaction {id} still waits");
        }
        // One of them can make the coins that another one spends.
        while !returned.is_empty() {
            let good = (returned.iter().copied()).find(|&id| self.objection(id).is_none());
            let id = good.unwrap_or_else(|| panic!("the node has no reason to keep {returned:?}"));
            eprintln!("  transaction {id} returned");
            returned.remove(&id);
            self.pool.push(id);
        }
    }

    /// Checks that `node` has the best chain, with the pools and the trees that it makes.
    async fn agrees(&self, node: &RunningNode) {
        let tip = self.chain.last().expect("there are blocks");
        let hash = node.call("getbestblockhash", json!([])).await;
        assert_eq!(hash, json!(tip.hash()), "the best block");

        let Funds { created, spent } = self.confirmed_funds();
        let mut worth = BTreeMap::from([("ironwood", 0), ("orchard", 0), ("sapling", 0)]);
        let rewards: i64 = self.chain.iter().map(|mined| mined.reward).sum();
        worth.insert("transparent", self.transparent + rewards);
        for &id in created.difference(&spent) {
            let (pool, value) = match &self.money[id] {
                Money::Old(note) | Money::New(note) => ("ironwood", note.value().inner()),
                Money::Orchard(value) => ("orchard", *value),
                Money::Sapling(_) => ("sapling", SAPLING_VALUE),
                Money::Coins(_) => ("transparent", COIN_VALUE as u64),
                Money::Withdrawn(_, value) => ("transparent", *value),
            };
            *worth.get_mut(pool).expect("every pool is there") += value as i64;
        }
        for (pool, value) in worth {
            assert_eq!(node.pool(pool).await, value, "the value of {pool}");
        }
        let height = self.chain.len();
        let tree = node.recovery_tree(Height(height as u32)).await;
        let root = tree.root().expect("the wallet has notes").to_bytes();
        assert_eq!(root, self.tree(height).anchor().to_bytes(), "the root");
    }

    /// Choose notes of one key, including exactly one spent note for a double spend.
    fn choose_notes(
        &mut self,
        funds: &Funds,
        new: bool,
        count: usize,
        again: bool,
        height: usize,
    ) -> Option<Vec<MoneyId>> {
        let blocks = &self.chain[..height];
        let leaves: Vec<_> = blocks.iter().flat_map(|mined| &mined.leaves).collect();
        let fits = |&id: &MoneyId| {
            let note = match &self.money[id] {
                Money::Old(note) if !new => note,
                Money::New(note) if new => note,
                _ => return false,
            };
            note.value().inner() >= ENOUGH && leaves.contains(&&LegacyLeaf::from(note))
        };
        let (spent, unspent) = funds
            .created
            .iter()
            .copied()
            .filter(fits)
            .partition(|id| funds.spent.contains(id));
        let reused = usize::from(again);
        let mut chosen = self.choices.take(spent, reused)?;
        chosen.extend(self.choices.take(unspent, count - reused)?);
        Some(chosen)
    }

    fn choose_inputs(
        &mut self,
        kind: TransactionKind,
        again: bool,
        height: usize,
    ) -> Option<Vec<MoneyId>> {
        let funds = self.next_block_funds();
        match kind {
            TransactionKind::Switch => self.choose_notes(&funds, false, 2, again, height),
            TransactionKind::SwitchWithOrchard => {
                self.orchard.as_ref()?;
                let orchard = self.funds[0];
                let used = funds.spent.contains(&orchard);
                if used && !again {
                    return None;
                }
                // If the Orchard note is spent again, nothing else is. Otherwise the node could refuse
                // the transaction for its Ironwood notes alone.
                let mut spends = self.choose_notes(&funds, false, 2, again && !used, height)?;
                spends.push(orchard);
                Some(spends)
            }
            TransactionKind::Withdraw => {
                let notes = self.funds.iter().copied();
                let notes = notes.filter(|&id| matches!(self.money[id], Money::Sapling(_)));
                let (spent, unspent) = notes.partition(|id| funds.spent.contains(id));
                let mut spends = self.choices.take(spent, usize::from(again))?;
                let count = 1 + self.choices.below(2);
                spends.extend(self.choices.take(unspent, count - usize::from(again))?);
                Some(spends)
            }
            TransactionKind::PayTwo | TransactionKind::PayFive => {
                self.choose_notes(&funds, true, 2, again, height)
            }
            TransactionKind::PayMixed => self.choose_notes(&funds, true, 3, again, height),
            TransactionKind::MakeCoins => self.choose_notes(&funds, true, 1, again, height),
            TransactionKind::Shield | TransactionKind::ShieldWithdrawn => {
                let withdrawn = kind == TransactionKind::ShieldWithdrawn;
                let coins = funds.created.iter().copied().filter(|&id| {
                    self.is_coins(id)
                        && matches!(self.money[id], Money::Withdrawn(..)) == withdrawn
                        && funds.spent.contains(&id) == again
                });
                let mut spends = self.choices.take(coins.collect(), 1)?;
                if withdrawn {
                    spends.extend(self.choose_notes(&funds, true, 1, false, height)?);
                }
                Some(spends)
            }
        }
    }

    /// Build a transaction against the root at `height` if the wallet has the inputs.
    fn make(&mut self, kind: TransactionKind, again: bool, height: usize) -> Option<SentId> {
        let spends = self.choose_inputs(kind, again, height)?;
        let tree = self.tree(height);
        let anchor = tree.anchor();
        let mut inputs = Vec::new();
        for &id in &spends {
            let (Money::Old(note) | Money::New(note)) = &self.money[id] else {
                continue;
            };
            let leaf = LegacyLeaf::from(note);
            let notes = self.chain.iter().flat_map(|mined| &mined.leaves);
            let position = notes.clone().position(|other| *other == leaf);
            let position = position.expect("the note is in the chain") as u32;
            let path = tree.path(position, leaf).expect("the tree has the note");
            inputs.push((*note, path));
        }
        let wallet = &self.wallet;
        let mut inputs = inputs.into_iter();
        let mut input = || inputs.next().expect("the kind has these inputs");
        let coins = wallet.coins();
        let mut withdrawn = None;
        let (transaction, notes) = tokio::task::block_in_place(|| match kind {
            TransactionKind::Switch => {
                let (switch, notes) = wallet.switch_keys(anchor, [input(), input()]);
                (switch, notes.to_vec())
            }
            TransactionKind::SwitchWithOrchard => {
                let (tree, position) = self.orchard.as_ref().expect("it has the note");
                let inputs = [input(), input()];
                let (switch, notes) = wallet.switch_with_orchard(anchor, inputs, tree, *position);
                (switch, notes.to_vec())
            }
            TransactionKind::Withdraw => {
                let notes = spends.iter().map(|&id| match self.money[id] {
                    Money::Sapling(index) => index,
                    _ => unreachable!("it spends Sapling notes"),
                });
                let notes: Vec<_> = notes.collect();
                let coinbase = &self.chain[0].block.transactions[0];
                // A different fee makes a different transaction.
                let extra = self.sent.len() as u64;
                let (withdrawal, value) = wallet.withdraw(coinbase, &notes, extra);
                withdrawn = Some(value);
                (withdrawal, vec![])
            }
            TransactionKind::PayTwo => {
                let (payment, notes, _) = wallet.pay::<2>(anchor, [input(), input()], None);
                (payment, notes.to_vec())
            }
            TransactionKind::PayFive => {
                let (payment, notes, _) = wallet.pay::<5>(anchor, [input(), input()], None);
                (payment, notes.to_vec())
            }
            TransactionKind::PayMixed => {
                let inputs = [input(), input()];
                let extra = input();
                let (payment, notes, more) = wallet.pay::<5>(anchor, inputs, Some(extra));
                (payment, notes.into_iter().chain(more).collect())
            }
            TransactionKind::MakeCoins => {
                let (payment, notes) = wallet.pay_coins(anchor, input(), &coins);
                (payment, notes.to_vec())
            }
            TransactionKind::Shield => {
                let Money::Coins(id) = self.money[spends[0]] else {
                    unreachable!("it spends coins");
                };
                let (shield, _, notes) = wallet.shield(anchor, id, &coins);
                (shield, notes.to_vec())
            }
            TransactionKind::ShieldWithdrawn => {
                let Money::Withdrawn(id, value) = self.money[spends[0]] else {
                    unreachable!("it spends a coin from Sapling");
                };
                let (_, key) = wallet.coin_keys();
                let coin = wallet.vault_coin(value);
                let (shield, _, notes) =
                    wallet.spend_coins(anchor, id, None, (&coin, &key), input());
                (shield, notes.to_vec())
            }
        });

        let first = self.money.len();
        self.money.extend(notes.into_iter().map(Money::New));
        if kind == TransactionKind::MakeCoins {
            self.money.push(Money::Coins(transaction.txid()));
        }
        if let Some(value) = withdrawn {
            self.money.push(Money::Withdrawn(transaction.txid(), value));
        }
        self.sent.push(Sent {
            transaction,
            spends,
            makes: (first..self.money.len()).collect(),
            root: (kind != TransactionKind::Withdraw).then(|| anchor.to_bytes()),
            proven: true,
        });
        Some(self.sent.len() - 1)
    }

    /// Makes a transaction of any kind that the wallet can make.
    fn make_any(&mut self, again: bool, height: usize) -> Option<SentId> {
        let kinds: Vec<_> = Step::WEIGHTS
            .iter()
            .filter_map(|(step, _)| match step {
                Step::Transaction(kind) => Some(*kind),
                _ => None,
            })
            .collect();
        let count = kinds.len();
        let kinds = self.choices.take(kinds, count)?;
        (kinds.into_iter()).find_map(|kind| self.make(kind, again, height))
    }

    async fn mine(&mut self) {
        self.node().call("generate", json!([1])).await;
        let height = self.chain.len() + 1;
        let block = self.node().block(height).await;
        let ids = |sent: &[SentId]| -> BTreeSet<_> {
            let sent = sent.iter();
            sent.map(|&id| self.sent[id].transaction.txid().to_string())
                .collect()
        };
        let mined = block.transactions[1..].iter();
        let mined: BTreeSet<_> = mined.map(|tx| tx.hash().to_string()).collect();
        assert_eq!(mined, ids(&self.pool), "the block has what waited for it");
        let sent = std::mem::take(&mut self.pool);
        self.chain.push(Mined::new(block, sent));
        self.agrees(self.node()).await;
    }

    /// The number of blocks that a reorganization can remove now, when nothing waits for the next
    /// block.
    fn removable(&self) -> usize {
        if self.pool.is_empty() {
            self.chain.len() + 1 - START.0 as usize
        } else {
            0
        }
    }

    /// Removes the last `count` blocks, and returns them.
    async fn remove(&mut self, count: usize) -> Vec<Mined> {
        let removed = self.chain.split_off(self.chain.len() - count);
        let hash = json!([removed[0].hash()]);
        self.node().call("invalidateblock", hash).await;
        self.agrees(self.node()).await;
        removed
    }

    /// Removes some of the last blocks.
    async fn remove_some(&mut self) -> Option<Vec<Mined>> {
        let most = self.removable().min(MAX_REMOVED);
        if most == 0 {
            return None;
        }
        let count = 1 + self.choices.below(most);
        Some(self.remove(count).await)
    }

    /// Replaces the last block but one, and offers the last one again on the new one. It is good
    /// only if nothing in it needs the block that is gone, or is in the one that came instead.
    async fn transplant(&mut self) -> bool {
        let last = self.chain.last().expect("there are blocks");
        if self.removable() < 2 || last.sent.is_empty() {
            return false;
        }
        let last = self.remove(2).await.pop().expect("there are two");
        if self.choices.below(2) == 0 {
            self.send(last.sent[0]).await;
        }
        self.mine().await;

        // What waits for the next block is what comes before each transaction in this one.
        let mut objection = None;
        for id in last.sent {
            objection = objection.or(self.objection(id));
            self.pool.push(id);
        }
        self.pool.clear();
        let transactions = last.block.transactions;
        let bytes = self.node().next_block(&self.net, transactions).await;
        let params = json!([{ "mode": "proposal", "data": hex::encode(bytes) }]);
        let answer = self.node().call("getblocktemplate", params).await;
        eprintln!(
            "  the block: {}, the node: {answer}",
            objection.unwrap_or("good")
        );
        assert_eq!(answer.is_null(), objection.is_none());
        true
    }

    async fn restart(&mut self) -> bool {
        if !self.pool.is_empty() {
            return false;
        }
        self.node.take().expect("the node runs").stop();
        let node = RunningNode::start(&self.config, self.dir.path()).await;
        node.reaches(self.chain.len()).await;
        self.node = Some(node);
        self.agrees(self.node()).await;
        true
    }

    /// Takes a step, or returns `false` if it is not possible now.
    async fn take(&mut self, step: Step) -> bool {
        let tip = self.chain.len();
        match step {
            Step::Transaction(kind) => match self.make(kind, false, tip) {
                Some(id) => self.send(id).await,
                None => return false,
            },
            Step::SpendAgain => match self.make_any(true, tip) {
                Some(id) => self.send(id).await,
                None => return false,
            },
            Step::EarlierRoot => {
                let first = START.0 as usize - 2;
                let height = first + self.choices.below(tip - first);
                match self.make_any(false, height) {
                    Some(id) => self.send(id).await,
                    None => return false,
                }
            }
            Step::DamageProof => {
                let Some(good) = self.make_any(false, tip) else {
                    return false;
                };
                let bit = self.choices.below(1 << 20);
                let transaction = edited(&self.sent[good].transaction, |_, proofs| {
                    // The Ironwood proofs come last, or the one of the withdrawal.
                    let proof = &mut proofs.last_mut().expect("there are proofs").data;
                    // The first half has the length and the start of a proof.
                    let byte = proof.len() / 2 + bit / 8 % (proof.len() / 4);
                    proof[byte] ^= 1 << (bit % 8);
                });
                let sent = &self.sent[good];
                self.sent.push(Sent {
                    transaction,
                    spends: sent.spends.clone(),
                    makes: vec![],
                    root: sent.root,
                    proven: false,
                });
                self.send(self.sent.len() - 1).await;
                // The node must not hold the damaged one against the good one.
                self.send(good).await;
            }
            Step::SendAgain => {
                let before = (0..self.sent.len()).filter(|&id| self.sent[id].proven);
                let Some(id) = self.choices.take(before.collect(), 1) else {
                    return false;
                };
                self.send(id[0]).await;
            }
            Step::Mine => self.mine().await,
            Step::RollBack => return self.remove_some().await.is_some(),
            Step::Reconsider => {
                let Some(removed) = self.remove_some().await else {
                    return false;
                };
                let hash = json!([removed[0].hash()]);
                self.node().call("reconsiderblock", hash).await;
                self.chain.extend(removed);
                self.agrees(self.node()).await;
            }
            Step::Transplant => return self.transplant().await,
            Step::Restart => return self.restart().await,
        }
        true
    }

    async fn run(&mut self, steps: usize) {
        let total = Step::WEIGHTS.iter().map(|(_, weight)| weight).sum();
        let mut taken = 0;
        while taken < steps {
            let mut at = self.choices.below(total);
            let (step, _) = *(Step::WEIGHTS.iter())
                .find(|(_, weight)| {
                    let here = at < *weight;
                    at = at.wrapping_sub(*weight);
                    here
                })
                .expect("the weights add up");
            self.agrees_on_waiting().await;
            let began = Instant::now();
            if self.take(step).await {
                taken += 1;
                self.taken.insert(step);
                let height = self.chain.len();
                eprintln!("{taken}: {step:?} at {height}, {:?}", began.elapsed());
            }
        }
        self.agrees_on_waiting().await;
        self.mine().await;
    }

    /// Gives the best chain to a new node that knows the hashes of some of its blocks and of the last
    /// one, and checks that it has the same state and refuses the same transactions.
    async fn sync_by_checkpoint(&mut self) {
        let tip = self.chain.len();
        let last = &self.chain[tip - 1].block;
        let mut checkpoints = vec![(Height(0), self.net.genesis_hash())];
        let mut height = 0;
        for stretch in self.chain.chunks(CHECKPOINT_SPACING) {
            height += stretch.len() as u32;
            let end = stretch.last().expect("a stretch has blocks");
            checkpoints.push((Height(height), end.block.hash()));
        }
        let checkpoints = ConfiguredCheckpoints::HeightsAndHashes(checkpoints);
        let net = checkpointed_network(activation_heights(), Some(START), Some(checkpoints));
        let dir = tempfile::tempdir().expect("a temporary directory is created");
        let mut config = node_config(&net, dir.path(), &self.wallet.address());
        config.consensus.checkpoint_sync = true;
        let node = RunningNode::start(&config, dir.path()).await;

        // The node answers for a block once it has every block up to the next checkpoint.
        for stretch in self.chain.chunks(CHECKPOINT_SPACING) {
            let answers = stretch.iter().map(|mined| {
                let bytes = mined.block.zcash_serialize_to_vec();
                let bytes = bytes.expect("a decoded block can be written");
                node.call("submitblock", json!([hex::encode(bytes)]))
            });
            for answer in futures::future::join_all(answers).await {
                assert_eq!(answer, Value::Null, "the node takes the block");
            }
        }
        node.reaches(tip).await;
        self.agrees(&node).await;
        // Blocks that are not checked one by one are final at once.
        let undone = (node.rpc)
            .json_result_from_call::<Value>(
                "invalidateblock",
                json!([last.hash().to_string()]).to_string(),
            )
            .await;
        assert!(
            undone.is_err(),
            "the node took the blocks by their checkpoint"
        );
        self.node.replace(node).expect("the node runs").stop();
        self.net = net;
        self.config = config;
        self.dir = dir;

        // The mempool waits a minute for a coin that it does not find, so these go together.
        let history = &*self;
        let refused = (0..self.sent.len()).filter_map(|id| {
            let reason = history.objection(id)?;
            history.sent[id].proven.then_some((id, reason))
        });
        let answers = refused.map(|(id, reason)| async move {
            let answer = history.answer(id).await;
            assert!(
                answer.is_err(),
                "the node takes transaction {id} although {reason}"
            );
        });
        futures::future::join_all(answers).await;
        // The Orchard or Sapling notes that are spent in these blocks stay spent.
        let old_pool = match self.orchard {
            Some(_) => TransactionKind::SwitchWithOrchard,
            None => TransactionKind::Withdraw,
        };
        if let Some(id) = self.make(old_pool, true, tip) {
            self.send(id).await;
        }
        if let Some(id) = self.make_any(false, tip) {
            self.send(id).await;
        }
        self.agrees_on_waiting().await;
        self.mine().await;
        self.restart().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn random_histories_agree_with_the_node() {
    let number = |name| {
        let text = std::env::var(name).ok()?;
        Some(text.parse::<u64>().expect("it is a number"))
    };
    let given = number("PQ_HISTORY_SEED");
    let steps = number("PQ_HISTORY_STEPS").map_or(STEPS, |steps| steps as usize);
    let mut taken = BTreeSet::new();
    for seed in given.map_or(SEEDS.to_vec(), |seed| vec![seed]) {
        eprintln!("PQ_HISTORY_SEED={seed} PQ_HISTORY_STEPS={steps}");
        let mut history = History::start(seed).await;
        history.run(steps).await;
        history.sync_by_checkpoint().await;
        taken.append(&mut history.taken);
        history.node.take().expect("the node runs").stop();
    }
    if given.is_none() {
        let every: BTreeSet<_> = Step::WEIGHTS.iter().map(|(step, _)| *step).collect();
        assert_eq!(taken, every, "the histories take every step");
    }
}

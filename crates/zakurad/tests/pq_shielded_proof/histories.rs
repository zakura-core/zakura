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

use std::collections::{BTreeMap, BTreeSet};

use orchard::circuit::RecoveryTree;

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
const SEEDS: [u64; 2] = [1, 2];

const STEPS: usize = 24;

/// The value of the two Sapling notes in the recorded coinbase.
const SAPLING_VALUE: u64 = 200_000;

/// The value of the coin that [`withdrawal`] makes of them.
const WITHDRAWN_VALUE: u64 = 144_000;

/// The recorded withdrawal of both Sapling notes. The tests cannot make another one, as that needs
/// the notes of the recorded coinbase.
fn withdrawal() -> Transaction {
    let bytes = include_bytes!("../../../zakura-chain/src/transaction/v7/tests/sapling-paid.bin");
    let envelope = Envelope::read(&bytes[..]).expect("it is a v7 transaction");
    Transaction::from_v7_envelope_with_pq_shielded(envelope).expect("it is a withdrawal")
}

/// What can happen next.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// Two old Ironwood notes move to the Bonsai key.
    Switch,
    /// Two old Ironwood notes and the Orchard note move to the Bonsai key.
    SwitchWithOrchard,
    /// The two Sapling notes become a post-quantum coin.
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
        (Self::Switch, 3),
        (Self::SwitchWithOrchard, 3),
        (Self::Withdraw, 3),
        (Self::PayTwo, 2),
        (Self::PayFive, 2),
        (Self::PayMixed, 2),
        (Self::MakeCoins, 3),
        (Self::Shield, 4),
        (Self::ShieldWithdrawn, 4),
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
    /// Both Sapling notes.
    Sapling,
    /// The [`Wallet::coins`] that this transaction made.
    Coins(TxId),
    /// The coin that [`withdrawal`] made.
    Withdrawn,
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

struct History {
    node: Option<RunningNode>,
    wallet: Wallet,
    net: Network,
    config: ZakuradConfig,
    dir: tempfile::TempDir,
    choices: Choices,
    money: Vec<Money>,
    /// What the wallet had before its first PQ shielded transaction. The first is what it has in
    /// Orchard or Sapling.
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

        let (orchard, closed) = if sapling {
            (None, Money::Sapling)
        } else {
            let value = node.pool("orchard").await;
            let value = value.try_into().expect("it is positive");
            (
                Some(wallet.orchard_note(&node).await),
                Money::Orchard(value),
            )
        };
        let mut money = vec![closed];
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

    /// What the best chain made, and what of that it spent.
    fn made_and_spent(&self) -> [BTreeSet<MoneyId>; 2] {
        let made = self.mined().flat_map(|sent| sent.makes.iter().copied());
        let spent = self.mined().flat_map(|sent| sent.spends.iter().copied());
        [
            self.funds.iter().copied().chain(made).collect(),
            spent.collect(),
        ]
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
        let [mut made, mut spent] = self.made_and_spent();
        for waiting in self.waiting() {
            // Notes need a root, so only coins can move on within a block.
            made.extend(waiting.makes.iter().filter(|&&id| self.is_coins(id)));
            spent.extend(&waiting.spends);
        }
        if !sent.proven {
            Some("a proof is damaged")
        } else if sent.spends.iter().any(|id| spent.contains(id)) {
            Some("it spends something again")
        } else if sent.spends.iter().any(|id| !made.contains(id)) {
            Some("it spends something that does not exist")
        } else if sent.root.is_some_and(|root| !self.roots().contains(&root)) {
            Some("its root is not of this chain")
        } else {
            None
        }
    }

    fn is_coins(&self, id: MoneyId) -> bool {
        matches!(self.money[id], Money::Coins(_) | Money::Withdrawn)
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

    /// Checks that `node` has the best chain, with the pools and the trees that it makes.
    async fn agrees(&self, node: &RunningNode) {
        let tip = self.chain.last().expect("there are blocks");
        let hash = node.call("getbestblockhash", json!([])).await;
        assert_eq!(hash, json!(tip.hash()), "the best block");

        let [made, spent] = self.made_and_spent();
        let mut worth = BTreeMap::from([("ironwood", 0), ("orchard", 0), ("sapling", 0)]);
        let rewards: i64 = self.chain.iter().map(|mined| mined.reward).sum();
        worth.insert("transparent", self.transparent + rewards);
        for &id in made.difference(&spent) {
            let (pool, value) = match &self.money[id] {
                Money::Old(note) | Money::New(note) => ("ironwood", note.value().inner()),
                Money::Orchard(value) => ("orchard", *value),
                Money::Sapling => ("sapling", SAPLING_VALUE),
                Money::Coins(_) => ("transparent", COIN_VALUE as u64),
                Money::Withdrawn => ("transparent", WITHDRAWN_VALUE),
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

    /// The notes in the chain up to `height` of one key and of enough value, by whether they are
    /// spent there or in the next block.
    fn notes(&self, new: bool, is_spent: bool, height: usize) -> Vec<MoneyId> {
        let [made, mut spent] = self.made_and_spent();
        spent.extend(self.waiting().flat_map(|sent| &sent.spends));
        let blocks = &self.chain[..height];
        let leaves: Vec<_> = blocks.iter().flat_map(|mined| &mined.leaves).collect();
        let fits = |&id: &MoneyId| {
            let note = match &self.money[id] {
                Money::Old(note) if !new => note,
                Money::New(note) if new => note,
                _ => return false,
            };
            note.value().inner() >= ENOUGH
                && spent.contains(&id) == is_spent
                && leaves.contains(&&LegacyLeaf::from(note))
        };
        made.into_iter().filter(fits).collect()
    }

    /// Chooses notes of one key. At least one is spent already if `again` is set.
    fn choose(
        &mut self,
        new: bool,
        count: usize,
        again: bool,
        height: usize,
    ) -> Option<Vec<MoneyId>> {
        let spent = usize::from(again);
        let mut chosen = self.choices.take(self.notes(new, true, height), spent)?;
        let unspent = self.notes(new, false, height);
        chosen.extend(self.choices.take(unspent, count - spent)?);
        Some(chosen)
    }

    /// Makes a transaction of the kind of `step` against the root of the block at `height`. There
    /// is none if the wallet does not have what it spends.
    fn make(&mut self, step: Step, again: bool, height: usize) -> Option<SentId> {
        let mut spends = match step {
            Step::Switch | Step::SwitchWithOrchard => self.choose(false, 2, again, height)?,
            Step::PayTwo | Step::PayFive => self.choose(true, 2, again, height)?,
            Step::PayMixed => self.choose(true, 3, again, height)?,
            Step::MakeCoins => self.choose(true, 1, again, height)?,
            Step::Shield | Step::ShieldWithdrawn => {
                let [mut made, mut spent] = self.made_and_spent();
                made.extend(self.waiting().flat_map(|sent| &sent.makes));
                spent.extend(self.waiting().flat_map(|sent| &sent.spends));
                let withdrawn = step == Step::ShieldWithdrawn;
                let coins = made.into_iter().filter(|&id| {
                    self.is_coins(id)
                        && matches!(self.money[id], Money::Withdrawn) == withdrawn
                        && spent.contains(&id) == again
                });
                let mut spends = self.choices.take(coins.collect(), 1)?;
                if withdrawn {
                    spends.extend(self.choose(true, 1, false, height)?);
                }
                spends
            }
            Step::Withdraw => vec![],
            _ => unreachable!("{step:?} makes no transaction"),
        };
        if matches!(step, Step::SwitchWithOrchard | Step::Withdraw) {
            let closed = self.funds[0];
            let used = self.mined().chain(self.waiting());
            let used = used.flat_map(|sent| &sent.spends).any(|&id| id == closed);
            // One of the notes of a switch may be what is spent again.
            let fits = used == again || again && step == Step::SwitchWithOrchard;
            if self.orchard.is_some() != (step == Step::SwitchWithOrchard) || !fits {
                return None;
            }
            spends.push(closed);
        }
        if step == Step::Withdraw {
            // It is always the same transaction, and makes the same coin.
            let id = withdrawal().txid();
            let made =
                (self.sent.iter()).position(|sent| sent.proven && sent.transaction.txid() == id);
            if made.is_some() {
                return made;
            }
        }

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
        let (transaction, notes) = tokio::task::block_in_place(|| match step {
            Step::Switch => {
                let (switch, notes) = wallet.switch_keys(anchor, [input(), input()]);
                (switch, notes.to_vec())
            }
            Step::SwitchWithOrchard => {
                let (tree, position) = self.orchard.as_ref().expect("it has the note");
                let inputs = [input(), input()];
                let (switch, notes) = wallet.switch_with_orchard(anchor, inputs, tree, *position);
                (switch, notes.to_vec())
            }
            Step::Withdraw => (withdrawal(), vec![]),
            Step::PayTwo => {
                let (payment, notes, _) = wallet.pay::<2>(anchor, [input(), input()], None);
                (payment, notes.to_vec())
            }
            Step::PayFive => {
                let (payment, notes, _) = wallet.pay::<5>(anchor, [input(), input()], None);
                (payment, notes.to_vec())
            }
            Step::PayMixed => {
                let inputs = [input(), input()];
                let extra = input();
                let (payment, notes, more) = wallet.pay::<5>(anchor, inputs, Some(extra));
                (payment, notes.into_iter().chain(more).collect())
            }
            Step::MakeCoins => {
                let (payment, notes) = wallet.pay_coins(anchor, input(), &coins);
                (payment, notes.to_vec())
            }
            Step::Shield => {
                let Money::Coins(id) = self.money[spends[0]] else {
                    unreachable!("it spends coins");
                };
                let (shield, _, notes) = wallet.shield(anchor, id, &coins);
                (shield, notes.to_vec())
            }
            Step::ShieldWithdrawn => {
                let withdrawal = withdrawal();
                let made = withdrawal.pq_parts().expect("it makes a coin").outputs();
                // Common made the withdrawal, to the address of this key.
                let seed = [7; vault::SEED_BYTES];
                let key = vault::SigningKey::from_seed(vault::KeyMode::Regular, &seed);
                let coin = (&made[0], &key);
                let (shield, _, notes) =
                    wallet.spend_coins(anchor, withdrawal.txid(), None, coin, input());
                (shield, notes.to_vec())
            }
            _ => unreachable!("{step:?} makes no transaction"),
        });

        let first = self.money.len();
        self.money.extend(notes.into_iter().map(Money::New));
        if step == Step::MakeCoins {
            self.money.push(Money::Coins(transaction.txid()));
        }
        if step == Step::Withdraw {
            self.money.push(Money::Withdrawn);
        }
        self.sent.push(Sent {
            transaction,
            spends,
            makes: (first..self.money.len()).collect(),
            root: (step != Step::Withdraw).then(|| anchor.to_bytes()),
            proven: true,
        });
        Some(self.sent.len() - 1)
    }

    /// Makes a transaction of any kind that the wallet can make.
    fn make_any(&mut self, again: bool, height: usize) -> Option<SentId> {
        let kinds = Step::WEIGHTS[..9].iter().map(|(step, _)| *step).collect();
        let kinds = self.choices.take(kinds, 9)?;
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
            Step::Switch
            | Step::SwitchWithOrchard
            | Step::Withdraw
            | Step::PayTwo
            | Step::PayFive
            | Step::PayMixed
            | Step::MakeCoins
            | Step::Shield
            | Step::ShieldWithdrawn => match self.make(step, false, tip) {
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
            let began = Instant::now();
            if self.take(step).await {
                taken += 1;
                self.taken.insert(step);
                let height = self.chain.len();
                eprintln!("{taken}: {step:?} at {height}, {:?}", began.elapsed());
            }
        }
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
        if let Some(id) = self.make_any(false, tip) {
            self.send(id).await;
        }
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

//! End-to-end Regtest tests of the delivery variant `(4, 2)` of the v7 Ironwood bundle
//! ([ZIP 248]), with real proofs, on each side of NU9.
//!
//! The transactions come from the `zcash_primitives` builder with a delivery scheme that
//! gives each payment a chosen entry, so every test that mines one shows that Zakura
//! accepts, stores and serves the delivery entries Common built, byte for byte. Every
//! entry of a bundle has the same length.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::time::Instant;

use zakura_state::constants::MAX_BLOCK_REORG_HEIGHT;

use super::{
    wallet::{
        ironwood_transfer, Fee, IronwoodKey, IronwoodTree, OwnedNote, Payment, RequestedDelivery,
        Source, Variant,
    },
    *,
};
use crate::common::regtest::wait_for_reorg_window_finalized;

/// The coinbase maturity: a coinbase output is spendable this many blocks after its own.
const COINBASE_MATURITY: u32 = 100;

/// How long a test waits for a log line, or for the mempool to settle after a reset.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(60);

/// The value of each Ironwood payment the tests make, in zatoshis.
const PAYMENT: u64 = 100_000;

/// The entry lengths that the delivery variant must carry unchanged: the shortest, the
/// lengths on each side of the one-byte `compactSize` boundary and of the first fee
/// chunk, an ML-KEM ciphertext, and the longest.
const ENTRY_LENGTHS: [usize; 8] = [1, 252, 253, 271, 272, 273, 1088, 2048];

/// A Regtest network with NU8 from height 1 and NU9 at `nu9`.
fn nu9_regtest(nu9: u32) -> Network {
    regtest_with(1, Some(nu9))
}

/// An entry of `len` bytes, each `fill`, so that entries of the same length differ.
fn entry(len: usize, fill: u8) -> Vec<u8> {
    vec![fill; len]
}

/// A payment of [`PAYMENT`] to `to`, whose action carries `entry`.
fn pay(to: &IronwoodKey, entry: Vec<u8>) -> Payment {
    Payment {
        to: to.address(),
        value: PAYMENT,
        entry,
    }
}

/// The Regtest chain of a delivery test, mined to the test key, with the Ironwood note
/// commitment tree of its best chain.
struct DeliveryChain {
    net: Network,
    node: Node,
    /// The node's state config, which reads its database while it runs.
    state_config: zakura_state::Config,
    key: TestKey,
    tree: IronwoodTree,
    tip: u32,
    /// The height of the last coinbase whose output [`DeliveryChain::coin`] handed out.
    spent_coinbases: u32,
}

impl DeliveryChain {
    /// Starts a node on [`nu9_regtest`] and mines until the coinbase outputs of the first
    /// `coins` blocks are spendable in the next block.
    async fn start(nu9: u32, coins: u32) -> Result<Self> {
        let net = nu9_regtest(nu9);
        let key = TestKey::new();
        let mut config = node_config(&net)?;
        config.mining.miner_address = Some(key.address().to_string().parse()?);
        let dir = testdir()?.with_config(&mut config)?;
        let mut chain = Self {
            node: Node::spawn(dir).await?,
            state_config: config.mirrored_state_config(),
            net,
            key,
            tree: IronwoodTree::default(),
            tip: 0,
            spent_coinbases: 0,
        };
        chain.generate(COINBASE_MATURITY + coins - 1).await?;
        Ok(chain)
    }

    fn next_height(&self) -> Height {
        Height(self.tip + 1)
    }

    /// Stops the node and starts it again on the same database.
    async fn restart(self) -> Result<Self> {
        Ok(Self {
            node: Node::spawn(self.node.stop()?).await?,
            ..self
        })
    }

    /// Mines `count` blocks with the `generate` RPC, adding their Ironwood note
    /// commitments to the tree.
    async fn generate(&mut self, count: u32) -> Result<()> {
        self.node.rpc.generate(count).await?;
        for height in self.tip + 1..=self.tip + count {
            let block = self.node.block(i32::try_from(height)?).await?;
            self.tree.add_block(&block)?;
        }
        self.tip += count;
        Ok(())
    }

    /// Submits `txs` and mines them in a block from a template, checked in proposal mode
    /// first.
    async fn mine(&mut self, txs: &[&Transaction]) -> Result<Block> {
        let (block, _) = self.node.mine_with(&self.net, txs).await?;
        self.tip += 1;
        assert_eq!(block.coinbase_height(), Some(Height(self.tip)));
        self.tree.add_block(&block)?;
        Ok(block)
    }

    /// Mines `tx`, which pays `fee` zatoshis, in a block from an empty template without
    /// sending it to the mempool, so only consensus rules check its fee, and checks that
    /// the node accepts the block as a proposal and as a submission.
    async fn mine_directly(&mut self, tx: &Transaction, fee: u64) -> Result<Block> {
        let template = self.node.template().await?;
        assert!(
            template.transactions().is_empty(),
            "the template has no transactions"
        );
        let block = with_paid_transaction(&template, &self.net, &self.key, tx, fee)?;
        assert_eq!(
            self.node.rpc.propose(&block).await?,
            BlockProposalResponse::Valid
        );
        assert_eq!(
            self.node.rpc.submit_block_response(&block).await?,
            SubmitBlockResponse::Accepted
        );
        assert_eq!(
            self.node.call("getbestblockhash", "[]".to_owned()).await?,
            Value::from(block.hash().to_string()),
        );
        self.tip += 1;
        assert_eq!(block.coinbase_height(), Some(Height(self.tip)));
        self.tree.add_block(&block)?;
        Ok(block)
    }

    /// Returns the test key's output in the next coinbase that is spendable in the next
    /// block and not handed out yet.
    async fn coin(&mut self) -> Result<Coin> {
        let height = self.spent_coinbases + 1;
        if height + COINBASE_MATURITY > self.tip + 1 {
            return Err(eyre!("the coinbase at {height} is not mature yet"));
        }
        self.spent_coinbases = height;
        let block = self.node.block(i32::try_from(height)?).await?;
        self.key.coin_in(&block.transactions[0])
    }

    /// Builds a transfer for the next block that pays Common's standard fee, with real
    /// proofs.
    fn transfer(
        &self,
        sources: &[Source<'_>],
        payments: &[Payment],
        variant: &Variant,
        actions: u8,
    ) -> Result<CommonBuilt> {
        self.transfer_on(
            &self.net,
            sources,
            payments,
            variant,
            actions,
            Fee::Standard,
        )
    }

    /// Builds a transfer for the next block of `net`, which may schedule NU9 differently
    /// from the node's network, that pays `fee`, with real proofs.
    fn transfer_on(
        &self,
        net: &Network,
        sources: &[Source<'_>],
        payments: &[Payment],
        variant: &Variant,
        actions: u8,
        fee: Fee,
    ) -> Result<CommonBuilt> {
        let started = Instant::now();
        let built = ironwood_transfer(
            net,
            self.next_height(),
            &self.key,
            sources,
            payments,
            variant,
            actions,
            &self.tree,
            fee,
        )?;
        built.assert_digests_agree();
        tracing::info!(
            actions = built.tx.ironwood_actions().count(),
            size = built.tx.zcash_serialize_to_vec()?.len(),
            elapsed = ?started.elapsed(),
            "built an Ironwood transfer",
        );
        Ok(built)
    }

    /// Checks that the node serves `built` with the bytes Common built and the delivery
    /// entries the builder was asked for.
    async fn assert_reads_back(&self, built: &CommonBuilt) -> Result<()> {
        assert_reads_back(&self.node, built).await
    }
}

/// Checks that `node` serves `built` with the bytes Common built, and the delivery entries
/// Common built in action order in the verbose output, which are the entries the builder
/// was asked for, all of one length. Actions of variant 0 have no delivery key.
async fn assert_reads_back(node: &Node, built: &CommonBuilt) -> Result<()> {
    let hash = built.tx.hash();
    let raw = node
        .call("getrawtransaction", format!(r#"["{hash}", 0]"#))
        .await?;
    assert_eq!(
        raw.as_str(),
        Some(hex::encode(&built.common_bytes).as_str()),
        "the node serves the bytes Common built for {hash}",
    );

    let json = node.verbose_tx(hash).await?;
    let actions = json["ironwood"]["actions"]
        .as_array()
        .ok_or_else(|| eyre!("{hash} has Ironwood actions"))?;
    let variant = value_pool_variant(&json, IRONWOOD)?;
    match (built.delivery_fields(), &built.requested_delivery) {
        (Some(fields), Some(requested)) => {
            assert_eq!(variant, 2, "{hash} has the delivery variant");
            assert_fields_follow_request(&fields, requested);
            assert_eq!(actions.len(), fields.len());
            assert!(
                fields.iter().all(|field| field.len() == fields[0].len()),
                "the entries of {hash} have one length",
            );
            for (index, (action, field)) in actions.iter().zip(&fields).enumerate() {
                assert_eq!(
                    action["delivery"].as_str(),
                    Some(hex::encode(field).as_str()),
                    "action {index} of {hash} carries the entry Common built",
                );
            }
        }
        (None, None) => {
            assert_eq!(variant, 0, "{hash} has Ironwood variant 0");
            assert!(
                actions
                    .iter()
                    .all(|action| action.get("delivery").is_none()),
                "the actions of {hash} have no delivery entries",
            );
        }
        (fields, requested) => {
            return Err(eyre!(
                "{hash} was built with delivery entries {} but asked for {}",
                fields.is_some(),
                requested.is_some(),
            ))
        }
    }
    Ok(())
}

/// Checks that `fields`, in action order, hold each requested payment entry once and
/// filler of the requested length in every other action. The builder shuffles the
/// actions, so the payments' entries can be in any order.
fn assert_fields_follow_request(fields: &[Vec<u8>], requested: &RequestedDelivery) {
    let mut unmatched: Vec<&Vec<u8>> = fields.iter().collect();
    for (index, entry) in requested.payments.iter().enumerate() {
        let position = unmatched
            .iter()
            .position(|field| *field == entry)
            .unwrap_or_else(|| panic!("payment {index}'s entry is in an action"));
        unmatched.swap_remove(position);
    }
    for field in unmatched {
        assert_eq!(
            field.len(),
            requested.entry_len,
            "a non-payment entry has the requested length"
        );
    }
}

/// Returns the `bundleVariant` of the value pool delta of `bundle_type` in `json`.
fn value_pool_variant(json: &Value, bundle_type: u64) -> Result<u64> {
    json["valuePoolDeltas"]
        .as_array()
        .ok_or_else(|| eyre!("the transaction has value pool deltas"))?
        .iter()
        .find(|delta| delta["bundleType"].as_u64() == Some(bundle_type))
        .and_then(|delta| delta["bundleVariant"].as_u64())
        .ok_or_else(|| eyre!("the transaction has a delta of bundle type {bundle_type}"))
}

/// Returns the transaction ids in `node`'s mempool.
async fn mempool(node: &Node) -> Result<Vec<String>> {
    let ids = node.call("getrawmempool", "[]".to_owned()).await?;
    Ok(ids
        .as_array()
        .ok_or_else(|| eyre!("getrawmempool returns an array"))?
        .iter()
        .filter_map(|id| id.as_str().map(str::to_owned))
        .collect())
}

/// Returns `tx` with the delivery entries of `with` on its Ironwood bundle, keeping
/// everything else, including the signatures that the entries invalidate.
fn with_delivery_of(tx: &Transaction, with: &Transaction) -> Result<Transaction> {
    let entries = with
        .ironwood_shielded_data()
        .and_then(|bundle| bundle.delivery())
        .ok_or_else(|| eyre!("the donor has delivery entries"))?
        .clone();
    let mut tx = tx.clone();
    let Transaction::V7 {
        ironwood_shielded_data: Some(bundle),
        ..
    } = &mut tx
    else {
        return Err(eyre!("the transaction is v7 with an Ironwood bundle"));
    };
    **bundle = bundle
        .as_ref()
        .clone()
        .with_delivery(entries)
        .map_err(|error| eyre!("{error}"))?;
    Ok(tx)
}

/// Returns the encoding of `tx`, a transaction of the delivery variant, with its entry
/// length set to zero and everything else unchanged, so the entries that follow are bytes
/// the decoder never reaches.
///
/// The entry length must fit in one byte, and the length and entries together must not
/// occur elsewhere in the encoding, which entries of 32 random bytes make sure of.
fn with_zero_entry_length(tx: &Transaction) -> Result<Vec<u8>> {
    let delivery = tx
        .ironwood_shielded_data()
        .and_then(|bundle| bundle.delivery())
        .ok_or_else(|| eyre!("the transaction has delivery entries"))?;
    let encoded_delivery = delivery.zcash_serialize_to_vec()?;
    let mut bytes = tx.zcash_serialize_to_vec()?;
    let mut found = bytes
        .windows(encoded_delivery.len())
        .enumerate()
        .filter(|(_, window)| *window == encoded_delivery.as_slice())
        .map(|(position, _)| position);
    let position = found
        .next()
        .ok_or_else(|| eyre!("the encoding holds the delivery entries"))?;
    if found.next().is_some() || encoded_delivery[0] != u8::try_from(delivery.entry_len())? {
        return Err(eyre!(
            "the entries are unique and their length takes one byte"
        ));
    }
    bytes[position] = 0;
    Ok(bytes)
}

/// Returns the block of `template` with `tx` appended and its header roots recomputed for
/// the changed transactions.
fn with_transaction(
    template: &BlockTemplateResponse,
    net: &Network,
    tx: &Transaction,
) -> Result<Block> {
    let block = proposal_block_from_template(template, BlockTemplateTimeSource::default(), net)?;
    Ok(with_appended(template, block, tx))
}

/// Returns the block of `template`, which has no transactions, with `tx` appended and a
/// coinbase that collects `tx`'s fee of `fee` zatoshis: it pays the ZIP 235 contribution
/// and gives the rest to `key`, the miner.
fn with_paid_transaction(
    template: &BlockTemplateResponse,
    net: &Network,
    key: &TestKey,
    tx: &Transaction,
    fee: u64,
) -> Result<Block> {
    let block =
        template_block_with_coinbase(template, net, |coinbase| collect_fee(coinbase, key, fee))?;
    Ok(with_appended(template, block, tx))
}

/// Has the v7 `coinbase` of a block without other transactions collect `fee` zatoshis of
/// fees, burn their ZIP 235 contribution, and pay the rest to `key`.
fn collect_fee(coinbase: &mut Transaction, key: &TestKey, fee: u64) -> Result<()> {
    let Transaction::V7 {
        outputs, v7_fields, ..
    } = coinbase
    else {
        return Err(eyre!("the template's coinbase is v7"));
    };
    let delta = |zatoshis: i64| Amount::<NegativeAllowed>::try_from(zatoshis);
    let deltas = &mut v7_fields.value_deltas;
    assert_eq!(deltas.fee, delta(0)?, "the template collects no fees");
    let fee = i64::try_from(fee)?;
    let contribution = fee * NSM_FEE_TENTHS / 10;
    let miner_share = fee - contribution;
    deltas.fee = delta(fee)?;
    deltas.coinbase = (deltas.coinbase - delta(contribution)?)?;
    // The transparent delta pays the coinbase's outputs.
    deltas.transparent = (deltas.transparent - delta(miner_share)?)?;
    let miner = outputs
        .iter_mut()
        .find(|output| output.lock_script == key.address().script())
        .ok_or_else(|| eyre!("the coinbase pays the test key"))?;
    let value = Amount::<NonNegative>::try_from(i64::from(miner.value()) + miner_share)?;
    *miner = Output::new(value, miner.lock_script.clone());
    Ok(())
}

/// Returns `block`, made from `template`, with `tx` appended and its header roots
/// recomputed for the changed transactions.
fn with_appended(template: &BlockTemplateResponse, mut block: Block, tx: &Transaction) -> Block {
    block.transactions.push(Arc::new(tx.clone()));
    let merkle_root: merkle::Root = block.transactions.iter().collect();
    let commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
        &template.default_roots().chain_history_root(),
        &block.auth_data_root(),
    );
    let header = Arc::make_mut(&mut block.header);
    header.merkle_root = merkle_root;
    header.commitment_bytes = commitment.bytes_in_serialized_order().into();
    block
}

impl Node {
    /// Reads the node's log until a line matches `regex`, and returns it. The node is
    /// killed if no line matches within [`SETTLE_TIMEOUT`], since a read only checks its
    /// deadline when a line arrives.
    fn expect_log(&mut self, regex: &str) -> Result<String> {
        self.child.deadline = Some(Instant::now() + SETTLE_TIMEOUT);
        let pid = self
            .child
            .child
            .as_ref()
            .ok_or_else(|| eyre!("the node is still running"))?
            .id();
        let (found, deadline) = std::sync::mpsc::channel::<()>();
        let watchdog = std::thread::spawn(move || {
            if deadline.recv_timeout(SETTLE_TIMEOUT).is_err() {
                let _ = std::process::Command::new("kill")
                    .args(["-KILL", &pid.to_string()])
                    .status();
            }
        });
        let line = self.child.expect_stdout_line_matches(regex);
        let _ = found.send(());
        let _ = watchdog.join();
        line
    }
}

/// Checks that `node` rejects `block` for the same reason as a proposal and as a
/// submission, and keeps its best chain.
///
/// A proposal's response names the verification error as `proposal_reason`. A submission
/// is answered only with `rejected`, as BIP 22 specifies, so the node's log of the failed
/// verification of that block must match `log_reason`.
async fn assert_block_rejected(
    node: &mut Node,
    block: &Block,
    proposal_reason: &str,
    log_reason: &str,
) -> Result<()> {
    let best = node.call("getbestblockhash", "[]".to_owned()).await?;
    assert_eq!(
        node.rpc.propose(block).await?,
        BlockProposalResponse::Rejected(proposal_reason.to_owned()),
        "the proposal is rejected for its named reason",
    );
    assert_eq!(
        node.rpc.submit_block_response(block).await?,
        SubmitBlockResponse::ErrorResponse(SubmitBlockErrorResponse::Rejected),
    );
    node.expect_log(&format!(
        "mined block failed verification.*{log_reason}.*{}",
        block.hash()
    ))?;
    assert_eq!(
        node.call("getbestblockhash", "[]".to_owned()).await?,
        best,
        "the best chain is unchanged",
    );
    Ok(())
}

/// Before NU9 the mempool rejects a `(4, 2)` transaction, whether it commits to the NU9
/// branch ID, as an honest wallet a block early builds it, or to the NU8 one, as only a
/// faulty or hostile builder can, and a block holding either is rejected. The node stays
/// up and still accepts a `(4, 0)` transaction at that height.
pub(crate) async fn delivery_variant_is_rejected_before_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(150, 2).await?;
        let recipient = IronwoodKey::new(1);
        let next = chain.next_height();

        // A wallet that thinks NU9 activates at the next block.
        let early_net = nu9_regtest(next.0);
        let coin = chain.coin().await?;
        let early = chain.transfer_on(
            &early_net,
            &[Source::Coin(&coin)],
            &[pay(&recipient, entry(32, 0xe1))],
            &Variant::Delivery(32),
            2,
            Fee::Standard,
        )?;
        let message = chain.node.send_rejected(&early.tx).await?;
        assert!(message.contains("branch"), "{message}");

        // The same entries on a transaction that commits to the NU8 branch ID.
        let base = chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&recipient, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let inactive = with_delivery_of(&base.tx, &early.tx)?;
        let message = chain.node.send_rejected(&inactive).await?;
        assert!(
            message.contains("Ironwood with delivery fields"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        // A block holding either is rejected for the same reason as the transaction.
        let template = chain.node.template().await?;
        for (tx, proposal_reason, log_reason) in [
            (
                &early.tx,
                "block-source-block-source-wrongtransactionconsensusbranchid",
                "WrongTransactionConsensusBranchId",
            ),
            (
                &inactive,
                "block-source-transaction-v7bundlenotactive-ironwood-delivery",
                r"V7BundleNotActive\(Ironwood\(Delivery\)\)",
            ),
        ] {
            let block = with_transaction(&template, &chain.net, tx)?;
            assert_block_rejected(&mut chain.node, &block, proposal_reason, log_reason).await?;
        }

        // The node is still up, and variant 0 is valid at the same height.
        chain.mine(&[&base.tx]).await?;
        chain.assert_reads_back(&base).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// After NU9 `(4, 2)` transactions are accepted, mined and served back with every
/// delivery entry unchanged: one transaction for each length in [`ENTRY_LENGTHS`], each
/// with two payments' entries and random filler of that length. A transaction whose
/// entry length is zero has no valid encoding and is rejected.
pub(crate) async fn delivery_variant_is_mined_and_read_back_after_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let coins = u32::try_from(ENTRY_LENGTHS.len())? + 1;
        let mut chain = DeliveryChain::start(2, coins).await?;

        let mut built = Vec::new();
        for (len, fill) in ENTRY_LENGTHS.into_iter().zip(1u8..) {
            let coin = chain.coin().await?;
            built.push(chain.transfer(
                &[Source::Coin(&coin)],
                &[
                    pay(&IronwoodKey::new(fill), entry(len, fill)),
                    pay(&IronwoodKey::new(fill), entry(len, fill.wrapping_add(100))),
                ],
                &Variant::Delivery(len),
                3,
            )?);
        }

        // The zero length: the same transaction with its entry length set to zero.
        let coin = chain.coin().await?;
        let one_length = chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&IronwoodKey::new(9), entry(32, 9))],
            &Variant::Delivery(32),
            2,
        )?;
        let message = chain
            .node
            .send_rejected_bytes(&with_zero_entry_length(&one_length.tx)?)
            .await?;
        assert!(
            message.contains("delivery entry length is zero"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        let txs: Vec<&Transaction> = built.iter().map(|built| &built.tx).collect();
        chain.mine(&txs).await?;
        for (built, len) in built.iter().zip(ENTRY_LENGTHS) {
            chain.assert_reads_back(built).await?;
            let fields = built
                .delivery_fields()
                .ok_or_else(|| eyre!("the transaction has delivery entries"))?;
            assert!(
                fields.iter().all(|field| field.len() == len),
                "every entry of the transaction has {len} bytes"
            );
        }

        // The valid transaction it was made from is still accepted and mined.
        chain.mine(&[&one_length.tx]).await?;
        chain.assert_reads_back(&one_length).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// A `(4, 2)` transaction that pays this node's marginal fee for each of its actions but
/// not for its delivery chunks underpays by exactly those chunks, so the mempool rejects
/// it. The fee rule is policy, not consensus: a block holding that transaction is valid.
/// A transaction paying for the chunks too is accepted by the mempool and mined from a
/// block template.
pub(crate) async fn delivery_transaction_pays_for_its_delivery_chunks_test() -> Result<()> {
    use zakura_chain::transaction::{zip317, UnminedTx};

    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 2).await?;
        let build = |chain: &DeliveryChain, coin: &Coin, fee: Fee| {
            chain.transfer_on(
                &chain.net,
                &[Source::Coin(coin)],
                &[pay(&IronwoodKey::new(1), entry(1088, 1))],
                &Variant::Delivery(1088),
                2,
                fee,
            )
        };

        // Two actions with 1,088-byte entries add four logical actions each.
        let coin = chain.coin().await?;
        let probe = build(&chain, &coin, Fee::Standard)?;
        let chunks = u32::try_from(zip317::delivery_chunks(&probe.tx))?;
        assert_eq!(chunks, 8);
        let actions = zip317::conventional_actions(&probe.tx);
        let marginal = zip317::MARGINAL_FEE;

        let per_action = u64::from(actions - chunks) * marginal;
        let underpaying = build(&chain, &coin, Fee::Exact(per_action))?;
        assert_eq!(zip317::conventional_actions(&underpaying.tx), actions);
        assert_eq!(
            zip317::unpaid_actions(
                &UnminedTx::from(underpaying.tx.clone()),
                per_action.try_into()?
            ),
            chunks,
        );
        let message = chain.node.send_rejected(&underpaying.tx).await?;
        assert!(
            message.contains("Unpaid actions is higher than the limit"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        // A block holding the underpaying transaction is valid.
        chain.mine_directly(&underpaying.tx, per_action).await?;
        chain.assert_reads_back(&underpaying).await?;

        let coin = chain.coin().await?;
        let paying = build(&chain, &coin, Fee::Exact(u64::from(actions) * marginal))?;
        assert_eq!(zip317::conventional_actions(&paying.tx), actions);
        chain.mine(&[&paying.tx]).await?;
        chain.assert_reads_back(&paying).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// One block holds three `(4, 2)` transactions, each with several actions and its own
/// entry length, a `(4, 0)` transaction, and a transparent one.
pub(crate) async fn block_mixes_delivery_base_and_transparent_transactions_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 5).await?;
        let to = |seed| IronwoodKey::new(seed);

        let mut built = Vec::new();
        for (len, payments, actions) in [(2048, 3, 4), (253, 3, 3), (1088, 4, 6)] {
            let coin = chain.coin().await?;
            let payments: Vec<_> = (1u8..=payments)
                .map(|fill| pay(&to(fill), entry(len, fill)))
                .collect();
            built.push(chain.transfer(
                &[Source::Coin(&coin)],
                &payments,
                &Variant::Delivery(len),
                actions,
            )?);
        }
        let coin = chain.coin().await?;
        built.push(chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&to(9), entry(2048, 9))],
            &Variant::Base,
            2,
        )?);
        let coin = chain.coin().await?;
        let transparent = wallet::transparent_transfer(
            &chain.net,
            chain.next_height(),
            TxVersion::V7,
            &chain.key,
            &[coin],
            2,
        )?;

        let txs: Vec<&Transaction> = built
            .iter()
            .map(|built| &built.tx)
            .chain([&transparent.tx])
            .collect();
        let block = chain.mine(&txs).await?;
        for built in &built {
            chain.assert_reads_back(built).await?;
        }

        let delivery_bytes: Vec<usize> = built
            .iter()
            .filter_map(CommonBuilt::delivery_fields)
            .map(|entries| entries.iter().map(Vec::len).sum())
            .collect();
        let sizes: Vec<usize> = txs
            .iter()
            .map(|tx| tx.zcash_serialize_to_vec().map(|bytes| bytes.len()))
            .collect::<Result<_, _>>()?;
        tracing::info!(
            ?delivery_bytes,
            ?sizes,
            block_size = block.zcash_serialize_to_vec()?.len(),
            "the delivery entries and sizes of the mixed block",
        );

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// The notes a `(4, 2)` transaction creates are spent later, one into another `(4, 2)`
/// transaction and one into a `(4, 0)` transaction.
pub(crate) async fn delivery_notes_are_spent_later_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 1).await?;
        let owner = IronwoodKey::new(1);
        let next_owner = IronwoodKey::new(2);

        let coin = chain.coin().await?;
        let shield = chain.transfer(
            &[Source::Coin(&coin)],
            &[
                Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, entry(40, 1))
                },
                Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, entry(40, 2))
                },
            ],
            &Variant::Delivery(40),
            2,
        )?;
        chain.mine(&[&shield.tx]).await?;
        let notes: Vec<OwnedNote> = owner.notes_in(&shield)?;
        assert_eq!(notes.len(), 2, "the owner receives both payments");

        let into_delivery = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&next_owner, entry(2048, 0xd2))],
            &Variant::Delivery(2048),
            2,
        )?;
        let into_base = chain.transfer(
            &[Source::Note(&notes[1])],
            &[pay(&next_owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        chain.mine(&[&into_delivery.tx, &into_base.tx]).await?;
        for built in [&into_delivery, &into_base] {
            chain.assert_reads_back(built).await?;
        }
        assert_eq!(next_owner.notes_in(&into_delivery)?.len(), 1);
        assert_eq!(next_owner.notes_in(&into_base)?.len(), 1);

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// `(4, 0)` transactions still shield and spend after NU9.
pub(crate) async fn base_ironwood_still_works_after_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 1).await?;
        let owner = IronwoodKey::new(1);

        let coin = chain.coin().await?;
        let shield = chain.transfer(
            &[Source::Coin(&coin)],
            &[Payment {
                value: 3 * PAYMENT,
                ..pay(&owner, Vec::new())
            }],
            &Variant::Base,
            2,
        )?;
        chain.mine(&[&shield.tx]).await?;
        let notes = owner.notes_in(&shield)?;
        let spend = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&IronwoodKey::new(2), Vec::new())],
            &Variant::Base,
            2,
        )?;
        chain.mine(&[&spend.tx]).await?;
        for built in [&shield, &spend] {
            chain.assert_reads_back(built).await?;
        }

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// After `(4, 2)` and `(4, 0)` transactions are mined, a restarted node has the same
/// best chain and serves every transaction, its delivery entries included, unchanged.
///
/// The blocks are recent, so the node restores them from its backup of the blocks it has
/// not finalized yet; [`delivery_fields_survive_a_restart_from_the_finalized_state_test`]
/// covers the permanent database.
pub(crate) async fn delivery_fields_survive_a_restart_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 3).await?;
        let owner = IronwoodKey::new(1);

        let mut built = Vec::new();
        for (variant, lengths) in [
            (Variant::Delivery(2048), vec![2048, 2048]),
            (Variant::Delivery(1), vec![1, 1]),
            (Variant::Base, vec![0]),
        ] {
            let coin = chain.coin().await?;
            let payments: Vec<_> = lengths
                .into_iter()
                .zip(1u8..)
                // Each note pays for a later spend of `PAYMENT` and its fee.
                .map(|(len, fill)| Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, entry(len, fill))
                })
                .collect();
            built.push(chain.transfer(&[Source::Coin(&coin)], &payments, &variant, 3)?);
        }
        chain
            .mine(&built.iter().map(|built| &built.tx).collect::<Vec<_>>())
            .await?;
        let notes = owner.notes_in(&built[0])?;
        let spend = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&IronwoodKey::new(2), entry(253, 2))],
            &Variant::Delivery(253),
            2,
        )?;
        chain.mine(&[&spend.tx]).await?;
        built.push(spend);

        let mut before = Vec::new();
        for built in &built {
            before.push(chain.node.verbose_tx(built.tx.hash()).await?);
        }
        let best = chain.node.call("getbestblockhash", "[]".to_owned()).await?;
        let mut chain = chain.restart().await?;

        assert_eq!(
            chain.node.call("getbestblockhash", "[]".to_owned()).await?,
            best
        );
        for (built, before) in built.iter().zip(before) {
            assert_eq!(chain.node.verbose_tx(built.tx.hash()).await?, before);
            chain.assert_reads_back(built).await?;
        }

        // The restarted node mines on: a (4, 2) transaction spends a note from before.
        let notes = owner.notes_in(&built[1])?;
        let after = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&IronwoodKey::new(3), entry(1, 3))],
            &Variant::Delivery(1),
            2,
        )?;
        chain.mine(&[&after.tx]).await?;
        chain.assert_reads_back(&after).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// A `(4, 2)` transaction mined more than [`MAX_BLOCK_REORG_HEIGHT`] blocks below the tip
/// is written to the node's permanent (finalized) database, and after a restart the node
/// serves it from there with the bytes and delivery entries Common built.
pub(crate) async fn delivery_fields_survive_a_restart_from_the_finalized_state_test() -> Result<()>
{
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = DeliveryChain::start(2, 1).await?;
        let coin = chain.coin().await?;
        let payments: Vec<_> = (1u8..=3)
            .map(|fill| pay(&IronwoodKey::new(fill), entry(1088, fill)))
            .collect();
        let built = chain.transfer(
            &[Source::Coin(&coin)],
            &payments,
            &Variant::Delivery(1088),
            4,
        )?;
        chain.mine(&[&built.tx]).await?;
        let mined_at = Height(chain.tip);

        // Mine until the block holding it leaves the reorg window, and wait for the node to
        // write it to the finalized state.
        chain.generate(MAX_BLOCK_REORG_HEIGHT + 1).await?;
        let tip = Height(chain.tip);
        assert!(
            Height(tip.0 - MAX_BLOCK_REORG_HEIGHT) > mined_at,
            "the node finalizes the block holding the transaction",
        );
        wait_for_reorg_window_finalized(chain.state_config.clone(), &chain.net, tip).await?;
        let best = chain.node.call("getbestblockhash", "[]".to_owned()).await?;

        let chain = chain.restart().await?;
        assert_eq!(
            chain.node.call("getbestblockhash", "[]".to_owned()).await?,
            best
        );
        // The restarted node's database has finalized the transaction's block.
        wait_for_reorg_window_finalized(chain.state_config.clone(), &chain.net, tip).await?;
        chain.assert_reads_back(&built).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// A chain with `(4, 2)` transactions after NU9 is rolled back below NU9, and a competing
/// chain replaces it. The pending `(4, 2)` transactions leave the mempool exactly as a
/// `(4, 0)` transaction built for the same blocks does, since both commit to the NU9
/// branch ID. Below NU9 again, the delivery variant itself is not active: delivery entries
/// on a transaction that commits to the NU8 branch ID are rejected for that. One `(4, 2)`
/// transaction is mined again once the new chain passes NU9.
pub(crate) async fn delivery_transactions_across_a_reorg_below_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        // The coins mature at heights 101 to 104, before NU9 at 106.
        const NU9: u32 = 106;
        let mut chain = DeliveryChain::start(NU9, 5).await?;
        chain.generate(NU9 - 1 - chain.tip).await?;
        assert_eq!(chain.next_height(), Height(NU9));
        let owner = IronwoodKey::new(1);
        let delivery = Variant::Delivery(100);

        // Block NU9 mines a (4, 2) and a (4, 0) transaction.
        let mut coins = Vec::new();
        for _ in 0..5 {
            coins.push(chain.coin().await?);
        }
        let mined_delivery = chain.transfer(
            &[Source::Coin(&coins[0])],
            &[pay(&owner, entry(100, 1))],
            &delivery,
            2,
        )?;
        let mined_base = chain.transfer(
            &[Source::Coin(&coins[1])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let first_nu9_block = chain.mine(&[&mined_delivery.tx, &mined_base.tx]).await?;

        // A (4, 2) and a (4, 0) transaction wait in the mempool for the next block.
        let pending_delivery = chain.transfer(
            &[Source::Coin(&coins[2])],
            &[pay(&owner, entry(100, 2))],
            &delivery,
            2,
        )?;
        let pending_base = chain.transfer(
            &[Source::Coin(&coins[3])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        for pending in [&pending_delivery, &pending_base] {
            chain.node.rpc.send_raw_transaction(&pending.tx).await?;
        }
        let pool = mempool(&chain.node).await?;
        assert_eq!(pool.len(), 2, "{pool:?}");

        // Roll back below NU9: invalidating the last NU8 block leaves the tip two blocks
        // before NU9, so the next block is an NU8 block again.
        let last_nu8_block = first_nu9_block.header.previous_block_hash;
        chain
            .node
            .call("invalidateblock", format!(r#"["{last_nu8_block}"]"#))
            .await?;
        chain.tip = NU9 - 2;
        assert_eq!(
            chain.node.call("getblockcount", "[]".to_owned()).await?,
            json_number(chain.tip)
        );

        // The mempool resets at the new tip and verifies the two pending transactions
        // again. Every transaction built for NU9 commits to its branch ID, so none of them
        // is valid in the next block: both are rejected, variant 0 and the delivery variant
        // alike, and the rolled-back ones do not return.
        chain.node.expect_log(&format!(
            r"resetting mempool.*tip_height=.*Height\({}\).*requeued_transactions=2",
            chain.tip
        ))?;
        for pending in [&pending_delivery, &pending_base] {
            let message = settled_rejection(&chain.node, &pending.tx).await?;
            assert!(
                message.contains("incorrect consensus branch id"),
                "{}: {message}",
                pending.tx.hash(),
            );
        }
        let pool = mempool(&chain.node).await?;
        assert!(pool.is_empty(), "{pool:?}");

        // A new (4, 2) transaction from a wallet that expects NU9 in the next block is
        // rejected the same way.
        let fresh = chain.transfer_on(
            &nu9_regtest(chain.next_height().0),
            &[Source::Coin(&coins[4])],
            &[pay(&owner, entry(100, 5))],
            &delivery,
            2,
            Fee::Standard,
        )?;
        let message = chain.node.send_rejected(&fresh.tx).await?;
        assert!(
            message.contains("incorrect consensus branch id"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        // The delivery activation rule applies below NU9 again: a transaction for the next
        // block, which commits to the NU8 branch ID, is rejected for carrying delivery
        // entries.
        let base_below_nu9 = chain.transfer(
            &[Source::Coin(&coins[4])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let inactive = with_delivery_of(&base_below_nu9.tx, &pending_delivery.tx)?;
        let message = chain.node.send_rejected(&inactive).await?;
        assert!(
            message.contains("Ironwood with delivery fields"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        let mut tree = IronwoodTree::default();
        for height in 1..=chain.tip {
            tree.add_block(&chain.node.block(i32::try_from(height)?).await?)?;
        }
        chain.tree = tree;

        // A competing chain passes the old tip and NU9.
        chain.generate(4).await?;
        assert!(chain.tip > NU9);
        for rolled_back in [&mined_delivery, &mined_base] {
            let hash = rolled_back.tx.hash();
            let error = chain
                .node
                .call("getrawtransaction", format!(r#"["{hash}", 1]"#))
                .await
                .expect_err("a rolled-back transaction is not served");
            assert!(
                error
                    .to_string()
                    .contains("Transaction not found in mempool or best chain"),
                "{hash}: {error}",
            );
        }

        // Its coin is unspent in the new chain, so a new (4, 2) transaction spends it.
        let again = chain.transfer(
            &[Source::Coin(&coins[0])],
            &[pay(&owner, entry(100, 3))],
            &delivery,
            2,
        )?;
        chain.mine(&[&again.tx]).await?;
        chain.assert_reads_back(&again).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// Submits `tx` until the mempool has finished verifying the copy it queued, and returns
/// the rejection message of its final answer.
///
/// Fails if `tx` is accepted or still queued after [`SETTLE_TIMEOUT`].
async fn settled_rejection(node: &Node, tx: &Transaction) -> Result<String> {
    let deadline = Instant::now() + SETTLE_TIMEOUT;
    loop {
        let message = node.send_rejected(tx).await?;
        if !message.contains("already queued") {
            return Ok(message);
        }
        if Instant::now() >= deadline {
            return Err(eyre!(
                "{} was still queued after {SETTLE_TIMEOUT:?}",
                tx.hash()
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A JSON number for `value`, as `getblockcount` returns it.
fn json_number(value: u32) -> Value {
    Value::from(value)
}

/// After NU9 a block whose coinbase carries an Ironwood bundle with delivery entries is
/// rejected, while the same block without them, whose coinbase pays the unified miner
/// address through a variant 0 Ironwood bundle, is valid and mined.
pub(crate) async fn coinbase_with_delivery_fields_is_rejected_after_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let net = nu9_regtest(2);
        let config = node_config(&net)?.with(MinerAddressType::Unified);
        let mut node = Node::start(testdir()?, config).await?;
        // Height 1 pays a ZIP 271 lockbox disbursement, so its coinbase is v6.
        node.rpc.mine_proposed_block(&net).await?;

        let template = node.template().await?;
        let control = template_block_with_coinbase(&template, &net, |coinbase| {
            coinbase
                .ironwood_shielded_data()
                .filter(|bundle| bundle.delivery().is_none())
                .map(|_| ())
                .ok_or_else(|| eyre!("the template's coinbase pays through variant 0 Ironwood"))
        })?;
        let with_fields = template_block_with_coinbase(&template, &net, |coinbase| {
            let Transaction::V7 {
                ironwood_shielded_data: Some(bundle),
                ..
            } = coinbase
            else {
                return Err(eyre!("the template's v7 coinbase pays through Ironwood"));
            };
            let entries = zakura_chain::orchard::Delivery::new(vec![[0xd1]; bundle.actions.len()])?;
            **bundle = bundle.as_ref().clone().with_delivery(entries)?;
            Ok(())
        })?;
        assert_eq!(
            control.coinbase_height(),
            Some(Height(2)),
            "the block is after NU9"
        );

        assert_block_rejected(
            &mut node,
            &with_fields,
            "block-source-block-source-transaction-coinbasehasironwooddelivery",
            "CoinbaseHasIronwoodDelivery",
        )
        .await?;

        // Without the entries, the same block is valid.
        assert_eq!(
            node.rpc.propose(&control).await?,
            BlockProposalResponse::Valid
        );
        assert_eq!(
            node.rpc.submit_block_response(&control).await?,
            SubmitBlockResponse::Accepted
        );
        assert_eq!(
            node.call("getbestblockhash", "[]".to_owned()).await?,
            Value::from(control.hash().to_string()),
        );
        let json = node.verbose_tx(control.transactions[0].hash()).await?;
        assert_eq!(value_pool_variant(&json, IRONWOOD)?, 0);

        node.stop()?;
        Ok(())
    })
    .await?
}

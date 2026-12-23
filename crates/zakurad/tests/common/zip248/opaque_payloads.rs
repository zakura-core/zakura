//! End-to-end Regtest tests of the opaque payload variant `(4, 2)` of the v7 Ironwood bundle
//! ([ZIP 248]), with real proofs, on each side of NU9.
//!
//! The transactions come from the `zcash_primitives` builder with a payload
//! supplied for each payment, so every test that mines one shows that Zakura
//! accepts, stores and serves the opaque payloads Common built, byte for byte. Every
//! payload of a bundle has the same length.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::time::Instant;

use zakura_state::constants::MAX_BLOCK_REORG_HEIGHT;

use super::{
    wallet::{
        ironwood_transfer, Fee, IronwoodKey, IronwoodTree, OwnedNote, Payment, Source, Variant,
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

/// A Regtest network with NU8 from height 1 and NU9 at `nu9`.
fn nu9_regtest(nu9: u32) -> Network {
    regtest_activating(1, Some(nu9))
}

/// A payload of `len` bytes, each `fill`.
fn payload(len: usize, fill: u8) -> Vec<u8> {
    vec![fill; len]
}

/// A payment of [`PAYMENT`] to `to`, whose action carries `payload`.
fn pay(to: &IronwoodKey, payload: Vec<u8>) -> Payment {
    Payment {
        to: to.address(),
        value: PAYMENT,
        payload,
    }
}

/// The Regtest chain of opaque payloads test, mined to the test key, with the Ironwood note
/// commitment tree of its best chain.
struct PayloadChain {
    net: Network,
    node: Node,
    /// The node's state config, which reads its database while it runs.
    state_config: zakura_state::Config,
    key: TestKey,
    tree: IronwoodTree,
    tip: u32,
    /// The height of the last coinbase whose output [`PayloadChain::coin`] handed out.
    spent_coinbases: u32,
}

impl PayloadChain {
    /// Starts a node on [`nu9_regtest`] and mines until the coinbase outputs of the first
    /// `coins` blocks are spendable in the next block.
    async fn start(nu9: u32, coins: u32) -> Result<Self> {
        Self::with_rpc(nu9, coins, None).await
    }

    async fn with_rpc(nu9: u32, coins: u32, port: Option<u16>) -> Result<Self> {
        let net = nu9_regtest(nu9);
        let key = TestKey::new();
        let mut config = node_config(&net)?;
        if let Some(port) = port {
            config.rpc.listen_addr = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
        }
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

    /// Restarts on the same database and checks that mining resumes at the saved tip.
    async fn restart(self) -> Result<Self> {
        let best = self.node.rpc.blockchain_info().await?.best_block_hash();
        // On restart the mempool can activate before the node prints its RPC address.
        // A template checks readiness without relying on the order of those log lines.
        let node = Node::launch(self.node.stop()?)?;
        assert_eq!(node.rpc.blockchain_info().await?.best_block_hash(), best);
        assert_eq!(node.template().await?.previous_block_hash(), best);
        Ok(Self { node, ..self })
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

    /// Mines the transactions directly in an empty template, without submitting
    /// them through the mempool or the RPC retry queue.
    async fn mine_directly(&mut self, txs: &[&Transaction]) -> Result<Block> {
        let template = self.node.template().await?;
        assert!(
            template.transactions().is_empty(),
            "the template has no transactions"
        );
        let mut fees = 0;
        for tx in txs {
            let deltas = &tx.v7_fields().expect("v7").value_deltas;
            fees += u64::try_from(-i64::from(deltas.fee))?;
        }
        let block = template_block_with_coinbase(&template, &self.net, |coinbase| {
            collect_fee(coinbase, &self.key, fees)
        })?;
        let block = with_appended(&template, block, txs);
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

    /// Checks the transaction bytes and verbose Ironwood actions against Common's output.
    async fn assert_reads_back(&self, built: &CommonBuilt) -> Result<()> {
        assert_reads_back(&self.node, built).await
    }
}

/// Checks the raw bytes and every action in order, including padding. Variant 0 must
/// omit the opaque payload key entirely.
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
    assert_eq!(actions.len(), built.tx.ironwood_actions().count());
    match built.opaque_payloads() {
        Some(fields) => {
            assert_eq!(variant, 2, "{hash} has the opaque payload variant");
            assert_eq!(actions.len(), fields.payload_count());
            for (index, (action, field)) in actions.iter().zip(fields.payloads()).enumerate() {
                assert_eq!(
                    action["opaquePayload"].as_str(),
                    Some(hex::encode(field).as_str()),
                    "action {index} of {hash} carries the payload Common built",
                );
            }
        }
        None => {
            assert_eq!(variant, 0, "{hash} has Ironwood variant 0");
            assert!(
                actions
                    .iter()
                    .all(|action| action.get("opaquePayload").is_none()),
                "the actions of {hash} have no opaque payloads",
            );
        }
    }
    Ok(())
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
    Ok(serde_json::from_value(ids)?)
}

/// Returns `tx` with the opaque payloads of `with` on its Ironwood bundle, keeping
/// everything else, including the signatures that the payloads invalidate.
fn with_opaque_payloads_of(tx: &Transaction, with: &Transaction) -> Result<Transaction> {
    let payloads = with
        .ironwood_shielded_data()
        .and_then(|bundle| bundle.opaque_payloads())
        .ok_or_else(|| eyre!("the donor has opaque payloads"))?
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
        .with_opaque_payloads(payloads)
        .map_err(|error| eyre!("{error}"))?;
    Ok(tx)
}

/// Flips the final payload byte after signing.
fn with_changed_payload(tx: &Transaction) -> Result<Vec<u8>> {
    let opaque_payloads = tx
        .ironwood_shielded_data()
        .and_then(|bundle| bundle.opaque_payloads())
        .ok_or_else(|| eyre!("the transaction has opaque payloads"))?;
    let encoded_opaque_payloads = opaque_payloads.zcash_serialize_to_vec()?;
    let mut bytes = tx.zcash_serialize_to_vec()?;
    let mut found = bytes
        .windows(encoded_opaque_payloads.len())
        .enumerate()
        .filter(|(_, window)| *window == encoded_opaque_payloads.as_slice())
        .map(|(position, _)| position);
    let position = found
        .next()
        .ok_or_else(|| eyre!("the encoding holds the opaque payloads"))?;
    if found.next().is_some() {
        return Err(eyre!("the encoded payloads must be unique"));
    }
    bytes[position + encoded_opaque_payloads.len() - 1] ^= 1;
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
    Ok(with_appended(template, block, &[tx]))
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

/// Returns `block`, made from `template`, with `txs` appended and its header roots
/// recomputed for the changed transactions.
fn with_appended(
    template: &BlockTemplateResponse,
    mut block: Block,
    txs: &[&Transaction],
) -> Block {
    block
        .transactions
        .extend(txs.iter().map(|&tx| Arc::new(tx.clone())));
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
    node.expect_log(
        SETTLE_TIMEOUT,
        &format!(
            "mined block failed verification.*{log_reason}.*{}",
            block.hash()
        ),
    )?;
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
pub(crate) async fn opaque_payload_variant_is_rejected_before_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(150, 2).await?;
        let recipient = IronwoodKey::new(1);
        let next = chain.next_height();

        // A wallet that thinks NU9 activates at the next block.
        let early_net = nu9_regtest(next.0);
        let coin = chain.coin().await?;
        let early = chain.transfer_on(
            &early_net,
            &[Source::Coin(&coin)],
            &[pay(&recipient, payload(1600, 0xe1))],
            &Variant::OpaquePayloads,
            2,
            Fee::Standard,
        )?;
        let message = chain.node.send_rejected(&early.tx).await?;
        assert!(message.contains("branch"), "{message}");

        // The same payloads on a transaction that commits to the NU8 branch ID.
        let base = chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&recipient, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let inactive = with_opaque_payloads_of(&base.tx, &early.tx)?;
        let message = chain.node.send_rejected(&inactive).await?;
        assert!(
            message.contains("Ironwood with opaque payloads"),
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
                "block-source-transaction-v7bundlenotactive-ironwood-opaquepayloads",
                r"V7BundleNotActive\(Ironwood\(OpaquePayloads\)\)",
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

/// Check fixed-width payments and filler at activation.
pub(crate) async fn opaque_payload_variant_is_mined_and_read_back_after_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let coins = 2;
        let nu9 = COINBASE_MATURITY + coins;
        let mut chain = PayloadChain::start(nu9, coins).await?;
        assert_eq!(chain.next_height(), Height(nu9));

        let coin = chain.coin().await?;
        let built = chain.transfer(
            &[Source::Coin(&coin)],
            &[
                pay(&IronwoodKey::new(1), payload(1600, 1)),
                pay(&IronwoodKey::new(2), payload(1600, 2)),
            ],
            &Variant::OpaquePayloads,
            3,
        )?;
        let coin = chain.coin().await?;
        let one_length = chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&IronwoodKey::new(9), payload(1600, 9))],
            &Variant::OpaquePayloads,
            2,
        )?;
        let message = chain
            .node
            .send_rejected_bytes(&with_changed_payload(&one_length.tx)?)
            .await?;
        // The signature of the transparent input covers the payloads.
        assert!(message.contains("script verification failed"), "{message}");
        assert!(mempool(&chain.node).await?.is_empty());
        chain.mine(&[&built.tx]).await?;
        chain.assert_reads_back(&built).await?;
        // The valid transaction it was made from is still accepted and mined.
        chain.mine(&[&one_length.tx]).await?;
        chain.assert_reads_back(&one_length).await?;

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// A `(4, 2)` transaction that pays this node's marginal fee for each of its actions but
/// not for its payload chunks underpays by exactly those chunks, so the mempool rejects
/// it. The fee rule is policy, not consensus: a block holding that transaction is valid.
/// A transaction paying for the chunks too is accepted by the mempool and mined from a
/// block template.
pub(crate) async fn opaque_payload_transaction_pays_for_its_payload_chunks_test() -> Result<()> {
    use zakura_chain::transaction::{zip317, UnminedTx};

    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 2).await?;
        let build = |chain: &PayloadChain, coin: &Coin, fee: Fee| {
            chain.transfer_on(
                &chain.net,
                &[Source::Coin(coin)],
                &[pay(&IronwoodKey::new(1), payload(1600, 1))],
                &Variant::OpaquePayloads,
                2,
                fee,
            )
        };

        // Two actions with 1,600-byte payloads add four logical actions each.
        let coin = chain.coin().await?;
        let probe = build(&chain, &coin, Fee::Standard)?;
        let chunks = u32::try_from(zip317::payload_chunks(&probe.tx))?;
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
        chain.mine_directly(&[&underpaying.tx]).await?;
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

/// One block holds three `(4, 2)` transactions, each with several actions, a `(4, 0)`
/// transaction, and a transparent one.
pub(crate) async fn block_mixes_opaque_payloads_base_and_transparent_transactions_test(
) -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 5).await?;
        let to = |seed| IronwoodKey::new(seed);

        let mut built = Vec::new();
        for (len, payments, actions) in [(1600, 3, 4), (1600, 3, 3), (1600, 4, 6)] {
            let coin = chain.coin().await?;
            let payments: Vec<_> = (1u8..=payments)
                .map(|fill| pay(&to(fill), payload(len, fill)))
                .collect();
            built.push(chain.transfer(
                &[Source::Coin(&coin)],
                &payments,
                &Variant::OpaquePayloads,
                actions,
            )?);
        }
        let coin = chain.coin().await?;
        built.push(chain.transfer(
            &[Source::Coin(&coin)],
            &[pay(&to(9), Vec::new())],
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

        let opaque_payloads_bytes: Vec<usize> = built
            .iter()
            .filter_map(CommonBuilt::opaque_payloads)
            .map(|payloads| payloads.payloads().map(<[u8]>::len).sum())
            .collect();
        let sizes: Vec<usize> = txs
            .iter()
            .map(|tx| tx.zcash_serialize_to_vec().map(|bytes| bytes.len()))
            .collect::<Result<_, _>>()?;
        tracing::info!(
            ?opaque_payloads_bytes,
            ?sizes,
            block_size = block.zcash_serialize_to_vec()?.len(),
            "the opaque payloads and sizes of the mixed block",
        );

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// The notes a `(4, 2)` transaction creates are spent later, one into another `(4, 2)`
/// transaction and one into a `(4, 0)` transaction.
pub(crate) async fn notes_with_opaque_payloads_are_spent_later_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 1).await?;
        let owner = IronwoodKey::new(1);
        let next_owner = IronwoodKey::new(2);

        let coin = chain.coin().await?;
        let shield = chain.transfer(
            &[Source::Coin(&coin)],
            &[
                Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, payload(1600, 1))
                },
                Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, payload(1600, 2))
                },
            ],
            &Variant::OpaquePayloads,
            2,
        )?;
        chain.mine(&[&shield.tx]).await?;
        let notes: Vec<OwnedNote> = owner.notes_in(&shield)?;
        assert_eq!(notes.len(), 2, "the owner receives both payments");

        let into_opaque_payloads = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&next_owner, payload(1600, 0xd2))],
            &Variant::OpaquePayloads,
            2,
        )?;
        let into_base = chain.transfer(
            &[Source::Note(&notes[1])],
            &[pay(&next_owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        chain
            .mine(&[&into_opaque_payloads.tx, &into_base.tx])
            .await?;
        for built in [&into_opaque_payloads, &into_base] {
            chain.assert_reads_back(built).await?;
        }
        assert_eq!(next_owner.notes_in(&into_opaque_payloads)?.len(), 1);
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
        let mut chain = PayloadChain::start(2, 1).await?;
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
/// best chain and serves every transaction, its opaque payloads included, unchanged.
///
/// The blocks are recent, so the node restores them from its backup of the blocks it has
/// not finalized yet; [`opaque_payloads_survive_a_restart_from_the_finalized_state_test`]
/// covers the permanent database.
pub(crate) async fn opaque_payloads_survive_a_restart_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 3).await?;
        let owner = IronwoodKey::new(1);

        let mut built = Vec::new();
        for (variant, lengths) in [
            (Variant::OpaquePayloads, vec![1600, 1600]),
            (Variant::OpaquePayloads, vec![1600, 1600]),
            (Variant::Base, vec![0]),
        ] {
            let coin = chain.coin().await?;
            let payments: Vec<_> = lengths
                .into_iter()
                .zip(1u8..)
                // Each note pays for a later spend of `PAYMENT` and its fee.
                .map(|(len, fill)| Payment {
                    value: 3 * PAYMENT,
                    ..pay(&owner, payload(len, fill))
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
            &[pay(&IronwoodKey::new(2), payload(1600, 2))],
            &Variant::OpaquePayloads,
            2,
        )?;
        chain.mine(&[&spend.tx]).await?;
        built.push(spend);

        let mut before = Vec::new();
        for built in &built {
            before.push(chain.node.verbose_tx(built.tx.hash()).await?);
        }
        let mut chain = chain.restart().await?;

        for (built, before) in built.iter().zip(before) {
            assert_eq!(chain.node.verbose_tx(built.tx.hash()).await?, before);
            chain.assert_reads_back(built).await?;
        }

        // The restarted node mines on: a (4, 2) transaction spends a note from before.
        let notes = owner.notes_in(&built[1])?;
        let after = chain.transfer(
            &[Source::Note(&notes[0])],
            &[pay(&IronwoodKey::new(3), payload(1600, 3))],
            &Variant::OpaquePayloads,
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
/// serves it from there with the bytes and opaque payloads Common built.
pub(crate) async fn opaque_payloads_survive_a_restart_from_the_finalized_state_test() -> Result<()>
{
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 1).await?;
        let coin = chain.coin().await?;
        let payments: Vec<_> = (1u8..=3)
            .map(|fill| pay(&IronwoodKey::new(fill), payload(1600, fill)))
            .collect();
        let built = chain.transfer(
            &[Source::Coin(&coin)],
            &payments,
            &Variant::OpaquePayloads,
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
        let chain = chain.restart().await?;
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
/// branch ID. Below NU9 again, the opaque payload variant itself is not active: opaque payloads
/// on a transaction that commits to the NU8 branch ID are rejected for that. A new
/// `(4, 2)` transaction spends a released coin once the new chain passes NU9.
pub(crate) async fn opaque_payload_transactions_across_a_reorg_below_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        // The coins mature at heights 101 to 105, before NU9 at 106.
        const NU9: u32 = 106;
        let mut chain = PayloadChain::start(NU9, 5).await?;
        chain.generate(NU9 - 1 - chain.tip).await?;
        assert_eq!(chain.next_height(), Height(NU9));
        let owner = IronwoodKey::new(1);
        let opaque_payloads = Variant::OpaquePayloads;

        // Block NU9 mines a (4, 2) and a (4, 0) transaction.
        let mut coins = Vec::new();
        for _ in 0..5 {
            coins.push(chain.coin().await?);
        }
        let mined_opaque_payloads = chain.transfer(
            &[Source::Coin(&coins[0])],
            &[pay(&owner, payload(1600, 1))],
            &opaque_payloads,
            2,
        )?;
        let mined_base = chain.transfer(
            &[Source::Coin(&coins[1])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        // An RPC submission can be retried after the rollback when NU9 becomes
        // active again. Keep these spends out of that queue so the final spend
        // tests whether the rollback released the coin.
        let first_nu9_block = chain
            .mine_directly(&[&mined_opaque_payloads.tx, &mined_base.tx])
            .await?;

        // A (4, 2) and a (4, 0) transaction wait in the mempool for the next block.
        let pending_opaque_payloads = chain.transfer(
            &[Source::Coin(&coins[2])],
            &[pay(&owner, payload(1600, 2))],
            &opaque_payloads,
            2,
        )?;
        let pending_base = chain.transfer(
            &[Source::Coin(&coins[3])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let pending_txs = [&pending_opaque_payloads, &pending_base];
        for pending in pending_txs {
            chain.node.rpc.send_raw_transaction(&pending.tx).await?;
        }
        let mut expected = pending_txs.map(|pending| pending.tx.hash().to_string());
        let mut pool = mempool(&chain.node).await?;
        expected.sort_unstable();
        pool.sort_unstable();
        assert_eq!(pool, expected);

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
            Value::from(chain.tip)
        );

        // The mempool resets at the new tip and verifies the two pending transactions
        // again. Every transaction built for NU9 commits to its branch ID, so none of them
        // is valid in the next block: both are rejected, variant 0 and the opaque payload variant
        // alike, and the rolled-back ones do not return.
        chain.node.expect_log(
            SETTLE_TIMEOUT,
            &format!(
                r"resetting mempool.*tip_height=.*Height\({}\).*requeued_transactions=2",
                chain.tip
            ),
        )?;
        for pending in pending_txs {
            let message = settled_rejection(&chain.node, &pending.tx).await?;
            assert!(
                message.contains("incorrect consensus branch id"),
                "{}: {message}",
                pending.tx.hash(),
            );
        }
        let pool = mempool(&chain.node).await?;
        assert!(pool.is_empty(), "{pool:?}");
        let template = chain.node.template().await?;
        assert!(
            template.transactions().is_empty(),
            "the last NU8 template must drop pending NU9 transactions"
        );

        // A new (4, 2) transaction from a wallet that expects NU9 in the next block is
        // rejected the same way.
        let fresh = chain.transfer_on(
            &nu9_regtest(chain.next_height().0),
            &[Source::Coin(&coins[4])],
            &[pay(&owner, payload(1600, 5))],
            &opaque_payloads,
            2,
            Fee::Standard,
        )?;
        let message = chain.node.send_rejected(&fresh.tx).await?;
        assert!(
            message.contains("incorrect consensus branch id"),
            "{message}"
        );
        assert!(mempool(&chain.node).await?.is_empty());

        // A transaction with the correct NU8 branch ID must still be rejected
        // for carrying opaque payloads below NU9.
        let base_below_nu9 = chain.transfer(
            &[Source::Coin(&coins[4])],
            &[pay(&owner, Vec::new())],
            &Variant::Base,
            2,
        )?;
        let inactive = with_opaque_payloads_of(&base_below_nu9.tx, &pending_opaque_payloads.tx)?;
        let message = chain.node.send_rejected(&inactive).await?;
        assert!(
            message.contains("Ironwood with opaque payloads"),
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
        for rolled_back in [&mined_opaque_payloads, &mined_base] {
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
            &[pay(&owner, payload(1600, 3))],
            &opaque_payloads,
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

/// A miner can attach a fixed-size payload before signing an ordinary recoverable reward.
pub(crate) async fn coinbase_with_opaque_payloads_is_mined_after_nu9_test() -> Result<()> {
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let net = nu9_regtest(2);
        let config = node_config(&net)?.with(MinerAddressType::Unified);
        let node = Node::start(testdir()?, config).await?;
        // Height 1 pays a ZIP 271 lockbox disbursement, so its coinbase is v6.
        node.rpc.mine_proposed_block(&net).await?;

        let template = node.template().await?;
        let block = template_block_with_coinbase(&template, &net, |coinbase| {
            *coinbase = wallet::coinbase_with_payload(&net, coinbase)?;
            Ok(())
        })?;
        assert_eq!(block.coinbase_height(), Some(Height(2)));
        assert_eq!(
            node.rpc.propose(&block).await?,
            BlockProposalResponse::Valid
        );
        assert_eq!(
            node.rpc.submit_block_response(&block).await?,
            SubmitBlockResponse::Accepted
        );
        let json = node.verbose_tx(block.transactions[0].hash()).await?;
        assert_eq!(value_pool_variant(&json, IRONWOOD)?, 2);
        assert_eq!(
            json["ironwood"]["actions"][0]["opaquePayload"],
            "d1".repeat(1600)
        );

        node.stop()?;
        Ok(())
    })
    .await?
}

/// Rescan every mined Ironwood transaction, with no sender hints or cached witnesses.
#[cfg(feature = "regtest-mlkem")]
async fn rescan(
    chain: &PayloadChain,
    wallet: &super::wallet::LocalWallet,
) -> Result<(IronwoodTree, Vec<OwnedNote>)> {
    let mut tree = IronwoodTree::default();
    let mut notes = Vec::new();
    for height in 1..=chain.tip {
        let block = chain.node.block(i32::try_from(height)?).await?;
        tree.add_block(&block)?;
        for tx in &block.transactions {
            if tx.ironwood_actions().next().is_none() {
                continue;
            }
            let bytes = tx.zcash_serialize_to_vec()?;
            for (note, memo) in wallet.scan(&bytes)? {
                assert_eq!(&memo[..16], b"localnet payment");
                notes.push(note);
            }
            for nf in tx.ironwood_nullifiers() {
                notes.retain(|n| n.nullifier_bytes() != <[u8; 32]>::from(*nf));
            }
        }
    }
    Ok((tree, notes))
}

#[cfg(feature = "regtest-mlkem")]
pub(crate) async fn hybrid_payment_test() -> Result<()> {
    use super::wallet::LocalWallet;
    use orchard::keys::Scope;
    let _init_guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let mut chain = PayloadChain::start(2, 1).await?;
        let coin = chain.coin().await?;
        let alice = LocalWallet::restore(&[11; 32]);
        let bob = LocalWallet::restore(&[22; 32]);
        let paid = chain.transfer(
            &[Source::Coin(&coin)],
            &[bob.payment(100_000_000, Scope::External)],
            &Variant::Hybrid {
                sender: alice.outgoing(),
                change: None,
            },
            2,
        )?;
        chain.mine(&[&paid.tx]).await?;
        chain.assert_reads_back(&paid).await?;
        let mined = chain.node.block(i32::try_from(chain.tip)?).await?;
        let raw = mined
            .transactions
            .iter()
            .find(|tx| tx.hash() == paid.tx.hash())
            .unwrap()
            .zcash_serialize_to_vec()?;
        let decoded = zcash_primitives::transaction::Transaction::read(
            &raw[..],
            zcash_protocol::consensus::BranchId::Nu9,
        )?;
        let bundle = decoded.ironwood_bundle().unwrap();
        let recovered: Vec<_> = bundle
            .actions()
            .iter()
            .zip(bundle.opaque_payloads().unwrap().payloads())
            .filter_map(|(action, payload)| {
                orchard::regtest_mlkem::recover(&alice.outgoing(), action, payload)
            })
            .collect();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].0.value().inner(), 100_000_000);
        assert_eq!(recovered[0].1, bob.payment(0, Scope::External).to);
        assert_eq!(&recovered[0].2[..16], b"localnet payment");
        let (_, received) = rescan(&chain, &bob).await?;
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].value(), 100_000_000);
        let nf = received[0].nullifier_bytes();
        drop(received);
        drop(bob);
        drop(paid);
        chain = chain.restart().await?;
        let restored = LocalWallet::restore(&[22; 32]);
        let (tree, notes) = rescan(&chain, &restored).await?;
        assert_eq!(notes.len(), 1);
        assert_eq!(notes[0].nullifier_bytes(), nf);
        chain.tree = tree;
        let spent = chain.transfer(
            &[Source::Note(&notes[0])],
            &[alice.payment(50_000_000, Scope::External)],
            &Variant::Hybrid {
                sender: restored.outgoing(),
                change: Some(restored.payment(0, Scope::Internal)),
            },
            2,
        )?;
        chain.mine(&[&spent.tx]).await?;
        chain.assert_reads_back(&spent).await?;
        let tip = chain.node.block(i32::try_from(chain.tip)?).await?;
        assert!(tip
            .transactions
            .iter()
            .flat_map(|tx| tx.ironwood_nullifiers())
            .any(|n| <[u8; 32]>::from(*n) == nf));
        let (_, refund) = rescan(&chain, &alice).await?;
        assert_eq!(refund.len(), 1);
        assert_eq!(refund[0].value(), 50_000_000);
        let (_, change) = rescan(&chain, &restored).await?;
        assert_eq!(change.len(), 1);
        assert_eq!(change[0].value(), 50_000_000 - 10 * 5_000);
        chain.node.stop()?;
        Ok(())
    })
    .await?
}

/// Keep a disposable local chain alive for the desktop acceptance run.
/// The optional input is a decoded public receiver, never seed material.
#[cfg(feature = "regtest-mlkem")]
pub(crate) async fn desktop_chain() -> Result<()> {
    use super::wallet::LocalWallet;
    let _init_guard = zakura_test::init();
    let faucet = LocalWallet::restore(&[11; 32]);
    let mut payment = faucet.payment(200_000_000, orchard::keys::Scope::External);
    if let Some(path) = std::env::var_os("IRONWOOD_RECEIVER_FILE") {
        let raw = std::fs::read(path)?;
        let receiver = orchard::regtest_mlkem::Receiver::hybrid(&raw)
            .ok_or_else(|| eyre!("expected a decoded regtest receiver"))?;
        payment.to = receiver.address();
        payment.payload = raw;
    }
    let mut chain = PayloadChain::with_rpc(2, 1, Some(48239)).await?;
    let coin = chain.coin().await?;
    let tx = chain.transfer(
        &[Source::Coin(&coin)],
        &[payment],
        &Variant::Hybrid {
            sender: faucet.outgoing(),
            change: None,
        },
        2,
    )?;
    chain.mine(&[&tx.tx]).await?;
    chain.assert_reads_back(&tx).await?;
    eprintln!("Regtest ready on 127.0.0.1:48239");
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(900) {
        tokio::time::sleep(Duration::from_secs(1)).await;
        if !mempool(&chain.node).await?.is_empty() {
            chain.generate(1).await?;
        }
        if chain.tip >= 103 {
            tokio::time::sleep(Duration::from_secs(15)).await;
            break;
        }
    }
    chain.node.stop()?;
    Ok(())
}

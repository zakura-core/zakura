//! Regtest coverage of post-quantum (PQ) inputs that share one authorization, across the
//! NU9 activation and a reorganisation that crosses it.

use std::{convert::Infallible, sync::Arc, time::Duration};

use eyre::{eyre, Result};
use zcash_primitives::transaction::{
    builder::{BuildConfig, Builder, BundlePadding},
    fees::zip317::FeeRule,
};
use zcash_protocol::value::Zatoshis;
use zcash_transparent::{
    builder::TransparentSigningSet,
    bundle::OutPoint as CommonOutPoint,
    pq::{bonsai, output as pq_output, single_key, ParameterSet},
};

use zakura_chain::{
    block::{self, merkle, Block, ChainHistoryBlockTxAuthCommitmentHash, Height},
    parameters::{Network, NetworkUpgrade},
    serialization::{BytesInDisplayOrder, ZcashDeserializeInto, ZcashSerialize},
    transaction::{v7::V7Fields, Transaction},
    transparent::{PqLock, PqOutput, PqParameters},
};
use zakura_rpc::{
    client::{BlockProposalResponse, BlockTemplateTimeSource},
    proposal_block_from_template,
};

use super::{super::regtest::MiningRpcMethods, wallet::NoSaplingProver};
use super::{
    output, push_script, regtest_activating, signed, v7_transfer, with_unlock_script, TestKey,
    V7Chain, ValueDeltas, SIGHASH_ALL, TEST_TIMEOUT,
};

/// The height at which [`shared_pq_authorization_across_nu9`] activates NU9.
const NU9: u32 = 106;

/// How the mempool words a rejection it stored for the current tip, rather than one it
/// has just verified.
const STORED_REJECTION: &str = "until the next chain tip block";

/// The value of each PQ coin the test spends.
const COIN_VALUE: u64 = 20_000;

/// The number of inputs in each large shared spend.
const LARGE_SPEND_INPUTS: usize = 513;

/// The PQ coins the funding transaction creates: three for the small shared spend and
/// two sets of 513 for the large ones.
const COINS: usize = 3 + 2 * LARGE_SPEND_INPUTS;

/// The fee of the funding transaction, above the ZIP 317 fee of its PQ outputs.
const FUNDING_FEE: u64 = 7_000_000;

/// The Regtest chain of the test: NU8 from height 1 and NU9 at [`NU9`].
fn nu9_regtest() -> Network {
    regtest_activating(1, Some(NU9))
}

fn v7_fields_mut(tx: &mut Transaction) -> &mut V7Fields {
    let Transaction::V7 { v7_fields, .. } = tx else {
        unreachable!("the test builds v7 transactions")
    };
    v7_fields
}

/// The PQ key whose single-key script locks every PQ coin of the test.
struct PqKey {
    key: bonsai::SigningKey,
    commitment: [u8; 32],
}

impl PqKey {
    fn new() -> Result<Self> {
        let key = bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[7; bonsai::SEED_BYTES]);
        let body = single_key::body(ParameterSet::Bonsai, &key.public_key())
            .map_err(|e| eyre!("the single-key script: {e:?}"))?;
        let commitment = *pq_output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
            .map_err(|e| eyre!("committing to the single-key script: {e:?}"))?
            .commitment();
        Ok(Self { key, commitment })
    }

    fn coin(&self) -> Result<PqOutput> {
        Ok(PqOutput {
            value: COIN_VALUE.try_into()?,
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment: self.commitment,
            },
        })
    }

    /// Builds with the common library's builder a transaction for `height` whose inputs
    /// spend the funding transaction's PQ coins `coins` and share one authorization,
    /// paying the rest less the builder's ZIP 317 fee to one PQ output, and signs it once.
    fn shared_spend(
        &self,
        net: &Network,
        height: Height,
        funding: &Transaction,
        coins: std::ops::Range<usize>,
    ) -> Result<Transaction> {
        let fee_rule = FeeRule::standard();
        let total = COIN_VALUE * u64::try_from(coins.len())?;
        let builder = |paid: u64| -> Result<Builder<Network, ()>> {
            let mut builder = Builder::new(
                net.clone(),
                height.0.into(),
                BuildConfig::Standard {
                    sapling_anchor: None,
                    orchard_anchor: None,
                    ironwood_anchor: None,
                    orchard_padding: BundlePadding::DEFAULT,
                    ironwood_padding: BundlePadding::DEFAULT,
                },
            );
            let coin = zcash_primitives::transaction::v7::PqTxOut::new(
                Zatoshis::const_from_u64(COIN_VALUE),
                ParameterSet::Bonsai,
                self.commitment,
            );
            for index in coins.clone() {
                let index = u32::try_from(funding.outputs().len() + index)?;
                builder
                    .add_transparent_pq_input_external::<Infallible>(
                        &self.key.public_key(),
                        CommonOutPoint::new(funding.hash().0, index),
                        coin,
                    )
                    .map_err(|e| eyre!("adding a PQ input: {e:?}"))?;
            }
            builder
                .share_pq_authorization()
                .map_err(|e| eyre!("sharing the authorization: {e:?}"))?;
            builder
                .add_transparent_pq_output::<Infallible>(
                    ParameterSet::Bonsai,
                    &self.commitment,
                    Zatoshis::from_u64(paid).map_err(|e| eyre!("{e:?}"))?,
                )
                .map_err(|e| eyre!("adding the PQ output: {e:?}"))?;
            Ok(builder)
        };
        let fee = builder(0)?
            .get_fee(&fee_rule)
            .map_err(|e| eyre!("the fee: {e:?}"))?
            .into_u64();
        let mut unsigned = builder(total - fee)?
            .build_for_pq_signing(
                &TransparentSigningSet::new(),
                &[],
                &[],
                rand_10::rng(),
                &NoSaplingProver,
                &NoSaplingProver,
                &fee_rule,
            )
            .map_err(|e| eyre!("building the shared spend: {e:?}"))?;
        let requests = unsigned.pq_signing_requests().to_vec();
        assert_eq!(requests.len(), 1, "a shared spend is signed once");
        let signatures = requests
            .iter()
            .map(|request| {
                self.key
                    .sign(request.digest(), request.signing_context())
                    .map(|signature| (request.id(), signature))
                    .map_err(|e| eyre!("signing: {e:?}"))
            })
            .collect::<Result<Vec<_>>>()?;
        unsigned
            .apply_pq_signatures(signatures)
            .map_err(|e| eyre!("applying the signature: {e:?}"))?;
        let built = unsigned
            .finish()
            .map_err(|e| eyre!("finishing the shared spend: {e:?}"))?;
        let mut bytes = Vec::new();
        built.transaction().write(&mut bytes)?;
        Ok(bytes.zcash_deserialize_into()?)
    }
}

/// `tx` under the NU8 branch, which no longer matches its signature.
fn under_nu8(mut tx: Transaction) -> Transaction {
    let Transaction::V7 {
        network_upgrade, ..
    } = &mut tx
    else {
        unreachable!("the test builds v7 transactions")
    };
    *network_upgrade = NetworkUpgrade::Nu8;
    tx
}

impl V7Chain {
    /// Proposes the next block from a template with `tx` added, and returns the reason it
    /// is rejected.
    async fn proposal_rejection(&self, tx: &Transaction) -> Result<String> {
        let template = self.node.template().await?;
        let mut block: Block =
            proposal_block_from_template(&template, BlockTemplateTimeSource::default(), &self.net)?;
        block.transactions.push(Arc::new(tx.clone()));
        let merkle_root: merkle::Root = block.transactions.iter().collect();
        let commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &template.default_roots().chain_history_root(),
            &block.auth_data_root(),
        );
        let header = Arc::make_mut(&mut block.header);
        header.merkle_root = merkle_root;
        header.commitment_bytes = commitment.bytes_in_serialized_order().into();
        match self.node.rpc.propose(&block).await? {
            BlockProposalResponse::Rejected(reason) => Ok(reason),
            response => Err(eyre!("the proposal is accepted: {response:?}")),
        }
    }

    /// Calls `method` with the block hash `hash`.
    async fn call_with_block(&self, method: &str, hash: block::Hash) -> Result<()> {
        self.node
            .call(method, format!(r#"["{hash}"]"#))
            .await
            .map(|_| ())
    }
}

/// Shared authorization on Regtest across NU9:
///
/// - Before NU9, a shared spend is rejected by the mempool and in a block proposal, under
///   the NU8 branch as shared authorization before NU9 and under the NU9 branch as the
///   wrong branch.
/// - At NU9 the mempool admits it and a block mines it, and the verbose transaction RPC
///   shows every PQ input as shared.
/// - A 513-input shared spend waiting in the mempool is dropped when invalidating the
///   block before NU9 takes the chain back below the activation height: the mempool
///   verifies it again there and rejects it as the wrong branch, and neither the mempool
///   nor a block template offers it. The shared spend mined at NU9 is refused too.
/// - Reconsidering the block restores the chain. The dropped spend is admitted again and
///   mined with another 513-input shared spend, two in one block.
/// - Records that mix sighash variants fail to decode.
pub(crate) async fn shared_pq_authorization_across_nu9() -> Result<()> {
    let _guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let key = TestKey::new();
        let pq = PqKey::new()?;
        let net = nu9_regtest();
        let mut chain = V7Chain::start(net.clone(), &key).await?;
        chain.generate(101).await?;

        // Fund every PQ coin from a mature coinbase output.
        let coin = key.coin_in(&chain.node.block(2).await?.transactions[0])?;
        let change = coin
            .value()
            .checked_sub(COIN_VALUE * u64::try_from(COINS)? + FUNDING_FEE)
            .ok_or_else(|| eyre!("the coinbase output pays for the PQ coins"))?;
        let coins = [coin];
        let mut funding = v7_transfer(
            &coins,
            vec![output(change, key.address().script())?],
            ValueDeltas {
                transparent: signed(FUNDING_FEE).try_into()?,
                fee: (-signed(FUNDING_FEE)).try_into()?,
                ..ValueDeltas::default()
            },
        );
        v7_fields_mut(&mut funding).pq_outputs = vec![pq.coin()?; COINS];
        let signature = key.sign_v7(&funding, &coins, 0, SIGHASH_ALL);
        let funding = with_unlock_script(funding, 0, push_script(&[&signature, &key.pubkey()]));
        chain.mine(&[&funding]).await?;

        let small = pq.shared_spend(&net, Height(NU9), &funding, 0..3)?;
        let large = [
            pq.shared_spend(&net, Height(NU9 + 1), &funding, 3..3 + LARGE_SPEND_INPUTS)?,
            pq.shared_spend(
                &net,
                Height(NU9 + 1),
                &funding,
                3 + LARGE_SPEND_INPUTS..COINS,
            )?,
        ];
        let not_active = "MUST NOT share one authorization before NU9";
        let wrong_branch = "incorrect consensus branch id";

        // Before NU9.
        assert!(chain.next_height() < Height(NU9));
        // Proposals report the error's name, the mempool its message.
        for (tx, reason, error) in [
            (
                under_nu8(small.clone()),
                not_active,
                "v7sharedpqauthorizationnotactive",
            ),
            (
                small.clone(),
                wrong_branch,
                "wrongtransactionconsensusbranchid",
            ),
        ] {
            let rejection = chain.node.send_rejected(&tx).await?;
            assert!(rejection.contains(reason), "mempool: {rejection}");
            // A fresh verification does not word its rejection as a stored one.
            assert!(
                !rejection.contains(STORED_REJECTION),
                "mempool: {rejection}"
            );
            let rejection = chain.proposal_rejection(&tx).await?;
            assert!(rejection.contains(error), "proposal: {rejection}");
        }

        // At NU9.
        chain.generate(NU9 - 1 - chain.tip).await?;
        assert_eq!(chain.next_height(), Height(NU9));
        chain.mine(&[&small]).await?;
        let verbose = chain.node.verbose_tx(small.hash()).await?;
        let variants: Vec<_> = verbose["pqvin"]
            .as_array()
            .ok_or_else(|| eyre!("the spend lists its PQ inputs: {verbose}"))?
            .iter()
            .map(|input| input["sighashVariant"].clone())
            .collect();
        assert_eq!(variants, vec![serde_json::json!("shared"); 3]);

        // A shared spend waiting in the mempool when the chain rolls back below NU9.
        let waiting = &large[0];
        chain.node.rpc.send_raw_transaction(waiting).await?;
        chain.node.wait_for_mempool(waiting.hash()).await?;
        let before_nu9 = chain.node.block(i32::try_from(NU9 - 1)?).await?.hash();
        chain.call_with_block("invalidateblock", before_nu9).await?;

        // The rollback resets the mempool, which verifies the waiting spend again for the
        // block before NU9. Until the mempool sees the new tip, resubmitting the spend finds
        // it still held, and until the new verification ends, finds it queued. Afterwards
        // the mempool answers with the rejection it stored, not a fresh verification.
        let rejection = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let rejection = chain.node.send_rejected(waiting).await?;
                if !rejection.contains("already queued")
                    && !rejection.contains("already exists in mempool")
                {
                    return Ok::<_, eyre::Report>(rejection);
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await??;
        assert!(
            rejection.contains(STORED_REJECTION) && rejection.contains(wrong_branch),
            "the rollback drops the waiting spend: {rejection}"
        );
        let mempool = chain.node.call("getrawmempool", "[]".to_owned()).await?;
        assert_eq!(mempool, serde_json::json!([]), "the mempool is empty");
        let template = chain.node.template().await?;
        assert!(
            template
                .transactions()
                .iter()
                .all(|tx| tx.hash() != waiting.hash()),
            "the template does not offer the dropped spend"
        );
        // The shared spend mined in the disconnected NU9 block is refused as well.
        let rejection = chain.node.send_rejected(&small).await?;
        assert!(
            rejection.contains(wrong_branch),
            "after the rollback: {rejection}"
        );

        // Reconsidering the block restores the chain through the NU9 block that mined
        // the first shared spend.
        chain.call_with_block("reconsiderblock", before_nu9).await?;
        let small_hash = small.hash();
        chain
            .node
            .wait_until(|node| async move {
                Ok(node
                    .block(i32::try_from(NU9)?)
                    .await?
                    .transactions
                    .iter()
                    .any(|tx| tx.hash() == small_hash))
            })
            .await?;

        // Back at NU9, the dropped spend is admitted again and mined beside another
        // 513-input shared spend.
        assert_eq!(chain.next_height(), Height(NU9 + 1));
        let (block, _) = chain.mine(&[&large[0], &large[1]]).await?;
        assert_eq!(block.transactions.len(), 3);

        // Mixed variants: the last record `01 01 00` becomes `01 00 00`.
        let mut bytes = large[0].zcash_serialize_to_vec()?;
        let last = bytes
            .windows(3)
            .rposition(|record| record == [0x01, 0x01, 0x00])
            .ok_or_else(|| eyre!("a later shared record"))?;
        bytes[last + 1] = 0x00;
        let rejection = chain.node.send_rejected_bytes(&bytes).await?;
        assert!(rejection.contains("same sighash variant"), "{rejection}");

        chain.node.stop()?;
        Ok(())
    })
    .await?
}

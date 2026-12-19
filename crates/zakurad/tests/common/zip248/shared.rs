//! Regtest coverage of post-quantum (PQ) inputs that share one authorization, across the
//! NU9 activation and a reorganisation that crosses it.

use std::{convert::Infallible, sync::Arc, time::Duration};

use eyre::{eyre, Result};
use pczt::v3::Pczt;
use secrecy::SecretVec;
use zakura_pq_keys::{PqKeyBatch, PqKeyIndex, PqProfile, PqThresholdPolicy, SeedPqSigner};
use zcash_client_backend::pq_transparent::{
    payment::{
        propose_sharing_on_branch, Destination, PaymentAmount, PqAuthorization, SelectedCoin,
        SharingSupport,
    },
    threshold::{combine_and_extract, sign_threshold_inputs, ThresholdAddress},
};
use zcash_primitives::transaction::{
    fees::zip317::FeeRule, pq::pczt::KeyOrigin, Transaction as WalletTransaction,
};
use zcash_protocol::consensus::{BranchId, NetworkType};
use zcash_transparent::{
    address::TransparentAddress,
    bundle::OutPoint as CommonOutPoint,
    pq::{bonsai, single_key, ParameterSet},
};
use zip32::AccountId;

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

use super::super::regtest::MiningRpcMethods;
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

/// The wallet reads the mined transaction once for all three spends. PQ output
/// indices follow the legacy outputs in the node's transparent output set.
struct Funding {
    transaction: WalletTransaction,
    txid: [u8; 32],
    first_pq_index: usize,
}

impl Funding {
    fn from_mined(tx: &Transaction) -> Result<Self> {
        let transaction =
            WalletTransaction::read(&tx.zcash_serialize_to_vec()?[..], BranchId::Nu8)?;
        Ok(Self {
            transaction,
            txid: tx.hash().0,
            first_pq_index: tx.outputs().len(),
        })
    }
}

/// The signing material for one wallet address. Each threshold cosigner keeps its
/// own copy of the accepted policy.
enum Wallet {
    Single(bonsai::SigningKey),
    Threshold {
        address: Box<ThresholdAddress>,
        cosigners: Vec<(SecretVec<u8>, PqThresholdPolicy)>,
    },
}

impl Wallet {
    fn two_of_three(net: &Network) -> Self {
        let target = NU9.into();
        let seeds = [1, 2, 3].map(|byte| SecretVec::new(vec![byte; 32]));
        let batches: Vec<_> = seeds
            .iter()
            .map(|seed| {
                let mut signer = SeedPqSigner::new(seed, net, target).unwrap();
                PqKeyBatch::export(
                    &mut signer,
                    AccountId::ZERO,
                    PqProfile::Regular,
                    PqKeyIndex::ZERO,
                    1,
                )
                .unwrap()
            })
            .collect();
        let cosigners: Vec<_> = seeds
            .into_iter()
            .take(2)
            .enumerate()
            .map(|(own, seed)| {
                let mut signer = SeedPqSigner::new(&seed, net, target).unwrap();
                let policy =
                    PqThresholdPolicy::accept(2, batches.clone(), own, &mut signer).unwrap();
                (seed, policy)
            })
            .collect();
        let address = ThresholdAddress::derive(
            NetworkType::Regtest,
            cosigners[0].1.keys(),
            PqKeyIndex::ZERO,
        )
        .unwrap();
        Self::Threshold {
            address: Box::new(address),
            cosigners,
        }
    }

    fn coin(&self) -> Result<PqOutput> {
        let commitment = match self {
            Self::Single(key) => {
                single_key::commitment(ParameterSet::Bonsai, &key.public_key()).unwrap()
            }
            Self::Threshold { address, .. } => address.commitment(),
        };
        Ok(PqOutput {
            value: COIN_VALUE.try_into()?,
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment,
            },
        })
    }

    /// Quote the sweep in the wallet, authenticate the coins against the mined
    /// transaction, and combine independent replies with the original proposal.
    fn shared_spend(
        &self,
        net: &Network,
        height: Height,
        funding: &Funding,
        coins: std::ops::Range<usize>,
    ) -> Result<(Transaction, i64)> {
        let target = height.0.into();
        let outputs = funding.transaction.pq_parts().unwrap().outputs();
        let mut inputs = Vec::with_capacity(coins.len());
        for index in coins {
            let outpoint =
                CommonOutPoint::new(funding.txid, u32::try_from(funding.first_pq_index + index)?);
            let coin = outputs[index];
            inputs.push(match self {
                Self::Single(key) => SelectedCoin::PqTransparent {
                    outpoint,
                    coin,
                    public_key: key.public_key().as_slice().try_into()?,
                    origin: KeyOrigin::new([1; 32], 333, vec![1, 0, 0, 0], 1, 0),
                },
                Self::Threshold { address, .. } => SelectedCoin::PqThreshold {
                    outpoint,
                    value: coin.value(),
                    address: address.as_ref().clone(),
                },
            });
        }
        let quote = propose_sharing_on_branch(
            net,
            target,
            BranchId::Nu9.into(),
            &inputs,
            &Destination::Legacy {
                network: NetworkType::Regtest,
                address: TransparentAddress::PublicKeyHash([3; 20]),
            },
            PaymentAmount::Max,
            None,
            &FeeRule::standard(),
            SharingSupport::SingleKeyAndThreshold,
        )
        .map_err(|e| eyre!("quoting the wallet payment: {e:?}"))?;
        assert_eq!(quote.authorization, PqAuthorization::Shared);
        let funding_txs = std::slice::from_ref(&funding.transaction);
        let proposal = quote.pczt.serialize();
        let mut replies = Vec::new();
        match self {
            Self::Single(key) => {
                let mut signed = Pczt::parse(&proposal, net, target).unwrap();
                signed.verify_spent_coins(funding_txs).unwrap();
                let mut requests = Vec::new();
                signed
                    .sign_bonsai(|request| {
                        requests.push(request.pq_input());
                        Ok::<_, Infallible>(Some(
                            key.sign(request.digest(), request.signing_context())
                                .unwrap(),
                        ))
                    })
                    .unwrap();
                assert_eq!(requests, [0]);
                replies.push(signed);
            }
            Self::Threshold { cosigners, .. } => {
                for (seed, policy) in cosigners {
                    let mut signed = Pczt::parse(&proposal, net, target).unwrap();
                    let added = sign_threshold_inputs(
                        net,
                        target,
                        seed,
                        policy,
                        &mut signed,
                        funding_txs,
                        |_| true,
                        |_| true,
                    )
                    .unwrap();
                    assert_eq!(added, 1, "each cosigner signs only the first input");
                    replies.push(signed);
                }
            }
        }
        let tx = combine_and_extract(quote.pczt, replies, funding_txs).unwrap();
        let mut bytes = Vec::new();
        tx.write(&mut bytes)?;
        let decoded: Transaction = bytes.as_slice().zcash_deserialize_into()?;
        assert_eq!(
            decoded.zcash_serialize_to_vec()?,
            bytes,
            "the node submits the exact wallet bytes"
        );
        Ok((decoded, signed(quote.fee.into_u64())))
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
        let net = nu9_regtest();
        let pq = Wallet::Single(bonsai::SigningKey::from_seed(
            bonsai::KeyMode::Regular,
            &[7; bonsai::SEED_BYTES],
        ));
        let threshold = Wallet::two_of_three(&net);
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
        let mut outputs = vec![pq.coin()?; COINS];
        outputs[3..3 + LARGE_SPEND_INPUTS].fill(threshold.coin()?);
        v7_fields_mut(&mut funding).pq_outputs = outputs;
        let signature = key.sign_v7(&funding, &coins, 0, SIGHASH_ALL);
        let funding = with_unlock_script(funding, 0, push_script(&[&signature, &key.pubkey()]));
        chain.mine(&[&funding]).await?;
        let funding = Funding::from_mined(&funding)?;

        let (small, small_fee) = pq.shared_spend(&net, Height(NU9), &funding, 0..3)?;
        let (waiting, threshold_fee) =
            threshold.shared_spend(&net, Height(NU9 + 1), &funding, 3..3 + LARGE_SPEND_INPUTS)?;
        let (large, single_fee) = pq.shared_spend(
            &net,
            Height(NU9 + 1),
            &funding,
            3 + LARGE_SPEND_INPUTS..COINS,
        )?;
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
        let (_, fees) = chain.mine(&[&small]).await?;
        assert_eq!(fees, small_fee, "the node agrees with the wallet quote");
        let verbose = chain.node.verbose_tx(small.hash()).await?;
        let variants: Vec<_> = verbose["pqvin"]
            .as_array()
            .ok_or_else(|| eyre!("the spend lists its PQ inputs: {verbose}"))?
            .iter()
            .map(|input| input["sighashVariant"].clone())
            .collect();
        assert_eq!(variants, vec![serde_json::json!("shared"); 3]);

        // A shared spend waiting in the mempool when the chain rolls back below NU9.
        chain.node.rpc.send_raw_transaction(&waiting).await?;
        chain.node.wait_for_mempool(waiting.hash()).await?;
        let before_nu9 = chain.node.block(i32::try_from(NU9 - 1)?).await?.hash();
        chain.call_with_block("invalidateblock", before_nu9).await?;

        // The rollback resets the mempool, which verifies the waiting spend again for the
        // block before NU9. Until the mempool sees the new tip, resubmitting the spend finds
        // it still held, and until the new verification ends, finds it queued. Afterwards
        // the mempool answers with the rejection it stored, not a fresh verification.
        let rejection = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let rejection = chain.node.send_rejected(&waiting).await?;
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
        let (block, fees) = chain.mine(&[&waiting, &large]).await?;
        assert_eq!(
            fees,
            threshold_fee + single_fee,
            "the block pays both wallet quotes"
        );
        assert_eq!(block.transactions.len(), 3);

        // Mixed variants: the last record `01 01 00` becomes `01 00 00`.
        let mut bytes = waiting.zcash_serialize_to_vec()?;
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

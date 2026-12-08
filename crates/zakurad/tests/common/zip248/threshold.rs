//! Fund, authorize, relay, and mine multi-input PQ payments on Regtest.

use std::collections::BTreeSet;

use eyre::{eyre, Result};
use serde_json::json;
use zakura_chain::{
    parameters::NetworkKind,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::{v7::V7Fields, HashType},
    transparent::{PqAddress, PqInput, PqLock, PqOutput, PqParameters, Script},
};
use zakurad::components::mempool::config::Implementation;
use zcash_protocol::consensus::NetworkType;
use zcash_script::{
    pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD},
    script::Code,
};
use zcash_transparent::pq::{bonsai, output as pq_output, ParameterSet};

use super::{
    free_udp_addr, nu8_regtest, output, push_script, signed, v2_node, v7_transfer,
    with_unlock_script, Coin, MiningRpcMethods, Node, NodeSecretKey, OutPoint, P2pStack, TestKey,
    Transaction, ValueDeltas, ZakuradTestDirExt, SIGHASH_ALL, TEST_TIMEOUT,
};

const COIN_VALUE: u64 = 2_000_000;
const SPEND_FEE: u64 = 1_400_000;
const DEFAULT_LIMIT: usize = 400_000;
// Three inputs share about 375 KB of padding, with each push below the argument limit.
const PADDING_ITEMS: usize = 18;
const OLD_LIMIT: usize = 250_000;

/// Pushes a key, signature, empty slot, byte string, or script with its shortest length prefix.
fn push(bytes: &mut Vec<u8>, item: &[u8]) {
    match item.len() {
        n @ 0..=75 => bytes.push(u8::try_from(n).unwrap()),
        n @ 76..=255 => bytes.extend([0x4c, u8::try_from(n).unwrap()]),
        n => {
            bytes.push(0x4d);
            bytes.extend(u16::try_from(n).unwrap().to_le_bytes());
        }
    }
    bytes.extend(item);
}

fn fields(tx: &mut Transaction) -> &mut V7Fields {
    let Transaction::V7 { v7_fields, .. } = tx else {
        unreachable!("fixture builds v7 transactions")
    };
    v7_fields
}

fn fee_deltas(fee: u64) -> Result<ValueDeltas> {
    Ok(ValueDeltas {
        transparent: signed(fee).try_into()?,
        fee: (-signed(fee)).try_into()?,
        ..ValueDeltas::default()
    })
}

/// A group spends one confirmed output per threshold in one transaction.
struct Group {
    thresholds: Vec<(usize, usize)>,
    pad_to_limit: bool,
}

impl Group {
    fn bodies(&self, pubkeys: &[Vec<u8>]) -> Vec<Code> {
        self.thresholds
            .iter()
            .map(|&(required, total)| {
                let mut body = Vec::new();
                if self.pad_to_limit {
                    body.extend([0x75; PADDING_ITEMS]); // OP_DROP for each size-adjusting argument.
                }
                for (i, key) in pubkeys[..total].iter().enumerate() {
                    push(&mut body, key);
                    body.push(if i == 0 {
                        OP_CHECKPQSIG
                    } else {
                        OP_CHECKPQSIGADD
                    });
                }
                if total != 1 {
                    let k = u8::try_from(required).unwrap();
                    if k <= 16 {
                        body.push(0x50 + k);
                    } else {
                        body.extend([1, k]);
                    }
                    body.push(0x9c); // OP_NUMEQUAL
                }
                Code(body)
            })
            .collect()
    }
}

fn pq_coin(body: &Code) -> Result<PqOutput> {
    Ok(PqOutput {
        value: COIN_VALUE.try_into()?,
        lock: PqLock {
            parameters: PqParameters::Bonsai,
            commitment: *pq_output::PqOutput::committing_to(ParameterSet::Bonsai, body)
                .map_err(|e| eyre!("committing to the spending script: {e:?}"))?
                .commitment(),
        },
    })
}

/// Pays all groups in one confirmed transaction. PQ outpoint numbering follows the legacy change.
fn fund(key: &TestKey, coin: Coin, outputs: Vec<PqOutput>) -> Result<Transaction> {
    let fee = 100_000;
    let change = coin.value() - COIN_VALUE * u64::try_from(outputs.len())? - fee;
    let coins = &[coin];
    let mut tx = v7_transfer(
        coins,
        vec![output(change, key.address().script())?],
        fee_deltas(fee)?,
    );
    fields(&mut tx).pq_outputs = outputs;
    let signature = key.sign_v7(&tx, coins, 0, SIGHASH_ALL);
    Ok(with_unlock_script(
        tx,
        0,
        push_script(&[&signature, &key.pubkey()]),
    ))
}

/// Keeps the original individual signatures so negative controls can change just one slot.
struct Payment {
    unsigned: Transaction,
    slots: Vec<Vec<Vec<u8>>>,
    bodies: Vec<Code>,
    padded: bool,
}

impl Payment {
    fn sign(
        key: &TestKey,
        keys: &[bonsai::SigningKey],
        group: &Group,
        bodies: Vec<Code>,
        funding: &Transaction,
        first: usize,
    ) -> Result<Self> {
        let n = bodies.len();
        let paid = COIN_VALUE * u64::try_from(n)? - SPEND_FEE;
        let mut unsigned = v7_transfer(
            &[],
            vec![output(paid, key.address().script())?],
            fee_deltas(SPEND_FEE)?,
        );
        for i in first..first + n {
            fields(&mut unsigned).pq_inputs.push(PqInput {
                outpoint: OutPoint {
                    hash: funding.hash(),
                    index: u32::try_from(funding.outputs().len() + i)?,
                },
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            });
        }
        let spent = &funding.pq_outputs()[first..first + n];
        let context = pq_output::signing_context(NetworkType::Regtest, ParameterSet::Bonsai);
        let mut slots = Vec::new();
        for (i, &(k, total)) in group.thresholds.iter().enumerate() {
            let digest = unsigned
                .v7_pq_input_sighash(&[], spent, HashType::ALL, i)
                .ok_or_else(|| eyre!("no signature digest for input {i}"))?;
            let mut args = vec![Vec::new(); total];
            for offset in 0..k {
                let slot = (i * k + offset) % total;
                let mut sig = keys[slot]
                    .sign(&digest.0, context)
                    .map_err(|e| eyre!("signing input {i}: {e:?}"))?;
                sig.push(SIGHASH_ALL);
                args[slot] = sig;
            }
            slots.push(args);
        }
        Ok(Self {
            unsigned,
            bodies,
            slots,
            padded: group.pad_to_limit,
        })
    }

    /// Distributes padding evenly across the pushes in the boundary case.
    /// Their three-byte length prefixes are unchanged at both tested sizes.
    fn encode(&self, slots: &[Vec<Vec<u8>>], extra: usize) -> Transaction {
        let mut tx = self.unsigned.clone();
        let count = self.bodies.len() * PADDING_ITEMS;
        for (i, ((input, args), body)) in fields(&mut tx)
            .pq_inputs
            .iter_mut()
            .zip(slots)
            .zip(&self.bodies)
            .enumerate()
        {
            let mut script = Vec::new();
            for sig in args.iter().rev() {
                push(&mut script, sig);
            }
            if self.padded {
                for j in 0..PADDING_ITEMS {
                    let n =
                        300 + extra / count + usize::from(i * PADDING_ITEMS + j < extra % count);
                    assert!(n <= zcash_script::pq::MAX_ARGUMENT_BYTES);
                    push(&mut script, &vec![0x42; n]);
                }
            }
            push(&mut script, &body.0);
            assert!(script.len() <= 163 * 1024);
            input.unlock_script = Script::new(&script);
        }
        tx
    }

    fn valid(&self) -> Result<Transaction> {
        let base = self.encode(&self.slots, 0);
        let tx = if self.padded {
            self.encode(&self.slots, DEFAULT_LIMIT - base.zcash_serialized_size())
        } else {
            base
        };
        let bytes = tx.zcash_serialize_to_vec()?;
        assert!(
            bytes.len() <= DEFAULT_LIMIT,
            "signed spend is {} bytes",
            bytes.len()
        );
        if self.padded {
            assert_eq!(bytes.len(), DEFAULT_LIMIT);
        }
        Ok(bytes.zcash_deserialize_into()?)
    }
}

/// Reads the actual PQ address index, since gettxout cannot report PQ outputs.
async fn check_coins(
    node: &Node,
    tx: &Transaction,
    spent: &[PqOutput],
    present: bool,
) -> Result<()> {
    let addresses: BTreeSet<_> = spent
        .iter()
        .map(|c| PqAddress::new(NetworkKind::Regtest, c.lock).to_string())
        .collect();
    let rows = node
        .call(
            "getaddressutxos",
            json!([{ "addresses": addresses }]).to_string(),
        )
        .await?;
    let entries = rows
        .as_array()
        .ok_or_else(|| eyre!("expected a list of coins"))?;
    for input in tx.pq_inputs() {
        let out = input.outpoint;
        assert_eq!(
            entries
                .iter()
                .any(|coin| coin["txid"] == out.hash.to_string()
                    && coin["outputIndex"] == out.index
                    && coin["satoshis"] == COIN_VALUE),
            present,
            "funding outpoint {out:?}"
        );
    }
    Ok(())
}

pub(crate) async fn five_input_spend() -> Result<()> {
    let _guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, run()).await?
}

async fn run() -> Result<()> {
    let key = TestKey::new();
    let net = nu8_regtest(1);
    let keys: Vec<_> = (1..=20)
        .map(|seed| {
            bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[seed; bonsai::SEED_BYTES])
        })
        .collect();
    let pubkeys: Vec<_> = keys.iter().map(|k| k.public_key().to_vec()).collect();
    let groups = [
        Group {
            thresholds: vec![(10, 20); 5],
            pad_to_limit: false,
        },
        Group {
            thresholds: vec![(20, 20)],
            pad_to_limit: false,
        },
        Group {
            thresholds: vec![(1, 1); 50],
            pad_to_limit: false,
        },
        Group {
            thresholds: vec![(1, 1); 3],
            pad_to_limit: true,
        },
    ];
    let producer_id = NodeSecretKey::from_bytes(&[1; 32]);
    let addr = free_udp_addr()?;
    let (dir, mut producer_config) = v2_node(&net, &producer_id, addr, vec![])?;
    producer_config.mining.miner_address = Some(key.address().to_string().parse()?);
    let mut classic = producer_config.clone();
    classic.network.p2p_stack = P2pStack::Legacy;
    classic.mempool.implementation = Implementation::Classic;
    let mut restricted = classic.clone();
    restricted.mempool.max_transaction_bytes = u64::try_from(OLD_LIMIT)?;
    let node = Node::start(dir, restricted).await?;
    node.rpc.generate(101).await?;
    let coin = key.coin_in(&node.block(2).await?.transactions[0])?;
    let bodies: Vec<_> = groups.iter().map(|g| g.bodies(&pubkeys)).collect();
    let outputs = bodies
        .iter()
        .flatten()
        .map(pq_coin)
        .collect::<Result<_>>()?;
    let funding = fund(&key, coin, outputs)?;
    node.mine_with(&net, &[&funding]).await?;
    let mut payments = Vec::new();
    let mut first = 0;
    for ((group, bodies), expected_bytes) in
        groups
            .iter()
            .zip(bodies)
            .zip([395_401, 157_304, 395_293, DEFAULT_LIMIT])
    {
        let payment = Payment::sign(&key, &keys, group, bodies, &funding, first)?;
        first += payment.bodies.len();
        let valid = payment.valid()?;
        assert_eq!(
            valid.zcash_serialized_size(),
            expected_bytes,
            "signed size for {:?}",
            group.thresholds
        );
        payments.push((payment, valid));
    }
    let (five, valid) = &payments[0];
    let reason = node.send_rejected(valid).await?;
    assert!(
        reason.contains("configured mempool maximum of 250000 bytes"),
        "{reason}"
    );

    let node = Node::spawn(node.stop()?.replace_config(&mut classic)?).await?;
    // The same key signs inputs zero and four. Substitution preserves script length and key order.
    let mut reused = five.slots.clone();
    reused[4][0] = five.slots[0][0].clone();
    let reason = node.send_rejected(&five.encode(&reused, 0)).await?;
    assert!(reason.contains("non-empty PQ signature failed"), "{reason}");
    reused[4][0].clear();
    let reason = node.send_rejected(&five.encode(&reused, 0)).await?;
    assert!(
        reason.contains("PQ spending script evaluated to false"),
        "{reason}"
    );
    check_coins(&node, valid, &funding.pq_outputs()[..5], true).await?;
    node.rpc.send_raw_transaction(valid).await?;
    node.wait_for_mempool(valid.hash()).await?;

    let miner = Node::spawn(node.stop()?.replace_config(&mut producer_config)?).await?;
    let (dir, mut peer_config) = v2_node(
        &net,
        &NodeSecretKey::from_bytes(&[2; 32]),
        free_udp_addr()?,
        vec![format!("{}@{addr}", producer_id.public())],
    )?;
    peer_config.mining.miner_address = None;
    let peer = Node::start(dir, peer_config).await?;
    peer.wait_for_tip_of(&miner).await?;
    let mut first = 0;
    for (payment, tx) in payments {
        let spent = &funding.pq_outputs()[first..first + payment.bodies.len()];
        first += spent.len();
        check_coins(&peer, &tx, spent, true).await?;
        if payment.padded {
            let extra =
                DEFAULT_LIMIT + 1 - payment.encode(&payment.slots, 0).zcash_serialized_size();
            let over = payment.encode(&payment.slots, extra);
            assert_eq!(over.zcash_serialized_size(), DEFAULT_LIMIT + 1);
            let reason = peer.send_rejected(&over).await?;
            assert!(
                reason.contains("400001 bytes") && reason.contains("400000 bytes"),
                "{reason}"
            );
        }
        // Only the non-mining peer receives the RPC submission.
        peer.rpc.send_raw_transaction(&tx).await?;
        peer.wait_for_mempool(tx.hash()).await?;
        miner.wait_for_mempool(tx.hash()).await?;
        let block = miner.rpc.mine_proposed_block(&net).await?;
        assert!(block.transactions.iter().any(|mined| mined.as_ref() == &tx));
        peer.wait_for_tip_of(&miner).await?;
        for node in [&peer, &miner] {
            check_coins(node, &tx, spent, false).await?;
            let paid = node.tx_out(Coin::of(&tx, 0)?.outpoint).await?;
            assert!(!paid.is_null(), "the mined payment is unspent");
        }
    }
    peer.stop()?;
    miner.stop()?;
    Ok(())
}

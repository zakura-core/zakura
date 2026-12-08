//! One wallet spends five confirmed 10-of-20 PQ coins in one payment.

use eyre::{eyre, Result};
use serde_json::json;
use zakura_chain::{
    parameters::NetworkKind,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transaction::HashType,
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
    node_config, nu8_regtest, output, push_script, signed, testdir, v7_transfer,
    with_unlock_script, Coin, MiningRpcMethods, Node, OutPoint, P2pStack, TestKey, Transaction,
    ValueDeltas, ZakuradTestDirExt, SIGHASH_ALL, TEST_TIMEOUT,
};

const COINS: usize = 5;
const COIN_VALUE: u64 = 1_000_000;
const SPEND_FEE: u64 = 1_100_000;
const OLD_LIMIT: u64 = 250_000;

/// Pushes a public key, signature, empty slot, or body using its shortest length prefix.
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

fn fee_deltas(fee: u64) -> Result<ValueDeltas> {
    Ok(ValueDeltas {
        transparent: signed(fee).try_into()?,
        fee: (-signed(fee)).try_into()?,
        ..ValueDeltas::default()
    })
}

/// Pays five equal PQ outputs and sends the coinbase's change back to the miner.
fn fund(key: &TestKey, coin: Coin, pq_coin: PqOutput) -> Result<Transaction> {
    let fee = 20_000;
    let change = coin.value() - COIN_VALUE * u64::try_from(COINS)? - fee;
    let coins = &[coin];
    let mut tx = v7_transfer(
        coins,
        vec![output(change, key.address().script())?],
        fee_deltas(fee)?,
    );
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!()
    };
    v7_fields.pq_outputs = vec![pq_coin; COINS];
    let signature = key.sign_v7(&tx, coins, 0, SIGHASH_ALL);
    Ok(with_unlock_script(
        tx,
        0,
        push_script(&[&signature, &key.pubkey()]),
    ))
}

/// Signs each input's own digest. The two transactions differ only in one slot on the final input.
fn spends(
    key: &TestKey,
    keys: &[bonsai::SigningKey],
    body: &Code,
    funding: &Transaction,
) -> Result<(Transaction, Transaction)> {
    let paid = COIN_VALUE * u64::try_from(COINS)? - SPEND_FEE;
    let mut tx = v7_transfer(
        &[],
        vec![output(paid, key.address().script())?],
        fee_deltas(SPEND_FEE)?,
    );
    let Transaction::V7 { v7_fields, .. } = &mut tx else {
        unreachable!()
    };
    for i in 0..COINS {
        v7_fields.pq_inputs.push(PqInput {
            outpoint: OutPoint {
                hash: funding.hash(),
                index: u32::try_from(funding.outputs().len() + i)?,
            },
            sequence: u32::MAX,
            unlock_script: Script::new(&[]),
        });
    }
    let context = pq_output::signing_context(NetworkType::Regtest, ParameterSet::Bonsai);
    let mut short = Vec::new();
    for input in 0..COINS {
        let digest = tx
            .v7_pq_input_sighash(&[], funding.pq_outputs(), HashType::ALL, input)
            .ok_or_else(|| eyre!("no signature digest for input {input}"))?;
        let mut script = Vec::new();
        // Alternate even and odd key slots. The first key consumes the last pushed slot.
        for (slot, signer) in keys.iter().enumerate().rev() {
            let mut sig = Vec::new();
            if slot % 2 == input % 2 {
                sig = signer
                    .sign(&digest.0, context)
                    .map_err(|e| eyre!("signing input {input}: {e:?}"))?;
                sig.push(SIGHASH_ALL);
            }
            push(&mut script, &sig);
            if input + 1 == COINS {
                push(&mut short, if slot == 0 { &[] } else { &sig });
            }
        }
        push(&mut script, &body.0);
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[input].unlock_script = Script::new(&script);
    }
    push(&mut short, &body.0);
    let mut invalid = tx.clone();
    let Transaction::V7 { v7_fields, .. } = &mut invalid else {
        unreachable!()
    };
    v7_fields.pq_inputs[COINS - 1].unlock_script = Script::new(&short);
    let bytes = tx.zcash_serialize_to_vec()?;
    assert!(
        (250_001..=500_000).contains(&bytes.len()),
        "signed spend is {} bytes",
        bytes.len()
    );
    Ok((bytes.zcash_deserialize_into()?, invalid))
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
    let mut body = Vec::new();
    for (i, signer) in keys.iter().enumerate() {
        push(&mut body, &signer.public_key());
        body.push(if i == 0 {
            OP_CHECKPQSIG
        } else {
            OP_CHECKPQSIGADD
        });
    }
    body.extend([0x5a, 0x9c]); // OP_10 OP_NUMEQUAL
    let body = Code(body);
    let lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: *pq_output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
            .map_err(|e| eyre!("committing to the threshold script: {e:?}"))?
            .commitment(),
    };
    let address = PqAddress::new(NetworkKind::Regtest, lock);
    let utxos = json!([{ "addresses": [address.to_string()] }]).to_string();
    let mut config = node_config(&net)?;
    config.network.p2p_stack = P2pStack::Legacy;
    config.mining.miner_address = Some(key.address().to_string().parse()?);
    config.mempool.implementation = Implementation::Classic;
    let mut restricted = config.clone();
    restricted.mempool.max_transaction_bytes = OLD_LIMIT;
    let node = Node::start(testdir()?, restricted).await?;
    node.rpc.generate(101).await?;
    let coin = key.coin_in(&node.block(2).await?.transactions[0])?;
    let funding = fund(
        &key,
        coin,
        PqOutput {
            value: COIN_VALUE.try_into()?,
            lock,
        },
    )?;
    node.mine_with(&net, &[&funding]).await?;
    let funded = node.call("getaddressutxos", utxos.clone()).await?;
    let entries = funded
        .as_array()
        .ok_or_else(|| eyre!("expected a list of funded coins"))?;
    assert_eq!(entries.len(), COINS);
    let (valid, invalid) = spends(&key, &keys, &body, &funding)?;
    for input in valid.pq_inputs() {
        assert!(entries
            .iter()
            .any(|coin| coin["txid"] == input.outpoint.hash.to_string()
                && coin["outputIndex"] == input.outpoint.index
                && coin["satoshis"] == COIN_VALUE));
    }
    let reason = node.send_rejected(&valid).await?;
    assert!(
        reason.contains("configured mempool maximum of 250000 bytes"),
        "{reason}"
    );

    // Reopen the funded chain so both implementations see the exact same signed bytes.
    config.mempool.implementation = Implementation::Core;
    let node = Node::spawn(node.stop()?.replace_config(&mut config)?).await?;
    node.rpc.send_raw_transaction(&valid).await?;
    node.wait_for_mempool(valid.hash()).await?;

    config.mempool.implementation = Implementation::Classic;
    let node = Node::spawn(node.stop()?.replace_config(&mut config)?).await?;
    let reason = node.send_rejected(&invalid).await?;
    assert!(reason.contains("post-quantum input failed"), "{reason}");
    assert_eq!(node.call("getaddressutxos", utxos.clone()).await?, funded);
    node.mine_with(&net, &[&valid]).await?;
    assert_eq!(node.call("getaddressutxos", utxos).await?, json!([]));
    let payment = node.tx_out(Coin::of(&valid, 0)?.outpoint).await?;
    assert!(!payment.is_null(), "the mined payment is unspent");
    node.stop()?;
    Ok(())
}

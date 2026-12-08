//! Regtest coverage of the default mempool size limit for 10-of-20 payments.

use eyre::{eyre, Result};
use zakura_chain::{
    serialization::ZcashSerialize,
    transaction::{v7::V7Fields, HashType},
    transparent::{PqInput, PqLock, PqOutput, PqParameters, Script},
};
use zcash_protocol::consensus::NetworkType;
use zcash_script::{
    pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD},
    script::Code,
};
use zcash_transparent::pq::{bonsai, output as pq_output, ParameterSet};

use super::{
    nu8_regtest, output, push_script, signed, v7_transfer, with_unlock_script, OutPoint, TestKey,
    Transaction, V7Chain, ValueDeltas, SIGHASH_ALL, TEST_TIMEOUT,
};

const COIN_VALUE: u64 = 2_000_000;
const PAYMENT_FEE: u64 = 1_400_000;

fn fields(tx: &mut Transaction) -> &mut V7Fields {
    let Transaction::V7 { v7_fields, .. } = tx else {
        unreachable!("v7_transfer constructs a v7 transaction")
    };
    v7_fields
}

fn deltas(fee: u64) -> Result<ValueDeltas> {
    Ok(ValueDeltas {
        transparent: signed(fee).try_into()?,
        fee: (-signed(fee)).try_into()?,
        ..ValueDeltas::default()
    })
}

fn threshold_script(keys: &[bonsai::SigningKey]) -> Result<Code> {
    let mut body = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let public = key.public_key();
        body.push(u8::try_from(public.len())?);
        body.extend_from_slice(&public);
        body.push(if index == 0 {
            OP_CHECKPQSIG
        } else {
            OP_CHECKPQSIGADD
        });
    }
    body.extend([0x5a, 0x9c]); // OP_10 OP_NUMEQUAL
    Ok(Code(body))
}

/// Both signatures and the revealed spending script use OP_PUSHDATA2.
fn push_large(script: &mut Vec<u8>, data: &[u8]) -> Result<()> {
    script.push(0x4d);
    script.extend(u16::try_from(data.len())?.to_le_bytes());
    script.extend(data);
    Ok(())
}

fn payment(
    funding: &Transaction,
    count: usize,
    recipient: &TestKey,
    keys: &[bonsai::SigningKey],
    body: &Code,
) -> Result<Transaction> {
    let spent = &funding.pq_outputs()[..count];
    let value = u64::try_from(count)? * COIN_VALUE - PAYMENT_FEE;
    let mut tx = v7_transfer(
        &[],
        vec![output(value, recipient.address().script())?],
        deltas(PAYMENT_FEE)?,
    );
    for i in 0..count {
        fields(&mut tx).pq_inputs.push(PqInput {
            outpoint: OutPoint {
                hash: funding.hash(),
                index: u32::try_from(funding.outputs().len() + i)?,
            },
            sequence: u32::MAX,
            unlock_script: Script::new(&[]),
        });
    }
    let context = pq_output::signing_context(NetworkType::Regtest, ParameterSet::Bonsai);
    for i in 0..count {
        let digest = tx
            .v7_pq_input_sighash(&[], spent, HashType::ALL, i)
            .ok_or_else(|| eyre!("missing signature digest for input {i}"))?;
        // Stack arguments are pushed in reverse key order. Keys 11–20 abstain.
        let mut script = vec![0; 10];
        for key in keys[..10].iter().rev() {
            let mut sig = key
                .sign(&digest.0, context)
                .map_err(|e| eyre!("signing input {i}: {e:?}"))?;
            sig.push(SIGHASH_ALL);
            push_large(&mut script, &sig)?;
        }
        push_large(&mut script, &body.0)?;
        fields(&mut tx).pq_inputs[i].unlock_script = Script::new(&script);
    }
    Ok(tx)
}

pub(crate) async fn four_input_payment() -> Result<()> {
    let _guard = zakura_test::init();
    tokio::time::timeout(TEST_TIMEOUT, async {
        let key = TestKey::new();
        let mut chain = V7Chain::start(nu8_regtest(1), &key).await?;
        chain.generate(101).await?;
        let coin = key.coin_in(&chain.node.block(2).await?.transactions[0])?;
        let keys: Vec<_> = (1..=20)
            .map(|seed| {
                bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[seed; bonsai::SEED_BYTES])
            })
            .collect();
        let body = threshold_script(&keys)?;
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: *pq_output::PqOutput::committing_to(ParameterSet::Bonsai, &body)
                .map_err(|e| eyre!("committing to the threshold script: {e:?}"))?
                .commitment(),
        };
        let fee = 100_000;
        let change = coin.value() - 5 * COIN_VALUE - fee;
        let coins = [coin];
        let mut funding = v7_transfer(
            &coins,
            vec![output(change, key.address().script())?],
            deltas(fee)?,
        );
        fields(&mut funding).pq_outputs = vec![
            PqOutput {
                value: COIN_VALUE.try_into()?,
                lock
            };
            5
        ];
        let signature = key.sign_v7(&funding, &coins, 0, SIGHASH_ALL);
        let funding = with_unlock_script(funding, 0, push_script(&[&signature, &key.pubkey()]));
        chain.node.mine_with(&chain.net, &[&funding]).await?;

        let five = payment(&funding, 5, &key, &keys, &body)?;
        assert_eq!(five.zcash_serialized_size(), 395_401);
        let reason = chain.node.send_rejected(&five).await?;
        assert!(
            reason.contains("configured mempool maximum of 320000 bytes"),
            "{reason}"
        );

        let four = payment(&funding, 4, &key, &keys, &body)?;
        assert_eq!(four.zcash_serialized_size(), 316_339);
        chain.node.mine_with(&chain.net, &[&four]).await?;
        chain.node.stop()?;
        Ok(())
    })
    .await?
}

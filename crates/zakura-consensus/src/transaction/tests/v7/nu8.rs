//! Replay the frozen NU8 corpus with the transaction verifier. The block request
//! verifies signatures, proofs and balances. Chain membership of shielded anchors
//! and uniqueness of nullifiers belong to state and are assumed here.

use super::*;
use crate::transaction::Response;
use zakura_chain::transaction::Hash;
use zakura_test::vectors::nu8::{Vector, COMMITMENT, SCRIPT, VECTORS};

// The coinbase belongs to the activation block. Payments run one block later
// so their spent PQ outputs can already exist on the selected chain.
const PAYMENT_HEIGHT: Height = Height(NU8_HEIGHT.0 + 1);

fn coins(vector: &Vector) -> HashMap<transparent::OutPoint, transparent::OrderedUtxo> {
    // The builders use (01..01, 0), (02..02, 1), ... with legacy coins first.
    // Resolve these independently of the outpoints the decoder gives us.
    let legacy = vector.amounts.iter().map(|&value| {
        transparent::OrderedUtxo::new(
            transparent::Output {
                value: value.try_into().unwrap(),
                lock_script: transparent::Script::new(&SCRIPT),
            },
            NU8_HEIGHT,
            1,
        )
    });
    let pq = vector.pq_amounts.iter().map(|&value| {
        transparent::OrderedUtxo::new_pq(
            transparent::PqOutput {
                value: value.try_into().unwrap(),
                lock: transparent::PqLock {
                    parameters: transparent::PqParameters::Bonsai,
                    commitment: COMMITMENT,
                },
            },
            NU8_HEIGHT,
            1,
        )
    });
    legacy
        .chain(pq)
        .enumerate()
        .map(|(i, coin)| {
            (
                transparent::OutPoint {
                    hash: Hash([u8::try_from(i + 1).unwrap(); 32]),
                    index: u32::try_from(i).unwrap(),
                },
                coin,
            )
        })
        .collect()
}

async fn mempool(tx: Transaction, vector: &Vector) -> Result<Response, TransactionError> {
    let coins = coins(vector);
    let state = service_fn(move |request| {
        let response = match request {
            zakura_state::Request::UnspentBestChainUtxo(outpoint) => {
                zakura_state::Response::UnspentBestChainUtxo(Some(coins[&outpoint].utxo.clone()))
            }
            zakura_state::Request::CheckBestChainTipNullifiersAndAnchors(_) => {
                zakura_state::Response::ValidBestChainTipNullifiersAndAnchors
            }
            request => panic!("unexpected state request: {request:?}"),
        };
        async move { Ok::<_, crate::BoxError>(response) }
    });
    Verifier::new_for_tests(&network(), state)
        .oneshot(Request::Mempool {
            transaction: tx.into(),
            height: PAYMENT_HEIGHT,
        })
        .await
}

#[test]
fn nu8_reference_transactions_verify_with_their_original_fees() {
    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        for vector in VECTORS {
            let tx: Transaction = vector.bytes.zcash_deserialize_into().unwrap();
            let name = vector.name;
            assert_eq!(tx.is_coinbase(), vector.fee.is_none(), "{name}");
            let height = if tx.is_coinbase() {
                NU8_HEIGHT
            } else {
                PAYMENT_HEIGHT
            };
            assert_eq!(
                verify_in_block(tx.clone(), coins(vector), height).await,
                Ok(vector.fee.map(|fee| fee.try_into().unwrap())),
                "{name}"
            );
            if let Some(fee) = vector.fee {
                let id = tx.unmined_id();
                let response = mempool(tx, vector)
                    .await
                    .unwrap_or_else(|e| panic!("{name}: {e:?}"));
                let Response::Mempool { transaction, .. } = response else {
                    panic!("{name}: expected a mempool response")
                };
                assert_eq!(transaction.transaction.id(), id, "{name}");
                assert_eq!(u64::from(transaction.miner_fee), fee, "{name}");
                assert_eq!(transaction.unpaid_actions, 0, "{name}");
            }
        }
    });
}

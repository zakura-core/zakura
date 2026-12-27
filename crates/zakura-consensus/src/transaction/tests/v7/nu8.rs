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

/// Corrupt one authorization while preserving the encoding. Both readers must
/// agree on which commitment changes, and both verifier paths must reject it.
#[test]
fn nu8_reference_rejects_damaged_authorizations() {
    use zcash_protocol::consensus::BranchId;

    let _init_guard = zakura_test::init();
    zakura_test::MULTI_THREADED_RUNTIME.block_on(async {
        for v in VECTORS.iter().filter(|v| v.fee.is_some()) {
            let mut bytes = v.bytes.to_vec();
            let name = v.name;
            if v.deltas.iter().any(|&((pool, _), _)| matches!(pool, 2..=4)) {
                // The final shielded authorization ends with the binding signature.
                *bytes.last_mut().unwrap() ^= 1;
            } else {
                let original: Transaction = v.bytes.zcash_deserialize_into().unwrap();
                let script = if let Some(input) = original.pq_inputs().first() {
                    &input.unlock_script
                } else {
                    let transparent::Input::PrevOut { unlock_script, .. } = &original.inputs()[0]
                    else {
                        panic!("expected a legacy input");
                    };
                    unlock_script
                };
                // The first push contains a DER or Bonsai signature. Change its
                // interior without changing the push length, key or sighash type.
                let script = script.as_raw_bytes();
                let start = bytes
                    .windows(script.len())
                    .position(|w| w == script)
                    .unwrap();
                bytes[start + 16] ^= 1;
            }
            let tx: Transaction = bytes.as_slice().zcash_deserialize_into().unwrap();
            let common =
                zcash_primitives::transaction::Transaction::read(bytes.as_slice(), BranchId::Nu8)
                    .unwrap();
            assert_eq!(hex::encode(tx.hash().0), v.txid, "{name}");
            assert_eq!(tx.hash().0, *common.txid().as_ref(), "{name}");
            let auth = tx.auth_digest().unwrap().0;
            assert_ne!(hex::encode(auth), v.auth, "{name}");
            assert_eq!(
                auth.as_slice(),
                common.auth_commitment().as_bytes(),
                "{name}"
            );
            let block_error = verify_in_block(tx.clone(), coins(v), PAYMENT_HEIGHT)
                .await
                .unwrap_err();
            let mempool_error = mempool(tx, v).await.unwrap_err();
            for error in [block_error, mempool_error] {
                let expected = match name {
                    "sapling" => matches!(error, TransactionError::SaplingVerificationFailed),
                    "orchard" | "ironwood" => {
                        matches!(error, TransactionError::Halo2VerificationFailed)
                    }
                    "mixed" => {
                        matches!(error, TransactionError::Script(zakura_script::Error::Pq(_)))
                    }
                    _ => matches!(
                        error,
                        TransactionError::Script(zakura_script::Error::ScriptInvalid)
                    ),
                };
                assert!(expected, "{name}: {error:?}");
            }
        }
    });
}

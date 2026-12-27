//! Known answers from the node before the V7 pool refactor.

use super::{differential::every_native_sighash, encode, previous_output, vector_transaction};
use crate::{
    parameters::NetworkUpgrade,
    transaction::{HashType, Transaction},
    transparent,
};
use zakura_test::vectors::nu8::{Vector, COMMITMENT, SCRIPT, VECTORS};

fn spent_outputs(vector: &Vector) -> (Vec<transparent::Output>, Vec<transparent::PqOutput>) {
    let legacy = vector
        .amounts
        .iter()
        .map(|&v| previous_output(v, &SCRIPT))
        .collect();
    let pq = vector
        .pq_amounts
        .iter()
        .map(|&v| transparent::PqOutput {
            value: v.try_into().unwrap(),
            lock: transparent::PqLock {
                parameters: transparent::PqParameters::Bonsai,
                commitment: COMMITMENT,
            },
        })
        .collect();
    (legacy, pq)
}

fn signature_digests(tx: &Transaction, vector: &Vector) -> Vec<(String, [u8; 32])> {
    let (legacy, pq) = spent_outputs(vector);
    if tx.v7_fields().is_some() {
        every_native_sighash(tx, &legacy, &pq)
    } else {
        // The V5 and V6 controls each sign a single P2PKH input.
        let digest = tx
            .sighash(
                NetworkUpgrade::Nu8,
                HashType::ALL,
                legacy.into(),
                Some((0, SCRIPT.to_vec())),
            )
            .unwrap();
        vec![("t 0".to_owned(), digest.0)]
    }
}

#[test]
fn nu8_reference_bytes_digests_and_balances() {
    let _init_guard = zakura_test::init();
    for vector in VECTORS {
        let name = vector.name;
        let tx = vector_transaction(vector.bytes);
        assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu8), "{name}");
        assert_eq!(tx.inputs().len(), vector.amounts.len(), "{name}");
        assert_eq!(tx.pq_inputs().len(), vector.pq_amounts.len(), "{name}");
        assert_eq!(encode(&tx), vector.bytes, "{name}");
        assert_eq!(hex::encode(tx.hash().0), vector.txid, "{name}");
        assert_eq!(
            hex::encode(tx.auth_digest().unwrap().0),
            vector.auth,
            "{name}"
        );
        let deltas: Vec<_> = tx
            .value_pool_deltas()
            .unwrap_or_default()
            .into_iter()
            .map(|(kind, delta)| (kind.id(), i64::from(delta)))
            .collect();
        assert_eq!(deltas, vector.deltas, "{name}");
        let digests = signature_digests(&tx, vector);
        assert_eq!(digests.len(), vector.sighashes.len(), "{name}");
        for ((label, digest), &(expected_label, expected)) in digests.iter().zip(vector.sighashes) {
            assert_eq!(label, expected_label, "{name}");
            assert_eq!(hex::encode(digest), expected, "{name} {label}");
        }
    }
}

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

/// Use the same spent coins as the signer. The node already calls Common for
/// individual PQ hashes, so compare those against the separate ZIP formula too.
#[test]
fn nu8_reference_matches_common() {
    use super::{
        branch_id, common_read, differential::common_sighash,
        pq::with_pq::independent_zip_pq_sighash,
    };
    use crate::primitives::zcash_primitives::{sighash, PrecomputedTxData};

    let _init_guard = zakura_test::init();
    for vector in VECTORS {
        let name = vector.name;
        let tx = vector_transaction(vector.bytes);
        let common = common_read(vector.bytes).unwrap();
        assert_eq!(common.consensus_branch_id(), branch_id(), "{name}");
        let mut bytes = Vec::new();
        common.write(&mut bytes).unwrap();
        assert_eq!(bytes, vector.bytes, "{name}");
        assert_eq!(tx.hash().0, *common.txid().as_ref(), "{name}");
        assert_eq!(
            tx.auth_digest().unwrap().0.as_slice(),
            common.auth_commitment().as_bytes(),
            "{name}"
        );
        if tx.v7_fields().is_some() {
            common.check_v7_transaction_rules().unwrap();
            let deltas: Vec<_> = common
                .value_pool_deltas()
                .unwrap()
                .iter()
                .map(|d| {
                    (
                        (d.bundle.bundle_type.id(), d.bundle.variant.id()),
                        d.value.get(),
                    )
                })
                .collect();
            assert_eq!(deltas, vector.deltas, "{name}");
        }

        let (legacy, pq) = spent_outputs(vector);
        let prepared =
            PrecomputedTxData::new(&tx, NetworkUpgrade::Nu8, legacy.clone().into()).unwrap();
        for (label, native) in signature_digests(&tx, vector) {
            let digest = if tx.v7_fields().is_none() {
                sighash(&prepared, HashType::ALL, Some((0, SCRIPT.to_vec()))).0
            } else if let Some(index) = label.strip_prefix("p ") {
                independent_zip_pq_sighash(&tx, &legacy, &pq, index.parse().unwrap())
            } else {
                common_sighash(&prepared, &pq, &label)
            };
            assert_eq!(native, digest, "{name} {label}");
        }
    }
}

/// These are structural failures. A successful raw envelope read does not
/// authorize a typed reader to accept an unregistered or inactive variant.
#[test]
fn nu8_reference_rejects_malformed_encodings_in_both_readers() {
    use super::{common_read, decode, Envelope};
    let _init_guard = zakura_test::init();
    let reject = |name: &str, cause: &str, bytes: &[u8]| {
        assert!(decode(bytes).is_err(), "Zakura accepted {name}: {cause}");
        assert!(
            common_read(bytes).is_err(),
            "Common accepted {name}: {cause}"
        );
    };
    for v in VECTORS {
        reject(v.name, "truncated", &v.bytes[..v.bytes.len() - 1]);
        if v.deltas.is_empty() {
            continue;
        }
        let original = Envelope::parse(v.bytes);
        let mut duplicate = original.clone();
        duplicate.deltas.insert(0, original.deltas[0]);
        reject(v.name, "duplicate delta", &duplicate.encode());

        let mut unknown = original.clone();
        unknown.effects[0].1 = 99;
        reject(v.name, "unknown variant", &unknown.encode());

        if let Some(auth) = original.auths.last() {
            let mut missing = original.clone();
            missing.auths.pop();
            reject(v.name, "missing authorization", &missing.encode());

            let mut duplicate = original.clone();
            duplicate.auths.push(auth.clone());
            reject(v.name, "duplicate authorization", &duplicate.encode());
        }
    }
    for (name, bytes) in [
        (
            "Sapling withdrawal",
            include_bytes!("sapling-recovery.bin").as_slice(),
        ),
        (
            "Orchard withdrawal",
            include_bytes!("orchard-recovery.bin").as_slice(),
        ),
        (
            "two-pair JoinSplit",
            include_bytes!("ironwood-joinsplit-2x2.bin").as_slice(),
        ),
        (
            "five-pair JoinSplit",
            include_bytes!("ironwood-joinsplit-5x5.bin").as_slice(),
        ),
    ] {
        let mut retagged = bytes.to_vec();
        retagged[8..12].copy_from_slice(&u32::from(super::branch_id()).to_le_bytes());
        reject(name, "NU9 transaction relabelled as NU8", &retagged);
    }
}

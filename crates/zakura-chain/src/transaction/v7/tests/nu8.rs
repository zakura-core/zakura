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

fn mixed_with_zero_balances() -> (Vec<u8>, &'static Vector) {
    use super::{vectors::TEST_VECTORS, Envelope};
    let mixed = VECTORS.iter().find(|v| v.name == "mixed").unwrap();
    let mut envelope = Envelope::parse(mixed.bytes);
    let shielded = Envelope::parse(&hex::decode(TEST_VECTORS[0].tx).unwrap());
    // Keep the transparent inputs, outputs and fee balanced. Adding only
    // effects and authorizations leaves each shielded pool at zero.
    envelope
        .effects
        .extend(shielded.effects.into_iter().filter(|b| b.0 != 0));
    envelope
        .auths
        .extend(shielded.auths.into_iter().filter(|b| b.0 != 0));
    (envelope.encode(), mixed)
}

/// Hash each pool's fixed-width leaves in wire order to keep the fixtures small.
fn leaf_digest<const N: usize>(leaves: impl Iterator<Item = [u8; N]>) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for leaf in leaves {
        digest.update(leaf);
    }
    hex::encode(digest.finalize())
}

// Expected digests were recorded on main before the typed V7 bundle change.
// These fixtures exercise encoding and signing, not proof validity.
#[test]
fn nu8_pq_inputs_and_zero_balance_shielded_bundles() {
    use crate::recovery_tree::{Ironwood, Orchard, RecoveryPool, Sapling};
    use crate::transaction::v7::BundleKind;

    let (bytes, mixed) = mixed_with_zero_balances();
    let tx = vector_transaction(&bytes);
    assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu8));
    assert_eq!(encode(&tx), bytes);
    assert_eq!(
        tx.v7_bundles(),
        [
            BundleKind::Transparent,
            BundleKind::Sapling,
            BundleKind::Orchard,
            BundleKind::Ironwood,
            BundleKind::Fee
        ]
    );
    let deltas: Vec<_> = tx
        .value_pool_deltas()
        .unwrap()
        .into_iter()
        .map(|(kind, value)| (kind.id(), i64::from(value)))
        .collect();
    assert_eq!(deltas, mixed.deltas);
    assert_eq!(
        hex::encode(tx.hash().0),
        "d6c2b65c483290d9820e8753f758ca2f87556c1c300812a8120670d5d0ca877a"
    );
    assert_eq!(
        hex::encode(tx.auth_digest().unwrap().0),
        "b1324579f8b5b02172886de11dea8946dc99ed0266657940bfc5b078000d1fba"
    );
    assert_eq!(
        leaf_digest(Sapling::leaves(&tx)),
        "31d3e6251971d135f6a1b3d157aba19bb18dc1b136e83974f91747099cd38558"
    );
    assert_eq!(
        leaf_digest(Orchard::leaves(&tx)),
        "67fc943e733869f09cc301d8c2424c2c7baaea3f990597c4f3339a8d3f9e9f32"
    );
    assert_eq!(
        leaf_digest(Ironwood::leaves(&tx)),
        "96c9bdfa5959dfe1c5d1e1106af7328116aecdd08ff1d93344c9a198e7b6a2d4"
    );

    let expected = [
        (
            "t 0",
            "cd2132234abdda6d2c60a39ec73855fa417d6ee10364cd2778e78e8a95fab7e7",
        ),
        (
            "t 1",
            "ad17139b74a9e044b28468890656cd0c44a894f9f59708ff5e74979a8c03d3d6",
        ),
        (
            "s 2 0",
            "7556ef6237f630863a6be6e7840b448023398d8740ecfd386badfcd16ab58dfb",
        ),
        (
            "s 2 1",
            "5781f9fc5d9d2d4600ca18468c581c75c06d5def545a70f8c2cd43927703f58b",
        ),
        (
            "s 2 b",
            "81be501eb206576381715ae53b5f09ae267288b959cd9451a2982ad95f3342ab",
        ),
        (
            "s 3 0",
            "afdbd88df5bb091b45aea4751ecd0c0777b4a5240190b931cb9f6b362a4ea69e",
        ),
        (
            "s 3 1",
            "93e9d307dd92cbc120dc02d6ff2d314eddc320fc62edf2676b2e348dc5eba512",
        ),
        (
            "s 3 b",
            "2fef29350a4faed2ac9dee3aa9402af7971461f37b9bbabbbe8a1cc1ad1f0e76",
        ),
        (
            "s 4 0",
            "4bba092985f9fe6ff0fbff64834b177140070198be2cd825fd81944c748ddc68",
        ),
        (
            "s 4 1",
            "b3fd28763a5b0931a33dbaa524ae31ae7b5c2f17ae9866314b38c9f95a737aa1",
        ),
        (
            "s 4 b",
            "7d279933678dcacf27d72b707cda2bddc855e2d40ed412e98e793a4b3958be4d",
        ),
        (
            "p 0",
            "e07af1d49e58cd381b1ddbdb22da822b7232293ed8659783276d6e2235783a2e",
        ),
        (
            "p 1",
            "0e1bea8a14799f51cff05c2e41c8d9559ba5fffc3c5b4457865b2b0ecb3078e5",
        ),
    ];
    let digests = signature_digests(&tx, mixed);
    assert_eq!(digests.len(), expected.len());
    for ((label, digest), (signer, expected)) in digests.into_iter().zip(expected) {
        assert_eq!(label, signer);
        assert_eq!(hex::encode(digest), expected, "{label}");
    }
}

#[test]
fn nu8_ironwood_coinbase_preserves_recovery_leaves() {
    use crate::recovery_tree::{Ironwood, RecoveryPool};
    let bytes = hex::decode(super::vectors::TEST_VECTORS[3].tx).unwrap();
    let tx = vector_transaction(&bytes);
    assert!(tx.is_coinbase());
    assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu8));
    assert_eq!(
        leaf_digest(Ironwood::leaves(&tx)),
        "d0d01f1f520842ef79e8fc79ba8f1293ab9b971251426faa7dd7550dc6f6a98a"
    );
}

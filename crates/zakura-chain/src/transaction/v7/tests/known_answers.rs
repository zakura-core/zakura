//! The `zcash_primitives` known-answer vectors, which an independent implementation of
//! the ZIP 248 digests also answers.

use crate::{parameters::NetworkUpgrade, serialization::ZcashSerialize, transaction::Transaction};

use super::{
    super::{BundleKind, IronwoodVariant},
    common_read, encode, native_sighashes,
    opaque_payload_vectors::TEST_VECTORS as OPAQUE_PAYLOAD_VECTORS,
    previous_output, vector_transaction,
    vectors::{TestVector, TEST_VECTORS},
};

fn hex32(digest: [u8; 32]) -> String {
    hex::encode(digest)
}

/// Checks that this node decodes and re-encodes each of `vectors` exactly, as
/// `zcash_primitives` does, and computes the transaction identifier, authorizing data
/// commitment and every signature digest they record.
fn assert_known_answers(vectors: &[TestVector]) {
    for vector in vectors {
        let bytes = hex::decode(vector.tx).expect("vectors are hex");
        common_read(&bytes).expect("zcash_primitives decodes the vectors");
        let tx = vector_transaction(&bytes);
        assert!(
            matches!(tx, Transaction::V7Standard { .. }),
            "{}",
            vector.bundles
        );
        assert!(tx.recovery().is_none());
        assert!(tx.v7_fields().is_some());
        assert_eq!(encode(&tx), bytes, "{}", vector.bundles);
        assert_eq!(tx.zcash_serialized_size(), bytes.len());

        assert_eq!(hex32(tx.hash().0), vector.txid, "txid: {}", vector.bundles);
        let auth_digest = tx.auth_digest().expect("v7 has an auth digest");
        assert_eq!(
            hex32(auth_digest.0),
            vector.auth_digest,
            "{}",
            vector.bundles
        );
        let (txid, auth) = tx.txid_and_auth_digest();
        assert_eq!((txid, auth), (tx.hash(), Some(auth_digest)));

        let previous_outputs = vector
            .amounts
            .iter()
            .zip(vector.script_pubkeys)
            .map(|(value, script)| {
                previous_output(*value, &hex::decode(script).expect("vectors are hex"))
            })
            .collect();
        let digests: Vec<(String, String)> = native_sighashes(&tx, previous_outputs, &[])
            .into_iter()
            .map(|(label, digest)| (label, hex32(digest)))
            .collect();
        let expected: Vec<(String, String)> = vector
            .sighashes
            .iter()
            .map(|(label, digest)| (label.to_string(), digest.to_string()))
            .collect();
        assert_eq!(digests, expected, "{}", vector.bundles);
    }
}

#[test]
fn vectors_round_trip_and_match_known_digests() {
    let _init_guard = zakura_test::init();
    assert_known_answers(TEST_VECTORS);
}

/// Common's frozen vectors for the Ironwood opaque payload variant `(4, 2)` in NU9, which its
/// Python oracle computes from the variant's specification.
#[test]
fn opaque_payload_vectors_round_trip_and_match_known_digests() {
    let _init_guard = zakura_test::init();
    let mut action_counts = Vec::new();
    for vector in OPAQUE_PAYLOAD_VECTORS {
        let tx = vector_transaction(&hex::decode(vector.tx).expect("vectors are hex"));
        assert_eq!(tx.network_upgrade(), Some(NetworkUpgrade::Nu9));
        assert!(
            tx.v7_bundles()
                .contains(&BundleKind::Ironwood(IronwoodVariant::OpaquePayloads)),
            "{}",
            vector.bundles
        );
        let opaque_payloads = tx
            .ironwood_shielded_data()
            .and_then(|bundle| bundle.opaque_payloads())
            .expect("an opaque_payloads vector has opaque payloads");
        action_counts.push(opaque_payloads.payload_count());
    }
    assert_eq!(action_counts, [2, 2, 1]);
    assert_known_answers(OPAQUE_PAYLOAD_VECTORS);
}

/// The first vector in each set has the same two Ironwood commitments and
/// nullifiers alongside a separate Orchard bundle. Payloads do not enter the tree.
#[test]
fn ironwood_recovery_root_matches_across_v7_payload_variants() {
    use crate::recovery_tree::{Ironwood, IronwoodRecoveryTree, RecoveryPool};

    for vector in [&TEST_VECTORS[0], &OPAQUE_PAYLOAD_VECTORS[0]] {
        let tx = vector_transaction(&hex::decode(vector.tx).expect("vectors are hex"));
        let leaves: Vec<_> = Ironwood::leaves(&tx).collect();
        let mut tree = IronwoodRecoveryTree::default();
        assert_eq!(tree.append(&leaves), Ok(2));
        // Computed with hashlib from the commitment and nullifier bytes in each Action.
        assert_eq!(
            tree.root().map(|root| hex32(root.to_bytes())).as_deref(),
            Some("e634e9af52eee8c4a04049bbf729f5c0e9e395ab42c28d63fc28c03fd33d68b7")
        );
    }
}

#[test]
fn block_auth_root_commits_to_a_v7_transparent_spend() {
    // A coinbase without authorizing data followed by a transaction with transparent inputs.
    let transactions = [&TEST_VECTORS[4], &TEST_VECTORS[0]].map(|vector| {
        std::sync::Arc::new(vector_transaction(
            &hex::decode(vector.tx).expect("vectors are hex"),
        ))
    });
    let root: crate::block::merkle::AuthDataRoot = transactions.into_iter().collect();
    assert_eq!(
        hex32(root.into()),
        "50a9d34c132e7d84861fb8ee5b52823979be6f3a4dcd942b6a6d9ce1c645fac6"
    );
}

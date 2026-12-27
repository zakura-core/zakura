//! Historical NU9 action payloads. Their original digest values remain available for replay.
use super::{decode, opaque_payload_vectors::TEST_VECTORS, Envelope, SerializationError};

#[test]
fn retired_ironwood_actions_are_rejected() {
    for vector in TEST_VECTORS {
        let bytes = hex::decode(vector.tx).expect("frozen transaction");
        assert!(matches!(
            decode(&bytes),
            Err(SerializationError::Parse("the v7 bundle is not registered"))
        ));
        // A different identifier cannot turn a trailing array into standard actions or a JoinSplit.
        for variant in [0, 1, 3] {
            let mut envelope = Envelope::parse(&bytes);
            for (t, v, _) in &mut envelope.deltas {
                if *t == 4 {
                    *v = variant;
                }
            }
            for (t, v, _) in envelope.effects.iter_mut().chain(&mut envelope.auths) {
                if *t == 4 {
                    *v = variant;
                }
            }
            assert!(decode(&envelope.encode()).is_err());
        }
    }
}

/// A plain BLAKE2b-256 hash of `input` with `personalization`, computed without this
/// node's digest code.
fn blake2b_256(personalization: &[u8; 16], input: &[u8]) -> [u8; 32] {
    blake2b_simd::Params::new()
        .hash_length(32)
        .personal(personalization)
        .hash(input)
        .as_bytes()
        .try_into()
        .expect("the hash length is 32")
}

/// Independent commitment to the ordered leaf hashes.
fn independent_opaque_payloads_digest(payloads: &[Vec<u8>]) -> [u8; 32] {
    let mut input = Vec::new();
    for payload in payloads {
        input.extend_from_slice(&blake2b_256(b"ZTxIdIrnPaylLeaf", payload));
    }
    blake2b_256(b"ZTxIdIrnPaylList", &input)
}

/// The known answers for `ironwood_opaque_payloads_digest`, computed by an independent
/// implementation: the payloads, and the digest as hex.
fn opaque_payloads_known_answers() -> [(Vec<Vec<u8>>, &'static str); 2] {
    [
        (
            vec![vec![1; 1600]],
            "4e893098cb53cee9dc033f81ed333f3f3b896c20ab7619ca3fa8d73a582f2e0c",
        ),
        (
            vec![vec![1; 1600], vec![2; 1600]],
            "315b47e076c7f79998371cb16593d7c575182162bcf12f62756b80a4d586e677",
        ),
    ]
}

#[test]
fn historical_payload_digest_known_answers() {
    assert_eq!(
        hex::encode(blake2b_256(b"ZTxIdIrnPaylLeaf", &[0xab])),
        "3e3aeb819e5e96c1140f1490d52aa82e04bb388ec2158af3dfe540d8c5de944e"
    );
    for (payloads, expected) in opaque_payloads_known_answers() {
        assert_eq!(
            hex::encode(independent_opaque_payloads_digest(&payloads)),
            expected
        );
    }
}

//! Checks the payload representation independently of transaction encoding.

use crate::orchard::{OpaquePayloadError, OpaquePayloads, MAX_OPAQUE_PAYLOAD_LEN};

/// `count` opaque payloads of `len` bytes each, distinct when nonempty.
fn sample_payloads(len: usize, count: usize) -> OpaquePayloads {
    OpaquePayloads::from_payloads((0..count).map(|seed| {
        (0..len)
            .map(|i| u8::try_from((i + 7 * seed) % 256).expect("reduced modulo 256"))
            .collect::<Vec<u8>>()
    }))
    .expect("the tests use at least one payload of a valid length")
}

/// The `Debug` output of opaque payloads shows their length, their count and the first
/// bytes only.
#[test]
fn opaque_payloads_debug_output_is_short() {
    let payload: Vec<u8> = (0..=255).cycle().take(MAX_OPAQUE_PAYLOAD_LEN).collect();
    let opaque_payloads =
        OpaquePayloads::from_payloads([&payload, &payload, &payload]).expect("fits");
    assert_eq!(
        format!("{opaque_payloads:?}"),
        r#"OpaquePayloads { payload_len: 2048, payload_count: 3, prefix: "0001020304050607" }"#
    );
    assert_eq!(
        format!(
            "{:?}",
            OpaquePayloads::from_payloads([[0xab]]).expect("one byte")
        ),
        r#"OpaquePayloads { payload_len: 1, payload_count: 1, prefix: "ab" }"#
    );
}

/// The checked constructor and deserialization refuse no payloads, payloads
/// above the maximum and payloads of different lengths.
#[test]
fn opaque_payloads_are_checked() {
    let _init_guard = zakura_test::init();
    let opaque_payloads = sample_payloads(MAX_OPAQUE_PAYLOAD_LEN, 2);
    assert_eq!(
        (
            opaque_payloads.payload_len(),
            opaque_payloads.payload_count()
        ),
        (MAX_OPAQUE_PAYLOAD_LEN, 2)
    );
    assert_eq!(opaque_payloads.payloads().len(), 2);

    let empty = sample_payloads(0, 3);
    assert_eq!(empty.payloads().len(), 3);
    let json = serde_json::to_string(&empty).expect("empty payloads serialize");
    assert_eq!(json, "[[],[],[]]");
    assert_eq!(
        serde_json::from_str::<OpaquePayloads>(&json).expect("empty payloads deserialize"),
        empty
    );

    let none: [Vec<u8>; 0] = [];
    for (payloads, expected) in [
        (none.to_vec(), OpaquePayloadError::NoPayloads),
        (
            vec![vec![], vec![1]],
            OpaquePayloadError::UnequalLengths {
                expected: 0,
                index: 1,
                len: 1,
            },
        ),
        (
            vec![vec![0; MAX_OPAQUE_PAYLOAD_LEN + 1]],
            OpaquePayloadError::TooLong {
                len: MAX_OPAQUE_PAYLOAD_LEN + 1,
            },
        ),
        (
            vec![vec![0; 3], vec![0; 3], vec![0; 4]],
            OpaquePayloadError::UnequalLengths {
                expected: 3,
                index: 2,
                len: 4,
            },
        ),
        (
            vec![vec![0; 3], vec![]],
            OpaquePayloadError::UnequalLengths {
                expected: 3,
                index: 1,
                len: 0,
            },
        ),
    ] {
        assert_eq!(
            OpaquePayloads::from_payloads(&payloads),
            Err(expected),
            "{payloads:?}"
        );
        let json = serde_json::to_string(&payloads).expect("a list of byte lists");
        assert!(
            serde_json::from_str::<OpaquePayloads>(&json).is_err(),
            "{payloads:?}"
        );
    }
    let json = serde_json::to_string(&opaque_payloads).expect("payloads serialize");
    assert_eq!(
        serde_json::from_str::<OpaquePayloads>(&json).expect("valid payloads deserialize"),
        opaque_payloads
    );
}

//! Tests for JSON-RPC parameter decoding and response encoding.

use std::thread::{self, ThreadId};

use serde::{Serialize, Serializer};

use super::super::jsonrpc::{param_name_matches, ErrorObject, Id, MethodResponse};

/// Every RPC parameter name, with the snake case and lower camel case aliases that `jsonrpsee`
/// accepted for it, as `heck` 0.5 computes them.
const PARAM_NAMES: &[(&str, &str, &str)] = &[
    ("address_strings", "address_strings", "addressStrings"),
    (
        "raw_transaction_hex",
        "raw_transaction_hex",
        "rawTransactionHex",
    ),
    ("_allow_high_fees", "allow_high_fees", "allowHighFees"),
    ("hash_or_height", "hash_or_height", "hashOrHeight"),
    ("verbosity", "verbosity", "verbosity"),
    ("verbose", "verbose", "verbose"),
    ("pool", "pool", "pool"),
    ("start_index", "start_index", "startIndex"),
    ("limit", "limit", "limit"),
    ("txid", "txid", "txid"),
    ("block_hash", "block_hash", "blockHash"),
    ("request", "request", "request"),
    ("index", "index", "index"),
    ("parameters", "parameters", "parameters"),
    ("hex_data", "hex_data", "hexData"),
    ("_parameters", "parameters", "parameters"),
    ("num_blocks", "num_blocks", "numBlocks"),
    ("height", "height", "height"),
    ("address", "address", "address"),
    ("n", "n", "n"),
    ("include_mempool", "include_mempool", "includeMempool"),
    ("addr", "addr", "addr"),
    ("command", "command", "command"),
];

#[test]
fn param_names_match_their_aliases() {
    for &(name, snake_case, lower_camel_case) in PARAM_NAMES {
        for key in [name, snake_case, lower_camel_case] {
            assert!(
                param_name_matches(key, name),
                "{key:?} should name {name:?}"
            );
        }
    }
}

#[test]
fn param_names_do_not_match_other_keys() {
    for (key, name) in [
        ("hashorheight", "hash_or_height"),
        ("HashOrHeight", "hash_or_height"),
        ("hash_or_heights", "hash_or_height"),
        ("hash__or_height", "hash_or_height"),
        ("_hash_or_height", "hash_or_height"),
        ("hashOr", "hash_or_height"),
        ("__allow_high_fees", "_allow_high_fees"),
        ("AllowHighFees", "_allow_high_fees"),
        ("", "n"),
        ("N", "n"),
        ("raw_address", "address"),
    ] {
        assert!(
            !param_name_matches(key, name),
            "{key:?} should not name {name:?}"
        );
    }
}

/// A result that serializes as whether another thread than `caller` encodes it.
struct EncodedElsewhere {
    caller: ThreadId,
}

impl Serialize for EncodedElsewhere {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bool(thread::current().id() != self.caller)
    }
}

/// Only the encoding thread differs from [`MethodResponse::response`]: IDs, sizes and errors do not.
#[tokio::test]
async fn blocking_thread_response_matches_the_ordinary_response() {
    let caller = thread::current().id();
    let id = || Id::Str("a".into());

    let ordinary = MethodResponse::response(id(), &Ok(EncodedElsewhere { caller }), usize::MAX);
    assert_eq!(
        ordinary.as_str(),
        r#"{"jsonrpc":"2.0","id":"a","result":false}"#
    );
    let blocking = |result, max_size| {
        MethodResponse::response_on_blocking_thread::<EncodedElsewhere>(id(), result, max_size)
    };
    assert_eq!(
        blocking(Ok(EncodedElsewhere { caller }), usize::MAX)
            .await
            .as_str(),
        r#"{"jsonrpc":"2.0","id":"a","result":true}"#
    );

    let error = || ErrorObject::new(-5, "no such block");
    for (result, max_size) in [
        (Err(error()), usize::MAX),
        (Ok(EncodedElsewhere { caller }), 10),
    ] {
        let expected = MethodResponse::response(id(), &result, max_size);
        assert!(expected.is_error());
        assert_eq!(blocking(result, max_size).await.as_str(), expected.as_str());
    }
}

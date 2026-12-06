//! Tests for the PQ address encoding.

use serde::Deserialize;
use zcash_address::{
    unified::{self, Encoding as _},
    TryFromAddress as _,
};
use zcash_protocol::consensus::NetworkType;

use super::{PqAddress, PqAddressError};
use crate::{
    parameters::NetworkKind,
    primitives,
    transparent::{PqLock, PqParameters, PQ_COMMITMENT_BYTES},
};

#[derive(Deserialize)]
struct Vectors {
    probe: Probes,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
struct Probes {
    main: String,
    test: String,
    regtest: String,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    network: String,
    address: String,
    ua_valid: bool,
    lookup_eligible: bool,
    canonical: Option<String>,
    format: Option<u8>,
    scheme: Option<u8>,
    commitment_hex: Option<String>,
}

/// Common publishes these vectors in `crates/zcash_address/src/kind/unified/pq_ua_lookup_vectors.json`.
/// This file is a byte-identical copy from the pinned Common revision, so a Common pin bump
/// copies it again.
fn vectors() -> Vectors {
    serde_json::from_str(include_str!("pq_ua_lookup_vectors.json"))
        .expect("the vector file is valid JSON")
}

fn network_kind(name: &str) -> NetworkKind {
    match name {
        "main" => NetworkKind::Mainnet,
        "test" => NetworkKind::Testnet,
        "regtest" => NetworkKind::Regtest,
        other => panic!("unknown vector network {other:?}"),
    }
}

/// The lock the vectors use most: format 0, scheme 1 and the commitment `0x20..=0x3f`.
fn vector_lock() -> PqLock {
    let mut commitment = [0; PQ_COMMITMENT_BYTES];
    for (byte, value) in commitment.iter_mut().zip(0x20..=0x3f) {
        *byte = value;
    }
    PqLock {
        parameters: PqParameters::Bonsai,
        commitment,
    }
}

fn network_type(kind: NetworkKind) -> NetworkType {
    match kind {
        NetworkKind::Mainnet => NetworkType::Main,
        NetworkKind::Testnet => NetworkType::Test,
        NetworkKind::Regtest => NetworkType::Regtest,
    }
}

#[test]
fn addresses_match_the_shared_vectors() {
    let mut saw_orchard_and_pq = false;
    for case in vectors().cases {
        let network_kind = network_kind(&case.network);
        let expected_net = network_type(network_kind);
        let ua_valid = matches!(
            unified::Address::decode(&case.address),
            Ok((found, _, _)) if found == expected_net
        );
        assert_eq!(
            ua_valid, case.ua_valid,
            "{}/{}: payment UA validity mismatch",
            case.name, case.network,
        );
        // The node's conversion, which `validateaddress` and `z_validateaddress` apply to
        // the decoded address, adds no rule of its own, so it agrees with Common on every
        // case.
        let converted = unified::Address::decode(&case.address)
            .ok()
            .and_then(|(net, _, address)| primitives::Address::try_from_unified(net, address).ok());
        assert_eq!(
            converted.is_some_and(|address| address.network() == network_kind),
            case.ua_valid,
            "{}/{}: node address conversion mismatch",
            case.name,
            case.network,
        );
        if case.name == "orchard_and_pq" {
            saw_orchard_and_pq = true;
            assert!(case.ua_valid && !case.lookup_eligible);
        }

        let parsed = PqAddress::parse(&case.address, network_kind);

        if !case.lookup_eligible {
            assert!(parsed.is_err(), "{}: {parsed:?}", case.name);
            continue;
        }

        let address = parsed.unwrap_or_else(|error| panic!("{}: {error}", case.name));
        let receiver = address.receiver;
        assert_eq!(address.network_kind(), network_kind, "{}", case.name);
        assert_eq!(case.format, Some(0), "{}", case.name);
        assert_eq!(Some(receiver.scheme().byte()), case.scheme, "{}", case.name);
        assert_eq!(
            Some(hex::encode(receiver.commitment())),
            case.commitment_hex,
            "{}",
            case.name
        );
        let expected_lock =
            PqParameters::from_header(0, receiver.scheme().byte()).map(|parameters| PqLock {
                parameters,
                commitment: *receiver.commitment(),
            });
        assert_eq!(address.lock(), expected_lock, "{}", case.name);
        assert_eq!(Some(address.to_string()), case.canonical, "{}", case.name);
    }
    assert!(saw_orchard_and_pq, "shared vectors missing orchard_and_pq");
}

#[test]
fn the_zero_commitment_encodes_the_probe_strings() {
    let probe = vectors().probe;
    let lock = PqLock {
        parameters: PqParameters::Bonsai,
        commitment: [0; PQ_COMMITMENT_BYTES],
    };

    for (network_kind, expected) in [
        (NetworkKind::Mainnet, probe.main),
        (NetworkKind::Testnet, probe.test),
        (NetworkKind::Regtest, probe.regtest),
    ] {
        assert_eq!(PqAddress::new(network_kind, lock).to_string(), expected);
    }
}

#[test]
fn an_address_round_trips_through_strings_and_serde() {
    for network_kind in [
        NetworkKind::Mainnet,
        NetworkKind::Testnet,
        NetworkKind::Regtest,
    ] {
        let address = PqAddress::new(network_kind, vector_lock());
        let encoded = address.to_string();

        assert_eq!(PqAddress::parse(&encoded, network_kind), Ok(address));
        assert_eq!(encoded.parse(), Ok(address), "FromStr takes the network");
        assert_eq!(
            serde_json::to_value(address).unwrap(),
            serde_json::json!(encoded)
        );
        assert_eq!(
            serde_json::from_value::<PqAddress>(serde_json::json!(encoded)).unwrap(),
            address
        );
    }
}

#[test]
fn parse_refuses_another_networks_address() {
    let networks = [
        NetworkKind::Mainnet,
        NetworkKind::Testnet,
        NetworkKind::Regtest,
    ];
    for found in networks {
        let encoded = PqAddress::new(found, vector_lock()).to_string();
        for expected in networks.into_iter().filter(|other| *other != found) {
            assert_eq!(
                PqAddress::parse(&encoded, expected),
                Err(PqAddressError::WrongNetwork { expected, found })
            );
        }
    }
}

#[test]
fn parse_reports_strings_without_a_pq_prefix() {
    for not_pq in [
        "",
        "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs",
        "u1qqqq",
        // The withdrawn standalone encoding.
        "tpq1qpyqsjygeyy5nzw2pf9g4jctfw9ucrzv3nxs6nvdec8yark0pa8clsffmksu",
    ] {
        assert_eq!(
            PqAddress::parse(not_pq, NetworkKind::Mainnet),
            Err(PqAddressError::NotPqPrefix),
            "{not_pq:?}",
        );
    }
}

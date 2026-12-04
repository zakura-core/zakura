//! Tests for the PQ address encoding.

use bech32::{Bech32, Bech32m, ByteIterExt, Fe32, Fe32IterExt, Hrp};

use super::{PqAddress, PqAddressError, COMMITMENT_WORDS, DATA_WORDS, MAX_LENGTH};
use crate::{
    parameters::NetworkKind,
    transparent::{PqLock, PqParameters, PQ_COMMITMENT_BYTES, PQ_LOOKUP_KEY_BYTES},
};

/// The commitment of the shared test vectors: the bytes `0x20..=0x3f`.
fn vector_commitment() -> [u8; PQ_COMMITMENT_BYTES] {
    let mut commitment = [0; PQ_COMMITMENT_BYTES];
    for (byte, value) in commitment.iter_mut().zip(0x20..=0x3f) {
        *byte = value;
    }
    commitment
}

/// The lock of the shared test vectors: format 0, scheme 1, and [`vector_commitment`].
fn vector_lock() -> PqLock {
    PqLock {
        parameters: PqParameters::Bonsai,
        commitment: vector_commitment(),
    }
}

/// The shared test vectors: the address of [`vector_lock`] on each network. A reference
/// Bech32m implementation computed them independently, and ztreamer#402 uses the same
/// layout.
const VECTORS: [(NetworkKind, &str); 3] = [
    (
        NetworkKind::Mainnet,
        "tpq1qpyqsjygeyy5nzw2pf9g4jctfw9ucrzv3nxs6nvdec8yark0pa8clsffmksu",
    ),
    (
        NetworkKind::Testnet,
        "tpqtest1qpyqsjygeyy5nzw2pf9g4jctfw9ucrzv3nxs6nvdec8yark0pa8clssdm66m",
    ),
    (
        NetworkKind::Regtest,
        "tpqregtest1qpyqsjygeyy5nzw2pf9g4jctfw9ucrzv3nxs6nvdec8yark0pa8clspp39ym",
    ),
];

/// Returns the 5-bit word `value`.
fn word(value: u8) -> Fe32 {
    Fe32::try_from(value).unwrap()
}

/// Returns the data words of the shared test vectors, without the checksum.
fn vector_words() -> Vec<Fe32> {
    [word(0), word(1)]
        .into_iter()
        .chain(vector_commitment().into_iter().bytes_to_fes())
        .collect()
}

/// Encodes the 5-bit `words` as Bech32m with the human-readable part `prefix`.
fn bech32m_words(prefix: &str, words: &[Fe32]) -> String {
    words
        .iter()
        .copied()
        .with_checksum::<Bech32m>(&Hrp::parse(prefix).unwrap())
        .chars()
        .collect()
}

/// Encodes the bytes `data` as Bech32m with the human-readable part `prefix`.
fn bech32m(prefix: &str, data: &[u8]) -> String {
    bech32::encode::<Bech32m>(Hrp::parse(prefix).unwrap(), data).unwrap()
}

#[test]
fn addresses_match_the_shared_vectors() {
    let lock = vector_lock();
    assert_eq!(bech32m_words("tpq", &vector_words()), VECTORS[0].1);

    for (network_kind, encoded) in VECTORS {
        let (_, data) = encoded.split_once('1').unwrap();
        assert_eq!(data.len(), DATA_WORDS + 6, "{encoded}");

        let address = PqAddress::new(network_kind, lock);
        assert_eq!(address.to_string(), encoded);
        assert_eq!(PqAddress::parse(encoded, network_kind), Ok(address));
        assert_eq!(encoded.parse(), Ok(address));
        assert_eq!(
            PqAddress::parse(&encoded.to_uppercase(), network_kind),
            Ok(address),
            "Bech32m accepts an all-uppercase string",
        );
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
    for (found, encoded) in VECTORS {
        for (expected, _) in VECTORS.into_iter().filter(|(other, _)| *other != found) {
            assert_eq!(
                PqAddress::parse(encoded, expected),
                Err(PqAddressError::WrongNetwork { expected, found })
            );
        }
    }
}

#[test]
fn parse_refuses_a_bech32_checksum() {
    let encoded: String = vector_words()
        .into_iter()
        .with_checksum::<Bech32>(&Hrp::parse("tpq").unwrap())
        .chars()
        .collect();
    assert_eq!(
        PqAddress::parse(&encoded, NetworkKind::Mainnet),
        Err(PqAddressError::Checksum)
    );
}

#[test]
fn parse_refuses_a_changed_character() {
    let (_, encoded) = VECTORS[0];
    let changed = encoded.replacen("tpq1q", "tpq1p", 1);
    assert_eq!(
        PqAddress::parse(&changed, NetworkKind::Mainnet),
        Err(PqAddressError::Checksum)
    );
}

#[test]
fn parse_refuses_the_lookup_key_layout() {
    // The earlier layout regrouped the whole 34-byte lookup key, header bytes included.
    let lookup_key = vector_lock().lookup_key();
    assert_eq!(lookup_key.len(), PQ_LOOKUP_KEY_BYTES);
    let old = "tpq1qqqjqgfzyvjz2f389q5j52ev95hz7vp3xgengdfkxuurjw3m8s7nu0c56lcwg";
    assert_eq!(bech32m("tpq", &lookup_key), old);

    assert_eq!(
        PqAddress::parse(old, NetworkKind::Mainnet),
        Err(PqAddressError::Length(55))
    );
}

#[test]
fn parse_refuses_a_wrong_commitment_length() {
    let words = vector_words();
    let short = &words[..DATA_WORDS - 1];
    let long = [words.as_slice(), &[word(0)]].concat();
    for data in [short, &long, &words[..1], &[]] {
        assert_eq!(
            PqAddress::parse(&bech32m_words("tpq", data), NetworkKind::Mainnet),
            Err(PqAddressError::Length(data.len())),
            "{} commitment words",
            data.len().saturating_sub(2),
        );
    }
    assert_eq!(short.len() - 2, COMMITMENT_WORDS - 1);
    assert_eq!(long.len() - 2, COMMITMENT_WORDS + 1);
}

#[test]
fn parse_refuses_non_zero_padding() {
    for bit in [1, 2, 4, 8] {
        let mut words = vector_words();
        let last = words.last_mut().unwrap();
        *last = word(last.to_u8() | bit);

        assert_eq!(
            PqAddress::parse(&bech32m_words("tpq", &words), NetworkKind::Mainnet),
            Err(PqAddressError::Padding),
            "padding bit {bit}",
        );
    }
}

#[test]
fn parse_refuses_an_undefined_parameter_set() {
    for (format, scheme) in [(0, 0), (0, 2), (1, 1), (31, 31)] {
        let mut words = vector_words();
        words[0] = word(format);
        words[1] = word(scheme);
        assert_eq!(
            PqAddress::parse(&bech32m_words("tpq", &words), NetworkKind::Mainnet),
            Err(PqAddressError::UndefinedParameters { format, scheme })
        );
    }
}

#[test]
fn parse_refuses_a_string_over_the_bech32m_limit() {
    let words = [vector_words(), vec![word(0); 30]].concat();
    let encoded = bech32m_words("tpqregtest", &words);
    assert!(encoded.len() > MAX_LENGTH);

    assert_eq!(
        PqAddress::parse(&encoded, NetworkKind::Regtest),
        Err(PqAddressError::TooLong(encoded.len()))
    );
}

#[test]
fn parse_refuses_other_strings() {
    let tex = bech32m("tex", &[0; 20]);
    assert_eq!(
        PqAddress::parse(&tex, NetworkKind::Mainnet),
        Err(PqAddressError::UnknownPrefix("tex".to_string()))
    );
    assert_eq!(
        PqAddress::parse(
            &bech32m_words("tpqx", &vector_words()),
            NetworkKind::Mainnet
        ),
        Err(PqAddressError::UnknownPrefix("tpqx".to_string()))
    );

    for not_bech32 in [
        "",
        "tpq",
        "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs",
        &VECTORS[0].1.replacen('q', "Q", 1),
        &VECTORS[0].1.replacen("1qp", "1Qp", 1),
    ] {
        assert_eq!(
            PqAddress::parse(not_bech32, NetworkKind::Mainnet),
            Err(PqAddressError::Encoding),
            "{not_bech32:?}",
        );
    }
}

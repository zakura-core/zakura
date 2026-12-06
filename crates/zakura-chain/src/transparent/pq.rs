//! Post-quantum (PQ) transparent outputs and inputs, as the v7 transparent bundle
//! carries them after its legacy ones.
//!
//! A PQ output is not a script: it is a value, a `(format, scheme)` pair, and a 32-byte
//! commitment to the script that may spend it. The pair selects a signature parameter set
//! when the consensus rules define it at the block's height; see [`PqLock`]. PQ outputs
//! live in the same UTXO set as legacy outputs. PQ output `j` of transaction
//! `T` has the outpoint `(T, n + j)`, where `n` is the number of legacy transparent
//! outputs of `T`, and the coin records which kind it is so that a legacy input can only
//! spend a legacy coin and a PQ input only a PQ coin.

use crate::{
    amount::{Amount, NonNegative},
    transparent::{OutPoint, Script},
};

#[cfg(any(test, feature = "proptest-impl"))]
use proptest_derive::Arbitrary;

/// The commitment format that every defined parameter set uses.
const FORMAT_0: u8 = 0;

/// The length of a PQ output's commitment.
pub const PQ_COMMITMENT_BYTES: usize = 32;

/// The encoded size of a PQ output: an 8-byte value, a format byte, a scheme byte, and
/// the commitment.
pub const PQ_OUTPUT_BYTES: usize = 8 + 1 + 1 + PQ_COMMITMENT_BYTES;

/// The length of a PQ lookup key: a format byte, a scheme byte, and the commitment.
pub const PQ_LOOKUP_KEY_BYTES: usize = 1 + 1 + PQ_COMMITMENT_BYTES;

/// A defined `(format, scheme)` pair of a PQ output.
///
/// Each variant matches a parameter set of `zcash_transparent::pq::ParameterSet`, and a
/// test checks that the two lists stay the same. A pair that no variant names still
/// decodes: [`PqLock`] keeps the raw bytes, and the consensus rule
/// `zcash_primitives::transaction::v7::pq_parameters_at` rejects the pair at the block
/// height.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub enum PqParameters {
    /// Bonsai (ZPQ-SHA2-160): format 0, scheme 1.
    Bonsai,
}

impl PqParameters {
    /// Returns the parameter set that `(format, scheme)` selects, or `None` if no rules
    /// this node knows define the pair at any height.
    ///
    /// This ignores activation heights, so it is not the consensus rule; that is
    /// `zcash_primitives::transaction::v7::pq_parameters_at`, and a test checks that both
    /// define the same pairs.
    ///
    /// The database stores each PQ coin's pair as its two raw bytes and reads them back
    /// without this lookup, so a new pair leaves the database format unchanged. Releases
    /// before raw pairs panic on a stored pair they do not define: the first release that
    /// stores a new pair follows the database versioning rules for them.
    pub fn from_header(format: u8, scheme: u8) -> Option<Self> {
        match (format, scheme) {
            (FORMAT_0, 1) => Some(Self::Bonsai),
            _ => None,
        }
    }

    /// Returns the output's format byte.
    pub fn format(self) -> u8 {
        match self {
            Self::Bonsai => FORMAT_0,
        }
    }

    /// Returns the output's scheme byte.
    pub fn scheme(self) -> u8 {
        match self {
            Self::Bonsai => 1,
        }
    }
}

impl From<zcash_transparent::pq::ParameterSet> for PqParameters {
    fn from(parameters: zcash_transparent::pq::ParameterSet) -> Self {
        // Exhaustive, so a parameter set added to the library fails to build here until
        // it is added above.
        match parameters {
            zcash_transparent::pq::ParameterSet::Bonsai => Self::Bonsai,
        }
    }
}

impl From<PqParameters> for zcash_transparent::pq::ParameterSet {
    fn from(parameters: PqParameters) -> Self {
        match parameters {
            PqParameters::Bonsai => Self::Bonsai,
        }
    }
}

/// What a PQ coin is locked to: a `(format, scheme)` pair and a commitment to its
/// spending script.
///
/// The lock holds the pair as the two bytes its output encodes, whether or not any rules
/// define it. Every pair is well-framed, so a transaction with any pair decodes and
/// re-encodes to the same bytes and keeps its identifier. Whether the pair is valid
/// depends on the network and the height of the block:
/// `zcash_primitives::transaction::v7::pq_parameters_at` decides, and the transaction
/// verifier applies it to every PQ output and every spent PQ coin.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub struct PqLock {
    /// The output's format byte.
    pub format: u8,
    /// The output's scheme byte, within its format.
    pub scheme: u8,
    /// The commitment to the script that may spend the output.
    #[cfg_attr(any(test, feature = "proptest-impl"), serde(with = "hex"))]
    pub commitment: [u8; PQ_COMMITMENT_BYTES],
}

impl PqLock {
    /// Returns the lock with the pair that `parameters` selects.
    pub fn new(parameters: PqParameters, commitment: [u8; PQ_COMMITMENT_BYTES]) -> Self {
        Self {
            format: parameters.format(),
            scheme: parameters.scheme(),
            commitment,
        }
    }

    /// Returns the parameter set that the lock's pair selects, or `None` if no rules this
    /// node knows define the pair at any height. See [`PqParameters::from_header`].
    pub fn parameters(&self) -> Option<PqParameters> {
        PqParameters::from_header(self.format, self.scheme)
    }

    /// Returns the key that wallets and the node's PQ index look this lock up by: its
    /// format, its scheme, then its commitment, in PQ output order.
    pub fn lookup_key(&self) -> [u8; PQ_LOOKUP_KEY_BYTES] {
        let mut key = [0; PQ_LOOKUP_KEY_BYTES];
        key[0] = self.format;
        key[1] = self.scheme;
        key[2..].copy_from_slice(&self.commitment);
        key
    }

    /// Returns the lock that `key` names, whatever its pair.
    pub fn from_lookup_key(key: &[u8; PQ_LOOKUP_KEY_BYTES]) -> Self {
        let [format, scheme, commitment @ ..] = key;
        Self {
            format: *format,
            scheme: *scheme,
            commitment: *commitment,
        }
    }
}

/// A PQ output of the v7 transparent bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub struct PqOutput {
    /// The output's value.
    pub value: Amount<NonNegative>,
    /// What the output is locked to.
    pub lock: PqLock,
}

impl PqOutput {
    /// The size of an encoded PQ output: value, format, scheme and commitment.
    pub const SERIALIZED_SIZE: u32 = 8 + 1 + 1 + PQ_COMMITMENT_BYTES as u32;

    /// Returns the output's value.
    pub fn value(&self) -> Amount<NonNegative> {
        self.value
    }

    /// Returns `true` if the output is dust: worth less than relaying it and a spend of it
    /// costs, by the same rule as [`super::Output::is_dust`] with this output's encoded
    /// size. This is a mempool policy, not a consensus rule.
    pub fn is_dust(&self) -> bool {
        let threshold =
            3 * (super::ONE_THIRD_DUST_THRESHOLD_RATE * (Self::SERIALIZED_SIZE + 148) / 1000);
        self.value.zatoshis() < i64::from(threshold)
    }
}

/// A PQ input of the v7 transparent bundle: the PQ coin it spends, its sequence number,
/// and the script arguments that its authorizing data carries.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub struct PqInput {
    /// The PQ coin this input spends.
    pub outpoint: OutPoint,
    /// The input's sequence number.
    pub sequence: u32,
    /// The input's script, which its authorizing data carries after its `sighashInfo`.
    pub unlock_script: Script,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pq_outputs_below_the_dust_threshold_are_dust() {
        // 3 * (100 * (42 + 148) / 1000) = 57 zatoshis.
        let output = |value: u64| PqOutput {
            value: value.try_into().expect("valid"),
            lock: PqLock::new(PqParameters::Bonsai, [0; PQ_COMMITMENT_BYTES]),
        };
        assert!(output(56).is_dust());
        assert!(!output(57).is_dust());
    }

    #[test]
    // One parameter set today; the loop is where the next one goes.
    #[allow(clippy::single_element_loop)]
    fn parameters_match_the_library() {
        use zcash_transparent::pq::ParameterSet;
        for parameters in [PqParameters::Bonsai] {
            let library = ParameterSet::from(parameters);
            assert_eq!(parameters.scheme(), library.scheme());
            assert_eq!(
                ParameterSet::from_scheme(parameters.scheme()),
                Some(library)
            );
            assert_eq!(PqParameters::from(library), parameters);
        }
    }

    #[test]
    fn every_pair_selects_the_parameters_that_common_defines() {
        use zcash_primitives::transaction::v7::pq_parameters;
        use zcash_transparent::pq::ParameterSet;
        for format in 0..=u8::MAX {
            for scheme in 0..=u8::MAX {
                assert_eq!(
                    PqParameters::from_header(format, scheme).map(ParameterSet::from),
                    pq_parameters(format, scheme),
                    "{format} {scheme}"
                );
            }
        }
    }
}

#[cfg(test)]
mod lookup_key_tests {
    use super::*;

    #[test]
    fn lookup_keys_are_the_header_then_the_commitment() {
        let lock = PqLock::new(PqParameters::Bonsai, [7; PQ_COMMITMENT_BYTES]);
        let key = lock.lookup_key();

        assert_eq!(key[..2], [0, 1]);
        assert_eq!(key[2..], [7; PQ_COMMITMENT_BYTES]);
        assert_eq!(PqLock::from_lookup_key(&key), lock);
    }

    #[test]
    fn lookup_keys_keep_an_undefined_pair() {
        for (format, scheme) in [(0, 0), (0, 2), (1, 1), (0xff, 0xff)] {
            let mut key = [0; PQ_LOOKUP_KEY_BYTES];
            key[0] = format;
            key[1] = scheme;
            key[2..].copy_from_slice(&[7; PQ_COMMITMENT_BYTES]);
            let lock = PqLock::from_lookup_key(&key);
            assert_eq!((lock.format, lock.scheme), (format, scheme));
            assert_eq!(lock.parameters(), None, "{format} {scheme}");
            assert_eq!(lock.lookup_key(), key, "{format} {scheme}");
        }
    }
}

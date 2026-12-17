//! Post-quantum (PQ) transparent outputs and inputs, as the v7 transparent bundle
//! carries them after its legacy ones.
//!
//! A PQ output is not a script: it is a value, a `(format, scheme)` header that selects
//! a signature parameter set, and a 32-byte commitment to the script that may spend it.
//! PQ outputs live in the same UTXO set as legacy outputs. PQ output `j` of transaction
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
/// test checks that the two lists stay the same. A pair that no
/// variant names does not decode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub enum PqParameters {
    /// Bonsai (ZPQ-B2SB-160): format 0, scheme 1.
    Bonsai,
}

impl PqParameters {
    /// Returns the parameter set that `(format, scheme)` selects, or `None` if the pair
    /// is not defined.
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

/// What a PQ coin is locked to: a parameter set and a commitment to its spending script.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(test, feature = "proptest-impl"),
    derive(Arbitrary, serde::Serialize)
)]
pub struct PqLock {
    /// The parameter set the output's header selects.
    pub parameters: PqParameters,
    /// The commitment to the script that may spend the output.
    #[cfg_attr(any(test, feature = "proptest-impl"), serde(with = "hex"))]
    pub commitment: [u8; PQ_COMMITMENT_BYTES],
}

impl PqLock {
    /// Returns the key that wallets and the node's PQ index look this lock up by: its
    /// format, its scheme, then its commitment, in PQ output order.
    pub fn lookup_key(&self) -> [u8; PQ_LOOKUP_KEY_BYTES] {
        let mut key = [0; PQ_LOOKUP_KEY_BYTES];
        key[0] = self.parameters.format();
        key[1] = self.parameters.scheme();
        key[2..].copy_from_slice(&self.commitment);
        key
    }

    /// Returns the lock that `key` names, or `None` if its format and scheme pair is not
    /// defined.
    pub fn from_lookup_key(key: &[u8; PQ_LOOKUP_KEY_BYTES]) -> Option<Self> {
        let [format, scheme, commitment @ ..] = key;
        Some(Self {
            parameters: PqParameters::from_header(*format, *scheme)?,
            commitment: *commitment,
        })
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

/// How the PQ inputs of a v7 transaction are authorized, and the most PQ inputs that one
/// shared authorization covers, as the common library defines them.
pub use zcash_primitives::transaction::v7::{PqSighashVariant, MAX_SHARED_PQ_INPUTS};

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
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment: [0; PQ_COMMITMENT_BYTES],
            },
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
}

#[cfg(test)]
mod lookup_key_tests {
    use super::*;

    #[test]
    fn lookup_keys_are_the_header_then_the_commitment() {
        let lock = PqLock {
            parameters: PqParameters::Bonsai,
            commitment: [7; PQ_COMMITMENT_BYTES],
        };
        let key = lock.lookup_key();

        assert_eq!(key[..2], [0, 1]);
        assert_eq!(key[2..], [7; PQ_COMMITMENT_BYTES]);
        assert_eq!(PqLock::from_lookup_key(&key), Some(lock));
    }

    #[test]
    fn lookup_keys_with_an_undefined_header_name_no_lock() {
        for (format, scheme) in [(0, 0), (0, 2), (1, 1), (0xff, 0xff)] {
            let mut key = [0; PQ_LOOKUP_KEY_BYTES];
            key[0] = format;
            key[1] = scheme;
            assert_eq!(PqLock::from_lookup_key(&key), None, "{format} {scheme}");
        }
    }
}

//! The sighash variant 0 signature digests of [ZIP 248].
//!
//! Every v7 signature commits to the transaction identifier, to the amounts and script
//! public keys of all spent legacy transparent outputs, to the post-quantum (PQ) coins
//! that all PQ inputs spend, to the bundle that contains it, and to its position in that
//! bundle. `zcash_primitives` computes these digests, the same implementation that
//! signers use; this module holds them for the verifier.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use crate::transaction::{HashType, SigHash};

/// A v7 bundle whose signatures are Sapling or Orchard-protocol signatures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShieldedBundle {
    /// The Sapling bundle.
    Sapling,
    /// The Orchard bundle.
    Orchard,
    /// The Ironwood bundle.
    Ironwood,
}

/// The digests that the signatures of one Sapling, Orchard, or Ironwood bundle of a v7
/// transaction sign, for that bundle's batch validator.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShieldedSighashes {
    spend_auth: Vec<[u8; 32]>,
    binding: [u8; 32],
}

impl ShieldedSighashes {
    /// Returns the digest that the spend authorization signature of the spend or action
    /// at `index` signs, or `None` if the bundle has no such spend or action.
    pub fn spend_auth(&self, index: usize) -> Option<[u8; 32]> {
        self.spend_auth.get(index).copied()
    }

    /// Returns the digest that the bundle's binding signature signs.
    pub fn binding(&self) -> [u8; 32] {
        self.binding
    }
}

impl From<zcash_primitives::transaction::sighash::V7ShieldedSighashes> for ShieldedSighashes {
    fn from(sighashes: zcash_primitives::transaction::sighash::V7ShieldedSighashes) -> Self {
        Self {
            spend_auth: sighashes.spend_auth().to_vec(),
            binding: sighashes.binding(),
        }
    }
}

impl From<ShieldedSighashes> for ::orchard::bundle::SignatureDigests {
    fn from(sighashes: ShieldedSighashes) -> Self {
        Self::per_signature(sighashes.spend_auth, sighashes.binding)
    }
}

impl From<ShieldedSighashes> for sapling_crypto::bundle::SignatureDigests {
    fn from(sighashes: ShieldedSighashes) -> Self {
        Self::per_signature(sighashes.spend_auth, sighashes.binding)
    }
}

/// The digests that the legacy transparent and shielded signatures of a v7 transaction
/// sign, computed once by `zcash_primitives` when the transaction's
/// [`SigHasher`](crate::transaction::SigHasher) is made.
///
/// It holds no digests if the spent outputs or PQ coins do not match the inputs, so that
/// no signature can be checked.
#[derive(Clone, Debug, Default)]
pub(crate) struct V7SighashCache {
    /// The digest of each legacy transparent input's `SIGHASH_ALL` signature, in input
    /// order, or `None` for an input whose position does not fit in two bytes.
    transparent: Vec<Option<SigHash>>,
    sapling: Option<ShieldedSighashes>,
    orchard: Option<ShieldedSighashes>,
    ironwood: Option<ShieldedSighashes>,
}

impl V7SighashCache {
    /// Holds the digests of each legacy transparent input's signature, and of the
    /// signatures of each shielded bundle the transaction has.
    pub(crate) fn new(
        transparent: Vec<Option<SigHash>>,
        sapling: Option<ShieldedSighashes>,
        orchard: Option<ShieldedSighashes>,
        ironwood: Option<ShieldedSighashes>,
    ) -> Self {
        Self {
            transparent,
            sapling,
            orchard,
            ironwood,
        }
    }

    /// Returns the digest of the signature on the transparent input at `input_index`, or
    /// `None` if variant 0 cannot sign it: variant 0 signatures use `SIGHASH_ALL` only.
    pub(crate) fn transparent(&self, hash_type: HashType, input_index: usize) -> Option<SigHash> {
        if hash_type != HashType::ALL {
            return None;
        }
        *self.transparent.get(input_index)?
    }

    /// Returns the digests of every signature of `bundle`, or `None` if the transaction
    /// has no such bundle or its spent outputs or PQ coins do not match its inputs.
    pub(crate) fn shielded(&self, bundle: ShieldedBundle) -> Option<ShieldedSighashes> {
        match bundle {
            ShieldedBundle::Sapling => &self.sapling,
            ShieldedBundle::Orchard => &self.orchard,
            ShieldedBundle::Ironwood => &self.ironwood,
        }
        .clone()
    }
}

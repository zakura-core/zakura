//! The sighash variant 0 signature digest of [ZIP 248].
//!
//! Every v7 signature commits to the transaction identifier, to the amounts and script
//! public keys of all spent legacy transparent outputs, to the bundle that contains it,
//! and to its position in that bundle. The shared prefix is hashed once per transaction, and
//! each signature continues a copy of that hash state.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use blake2b_simd::State;

use crate::{
    serialization::ZcashSerialize,
    transaction::{
        zip244::{self, finalize_node_hash, hasher},
        HashType, SigHash, Transaction,
    },
    transparent,
};

use super::{
    codec::{prevout_input, SIGHASH_VARIANT_0},
    digest::write_bundle_id,
    registry::BundleKind,
    V7Ref,
};

/// `signature_digest` personalization.
const SIGHASH_V7_PERSONALIZATION: &[u8; 16] = b"ZcashSigHash_v7_";
/// The tag that each post-quantum (PQ) input signature commits to right after the
/// transparent bundle's identifier. Legacy and PQ inputs both sign under that identifier,
/// and the tag keeps their digests apart. It matches the common library's.
const PQ_SIGNATURE_TAG: &[u8; 16] = b"ZTxPqSigContext_";
/// The digest of every PQ coin a transaction spends, which each PQ input signature
/// commits to after the tag.
const PQ_SPENT_OUTPUTS_PERSONALIZATION: &[u8; 16] = b"ZTxPqSpentOutHsh";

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

impl ShieldedBundle {
    fn kind(self) -> BundleKind {
        match self {
            Self::Sapling => BundleKind::Sapling,
            Self::Orchard => BundleKind::Orchard,
            Self::Ironwood => BundleKind::Ironwood,
        }
    }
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

/// The data of a v7 transaction that its signature digests reuse.
#[derive(Clone, Debug)]
pub(crate) struct V7SighashCache {
    /// S.1 through S.4, or `None` if the spent outputs do not match the inputs, so that
    /// no signature can be checked.
    prefix: Option<State>,
    /// Each transparent input's signature context (S.7), or `None` if its position does
    /// not fit in two bytes.
    transparent_contexts: Vec<Option<Vec<u8>>>,
    /// Each PQ input's signature context, or empty until
    /// [`Self::with_pq_previous_outputs`] supplies the PQ coins the inputs spend.
    pq_contexts: Vec<Option<Vec<u8>>>,
    /// The digest of the PQ coins the PQ inputs spend, once
    /// [`Self::with_pq_previous_outputs`] supplies them.
    pq_spent_outputs: Option<[u8; 32]>,
    sapling_spends: Option<usize>,
    orchard_actions: Option<usize>,
    ironwood_actions: Option<usize>,
}

impl V7SighashCache {
    /// Precomputes the digests shared by every signature of a v7 transaction, or returns
    /// `None` for other versions.
    ///
    /// `previous_outputs` must contain the output each transparent input spends, in input
    /// order.
    pub(crate) fn new(tx: &Transaction, previous_outputs: &[transparent::Output]) -> Option<Self> {
        let v7 = V7Ref::of(tx)?;
        let spent_outputs_match = previous_outputs.len() == v7.inputs.len();
        let prefix = spent_outputs_match.then(|| {
            let mut h = hasher(SIGHASH_V7_PERSONALIZATION);
            h.update(&[SIGHASH_VARIANT_0]);
            h.update(&v7.txid_digest());
            h.update(zip244::hash_amounts(previous_outputs).as_bytes());
            h.update(zip244::hash_scriptpubkeys(previous_outputs).as_bytes());
            h
        });
        let transparent_contexts = v7
            .inputs
            .iter()
            .zip(previous_outputs)
            .enumerate()
            .map(|(index, (input, previous_output))| {
                transparent_context(input, previous_output, index)
            })
            .collect();
        Some(Self {
            prefix,
            transparent_contexts,
            pq_contexts: Vec::new(),
            pq_spent_outputs: None,
            sapling_spends: v7.sapling.map(|b| b.spends().count()),
            orchard_actions: v7.orchard.map(|b| b.actions.len()),
            ironwood_actions: v7.ironwood.map(|b| b.actions.len()),
        })
    }

    fn digest(&self, bundle: BundleKind, context: &[u8]) -> Option<[u8; 32]> {
        let mut h = self.prefix.clone()?;
        write_bundle_id(&mut h, bundle);
        h.update(context);
        Some(finalize_node_hash(h))
    }

    /// Returns the digest of the signature on the transparent input at `input_index`, or
    /// `None` if variant 0 cannot sign it: variant 0 signatures use `SIGHASH_ALL` only.
    pub(crate) fn transparent(&self, hash_type: HashType, input_index: usize) -> Option<SigHash> {
        if hash_type != HashType::ALL {
            return None;
        }
        let context = self.transparent_contexts.get(input_index)?.as_ref()?;
        self.digest(BundleKind::Transparent, context).map(SigHash)
    }

    /// Adds the signature context of each PQ input of `tx`, given the PQ coin each one
    /// spends, in PQ input order. If the coins do not match the inputs, no PQ input
    /// signature can be checked.
    pub(crate) fn with_pq_previous_outputs(
        mut self,
        tx: &Transaction,
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Self {
        let inputs = tx.pq_inputs();
        let matches = inputs.len() == previous_pq_outputs.len();
        self.pq_spent_outputs = matches.then(|| {
            let mut h = hasher(PQ_SPENT_OUTPUTS_PERSONALIZATION);
            for output in previous_pq_outputs {
                h.update(&output.value.zatoshis().to_le_bytes());
                h.update(&[
                    output.lock.parameters.format(),
                    output.lock.parameters.scheme(),
                ]);
                h.update(&output.lock.commitment);
            }
            finalize_node_hash(h)
        });
        self.pq_contexts = if matches {
            inputs
                .iter()
                .zip(previous_pq_outputs)
                .enumerate()
                .map(|(index, (input, previous_output))| pq_context(input, previous_output, index))
                .collect()
        } else {
            Vec::new()
        };
        self
    }

    /// Returns the digest that the PQ input at `input_index` signs, or `None` if there is
    /// no such input, its spent PQ coin was not supplied, or `hash_type` is not
    /// `SIGHASH_ALL`, the only type variant 0 signs.
    pub(crate) fn pq_input(&self, hash_type: HashType, input_index: usize) -> Option<SigHash> {
        if hash_type != HashType::ALL {
            return None;
        }
        let context = self.pq_contexts.get(input_index)?.as_ref()?;
        let mut h = self.prefix.clone()?;
        write_bundle_id(&mut h, BundleKind::Transparent);
        h.update(PQ_SIGNATURE_TAG);
        h.update(&self.pq_spent_outputs?);
        h.update(context);
        Some(SigHash(finalize_node_hash(h)))
    }

    /// Returns the digests of every signature of `bundle`, or `None` if the transaction
    /// has no such bundle or its spent outputs do not match its inputs.
    pub(crate) fn shielded(&self, bundle: ShieldedBundle) -> Option<ShieldedSighashes> {
        let count = match bundle {
            ShieldedBundle::Sapling => self.sapling_spends,
            ShieldedBundle::Orchard => self.orchard_actions,
            ShieldedBundle::Ironwood => self.ironwood_actions,
        }?;
        let spend_auth = (0..count)
            .map(|index| self.digest(bundle.kind(), &u16::try_from(index).ok()?.to_le_bytes()))
            .collect::<Option<_>>()?;
        Some(ShieldedSighashes {
            spend_auth,
            binding: self.digest(bundle.kind(), &[])?,
        })
    }
}

/// S.7 for a transparent input: its previous output, value, script public key, sequence
/// number, and two-byte position.
fn transparent_context(
    input: &transparent::Input,
    previous_output: &transparent::Output,
    index: usize,
) -> Option<Vec<u8>> {
    let (outpoint, sequence) = prevout_input(input).ok()?;
    let index = u16::try_from(index).ok()?;
    let mut context = Vec::new();
    outpoint
        .zcash_serialize(&mut context)
        .expect("writing to a Vec cannot fail");
    context.extend_from_slice(&previous_output.value.zatoshis().to_le_bytes());
    previous_output
        .lock_script
        .zcash_serialize(&mut context)
        .expect("writing to a Vec cannot fail");
    context.extend_from_slice(&sequence.to_le_bytes());
    context.extend_from_slice(&index.to_le_bytes());
    Some(context)
}

/// The signature context of a PQ input: its previous output, the spent coin's value,
/// format, scheme and commitment, its sequence number, and its two-byte position among the
/// PQ inputs. Its digest is the shared v7 prefix, the transparent bundle's identifier,
/// the PQ signature tag, the digest of every spent PQ coin, then this context, as the
/// common library computes it. The tag keeps it from ever equalling a legacy input's.
fn pq_context(
    input: &transparent::PqInput,
    previous_output: &transparent::PqOutput,
    index: usize,
) -> Option<Vec<u8>> {
    let index = u16::try_from(index).ok()?;
    let mut context = Vec::new();
    input
        .outpoint
        .zcash_serialize(&mut context)
        .expect("writing to a Vec cannot fail");
    context.extend_from_slice(&previous_output.value.zatoshis().to_le_bytes());
    context.push(previous_output.lock.parameters.format());
    context.push(previous_output.lock.parameters.scheme());
    context.extend_from_slice(&previous_output.lock.commitment);
    context.extend_from_slice(&input.sequence.to_le_bytes());
    context.extend_from_slice(&index.to_le_bytes());
    Some(context)
}

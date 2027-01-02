//! The sighash variant 0 signature digest of [ZIP 248].
//!
//! Every v7 signature commits to the transaction identifier, to the amounts and script
//! public keys of all spent legacy transparent outputs, to the post-quantum (PQ) coins
//! that all PQ inputs spend, to the bundle that contains it, and to its position in that
//! bundle. The shared prefix is hashed once per transaction, and each signature continues
//! a copy of that hash state.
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
    codec::{prevout_input, write_pq_output, SIGHASH_VARIANT_0},
    digest::write_bundle_id,
    registry::BundleKind,
    V7Ref,
};

/// `signature_digest` personalization.
const SIGHASH_V7_PERSONALIZATION: &[u8; 16] = b"ZcashSigHash_v7_";
/// S.4b `pq_spent_outputs_digest` personalization.
const PQ_SPENT_OUTPUTS_PERSONALIZATION: &[u8; 16] = b"ZTxPqSpentOutHsh";
/// Tag prefixing a post-quantum input's signature context in the transparent bundle.
const PQ_SIGNATURE_CONTEXT_TAG: &[u8; 16] = b"ZTxPqSigContext_";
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
    /// S.1 through S.4b, or `None` if the spent outputs or PQ coins do not match the
    /// inputs, so that no signature can be checked.
    prefix: Option<State>,
    /// Each transparent input's signature context (S.7), or `None` if its position does
    /// not fit in two bytes.
    transparent_contexts: Vec<Option<Vec<u8>>>,
    /// The Sapling bundle and its spend count, if the transaction has one.
    sapling: Option<(BundleKind, usize)>,
    /// The Orchard bundle and its action count, if the transaction has one.
    orchard: Option<(BundleKind, usize)>,
    /// The Ironwood bundle, with the variant whose identifier its signatures commit to,
    /// and its action count, if the transaction has one.
    ironwood: Option<(BundleKind, usize)>,
}

impl V7SighashCache {
    /// Precomputes the digests shared by every signature of a v7 transaction, or returns
    /// `None` for other versions and for transactions with no encoding.
    ///
    /// `previous_outputs` must contain the output each legacy transparent input spends, in
    /// input order, and `previous_pq_outputs` the coin each PQ input spends, in PQ input
    /// order. If either does not have one entry per input, no signature has a digest.
    pub(crate) fn new_with_txid(
        tx: &Transaction,
        txid: Option<crate::transaction::Hash>,
        previous_outputs: &[transparent::Output],
        previous_pq_outputs: &[transparent::PqOutput],
    ) -> Option<Self> {
        let v7 = V7Ref::of(tx)?;
        let txid = if v7.contains_pq_shielded_bundles() {
            v7.txid()?
        } else {
            txid.or_else(|| v7.txid())?
        };
        let spent_outputs_match = previous_outputs.len() == v7.inputs.len()
            && previous_pq_outputs.len() == v7.fields.pq_inputs.len();
        let prefix = spent_outputs_match.then(|| {
            let mut h = hasher(SIGHASH_V7_PERSONALIZATION);
            h.update(&[SIGHASH_VARIANT_0]);
            h.update(&txid.0);
            h.update(zip244::hash_amounts(previous_outputs).as_bytes());
            h.update(zip244::hash_scriptpubkeys(previous_outputs).as_bytes());
            // Every signature, legacy, PQ or shielded, commits to the PQ coins spent, so a
            // host cannot describe them to two signers of one transaction in two ways.
            h.update(pq_spent_outputs_digest(previous_pq_outputs).as_bytes());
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
            sapling: v7
                .sapling
                .and_then(super::PoolBundle::standard)
                .map(|b| (BundleKind::Sapling, b.spends().count())),
            orchard: v7
                .orchard
                .and_then(super::PoolBundle::standard)
                .map(|b| (BundleKind::Orchard, b.actions.len())),
            ironwood: v7
                .ironwood
                .and_then(super::PoolBundle::standard)
                .map(|b| (BundleKind::Ironwood, b.actions.len())),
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

    /// Returns the digest that a v7 post-quantum (PQ) signature on `input` at
    /// `input_index` signs, spending `previous_output` (ZIP 248 sighash variant 0).
    pub(crate) fn pq(
        &self,
        input: &transparent::PqInput,
        previous_output: &transparent::PqOutput,
        input_index: usize,
    ) -> Option<SigHash> {
        let index = u16::try_from(input_index).ok()?;
        let mut context = [0u8; 100];
        {
            let mut cursor = std::io::Cursor::new(&mut context[..]);
            std::io::Write::write_all(&mut cursor, PQ_SIGNATURE_CONTEXT_TAG)
                .expect("16-byte tag fits in 100-byte context");
            input
                .outpoint
                .zcash_serialize(&mut cursor)
                .expect("36-byte outpoint fits in 100-byte context");
            write_pq_output(previous_output, &mut cursor)
                .expect("42-byte PQ output fits in 100-byte context");
            std::io::Write::write_all(&mut cursor, &input.sequence.to_le_bytes())
                .expect("4-byte sequence fits in 100-byte context");
            std::io::Write::write_all(&mut cursor, &index.to_le_bytes())
                .expect("2-byte index fits in 100-byte context");
            debug_assert_eq!(cursor.position(), 100);
        }
        self.digest(BundleKind::Transparent, &context).map(SigHash)
    }

    /// Returns the digests of every signature of `bundle`, or `None` if the transaction
    /// has no such bundle or its spent outputs or PQ coins do not match its inputs.
    pub(crate) fn shielded(&self, bundle: ShieldedBundle) -> Option<ShieldedSighashes> {
        let (kind, count) = match bundle {
            ShieldedBundle::Sapling => self.sapling,
            ShieldedBundle::Orchard => self.orchard,
            ShieldedBundle::Ironwood => self.ironwood,
        }?;
        let spend_auth = (0..count)
            .map(|index| self.digest(kind, &u16::try_from(index).ok()?.to_le_bytes()))
            .collect::<Option<_>>()?;
        Some(ShieldedSighashes {
            spend_auth,
            binding: self.digest(kind, &[])?,
        })
    }
}

/// S.4b `pq_spent_outputs_digest`: a BLAKE2b-256 hash of each spent PQ coin as a PQ
/// output is encoded (value as 8 little-endian bytes, format, scheme and commitment), in
/// PQ input order, with no count. Without PQ inputs it is the hash of no bytes.
fn pq_spent_outputs_digest(previous_pq_outputs: &[transparent::PqOutput]) -> blake2b_simd::Hash {
    let mut h = hasher(PQ_SPENT_OUTPUTS_PERSONALIZATION);
    for coin in previous_pq_outputs {
        write_pq_output(coin, &mut h).expect("writing to a hash state cannot fail");
    }
    h.finalize()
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

//! The v7 transaction identifier and authorizing data commitment of [ZIP 248].
//!
//! Each bundle in `mEffectBundles` and `mAuthBundles` contributes a digest tagged with
//! its type and variant; absent bundles contribute nothing. The bundle digests reuse the
//! ZIP 244 and ZIP 229 hashing in [`super::super::zip244`] wherever ZIP 248 commits to
//! the same data, and the v7 roots are new.
//!
//! [ZIP 248]: https://zips.z.cash/zip-0248

use std::io::{self, Write as _};

use blake2b_simd::State;

use crate::{
    orchard,
    serialization::{CompactSizeMessage, ZcashSerialize},
    transaction::zip244::{
        self, finalize_node_hash, hasher, BundleCommitmentFormat, HashWriter, Zip244Version,
        ZCASH_AUTH_PERSONALIZATION_PREFIX, ZCASH_TX_PERSONALIZATION_PREFIX,
    },
    transaction::{serialize::header_field, AuthDigest, Transaction, UnminedTx},
};

use super::{
    codec::{self, Pool, V7_VERSION_GROUP_ID},
    registry::{BundleKind, IronwoodVariant},
    V7Ref,
};

/// T.1 `header_digest`. It differs from ZIP 244's because v7 has no common lock time.
const HEADERS_PERSONALIZATION: &[u8; 16] = b"ZTxIdHeadersH_v7";
/// T.3.0 `transparent_effects_digest`. It differs from ZIP 244's because it commits to
/// the lock time.
const TRANSPARENT_EFFECTS_PERSONALIZATION: &[u8; 16] = b"ZTxIdTranspaH_v7";
/// T.2 `value_pool_deltas_digest`.
const VALUE_POOL_DELTAS_PERSONALIZATION: &[u8; 16] = b"ZTxIdVPDeltaHash";
/// T.3 `effects_bundles_digest`.
const EFFECTS_BUNDLES_PERSONALIZATION: &[u8; 16] = b"ZTxIdEffBnd_Hash";
/// T.3.1 `coinbase_effects_digest`.
const COINBASE_PERSONALIZATION: &[u8; 16] = b"ZTxIdCoinbasHash";
/// T.3.2 `sapling_effects_digest`.
const SAPLING_EFFECTS_PERSONALIZATION: &[u8; 16] = b"ZTxIdSaplingH_v7";
/// T.3.3 `orchard_effects_digest`.
const ORCHARD_EFFECTS_PERSONALIZATION: &[u8; 16] = b"ZTxIdOrchardH_v7";
/// T.3.4 `ironwood_effects_digest`.
const IRONWOOD_EFFECTS_PERSONALIZATION: &[u8; 16] = b"ZTxIdIronwd_Hash";
/// `ironwood_opaque_payloads_digest`, the last input to T.3.4 for the opaque payload variant of the
/// Ironwood bundle. It hashes the payload length and the hash of each payload.
const IRONWOOD_OPAQUE_PAYLOADS_PERSONALIZATION: &[u8; 16] = b"ZTxIdIrnPaylList";
/// The hash of one opaque payload, an input to `ironwood_opaque_payloads_digest`.
const IRONWOOD_OPAQUE_PAYLOAD_PERSONALIZATION: &[u8; 16] = b"ZTxIdIrnPaylLeaf";
/// `pq_effects_digest`, the last input to T.3.0 `transparent_effects_digest`. It hashes
/// the post-quantum (PQ) part of the transparent effecting data as it is encoded, from
/// the PQ input count to the last PQ output. PQ inputs and outputs are not in ZIP 248
/// yet; this matches the common library's personalization.
const PQ_EFFECTS_PERSONALIZATION: &[u8; 16] = b"ZTxIdPqTrnspHash";
/// A.1 `auth_bundles_digest`.
const AUTH_BUNDLES_PERSONALIZATION: &[u8; 16] = b"ZTxAuthBnd__Hash";
/// A.1.0 commits to the legacy sighash information and scripts, followed by the PQ auth digest.
const TRANSPARENT_AUTH_PERSONALIZATION: &[u8; 16] = b"ZTxAuthTransH_v7";
/// A.1.2 `sapling_auth_digest`.
const SAPLING_AUTH_PERSONALIZATION: &[u8; 16] = b"ZTxAuthSapliH_v7";
/// A.1.3 `orchard_auth_digest`.
const ORCHARD_AUTH_PERSONALIZATION: &[u8; 16] = b"ZTxAuthOrchaH_v7";
/// A.1.4 `ironwood_auth_digest`.
const IRONWOOD_AUTH_PERSONALIZATION: &[u8; 16] = b"ZTxAuthIrnwdHash";
/// `pq_auth_digest`, the last input to A.1.0 `transparent_auth_digest`. It hashes the
/// PQ inputs' authorizing records as they are encoded, with the common library's
/// personalization.
const PQ_AUTH_PERSONALIZATION: &[u8; 16] = b"ZTxAuthPqTrnHash";

/// The `header` field of every v7 transaction.
const V7_HEADER: u32 = header_field(true, zcash_protocol::constants::V7_TX_VERSION);

/// Hashes the encoding that `write` produces.
fn hash_encoding(
    personalization: &[u8; 16],
    write: impl FnOnce(&mut HashWriter<'_>) -> io::Result<()>,
) -> [u8; 32] {
    let mut h = hasher(personalization);
    write(&mut HashWriter(&mut h)).expect(
        "Transaction::V7 holds only PrevOut inputs, as the decoder produces, \
         and writing to a hash cannot fail",
    );
    finalize_node_hash(h)
}

/// Hashes a bundle's type and variant in their encoding.
pub(super) fn write_bundle_id(state: &mut State, bundle: BundleKind) {
    codec::write_bundle_id(&mut HashWriter(state), bundle)
        .expect("registered bundle identifiers fit in a compactSize, and hashing cannot fail");
}

fn branch_personalization(prefix: &[u8; 12], consensus_branch_id: u32) -> [u8; 16] {
    let mut personalization = [0; 16];
    personalization[..12].copy_from_slice(prefix);
    personalization[12..].copy_from_slice(&consensus_branch_id.to_le_bytes());
    personalization
}

impl V7Ref<'_> {
    fn consensus_branch_id(&self) -> u32 {
        u32::from(
            self.network_upgrade
                .branch_id()
                .expect("Transaction::V7 requires NU8 or later, which has a consensus branch ID"),
        )
    }

    /// T.1 `header_digest`.
    fn header_digest(&self) -> [u8; 32] {
        hash_encoding(HEADERS_PERSONALIZATION, |w| {
            use byteorder::{LittleEndian, WriteBytesExt};
            w.write_u32::<LittleEndian>(V7_HEADER)?;
            w.write_u32::<LittleEndian>(V7_VERSION_GROUP_ID)?;
            w.write_u32::<LittleEndian>(self.consensus_branch_id())?;
            w.write_u32::<LittleEndian>(self.expiry_height.0)
        })
    }

    /// T.2 `value_pool_deltas_digest`.
    fn value_pool_deltas_digest(&self) -> [u8; 32] {
        let mut h = hasher(VALUE_POOL_DELTAS_PERSONALIZATION);
        for (bundle, value) in self.pool_deltas().nonzero(self.ironwood_variant()) {
            write_bundle_id(&mut h, bundle);
            h.update(&value.zatoshis().to_le_bytes());
        }
        finalize_node_hash(h)
    }

    /// The `bundle_effects_digest` of each bundle in `mEffectBundles`, in encoding order.
    pub(super) fn effects_digests(&self) -> Vec<(BundleKind, [u8; 32])> {
        let mut digests = Vec::new();
        if self.has_transparent_effects() {
            // T.3.0: ZIP 244's transparent digest of a present bundle over the legacy
            // inputs and outputs, then the digest of the PQ ones, which it always
            // includes, even for two zero counts.
            let mut h = hasher(TRANSPARENT_EFFECTS_PERSONALIZATION);
            h.update(zip244::hash_prevouts(self.inputs).as_bytes());
            h.update(zip244::hash_sequence(self.inputs).as_bytes());
            h.update(zip244::hash_outputs(self.outputs).as_bytes());
            h.update(&self.pq_effects_digest());
            if self.has_transparent_auth() {
                self.lock_time
                    .zcash_serialize(&mut HashWriter(&mut h))
                    .expect("hashing cannot fail");
            }
            digests.push((BundleKind::Transparent, finalize_node_hash(h)));
        }
        if let Some(coinbase) = &self.fields.coinbase {
            // T.3.1 hashes the fields in their encoding.
            digests.push((
                BundleKind::Coinbase,
                hash_encoding(COINBASE_PERSONALIZATION, |w| {
                    codec::write_coinbase(coinbase, w)
                }),
            ));
        }
        if let Some(sapling) = self.sapling {
            // T.3.2: the ZIP 229 spends and outputs digests, without the value balance.
            let mut h = hasher(SAPLING_EFFECTS_PERSONALIZATION);
            h.update(zip244::hash_sapling_spends(sapling, Zip244Version::V6).as_bytes());
            h.update(zip244::hash_sapling_outputs(sapling).as_bytes());
            digests.push((BundleKind::Sapling, finalize_node_hash(h)));
        }
        for (pool, data) in self.orchard_protocol_bundles() {
            digests.push((pool.kind(), orchard_effects_digest(data, pool)));
        }
        digests
    }

    /// The `bundle_auth_digest` of each bundle in `mAuthBundles`, in encoding order.
    pub(super) fn auth_digests(&self) -> Vec<(BundleKind, [u8; 32])> {
        self.auth_digests_with(|| self.pq_auth_digest())
    }

    fn auth_digests_with(&self, pq_auth: impl FnOnce() -> [u8; 32]) -> Vec<(BundleKind, [u8; 32])> {
        let mut digests = Vec::new();
        if self.has_transparent_auth() {
            // A.1.0 hashes each legacy input's sighashInfo and scriptSig, as they are
            // encoded, then the digest of the PQ inputs' records, which it always
            // includes, even when there are none.
            digests.push((
                BundleKind::Transparent,
                hash_encoding(TRANSPARENT_AUTH_PERSONALIZATION, |w| {
                    self.write_transparent_auth(w)?;
                    w.write_all(&pq_auth())
                }),
            ));
        }
        if let Some(sapling) = self.sapling {
            // A.1.2 hashes the authorizing data as it is encoded.
            digests.push((
                BundleKind::Sapling,
                hash_encoding(SAPLING_AUTH_PERSONALIZATION, |w| {
                    codec::write_sapling_auth(sapling, w)
                }),
            ));
        }
        for (pool, data) in self.orchard_protocol_bundles() {
            digests.push((pool.kind(), orchard_auth_digest(data, pool)));
        }
        digests
    }

    /// `pq_effects_digest`: the PQ part of the transparent effecting data, as it is
    /// encoded.
    pub(super) fn pq_effects_digest(&self) -> [u8; 32] {
        hash_encoding(PQ_EFFECTS_PERSONALIZATION, |w| self.write_pq_effects(w))
    }

    /// `pq_auth_digest`: the PQ part of the transparent authorizing data, as it is
    /// encoded.
    pub(super) fn pq_auth_digest(&self) -> [u8; 32] {
        hash_encoding(PQ_AUTH_PERSONALIZATION, |w| self.write_pq_auth(w))
    }

    /// Hash independent PQ records in parallel. Keep the serializer, bundle
    /// order and root calculation shared with the single-transaction path.
    pub(crate) fn batch_auth(group: &[(Transaction, usize)]) -> Option<Vec<AuthDigest>> {
        use blake2b_simd::{
            many::{hash_many, HashManyJob},
            Params,
        };

        // Four records fill one AVX2 group. Limit scratch to eight 64 KiB
        // transactions per worker, including records with long scripts.
        if !(4..=UnminedTx::AUTH_BATCH_SIZE).contains(&group.len()) {
            return None;
        }
        let views = group
            .iter()
            .map(|(tx, len)| {
                if *len > 65_536 || tx.pq_inputs().len() != 1 || !tx.opaque_payloads_are_encodable()
                {
                    return None;
                }
                V7Ref::of(tx)
            })
            .collect::<Option<Vec<_>>>()?;

        // The wire lengths bound the record bytes. A short buffer forces
        // the caller to use the canonical single-transaction path.
        let capacity = group.iter().map(|(_, len)| len).sum();
        let mut bytes = vec![0; capacity];
        let mut writer = bytes.as_mut_slice();
        let mut ranges = Vec::with_capacity(group.len());
        for view in &views {
            let start = capacity - writer.len();
            view.write_pq_auth(&mut writer).ok()?;
            ranges.push(start..capacity - writer.len());
        }

        let mut params = Params::new();
        params.hash_length(32).personal(PQ_AUTH_PERSONALIZATION);
        let mut jobs: Vec<_> = ranges
            .into_iter()
            .map(|range| HashManyJob::new(&params, &bytes[range]))
            .collect();
        hash_many(&mut jobs);
        views
            .iter()
            .zip(jobs)
            .map(|(view, job)| {
                let digest = job.to_hash().as_bytes().try_into().ok()?;
                let bundles = view.auth_digests_with(|| digest);
                Some(AuthDigest(view.auth_root(bundles)))
            })
            .collect()
    }

    /// `txid_digest`: the transaction identifier.
    pub(super) fn txid_digest(&self) -> [u8; 32] {
        let mut effects = hasher(EFFECTS_BUNDLES_PERSONALIZATION);
        for (bundle, digest) in self.effects_digests() {
            write_bundle_id(&mut effects, bundle);
            effects.update(&digest);
        }

        let mut h = hasher(&branch_personalization(
            ZCASH_TX_PERSONALIZATION_PREFIX,
            self.consensus_branch_id(),
        ));
        h.update(&self.header_digest());
        h.update(&self.value_pool_deltas_digest());
        h.update(&finalize_node_hash(effects));
        finalize_node_hash(h)
    }

    /// `auth_digest`: the authorizing data commitment.
    pub(super) fn auth_digest(&self) -> [u8; 32] {
        self.auth_root(self.auth_digests())
    }

    fn auth_root(&self, bundles: Vec<(BundleKind, [u8; 32])>) -> [u8; 32] {
        let mut auths = hasher(AUTH_BUNDLES_PERSONALIZATION);
        for (bundle, digest) in bundles {
            write_bundle_id(&mut auths, bundle);
            auths.update(&digest);
        }

        let mut h = hasher(&branch_personalization(
            ZCASH_AUTH_PERSONALIZATION_PREFIX,
            self.consensus_branch_id(),
        ));
        h.update(&finalize_node_hash(auths));
        finalize_node_hash(h)
    }
}

/// T.3.3 and T.3.4: the ZIP 229 action digests of the bundle's pool, and its flags. The
/// opaque payload variant of the Ironwood bundle appends `ironwood_opaque_payloads_digest`.
fn orchard_effects_digest(bundle: &orchard::ShieldedData, pool: Pool) -> [u8; 32] {
    // ZIP 248 keeps each pool's v6 action-level personalizations.
    let (personalization, format) = match pool {
        Pool::Orchard => (
            ORCHARD_EFFECTS_PERSONALIZATION,
            BundleCommitmentFormat::OrchardV6,
        ),
        Pool::Ironwood(variant) => (
            match variant {
                IronwoodVariant::Base => IRONWOOD_EFFECTS_PERSONALIZATION,
                IronwoodVariant::OpaquePayloads => b"ZTxIdIrnV2Effect",
            },
            BundleCommitmentFormat::IronwoodV6,
        ),
    };
    let mut h = hasher(personalization);
    for digest in zip244::hash_bundle_actions(bundle, format) {
        h.update(digest.as_bytes());
    }
    h.update(&[bundle.flags.bits()]);
    if pool == Pool::Ironwood(IronwoodVariant::OpaquePayloads) {
        h.update(&ironwood_opaque_payloads_digest(bundle.opaque_payloads().expect(
            "`IronwoodVariant::of` gives the opaque payload variant only to a bundle with opaque payloads",
        )));
    }
    finalize_node_hash(h)
}

/// `ironwood_opaque_payloads_digest`: the payload length `opaquePayloadLen` as a `compactSize`, then
/// the hash of each action's opaque payload, in action order, with no count.
/// At length zero each action still contributes the hash of the empty byte string.
pub(super) fn ironwood_opaque_payloads_digest(
    opaque_payloads: &orchard::OpaquePayloads,
) -> [u8; 32] {
    let mut h = hasher(IRONWOOD_OPAQUE_PAYLOADS_PERSONALIZATION);
    CompactSizeMessage::try_from(opaque_payloads.payload_len())
        .expect("the payload length is at most MAX_OPAQUE_PAYLOAD_LEN, which fits in a compactSize")
        .zcash_serialize(&mut HashWriter(&mut h))
        .expect("hashing cannot fail");
    for payload in opaque_payloads.payloads() {
        h.update(&ironwood_opaque_payload_hash(payload));
    }
    finalize_node_hash(h)
}

/// The hash of one opaque payload, its bytes without a length.
pub(super) fn ironwood_opaque_payload_hash(payload: &[u8]) -> [u8; 32] {
    let mut h = hasher(IRONWOOD_OPAQUE_PAYLOAD_PERSONALIZATION);
    h.update(payload);
    finalize_node_hash(h)
}

/// A.1.3 and A.1.4: the anchor, the proof bytes without their length prefix (as in
/// ZIP 244), and each signature in its field encoding, which includes `sighashInfo`.
fn orchard_auth_digest(bundle: &orchard::ShieldedData, pool: Pool) -> [u8; 32] {
    // Both Ironwood variants have the same authorizing data.
    let mut h = hasher(match pool {
        Pool::Orchard => ORCHARD_AUTH_PERSONALIZATION,
        Pool::Ironwood(_) => IRONWOOD_AUTH_PERSONALIZATION,
    });
    h.update(&<[u8; 32]>::from(bundle.shared_anchor));
    h.update(&bundle.proof.0);
    for action in bundle.actions.iter() {
        h.update(&codec::SIGHASH_INFO_V0);
        h.update(&<[u8; 64]>::from(action.spend_auth_sig));
    }
    h.update(&codec::SIGHASH_INFO_V0);
    h.update(&<[u8; 64]>::from(bundle.binding_sig));
    finalize_node_hash(h)
}

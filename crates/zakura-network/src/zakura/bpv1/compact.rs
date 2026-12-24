//! The coinbase authenticates the ordered lookup hints. Only the part tree
//! authenticates bytes recovered from the local pool.

use std::{
    io::{self, Write},
    sync::Arc,
};

#[cfg(not(zakura_sim))]
use rayon::prelude::*;

use zakura_chain::{
    block::MAX_BLOCK_BYTES,
    serialization::ZcashSerialize,
    transaction::{UnminedTx, UnminedTxId, MIN_TRANSPARENT_TX_SIZE},
};

use zakura_rt::collections::HashMap;

use super::{
    codec::EncodedBody,
    profile::Coding,
    tree::{encoding_id, verify_part_proof, Bpv1Hash, PartTree, VerifiedPart},
};

static TX_KEY: Bpv1Hash = Bpv1Hash::new("tx-key-v1");
const ENTRY: usize = 12;
/// The mode byte precedes 12-byte hints and 32-byte hashes. Round the
/// private metadata limits down to the largest possible encoded length.
pub const MAX_BYTES: usize = match MAX_BLOCK_BYTES {
    32_000_000 => 72 * 1024 - 3,
    128_000_000 => 320 * 1024 - 3,
    _ => 65_533,
};
pub(super) const MAX_AFTER_COINBASE: u32 = if matches!(MAX_BLOCK_BYTES, 32_000_000 | 128_000_000) {
    (MAX_BLOCK_BYTES / 7_990) as u32
} else {
    1_024
};

type Key = [u8; 8];

fn key(root: &[u8; 32], id: UnminedTxId) -> Key {
    let txid = id.mined_id().0;
    let hash = match id.auth_digest() {
        None => TX_KEY.hash(&[root, &[0], &txid]),
        Some(auth) => TX_KEY.hash(&[root, &[1], &txid, &auth.0]),
    };
    hash[..8].try_into().expect("BLAKE3 returns 32 bytes")
}

/// Shared canonical mode byte, ordered entries and coded leaf hashes.
#[derive(Clone, Eq, PartialEq)]
pub struct Compact(pub(super) Arc<[u8]>);

impl std::fmt::Debug for Compact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compact")
            .field("bytes", &self.0.len())
            .finish()
    }
}

impl Compact {
    /// Dense templates carry more hints and require more pool matches per part.
    /// Only proposers apply this cutoff. Receivers accept any valid layout.
    pub(super) fn should_propose(coding: &Coding) -> bool {
        coding.tx_count <= MAX_AFTER_COINBASE + 1
            && Self::size(coding).is_some_and(|size| (size as u64) < coding.body_bytes)
    }

    pub(super) fn size(coding: &Coding) -> Option<usize> {
        let count = usize::try_from(coding.tx_count.checked_sub(1)?).ok()?;
        let leaves = usize::try_from(coding.total_parts()?).ok()?;
        let len = 1usize
            .checked_add(count.checked_mul(ENTRY)?)?
            .checked_add(leaves.checked_mul(32)?)?;
        (count > 0 && leaves > 0 && len <= MAX_BYTES).then_some(len)
    }

    pub(super) fn prepare(
        encoded: &EncodedBody,
        ids: &[UnminedTxId],
        lengths: &[u32],
    ) -> Option<Self> {
        Self::prepare_until(encoded, ids, lengths, || false)
    }

    pub(super) fn prepare_until(
        encoded: &EncodedBody,
        ids: &[UnminedTxId],
        lengths: &[u32],
        expired: impl Fn() -> bool,
    ) -> Option<Self> {
        let coding = &encoded.coding;
        let size = Self::size(coding)?;
        if ids.len() != lengths.len() || ids.len() != usize::try_from(coding.tx_count - 1).ok()? {
            return None;
        }
        let mut bytes = Vec::with_capacity(size);
        bytes.push(1);
        for (i, (&id, len)) in ids.iter().zip(lengths).enumerate() {
            // Check the clock once per batch to bound excess work on dense templates.
            if i % 64 == 0 && expired() {
                return None;
            }
            bytes.extend_from_slice(&len.to_le_bytes());
            bytes.extend_from_slice(&key(&encoded.part_root, id));
        }
        for part in &encoded.parts {
            bytes.extend_from_slice(&part.leaf_hash());
        }
        let compact = Self(bytes.into());
        (compact.valid_layout(coding) && !expired()).then_some(compact)
    }

    fn entries(&self, coding: &Coding) -> impl Iterator<Item = (usize, Key)> + '_ {
        // Validated counts and u32 lengths fit usize on supported platforms.
        self.0[1..]
            .as_chunks::<ENTRY>()
            .0
            .iter()
            .take(coding.tx_count.saturating_sub(1) as usize)
            .map(|entry| {
                let len = u32::from_le_bytes(entry[..4].try_into().expect("four length bytes"));
                (
                    len as usize,
                    entry[4..].try_into().expect("eight key bytes"),
                )
            })
    }

    pub(super) fn valid_layout(&self, coding: &Coding) -> bool {
        if Some(self.0.len()) != Self::size(coding) || self.0.first() != Some(&1) {
            return false;
        }
        self.entries(coding).try_fold(0u64, |offset, (len, _)| {
            let len = u64::try_from(len).ok()?;
            (MIN_TRANSPARENT_TX_SIZE..=MAX_BLOCK_BYTES)
                .contains(&len)
                .then_some(())?;
            offset.checked_add(len)
        }) == Some(coding.body_bytes)
    }

    pub(super) fn tree(&self, coding: &Coding) -> Option<PartTree> {
        if !self.valid_layout(coding) {
            return None;
        }
        let entries = usize::try_from(coding.tx_count - 1).ok()?;
        let (hashes, _) = self.0[1 + entries * ENTRY..].as_chunks::<32>();
        PartTree::from_hashes(coding, hashes)
    }
}

enum Candidate {
    Missing(usize),
    Unique(UnminedTx),
    Ambiguous,
}

/// One pass over cached identities. A repeated key on either side excludes
/// every occurrence, even if only one length would match.
pub(super) struct Matches(HashMap<Key, Candidate>);

/// The pool transactions that one task looks up.
const LOOKUP_CHUNK: usize = 1024;

impl Compact {
    pub(super) fn lookup<'a>(
        &self,
        coding: &Coding,
        root: &[u8; 32],
        pool: impl Iterator<Item = &'a UnminedTx>,
    ) -> Matches {
        let mut candidates = HashMap::default();
        candidates.reserve(coding.tx_count.saturating_sub(1) as usize);
        for (len, key) in self.entries(coding) {
            candidates
                .entry(key)
                .and_modify(|item| *item = Candidate::Ambiguous)
                .or_insert(Candidate::Missing(len));
        }
        // Every pool ID needs a hash that depends on the block, so the time grows with the pool.
        // The tasks hash the IDs and return only the transactions that the block may hold.
        let pool: Vec<&UnminedTx> = pool.collect();
        let hits = |chunk: &[&'a UnminedTx]| {
            chunk
                .iter()
                .map(|tx| (key(root, tx.id()), *tx))
                .filter(|(key, _)| candidates.contains_key(key))
                .collect::<Vec<_>>()
        };
        #[cfg(not(zakura_sim))]
        let hits: Vec<_> = pool.par_chunks(LOOKUP_CHUNK).flat_map_iter(hits).collect();
        #[cfg(zakura_sim)]
        let hits: Vec<_> = pool.chunks(LOOKUP_CHUNK).flat_map(hits).collect();
        for (key, tx) in hits {
            if let Some(item) = candidates.get_mut(&key) {
                *item = match item {
                    Candidate::Missing(len) if *len == tx.size() => Candidate::Unique(tx.clone()),
                    _ => Candidate::Ambiguous,
                };
            }
        }
        Matches(candidates)
    }

    /// The body after the coinbase in block order, if every hint matched exactly
    /// one pool transaction of its length.
    pub(super) fn body(&self, coding: &Coding, matches: &Matches) -> Option<Vec<UnminedTx>> {
        if !self.valid_layout(coding) {
            return None;
        }
        self.entries(coding)
            .map(|(_, key)| match matches.0.get(&key) {
                Some(Candidate::Unique(tx)) => Some(tx.clone()),
                _ => None,
            })
            .collect()
    }

    /// Serialize only transactions that contribute to at least one complete part.
    /// The caller releases the snapshot before this pass.
    pub(super) fn rebuild(
        &self,
        coding: &Coding,
        root: &[u8; 32],
        matches: Matches,
    ) -> Vec<VerifiedPart> {
        let Some(tree) = self.tree(coding).filter(|tree| tree.root() == *root) else {
            return Vec::new();
        };
        // Admission bounds both the body size and the number of slots.
        let size = coding.part_bytes as usize;
        let count = (coding.body_bytes as usize).div_ceil(size);
        let mut parts = vec![Some(Vec::new()); count];
        let mut offset = 0;
        let mut hits = Vec::new();
        for (len, key) in self.entries(coding) {
            // valid_layout checked the prefix sums against the admitted body.
            let end = offset + len;
            let range = offset / size..end.div_ceil(size);
            match matches.0.get(&key) {
                Some(Candidate::Unique(tx)) => hits.push((offset, end, range, tx)),
                _ => parts[range].fill(None),
            }
            offset = end;
        }
        for (offset, end, range, tx) in hits {
            if parts[range.clone()].iter().all(Option::is_none) {
                continue;
            }
            let mut writer = SourceWriter {
                parts: &mut parts,
                size,
                offset,
                end,
            };
            if tx.transaction().zcash_serialize(&mut writer).is_err() || writer.offset != end {
                parts[range].fill(None);
            }
        }

        let enc_id = encoding_id(coding);
        parts
            .into_iter()
            .enumerate()
            .filter_map(|(g, bytes)| {
                let bytes = bytes?;
                let g = u32::try_from(g).ok()?;
                let index = coding.wire_index(g / coding.k, g % coding.k)?;
                let siblings = tree.proof(coding.tree_position(index)?);
                verify_part_proof(coding, &enc_id, root, index, siblings, &bytes).ok()
            })
            .collect()
    }
}

/// Split the serialization across complete slots without staging a second body.
struct SourceWriter<'a> {
    parts: &'a mut [Option<Vec<u8>>],
    size: usize,
    offset: usize,
    end: usize,
}

impl Write for SourceWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if bytes.len() > self.end - self.offset {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let len = bytes.len().min(self.size - self.offset % self.size);
        if let Some(slot) = &mut self.parts[self.offset / self.size] {
            if slot.is_empty() {
                slot.reserve_exact(self.size);
            }
            slot.extend_from_slice(&bytes[..len]);
        }
        self.offset += len;
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

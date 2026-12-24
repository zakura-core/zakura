//! The coinbase authenticates the ordered lookup hints. Only the part tree
//! authenticates bytes recovered from the local pool.

use std::{
    io::{self, Write},
    sync::Arc,
    time::Duration,
};

#[cfg(not(zakura_sim))]
use rayon::prelude::*;

use zakura_chain::{
    block::MAX_BLOCK_BYTES,
    serialization::ZcashSerialize,
    transaction::{
        Transaction, UnminedTx, UnminedTxId, MAX_TRANSACTION_BYTES, MIN_TRANSPARENT_TX_SIZE,
    },
};

use zakura_rt::collections::HashMap;

use super::{
    codec::EncodedBody,
    profile::Coding,
    tree::{encoding_id, verify_part_proof, Bpv1Hash, PartTree, VerifiedPart},
};
use crate::zakura::memory::PoolLease;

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

/// How long a peer gets to look a compact block of layout `coding` up in its
/// pool and to rebuild its parts: 125 ms for each 32 MB of body. The rebuild
/// of 32 MB took 92 ms on the measured fleet. Until then a receiver pulls only
/// the parts that it knows it can't rebuild, and the proposer keeps its seeds.
pub(super) fn rebuild_time(coding: &Coding) -> Duration {
    const BODY_BYTES: u64 = 32_000_000;
    let shares = u64::from(coding.body_bytes).div_ceil(BODY_BYTES).max(1);
    Duration::from_millis(shares.saturating_mul(125))
}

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

    /// Whether the hints have lengths that transactions can have and that add up
    /// to the body. A block built from the pool skips the block parser, so this
    /// also enforces the parser's limit on the size of one transaction.
    pub(super) fn valid_layout(&self, coding: &Coding) -> bool {
        if Some(self.0.len()) != Self::size(coding) || self.0.first() != Some(&1) {
            return false;
        }
        self.entries(coding).try_fold(0u64, |offset, (len, _)| {
            let len = u64::try_from(len).ok()?;
            (MIN_TRANSPARENT_TX_SIZE..=MAX_TRANSACTION_BYTES)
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

    /// The body after the coinbase, with every transaction that one hint matched
    /// alone. `None` if the pool holds none of them.
    pub(super) fn body(
        &self,
        coding: &Coding,
        matches: &Matches,
        lease: Option<PoolLease>,
    ) -> Option<PoolBody> {
        if !self.valid_layout(coding) {
            return None;
        }
        let size = coding.part_bytes as usize;
        let mut offset = 0;
        let mut missing_parts: Vec<usize> = Vec::new();
        let transactions: Vec<_> = self
            .entries(coding)
            .map(|(len, key)| {
                let start = offset;
                offset += len;
                match matches.0.get(&key) {
                    Some(Candidate::Unique(tx)) => (len, Some(tx.clone())),
                    _ => {
                        // Two neighbours can share a part, which counts once.
                        let next = missing_parts.last().map_or(0, |last| last + 1);
                        missing_parts.extend(next.max(start / size)..offset.div_ceil(size));
                        (len, None)
                    }
                }
            })
            .collect();
        transactions
            .iter()
            .any(|(_, tx)| tx.is_some())
            .then(|| PoolBody {
                transactions,
                missing_parts,
                _lease: lease.map(Arc::new),
            })
    }

    /// Rebuilds every source part whose transactions all matched. The caller
    /// releases the snapshot before this pass.
    ///
    /// `parallel` spreads the work over Rayon's global pool, for a block that
    /// waits for its parts.
    pub(super) fn rebuild(
        &self,
        coding: &Coding,
        root: &[u8; 32],
        matches: Matches,
        parallel: bool,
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
            match matches.0.get(&key) {
                Some(Candidate::Unique(tx)) => hits.push(Hit { offset, end, tx }),
                _ => parts[offset / size..end.div_ceil(size)].fill(None),
            }
            offset = end;
        }

        let enc_id = encoding_id(coding);
        let rebuild_stripe = |(stripe, parts): (usize, &mut [Option<Vec<u8>>])| {
            let first = stripe * coding.k as usize;
            write_hits(&hits, parts, size, first);
            parts
                .iter_mut()
                .enumerate()
                .filter_map(|(slot, bytes)| {
                    let bytes = bytes.take()?;
                    let g = u32::try_from(first + slot).ok()?;
                    let index = coding.wire_index(g / coding.k, g % coding.k)?;
                    let siblings = tree.proof(coding.tree_position(index)?);
                    verify_part_proof(coding, &enc_id, root, index, siblings, &bytes).ok()
                })
                .collect::<Vec<_>>()
        };
        #[cfg(not(zakura_sim))]
        if parallel {
            return parts
                .par_chunks_mut(coding.k as usize)
                .enumerate()
                .flat_map_iter(rebuild_stripe)
                .collect();
        }
        #[cfg(zakura_sim)]
        let _ = parallel;
        parts
            .chunks_mut(coding.k as usize)
            .enumerate()
            .flat_map(rebuild_stripe)
            .collect()
    }
}

/// A block body after the coinbase, as far as the local pool holds it.
///
/// The hints that name the transactions are authenticated, but they are only
/// hints. The verifier checks the block's roots against the transactions.
#[derive(Clone)]
pub struct PoolBody {
    /// Each transaction in block order: its length, and the transaction itself
    /// if the pool holds it.
    pub(super) transactions: Vec<(usize, Option<UnminedTx>)>,
    /// The source parts that carry the other transactions, in ascending body
    /// order. The first part of the body is 0.
    pub(super) missing_parts: Vec<usize>,
    /// Funds the transactions, which the pool can drop, until the verdict.
    pub(super) _lease: Option<Arc<PoolLease>>,
}

impl std::fmt::Debug for PoolBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolBody")
            .field("transactions", &self.transactions.len())
            .field("missing_parts", &self.missing_parts.len())
            .finish_non_exhaustive()
    }
}

impl PoolBody {
    /// Every transaction in block order. Parses those that the pool lacks from
    /// `parts`, the payloads of [`Self::missing_parts`] in the same order.
    /// `None` if a hint's length does not frame a transaction.
    pub(super) fn complete(&self, coding: &Coding, parts: &[Arc<[u8]>]) -> Option<Vec<UnminedTx>> {
        let size = coding.part_bytes as usize;
        let mut offset = 0;
        let located: Vec<_> = self
            .transactions
            .iter()
            .map(|(len, tx)| {
                let start = offset;
                offset += len;
                (start, *len, tx)
            })
            .collect();
        let complete = |(start, len, tx): &(usize, usize, &Option<UnminedTx>)| {
            if let Some(tx) = tx {
                return Some(tx.clone());
            }
            let mut bytes = Vec::with_capacity(*len);
            while bytes.len() < *len {
                let at = start + bytes.len();
                let part = parts.get(self.missing_parts.binary_search(&(at / size)).ok()?)?;
                let end = size.min(at % size + len - bytes.len());
                bytes.extend_from_slice(part.get(at % size..end)?);
            }
            let mut rest = bytes.as_slice();
            let tx = Transaction::zcash_deserialize_bounded(&mut rest).ok()?;
            rest.is_empty().then(|| tx.into())
        };
        #[cfg(not(zakura_sim))]
        return located
            .par_iter()
            .with_min_len(COMPLETE_CHUNK)
            .map(complete)
            .collect();
        #[cfg(zakura_sim)]
        located.iter().map(complete).collect()
    }
}

/// The fewest transactions that one task of [`PoolBody::complete`] takes.
#[cfg(not(zakura_sim))]
const COMPLETE_CHUNK: usize = 64;

/// A pool transaction and its byte range in the body.
struct Hit<'a> {
    offset: usize,
    end: usize,
    tx: &'a UnminedTx,
}

/// Writes the bytes of `hits` that fall in `parts`, which start at the body's
/// part `first`. Clears each part that a failed write leaves incomplete.
fn write_hits(hits: &[Hit<'_>], parts: &mut [Option<Vec<u8>>], size: usize, first: usize) {
    let from = hits.partition_point(|hit| hit.end <= first * size);
    let to = hits.partition_point(|hit| hit.offset < (first + parts.len()) * size);
    for hit in &hits[from..to] {
        let range = (hit.offset / size).max(first) - first
            ..hit.end.div_ceil(size).min(first + parts.len()) - first;
        if parts[range.clone()].iter().all(Option::is_none) {
            continue;
        }
        let mut writer = SourceWriter {
            parts,
            first,
            size,
            offset: hit.offset,
            end: hit.end,
        };
        if hit.tx.transaction().zcash_serialize(&mut writer).is_err() || writer.offset != hit.end {
            parts[range].fill(None);
        }
    }
}

/// Split the serialization across complete slots without staging a second body.
/// Skips the bytes outside `parts`, which start at the body's part `first`.
struct SourceWriter<'a> {
    parts: &'a mut [Option<Vec<u8>>],
    first: usize,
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
        let slot = (self.offset / self.size)
            .checked_sub(self.first)
            .and_then(|slot| self.parts.get_mut(slot));
        if let Some(Some(slot)) = slot {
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

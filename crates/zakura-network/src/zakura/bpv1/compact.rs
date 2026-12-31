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

use zakura_node_services::mempool::port::TxHint;
use zakura_rt::{collections::HashMap, sync::oneshot};

use super::{
    codec::EncodedBody,
    profile::Coding,
    slices::LocalBody,
    split::HintRun,
    tree::{encoding_id, verify_part_proof, verify_tree_part, PartTree, VerifiedPart},
    tx_holders::TxHolders,
};
use crate::zakura::memory::PoolLease;

/// The layout after it: one length and one [`TxHint`] per transaction after
/// the coinbase, then one leaf hash per coded part.
pub(super) const MODE: u8 = 2;
pub(super) const ENTRY: usize = 12;
/// The mode byte precedes 12-byte hints and 32-byte hashes. Round the
/// private metadata limits down to the largest possible encoded length.
pub const MAX_BYTES: usize = match MAX_BLOCK_BYTES {
    32_000_000 => 72 * 1024 - 3,
    64_000_000 => 160 * 1024 - 3,
    256_000_000 => 576 * 1024 - 3,
    128_000_000 => 320 * 1024 - 3,
    _ => 65_533,
};
pub(super) const MAX_AFTER_COINBASE: u32 = if matches!(
    MAX_BLOCK_BYTES,
    32_000_000 | 64_000_000 | 128_000_000 | 256_000_000
) {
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

pub(super) fn private_switch(name: &str) -> bool {
    MAX_BLOCK_BYTES == 256_000_000
        && std::env::var_os(name).as_deref() == Some(std::ffi::OsStr::new("1"))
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

    /// Names each transaction after the coinbase, whose `ids` and `lengths` are in block order.
    ///
    /// Building a template runs this once per body. Without its result, every peer needs the whole
    /// body as parts.
    pub(super) fn prepare(
        encoded: &EncodedBody,
        ids: &[UnminedTxId],
        lengths: &[u32],
    ) -> Option<Self> {
        let coding = &encoded.coding;
        let size = Self::size(coding)?;
        if ids.len() != lengths.len() || ids.len() != usize::try_from(coding.tx_count - 1).ok()? {
            return None;
        }
        #[cfg(not(zakura_sim))]
        let ids = ids.par_iter().with_min_len(LOOKUP_CHUNK);
        #[cfg(zakura_sim)]
        let ids = ids.iter();
        let hints: Vec<TxHint> = ids.map(|&id| TxHint::from(id)).collect();
        let mut bytes = Vec::with_capacity(size);
        bytes.push(MODE);
        for (hint, len) in hints.iter().zip(lengths) {
            bytes.extend_from_slice(&len.to_le_bytes());
            bytes.extend_from_slice(&hint.0);
        }
        for part in &encoded.parts {
            bytes.extend_from_slice(&part.leaf_hash());
        }
        let compact = Self(bytes.into());
        compact.valid_layout(coding).then_some(compact)
    }

    pub(super) fn entries(&self, coding: &Coding) -> impl Iterator<Item = (usize, TxHint)> + '_ {
        // Validated counts and u32 lengths fit usize on supported platforms.
        entries(&self.0[1..]).take(coding.tx_count.saturating_sub(1) as usize)
    }

    /// Whether the hints have lengths that transactions can have and that add up
    /// to the body. A block built from the pool skips the block parser, so this
    /// also enforces the parser's limit on the size of one transaction.
    pub(super) fn valid_layout(&self, coding: &Coding) -> bool {
        if Some(self.0.len()) != Self::size(coding) || self.0.first() != Some(&MODE) {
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

    /// A manifest authenticates pieces separately. Only the admitted part
    /// root binds their joined leaf table to the block's coded parts.
    pub(super) fn checked_tree(&self, coding: &Coding, root: &[u8; 32]) -> Option<PartTree> {
        self.tree(coding).filter(|tree| tree.root() == *root)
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

/// Each length and hint in `bytes`.
pub(super) fn entries(bytes: &[u8]) -> impl Iterator<Item = (usize, TxHint)> + '_ {
    bytes.as_chunks::<ENTRY>().0.iter().map(|entry| {
        let len = u32::from_le_bytes(entry[..4].try_into().expect("four length bytes"));
        let hint = entry[4..].try_into().expect("eight hint bytes");
        // Widening u32 to usize is lossless on supported targets.
        (len as usize, TxHint(hint))
    })
}

/// What the pool holds of one piece's hints, before the block's other hints are
/// here. A hit is provisional: a later piece can repeat its hint.
#[derive(Clone)]
pub struct PieceHits {
    /// The first hint's place among the block's hints.
    first: usize,
    transactions: Vec<(usize, Option<UnminedTx>)>,
    /// The source parts that carry the piece's other transactions, ascending.
    pub(super) missing_parts: Vec<usize>,
    /// Funds the transactions, which the pool can drop.
    _lease: Option<Arc<PoolLease>>,
}

impl std::fmt::Debug for PieceHits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceHits")
            .field("first", &self.first)
            .field("transactions", &self.transactions.len())
            .field("missing_parts", &self.missing_parts.len())
            .finish_non_exhaustive()
    }
}

impl PieceHits {
    /// Looks the hints of `run` up with `find`.
    pub(super) fn find<'a>(
        coding: &Coding,
        run: HintRun,
        lease: Option<PoolLease>,
        find: impl Fn(&TxHint) -> Option<&'a UnminedTx>,
    ) -> Self {
        let found = run.entries.iter().map(|(len, hint)| {
            let tx = find(hint).filter(|tx| tx.size() == *len);
            (*len, tx.cloned())
        });
        let (transactions, missing_parts) = locate(coding, run.offset, found);
        Self {
            first: run.first,
            transactions,
            missing_parts,
            _lease: lease.map(Arc::new),
        }
    }
}

/// Pairs `found` with the source parts that carry its missing transactions.
/// The first transaction starts at byte `offset` of the body.
fn locate(
    coding: &Coding,
    mut offset: usize,
    found: impl Iterator<Item = (usize, Option<UnminedTx>)>,
) -> (Vec<(usize, Option<UnminedTx>)>, Vec<usize>) {
    let size = coding.part_bytes as usize;
    let mut missing_parts: Vec<usize> = Vec::new();
    let transactions = found
        .inspect(|(len, tx)| {
            let start = offset;
            offset += len;
            if tx.is_none() {
                // Two neighbours can share a part, which counts once.
                let next = missing_parts.last().map_or(0, |last| last + 1);
                missing_parts.extend(next.max(start / size)..offset.div_ceil(size));
            }
        })
        .collect();
    (transactions, missing_parts)
}

/// The pool's transaction for each hint, in block order, if the hint and the
/// length match one alone. A hint that the block repeats matches none.
pub(super) struct Matches(Vec<Option<UnminedTx>>);

/// The hints that one task computes or looks up.
const LOOKUP_CHUNK: usize = 256;

impl Compact {
    /// Looks every hint up with `find`.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub(super) fn lookup<'a>(
        &self,
        coding: &Coding,
        find: impl Fn(&TxHint) -> Option<&'a UnminedTx> + Sync,
    ) -> Matches {
        self.lookup_rest(coding, &[], find)
    }

    /// Looks every hint up in `known`, then with `find`.
    pub(super) fn lookup_rest<'a>(
        &self,
        coding: &Coding,
        known: &[Arc<PieceHits>],
        find: impl Fn(&TxHint) -> Option<&'a UnminedTx> + Sync,
    ) -> Matches {
        let entries: Vec<_> = self.entries(coding).collect();
        let mut hits: Vec<Option<&UnminedTx>> = vec![None; entries.len()];
        for piece in known {
            let rest = hits.iter_mut().skip(piece.first);
            for (hit, (_, tx)) in rest.zip(&piece.transactions) {
                *hit = tx.as_ref();
            }
        }
        let mut seen: HashMap<TxHint, usize> = HashMap::default();
        for (_, hint) in &entries {
            *seen.entry(*hint).or_default() += 1;
        }
        let entries: Vec<_> = entries.into_iter().zip(hits).collect();
        let find = |chunk: &[((usize, TxHint), Option<&UnminedTx>)]| {
            let found = chunk.iter().map(|((len, hint), hit)| {
                hit.or_else(|| find(hint))
                    .filter(|tx| tx.size() == *len && seen[hint] == 1)
                    .cloned()
            });
            found.collect::<Vec<_>>()
        };
        #[cfg(not(zakura_sim))]
        return Matches(
            entries
                .par_chunks(LOOKUP_CHUNK)
                .flat_map_iter(find)
                .collect(),
        );
        #[cfg(zakura_sim)]
        Matches(entries.chunks(LOOKUP_CHUNK).flat_map(find).collect())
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
        let found = self
            .entries(coding)
            .zip(&matches.0)
            .map(|((len, _), tx)| (len, tx.clone()));
        let (transactions, missing_parts) = locate(coding, 0, found);
        transactions
            .iter()
            .any(|(_, tx)| tx.is_some())
            .then(|| PoolBody {
                transactions,
                missing_parts,
                _lease: lease.map(Arc::new),
                in_use: None,
                slices: None,
            })
    }

    /// Rebuilds every source part whose transactions all matched, and checks
    /// each one against `kept`, the block's checked part tree. Without it, the
    /// rebuild makes the tree and every proof. The caller releases the snapshot
    /// before this pass.
    pub(super) fn rebuild(
        &self,
        coding: &Coding,
        root: &[u8; 32],
        kept: Option<&Arc<PartTree>>,
        matches: Matches,
    ) -> Vec<VerifiedPart> {
        let tree = match kept {
            Some(tree) if self.valid_layout(coding) => Arc::clone(tree),
            Some(_) => return Vec::new(),
            None => match self.checked_tree(coding, root) {
                Some(tree) => Arc::new(tree),
                None => return Vec::new(),
            },
        };
        // Admission bounds both the body size and the number of slots.
        let size = coding.part_bytes as usize;
        let count = (coding.body_bytes as usize).div_ceil(size);
        let mut parts = vec![Some(Vec::new()); count];
        let mut offset = 0;
        let mut hits = Vec::new();
        for ((len, _), tx) in self.entries(coding).zip(&matches.0) {
            // valid_layout checked the prefix sums against the admitted body.
            let end = offset + len;
            match tx {
                Some(tx) => hits.push(Hit { offset, end, tx }),
                None => parts[offset / size..end.div_ceil(size)].fill(None),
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
                    let (stripe, source) = coding.source_slot(first + slot);
                    let index =
                        coding.wire_index(stripe.try_into().ok()?, source.try_into().ok()?)?;
                    if kept.is_some() {
                        return verify_tree_part(coding, &enc_id, &tree, index, &bytes).ok();
                    }
                    let siblings = tree.proof(coding.tree_position(index)?);
                    verify_part_proof(coding, &enc_id, root, index, siblings, &bytes).ok()
                })
                .collect::<Vec<_>>()
        };
        #[cfg(not(zakura_sim))]
        return parts
            .par_chunks_mut(coding.k as usize)
            .enumerate()
            .flat_map_iter(rebuild_stripe)
            .collect();
        #[cfg(zakura_sim)]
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
    /// Ends [`Self::released`] when the last copy of this body drops.
    pub(super) in_use: Option<Arc<oneshot::Sender<()>>>,
    /// What this node needs to pull slices of the missing parts, if it does.
    pub(super) slices: Option<Arc<LocalBody>>,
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
    /// Prepares to pull slices of the missing parts, from the peers that
    /// `holders` names if no peer has the parts.
    pub(super) fn prepare_slices(
        &mut self,
        coding: &Coding,
        compact: &Compact,
        holders: Option<&TxHolders>,
    ) {
        let found = self.transactions.iter().map(|(_, tx)| tx.clone()).collect();
        let lease = self._lease.clone();
        let mut local = LocalBody::new(coding, compact, found, &self.missing_parts, lease);
        if let Some((local, holders)) = local.as_mut().zip(holders) {
            local.name_likely(compact, holders);
        }
        self.slices = local.map(Arc::new);
    }

    /// A receiver that fails once nobody holds this body: the verifier gave its verdict, or the
    /// block didn't need the body.
    pub(super) fn released(&mut self) -> oneshot::Receiver<()> {
        let (in_use, released) = oneshot::channel();
        self.in_use = Some(Arc::new(in_use));
        released
    }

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

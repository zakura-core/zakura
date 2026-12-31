//! Pulls of only the transaction bytes that a node lacks of a source part
//! (stream version 4).
//!
//! The admitted hints fix every transaction's length, so both ends know which
//! bytes of a source part belong to which transaction. A node that holds the
//! others asks for the rest by their places in the part, one bit each. It then
//! joins its own bytes and the reply, and checks the whole part against the
//! block's part tree. Until then the bytes count for nothing and go nowhere.
//!
//! The hints name a transaction by eight bytes, so a node's own transaction can
//! be the wrong one. A part that fails its check says nothing about the peer
//! that filled it. The node then pulls that part whole.

use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Weak},
};

use zakura_chain::{serialization::ZcashSerialize, transaction::UnminedTx};

use zakura_quic::NodeId;

use super::{
    compact::{Compact, MAX_AFTER_COINBASE},
    profile::Coding,
    tree::{encoding_id, verify_tree_part, PartTree, VerifiedPart},
    tx_holders::TxHolders,
    wire::WantBitmap,
};
use crate::zakura::memory::PoolLease;

/// When this node pulls slices from the holders of a part.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SliceUse {
    /// It pulls whole parts.
    #[default]
    Never,
    /// Whenever its pool holds a transaction of the part.
    Always,
    /// Where they save more bytes than they cost. Parity also competes with
    /// the sources while the rebuild runs.
    Shorter,
}

/// What pulling a part as slices costs beyond their bytes, as bytes on the
/// wire: the frame, the mask, and the join.
pub(super) const SLICE_OVERHEAD: u64 = 4_096;

/// The most mask bytes in one request. A stripe with more transactions than
/// that comes as whole parts.
pub(super) const MAX_MASK_BYTES: usize = 2_048;

/// Whether bit `at` of `mask` is set.
pub(super) fn has(mask: &[u8], at: usize) -> bool {
    mask.get(at / 8)
        .is_some_and(|byte| byte >> (at % 8) & 1 == 1)
}

fn set(mask: &mut [u8], at: usize) {
    mask[at / 8] |= 1 << (at % 8);
}

/// Where each transaction after the coinbase lies in the coded body.
#[derive(Clone, Debug)]
pub(super) struct Layout {
    coding: Coding,
    /// The first byte of each transaction, then the body's length.
    starts: Vec<u32>,
}

impl Layout {
    /// The most that [`Self::bytes`] returns: a start for the coinbase and each
    /// transaction, and the end. Widening is lossless on supported targets.
    pub(super) const MAX_BYTES: u64 = (MAX_AFTER_COINBASE as u64 + 2) * size_of::<u32>() as u64;

    /// The layout that `compact` commits to, if it fits `coding`.
    pub(super) fn new(coding: &Coding, compact: &Compact) -> Option<Self> {
        if !compact.valid_layout(coding) {
            return None;
        }
        let mut end = 0;
        let ends = compact.entries(coding).map(|(len, _)| {
            // `valid_layout` checked that the lengths add up to `body_bytes`,
            // a u32.
            end += len as u32;
            end
        });
        Some(Self {
            coding: *coding,
            starts: std::iter::once(0).chain(ends).collect(),
        })
    }

    pub(super) fn coding(&self) -> &Coding {
        &self.coding
    }

    /// The bytes that it holds.
    pub(super) fn bytes(&self) -> usize {
        self.starts.len() * size_of::<u32>()
    }

    /// The body bytes of the source part at `index`.
    pub(super) fn part(&self, index: u32) -> Option<Range<u32>> {
        let (stripe, slot) = self.coding.split_index(index)?;
        let len = self.coding.wire_len(index)?;
        if slot >= self.coding.k || len == 0 {
            return None;
        }
        // Widening u32 to usize is lossless on supported targets. The part has
        // body bytes, so its start is below `body_bytes`, a u32.
        let start =
            self.coding.body_part(stripe as usize, slot as usize) as u32 * self.coding.part_bytes;
        Some(start..start + len)
    }

    /// The transactions with bytes in `part`, by their place in the block.
    pub(super) fn span(&self, part: &Range<u32>) -> Range<usize> {
        let first = self.starts.partition_point(|&start| start <= part.start) - 1;
        first..self.starts.partition_point(|&start| start < part.end)
    }

    /// The bytes of transaction `tx` in `part`, from the part's first byte.
    pub(super) fn cut(&self, part: &Range<u32>, tx: usize) -> Range<usize> {
        let start = self.starts[tx].max(part.start) - part.start;
        let end = self.starts[tx + 1].min(part.end) - part.start;
        start as usize..end as usize
    }

    /// The bytes that `mask` names of `part`, or `None` if it is not a mask of
    /// the part's transactions or names none.
    fn masked(&self, part: &Range<u32>, mask: &[u8]) -> Option<usize> {
        let span = self.span(part);
        if mask.len() != span.len().div_ceil(8)
            || mask.iter().all(|byte| *byte == 0)
            || (span.len()..mask.len() * 8).any(|at| has(mask, at))
        {
            return None;
        }
        let cuts = span.enumerate().filter(|(at, _)| has(mask, *at));
        Some(cuts.map(|(_, tx)| self.cut(part, tx).len()).sum())
    }

    /// Splits `masks`, one per slot of `requested` in order. `None` if a slot
    /// has no body bytes or a mask does not fit its slot.
    pub(super) fn masks<'a>(
        &self,
        stripe: u32,
        requested: &WantBitmap,
        mut masks: &'a [u8],
    ) -> Option<Vec<(u32, &'a [u8])>> {
        let mut split = Vec::new();
        for slot in requested.iter() {
            let index = self.coding.wire_index(stripe, slot)?;
            let part = self.part(index)?;
            let (mask, rest) = masks.split_at_checked(self.span(&part).len().div_ceil(8))?;
            self.masked(&part, mask)?;
            split.push((slot, mask));
            masks = rest;
        }
        masks.is_empty().then_some(split)
    }

    /// The answer to a request for the transactions that `asked` names of the
    /// part at `index`: the mask of those that `find` has, then their bytes in
    /// the part. `find` gets each transaction's place in the block and its
    /// bytes in the part. `None` if it has none of them.
    pub(super) fn reply(
        &self,
        index: u32,
        asked: &[u8],
        mut find: impl FnMut(usize, Range<usize>, &mut Vec<u8>) -> bool,
    ) -> Option<Vec<u8>> {
        let part = self.part(index)?;
        let bytes = self.masked(&part, asked)?;
        let mut reply = Vec::with_capacity(asked.len() + bytes);
        reply.resize(asked.len(), 0);
        for (at, tx) in self.span(&part).enumerate() {
            if has(asked, at) && find(tx, self.cut(&part, tx), &mut reply) {
                set(&mut reply, at);
            }
        }
        (reply.len() > asked.len()).then_some(reply)
    }
}

/// Slices of one part that wait to be sent. They share the part, or what the
/// pool held of the body, so only the writer copies bytes.
#[derive(Clone, Debug)]
pub struct SliceReply {
    layout: Arc<Layout>,
    /// The part's wire index.
    pub(super) index: u32,
    /// The transactions that go, one bit each.
    mask: Vec<u8>,
    from: SliceSource,
}

#[derive(Clone, Debug)]
pub(super) enum SliceSource {
    Part(VerifiedPart),
    /// Its bytes can be wrong. The receiver checks the part. A peer that reads
    /// slowly must not keep the body, so the reply is dropped with it.
    Pool(Weak<LocalBody>),
}

impl PartialEq for SliceReply {
    fn eq(&self, other: &Self) -> bool {
        let same = match (&self.from, &other.from) {
            (SliceSource::Part(ours), SliceSource::Part(theirs)) => ours == theirs,
            (SliceSource::Pool(ours), SliceSource::Pool(theirs)) => ours.ptr_eq(theirs),
            _ => false,
        };
        same && self.index == other.index && self.mask == other.mask
    }
}

impl Eq for SliceReply {}

impl SliceReply {
    /// The answer to a request for the transactions that `asked` names of the
    /// part at `index`. `None` if `from` has none of them.
    pub(super) fn new(
        layout: &Arc<Layout>,
        index: u32,
        asked: &[u8],
        from: SliceSource,
    ) -> Option<Self> {
        let mut mask = asked.to_vec();
        if let SliceSource::Pool(pool) = &from {
            let pool = pool.upgrade()?;
            for (at, tx) in layout.span(&layout.part(index)?).enumerate() {
                if pool.transactions.get(tx)?.is_none() {
                    mask[at / 8] &= !(1 << (at % 8));
                }
            }
        }
        layout.masked(&layout.part(index)?, &mask)?;
        Some(Self {
            layout: Arc::clone(layout),
            index,
            mask,
            from,
        })
    }

    /// The bytes that the reply has.
    pub(super) fn len(&self) -> usize {
        let part = self.layout.part(self.index);
        let bytes = part.and_then(|part| self.layout.masked(&part, &self.mask));
        self.mask.len() + bytes.unwrap_or(0)
    }

    /// The mask and the bytes that go.
    pub(super) fn build(&self) -> Option<Vec<u8>> {
        match &self.from {
            SliceSource::Part(part) => self.layout.reply(self.index, &self.mask, |_, cut, out| {
                let slice = part.wire_payload().get(cut);
                slice.map(|slice| out.extend_from_slice(slice)).is_some()
            }),
            SliceSource::Pool(pool) => {
                let pool = pool.upgrade()?;
                let part = self.layout.part(self.index)?;
                let find = |tx, _, out: &mut Vec<u8>| pool.write(tx, &part, out);
                self.layout.reply(self.index, &self.mask, find)
            }
        }
    }
}

/// The transactions that a source part still lacks.
#[derive(Clone, Debug)]
pub(super) struct Gap {
    /// The part's wire index.
    index: u32,
    /// Its transactions that the pool lacks, one bit each.
    mask: Vec<u8>,
    /// Their bytes in the part.
    pub(super) bytes: u32,
    /// The peers whose pools likely hold them, the likeliest first.
    pub(super) likely: Vec<NodeId>,
}

/// What the pool held of a block's body, kept until its parts are whole.
pub struct LocalBody {
    layout: Layout,
    transactions: Vec<Option<UnminedTx>>,
    /// The gap of each source part that the pool can't fill, by wire index.
    gaps: Vec<Gap>,
    /// Funds the transactions, which the pool can drop.
    _lease: Option<Arc<PoolLease>>,
}

impl Gap {
    /// The bytes that its mask takes in a request.
    pub(super) fn mask_bytes(&self) -> usize {
        self.mask.len()
    }
}

impl std::fmt::Debug for LocalBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalBody")
            .field("transactions", &self.transactions.len())
            .field("gaps", &self.gaps.len())
            .finish_non_exhaustive()
    }
}

impl LocalBody {
    /// `transactions` are the pool's matches in block order, and `missing` the
    /// source parts, by their place in the body, that lack one.
    pub(super) fn new(
        coding: &Coding,
        compact: &Compact,
        transactions: Vec<Option<UnminedTx>>,
        missing: &[usize],
        lease: Option<Arc<PoolLease>>,
    ) -> Option<Self> {
        let layout = Layout::new(coding, compact)?;
        let gap = |&part: &usize| {
            let (stripe, slot) = coding.source_slot(part);
            let index = coding.wire_index(stripe.try_into().ok()?, slot.try_into().ok()?)?;
            let part = layout.part(index)?;
            let span = layout.span(&part);
            let mut mask = vec![0; span.len().div_ceil(8)];
            for (at, tx) in span.enumerate() {
                if transactions.get(tx)?.is_none() {
                    set(&mut mask, at);
                }
            }
            // A part has at most `part_bytes` bytes, a u32.
            let bytes = layout.masked(&part, &mask)? as u32;
            Some(Gap {
                index,
                mask,
                bytes,
                likely: Vec::new(),
            })
        };
        let mut gaps: Vec<_> = missing.iter().filter_map(gap).collect();
        gaps.sort_unstable_by_key(|gap| gap.index);
        Some(Self {
            layout,
            transactions,
            gaps,
            _lease: lease,
        })
    }

    /// Names the peers whose pools likely hold each gap's transactions.
    pub(super) fn name_likely(&mut self, compact: &Compact, holders: &TxHolders) {
        let layout = &self.layout;
        let hints: Vec<_> = compact.entries(layout.coding()).collect();
        let parts = self.gaps.iter().map(|gap| {
            let span = layout.part(gap.index).map(|part| layout.span(&part));
            let lacks = span.into_iter().flatten().enumerate();
            lacks
                .filter(|(at, _)| has(&gap.mask, *at))
                .filter_map(|(_, tx)| hints.get(tx).map(|(_, hint)| hint))
                .collect()
        });
        let likely = holders.likely(parts);
        for (gap, likely) in self.gaps.iter_mut().zip(likely) {
            gap.likely = likely;
        }
    }

    /// The mean bytes of a gap.
    pub(super) fn mean_gap(&self) -> u64 {
        let bytes: u64 = self.gaps.iter().map(|gap| u64::from(gap.bytes)).sum();
        // Widening usize to u64 is lossless on supported targets.
        bytes.div_ceil((self.gaps.len() as u64).max(1))
    }

    /// What the pool can't fill of the part at `index`.
    pub(super) fn gap(&self, index: u32) -> Option<&Gap> {
        let at = self
            .gaps
            .binary_search_by_key(&index, |gap| gap.index)
            .ok()?;
        Some(&self.gaps[at])
    }

    /// Appends the pool's bytes of transaction `tx` in `part`, if it has them.
    fn write(&self, tx: usize, part: &Range<u32>, out: &mut Vec<u8>) -> bool {
        let Some(Some(found)) = self.transactions.get(tx) else {
            return false;
        };
        let start = self.layout.starts[tx];
        let mut bytes = Vec::with_capacity(found.size());
        // Its length matched its hint, so the two starts frame it.
        let whole = found.transaction().zcash_serialize(&mut bytes).is_ok()
            && bytes.len() == (self.layout.starts[tx + 1] - start) as usize;
        let from = part.start.saturating_sub(start) as usize;
        let slice = bytes.get(from..from + self.layout.cut(part, tx).len());
        if let Some(slice) = slice.filter(|_| whole) {
            out.extend_from_slice(slice);
            return true;
        }
        false
    }
}

/// A reply that filled only a part of a gap. Nothing has checked its bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fragment {
    /// The transactions that it has, one bit each.
    mask: Vec<u8>,
    /// Their bytes in the part, in order.
    bytes: Vec<u8>,
}

impl Fragment {
    /// How many of the part's bytes it has.
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Whether it shares no transaction with `other`, of the same part.
    pub(super) fn disjoint(&self, other: &Self) -> bool {
        self.mask.iter().zip(&other.mask).all(|(a, b)| a & b == 0)
    }
}

/// What became of a reply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Joined {
    /// The part, checked against the block's part tree.
    Part(VerifiedPart),
    /// The supplier lacked some of the transactions too.
    Gaps(Fragment),
    /// The bytes do not make the part. The pool or a supplier has a wrong one.
    Unfit,
}

/// One request for the gaps of some parts: what the pool and earlier replies
/// hold of them, and the tree that checks them.
#[derive(Clone, Debug)]
pub struct SliceAsk {
    local: Arc<LocalBody>,
    tree: Arc<PartTree>,
    /// The earlier replies for each part, by wire index. Their masks share no
    /// transaction.
    held: BTreeMap<u32, Vec<Arc<Fragment>>>,
}

impl PartialEq for SliceAsk {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.local, &other.local)
            && Arc::ptr_eq(&self.tree, &other.tree)
            && self.held == other.held
    }
}

impl Eq for SliceAsk {}

impl SliceAsk {
    pub(super) fn new(
        local: Arc<LocalBody>,
        tree: Arc<PartTree>,
        held: BTreeMap<u32, Vec<Arc<Fragment>>>,
    ) -> Self {
        Self { local, tree, held }
    }

    /// The bytes that the part at `index` still lacks.
    pub(super) fn bytes(&self, index: u32) -> u64 {
        let held = self.held.get(&index).into_iter().flatten();
        let held: usize = held.map(|held| held.bytes.len()).sum();
        let gap = self.local.gap(index).map_or(0, |gap| u64::from(gap.bytes));
        // Widening usize to u64 is lossless on supported targets.
        gap.saturating_sub(held as u64)
    }

    /// The transactions that the part at `index` still lacks.
    fn asked(&self, index: u32) -> Option<Vec<u8>> {
        let mut mask = self.local.gap(index)?.mask.clone();
        for held in self.held.get(&index).into_iter().flatten() {
            for (left, got) in mask.iter_mut().zip(&held.mask) {
                *left &= !got;
            }
        }
        Some(mask)
    }

    /// The masks that ask for `slots` of `stripe`. `None` if a slot has no gap,
    /// or if they are more than one request takes.
    pub(super) fn masks(&self, stripe: u32, slots: &WantBitmap) -> Option<Vec<u8>> {
        let mut masks = Vec::new();
        for slot in slots.iter() {
            let index = self.local.layout.coding.wire_index(stripe, slot)?;
            masks.extend(self.asked(index)?);
        }
        (masks.len() <= MAX_MASK_BYTES).then_some(masks)
    }

    /// Whether `reply` answers this request for the part at `index`: it names
    /// only transactions that were asked for and has exactly their bytes.
    pub(super) fn accepts(&self, index: u32, reply: &[u8]) -> bool {
        let (Some(asked), Some(part)) = (self.asked(index), self.local.layout.part(index)) else {
            return false;
        };
        let Some((mask, bytes)) = reply.split_at_checked(asked.len()) else {
            return false;
        };
        mask.iter()
            .zip(&asked)
            .all(|(got, asked)| got & !asked == 0)
            && self.local.layout.masked(&part, mask) == Some(bytes.len())
    }

    /// Joins what this node holds of the part at `index` with a `reply` that
    /// [`Self::accepts`] took, and checks the part once it is whole.
    pub(super) fn join(&self, index: u32, reply: &[u8]) -> Joined {
        let Some(asked) = self.asked(index) else {
            return Joined::Unfit;
        };
        let (mask, bytes) = reply.split_at(asked.len().min(reply.len()));
        let fragment = Fragment {
            mask: mask.to_vec(),
            bytes: bytes.to_vec(),
        };
        if fragment.mask != asked {
            return Joined::Gaps(fragment);
        }
        self.assemble(index, &fragment)
            .map_or(Joined::Unfit, Joined::Part)
    }

    fn assemble(&self, index: u32, last: &Fragment) -> Option<VerifiedPart> {
        let layout = &self.local.layout;
        let part = layout.part(index)?;
        let held = self.held.get(&index).into_iter().flatten();
        let mut sources: Vec<_> = held
            .map(|held| &**held)
            .chain([last])
            .map(|source| (&source.mask, source.bytes.as_slice()))
            .collect();
        let mut payload = Vec::with_capacity(part.len());
        for (at, tx) in layout.span(&part).enumerate() {
            let source = sources.iter_mut().find(|(mask, _)| has(mask, at));
            if let Some((_, bytes)) = source {
                let (slice, rest) = bytes.split_at_checked(layout.cut(&part, tx).len())?;
                payload.extend_from_slice(slice);
                *bytes = rest;
            } else if !self.local.write(tx, &part, &mut payload) {
                return None;
            }
        }
        let coding = &layout.coding;
        verify_tree_part(coding, &encoding_id(coding), &self.tree, index, &payload).ok()
    }
}

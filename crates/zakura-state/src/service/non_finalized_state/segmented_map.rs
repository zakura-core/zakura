//! Height-segmented immutable hash index for high-cardinality per-block non-finalized maps
//! (`tx_loc_by_hash` and `spent_utxos`).
//!
//! At 4,004–16,000 transactions per block (32–128 MB blocks), mutating a 256-partition
//! [`super::SharedMap`] touches 100% of partitions on every commit and clones `O(H * N)` entries
//! single-threaded (up to 34M entries / 2.3 GB per block at depth 1,000).
//!
//! [`HeightSegmentedMap`] eliminates copy-on-write cloning across prior blocks:
//! - Each committed block appends ONE immutable `Arc<Segment>` containing only that block's
//!   `O(N)` entries plus a compact 2-hash Bloom filter (~16 bits/entry, ~0.3% FP).
//! - Every [`EPOCH_LEN`] blocks past the recent window, the oldest [`EPOCH_LEN`] single-block
//!   segments merge into one immutable `Arc<Segment>` epoch so the total segment count stays
//!   bounded (`<= ~64` even at `MAX_BLOCK_REORG_HEIGHT = 1,000`).
//! - Cloning a chain snapshot clones only the outer `Vec<Arc<Segment>>` (`O(segments)`, ~64
//!   pointer copies), never any hash table entries.
//! - Tip reverts (`pop_tip`) and finalized-root drops (`prune_below`) drop whole `Arc<Segment>`s
//!   in `O(1)` without copying prior blocks.

use std::{
    collections::{hash_map::RandomState, HashMap},
    hash::{BuildHasher, Hash},
    sync::Arc,
};

use zakura_chain::block::Height;

/// Number of single-block segments merged into one immutable epoch when `recent` exceeds
/// `2 * EPOCH_LEN`. Keeping at least `EPOCH_LEN` recent single-block segments ensures
/// shallow forks (depth `<= 32`) unwind in `O(1)` without touching any epoch.
const EPOCH_LEN: usize = 32;

/// Compact register-blocked 3-probe Bloom filter guarding one immutable segment.
///
/// Each probe inspects a single 64-bit word (one cache line access instead of multiple)
/// with 3 bits derived from a single 64-bit keyed hash computed once per lookup.
/// At 16 bits/entry (avg 4 keys per 64-bit word), false-positive rate is ~0.5%.
#[derive(Debug)]
struct BloomFilter {
    words: Box<[u64]>,
    word_mask: usize,
}

impl BloomFilter {
    fn from_hashes(hashes: impl ExactSizeIterator<Item = u64>) -> Self {
        let min_bits = hashes.len().saturating_mul(16).max(64);
        let word_count = (min_bits.next_power_of_two() / 64).max(1);
        let word_mask = word_count - 1;
        let mut words = vec![0u64; word_count].into_boxed_slice();
        for hash in hashes {
            let (idx, mask) = Self::word_and_mask(hash, word_mask);
            words[idx] |= mask;
        }
        Self { words, word_mask }
    }

    #[inline]
    fn word_and_mask(hash: u64, word_mask: usize) -> (usize, u64) {
        let idx = (hash as usize) & word_mask;
        let h2 = hash.rotate_right(21).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let b1 = (hash >> 58) & 63;
        let b2 = (h2 >> 58) & 63;
        let b3 = (h2 >> 52) & 63;
        let mask = (1u64 << b1) | (1u64 << b2) | (1u64 << b3);
        (idx, mask)
    }

    #[inline]
    fn may_contain(&self, hash: u64) -> bool {
        let (idx, mask) = Self::word_and_mask(hash, self.word_mask);
        (self.words[idx] & mask) == mask
    }
}

#[derive(Debug)]
struct Segment<K, V> {
    min_height: Height,
    max_height: Height,
    bloom: BloomFilter,
    entries: HashMap<K, V>,
}

impl<K: Eq + Hash, V> Segment<K, V> {
    fn new(
        min_height: Height,
        max_height: Height,
        entries: HashMap<K, V>,
        hasher: &RandomState,
    ) -> Self {
        let bloom = BloomFilter::from_hashes(entries.keys().map(|k| hasher.hash_one(k)));
        Self {
            min_height,
            max_height,
            bloom,
            entries,
        }
    }

    #[inline]
    fn get(&self, key: &K, key_hash: u64) -> Option<&V> {
        if !self.bloom.may_contain(key_hash) {
            return None;
        }
        self.entries.get(key)
    }
}

/// A height-segmented immutable hash index with O(1) snapshots and O(N) per-block pushes.
#[derive(Clone, Debug)]
pub(crate) struct HeightSegmentedMap<K, V> {
    filter_hasher: RandomState,
    epochs: Vec<Arc<Segment<K, V>>>,
    recent: Vec<Arc<Segment<K, V>>>,
    len: usize,
}

impl<K, V> Default for HeightSegmentedMap<K, V> {
    fn default() -> Self {
        Self {
            filter_hasher: RandomState::new(),
            epochs: Vec::new(),
            recent: Vec::new(),
            len: 0,
        }
    }
}

impl<K: Eq + Hash, V> HeightSegmentedMap<K, V> {
    /// Looks up `key`, scanning newest segments first.
    ///
    /// Returns the newest matching entry if a finalized-residue segment still holds an older
    /// entry alongside a newer non-finalized segment.
    #[inline]
    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        if self.len == 0 {
            return None;
        }
        let key_hash = self.filter_hasher.hash_one(key);
        for seg in self.recent.iter().rev() {
            if let Some(value) = seg.get(key, key_hash) {
                return Some(value);
            }
        }
        for seg in self.epochs.iter().rev() {
            if let Some(value) = seg.get(key, key_hash) {
                return Some(value);
            }
        }
        None
    }

    /// Returns whether `key` is present in any segment.
    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Returns the total entry count across all segments (including any unpruned residue in a
    /// partially finalized epoch).
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Returns whether all segments are empty.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Iterates over all entries across all segments.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.epochs
            .iter()
            .chain(self.recent.iter())
            .flat_map(|seg| seg.entries.iter())
    }

    /// Counts how many `Arc<Segment>` pointers `self` shares with `other` without copying.
    #[cfg(test)]
    pub(crate) fn shared_segments(&self, other: &Self) -> usize {
        let mut shared = 0usize;
        for mine in self.epochs.iter().chain(self.recent.iter()) {
            if other
                .epochs
                .iter()
                .chain(other.recent.iter())
                .any(|theirs| Arc::ptr_eq(mine, theirs))
            {
                shared += 1;
            }
        }
        shared
    }

    /// Total number of immutable segments currently retained.
    #[cfg(test)]
    pub(crate) fn segment_count(&self) -> usize {
        self.epochs.len() + self.recent.len()
    }
}

impl<K: Eq + Hash + Clone, V: Clone> HeightSegmentedMap<K, V> {
    /// Appends one block's entries as an immutable segment without copying any prior segment.
    pub(crate) fn push_block(&mut self, height: Height, entries: HashMap<K, V>) {
        if entries.is_empty() {
            return;
        }
        let added = entries.len();
        let seg = Arc::new(Segment::new(height, height, entries, &self.filter_hasher));
        self.recent.push(seg);
        self.len += added;

        if self.recent.len() >= EPOCH_LEN * 2 {
            self.compact_oldest_epoch();
        }
    }

    fn compact_oldest_epoch(&mut self) {
        let drained: Vec<Arc<Segment<K, V>>> = self.recent.drain(..EPOCH_LEN).collect();
        let Some(first) = drained.first() else {
            return;
        };
        let min_height = first.min_height;
        let max_height = drained.last().expect("non-empty").max_height;
        let total: usize = drained.iter().map(|s| s.entries.len()).sum();
        let mut merged = HashMap::with_capacity(total);
        let mut duplicates = 0usize;
        for seg in drained {
            for (k, v) in seg.entries.iter() {
                if merged.insert(k.clone(), v.clone()).is_some() {
                    duplicates += 1;
                }
            }
        }
        self.len -= duplicates;
        self.epochs.push(Arc::new(Segment::new(
            min_height,
            max_height,
            merged,
            &self.filter_hasher,
        )));
    }

    /// Reverts all entries belonging to the popped tip block at `height`.
    ///
    /// Runs in `O(1)` when `height` is an uncompacted recent single-block segment (depth `<= 32`).
    /// Falls back to filtering only the single touched compacted epoch on deep forks.
    pub(crate) fn pop_tip(&mut self, height: Height, keep: impl Fn(&V) -> bool) {
        while let Some(last) = self.recent.last() {
            if last.max_height < height {
                return;
            }
            let popped = self.recent.pop().expect("checked last");
            self.len -= popped.entries.len();
            if popped.min_height < height {
                let retained: HashMap<K, V> = popped
                    .entries
                    .iter()
                    .filter(|(_, v)| keep(v))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if !retained.is_empty() {
                    let count = retained.len();
                    let new_max = height.previous().unwrap_or(popped.min_height);
                    self.recent.push(Arc::new(Segment::new(
                        popped.min_height,
                        new_max,
                        retained,
                        &self.filter_hasher,
                    )));
                    self.len += count;
                }
                return;
            }
            if popped.min_height == height {
                return;
            }
        }

        while let Some(last) = self.epochs.last() {
            if last.max_height < height {
                return;
            }
            let popped = self.epochs.pop().expect("checked last");
            self.len -= popped.entries.len();
            if popped.min_height < height {
                let retained: HashMap<K, V> = popped
                    .entries
                    .iter()
                    .filter(|(_, v)| keep(v))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if !retained.is_empty() {
                    let count = retained.len();
                    let new_max = height.previous().unwrap_or(popped.min_height);
                    self.epochs.push(Arc::new(Segment::new(
                        popped.min_height,
                        new_max,
                        retained,
                        &self.filter_hasher,
                    )));
                    self.len += count;
                }
                return;
            }
        }
    }

    /// Drops whole finalized segments whose `max_height < new_root_height` in `O(1)` without
    /// cloning any surviving segment.
    pub(crate) fn prune_below(&mut self, new_root_height: Height) {
        while self
            .epochs
            .first()
            .is_some_and(|seg| seg.max_height < new_root_height)
        {
            let dropped = self.epochs.remove(0);
            self.len -= dropped.entries.len();
        }
        if self.epochs.is_empty() {
            while self
                .recent
                .first()
                .is_some_and(|seg| seg.max_height < new_root_height)
            {
                let dropped = self.recent.remove(0);
                self.len -= dropped.entries.len();
            }
        }
    }

    /// Retains only entries accepted by `keep`, rebuilding only segments that drop at least one
    /// entry. Used by test-only equality normalization (`without_finalized_entries`).
    #[cfg(any(test, feature = "proptest-impl"))]
    pub(crate) fn retain_entries(&mut self, keep: impl Fn(&K, &V) -> bool) {
        let rebuild_list = |list: &mut Vec<Arc<Segment<K, V>>>| {
            let mut next = Vec::with_capacity(list.len());
            for seg in list.drain(..) {
                if seg.entries.iter().all(|(k, v)| keep(k, v)) {
                    next.push(seg);
                    continue;
                }
                let retained: HashMap<K, V> = seg
                    .entries
                    .iter()
                    .filter(|(k, v)| keep(k, v))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if !retained.is_empty() {
                    next.push(Arc::new(Segment::new(
                        seg.min_height,
                        seg.max_height,
                        retained,
                        &self.filter_hasher,
                    )));
                }
            }
            *list = next;
        };
        rebuild_list(&mut self.epochs);
        rebuild_list(&mut self.recent);
        self.len = self
            .epochs
            .iter()
            .chain(self.recent.iter())
            .map(|s| s.entries.len())
            .sum();
    }

    /// Removes a single key from whichever segment holds it (used by internal tests).
    #[cfg(test)]
    pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
        let key_hash = self.filter_hasher.hash_one(key);
        for list in [&mut self.recent, &mut self.epochs] {
            for idx in (0..list.len()).rev() {
                if list[idx].get(key, key_hash).is_some() {
                    let old = list[idx].clone();
                    let mut entries = old.entries.clone();
                    let removed = entries.remove(key);
                    if removed.is_some() {
                        self.len -= 1;
                        if entries.is_empty() {
                            list.remove(idx);
                        } else {
                            list[idx] = Arc::new(Segment::new(
                                old.min_height,
                                old.max_height,
                                entries,
                                &self.filter_hasher,
                            ));
                        }
                        return removed;
                    }
                }
            }
        }
        None
    }
}

impl<K: Eq + Hash, V: PartialEq> PartialEq for HeightSegmentedMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        if self.len == 0 && other.len == 0 {
            return true;
        }
        // Build deduplicated latest views (independent of epoch compaction boundaries).
        let mut a = HashMap::with_capacity(self.len);
        for (k, v) in self.iter() {
            a.insert(k, v);
        }
        let mut b = HashMap::with_capacity(other.len);
        for (k, v) in other.iter() {
            b.insert(k, v);
        }
        a == b
    }
}

impl<K: Eq + Hash, V: Eq> Eq for HeightSegmentedMap<K, V> {}

//! Hash indexes that add a block without copying the entries of the blocks below it.

use std::{
    collections::HashMap,
    hash::Hash,
    sync::{Arc, OnceLock},
};

use rayon::prelude::*;

use zakura_chain::block::Height;

use super::ChainSpend;
use crate::TransactionLocation;

#[cfg(test)]
mod tests;

/// The sizes that [`LayeredIndex::merge_layers`] merges layers up to, in blocks.
///
/// A lookup reads at most three layers below each size, and one for every 64 blocks. A merge
/// copies each entry at most once for each size, and a block copies nothing.
const MERGED_LAYER_BLOCKS: [u32; 3] = [64, 16, 4];

/// The least entries that one parallel task looks up.
const LOOKUPS_PER_TASK: usize = 256;

/// An index value that records which block added it.
pub(crate) trait IndexedByBlock {
    /// Returns the height of the block that added this value.
    fn block_height(&self) -> Height;
}

impl IndexedByBlock for TransactionLocation {
    fn block_height(&self) -> Height {
        self.height
    }
}

impl IndexedByBlock for ChainSpend {
    fn block_height(&self) -> Height {
        self.height
    }
}

/// The entries of consecutive blocks.
#[derive(Debug)]
struct Layer<K, V> {
    /// The lowest and highest blocks whose entries are visible.
    ///
    /// Removing a block only narrows these heights, so every chain can share `entries`.
    first: Height,
    last: Height,
    entries: Arc<HashMap<K, V>>,
}

// Deriving `Clone` would also require `K` and `V` to be `Clone`.
impl<K, V> Clone for Layer<K, V> {
    fn clone(&self) -> Self {
        Self {
            first: self.first,
            last: self.last,
            entries: self.entries.clone(),
        }
    }
}

impl<K, V: IndexedByBlock> Layer<K, V> {
    fn is_visible(&self, value: &V) -> bool {
        (self.first..=self.last).contains(&value.block_height())
    }

    fn block_count(&self) -> u32 {
        self.last.0 - self.first.0 + 1
    }

    fn visible_entries(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries
            .iter()
            .filter(|(_, value)| self.is_visible(value))
    }
}

/// A hash index of a chain's blocks, held as immutable layers in height order.
///
/// Adding a block adds one layer, so it costs the same however long the chain is, and however
/// many snapshots share the index. Removing blocks from either end hides their entries.
/// Neither copies an entry.
///
/// [`Self::merge_layers`] bounds the number of layers. It can run while readers use the index.
#[derive(Debug)]
pub(crate) struct LayeredIndex<K, V> {
    layers: Vec<Layer<K, V>>,

    /// The same entries as `layers`, in fewer layers.
    ///
    /// Replaces `layers` in the next change, so a merge doesn't have to change a chain that
    /// readers and pending proposals already share.
    merged: OnceLock<Vec<Layer<K, V>>>,
}

impl<K, V> Default for LayeredIndex<K, V> {
    fn default() -> Self {
        Self {
            layers: Vec::new(),
            merged: OnceLock::new(),
        }
    }
}

// Deriving `Clone` would also require `K` and `V` to be `Clone`.
impl<K, V> Clone for LayeredIndex<K, V> {
    fn clone(&self) -> Self {
        Self {
            layers: self.layers().to_vec(),
            merged: OnceLock::new(),
        }
    }
}

impl<K, V> LayeredIndex<K, V> {
    fn layers(&self) -> &[Layer<K, V>] {
        self.merged.get().unwrap_or(&self.layers)
    }

    fn layers_mut(&mut self) -> &mut Vec<Layer<K, V>> {
        if let Some(merged) = self.merged.take() {
            self.layers = merged;
        }
        &mut self.layers
    }
}

impl<K: Eq + Hash, V: IndexedByBlock> LayeredIndex<K, V> {
    /// Returns the value for `key`, if a block in this index added it.
    pub(crate) fn get(&self, key: &K) -> Option<&V> {
        // Blocks usually look up the entries of recent blocks.
        self.layers().iter().rev().find_map(|layer| {
            layer
                .entries
                .get(key)
                .filter(|value| layer.is_visible(value))
        })
    }

    #[cfg(test)]
    pub(crate) fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Removes the blocks above `tip`.
    pub(crate) fn remove_above(&mut self, tip: Height) {
        self.layers_mut().retain_mut(|layer| {
            layer.last = layer.last.min(tip);
            layer.first <= layer.last
        });
    }

    /// Removes the blocks below `root`.
    ///
    /// Frees a layer's entries when its last block is removed, so the entries of fewer than
    /// 128 removed blocks stay in memory.
    pub(crate) fn remove_below(&mut self, root: Height) {
        self.layers_mut().retain_mut(|layer| {
            layer.first = layer.first.max(root);
            layer.first <= layer.last
        });
    }
}

impl<K, V> LayeredIndex<K, V>
where
    K: Clone + Eq + Hash + Send + Sync,
    V: Clone + IndexedByBlock + Send + Sync,
{
    /// Adds the `entries` of the block at `height`, which must be above every indexed block.
    ///
    /// Returns `false` if two entries have the same key, or if the index already has one of the
    /// keys. The caller must then discard the index.
    #[must_use]
    pub(crate) fn add_block(&mut self, height: Height, entries: Vec<(K, V)>) -> bool {
        debug_assert!(self
            .layers()
            .last()
            .is_none_or(|previous| previous.last < height));

        let entry_count = entries.len();
        if entry_count == 0 {
            return true;
        }
        let (keys_are_new, layer) = rayon::join(
            || {
                self.layers().is_empty()
                    || entries
                        .par_iter()
                        .with_min_len(LOOKUPS_PER_TASK)
                        .all(|(key, _)| self.get(key).is_none())
            },
            || {
                let mut layer = HashMap::with_capacity(entry_count);
                layer.extend(entries.iter().cloned());
                layer
            },
        );
        let keys_are_distinct = layer.len() == entry_count;
        self.layers_mut().push(Layer {
            first: height,
            last: height,
            entries: Arc::new(layer),
        });

        keys_are_new && keys_are_distinct
    }
}

impl<K: Eq + Hash + Clone, V: IndexedByBlock + Clone> LayeredIndex<K, V> {
    /// Merges small layers, so that lookups read fewer of them.
    ///
    /// Changes no lookup's result. Copies entries, so call this after publishing a block, not
    /// while a block waits to become visible.
    pub(crate) fn merge_layers(&self) {
        if self.merged.get().is_some() {
            return;
        }
        if let Some(merged) = merge_small_layers(&self.layers) {
            // Another thread can only have stored the same entries.
            let _ = self.merged.set(merged);
        }
    }
}

/// Returns `layers` with small layers merged, or `None` if no size has enough blocks to merge.
fn merge_small_layers<K, V>(layers: &[Layer<K, V>]) -> Option<Vec<Layer<K, V>>>
where
    K: Eq + Hash + Clone,
    V: IndexedByBlock + Clone,
{
    let mut result: Option<Vec<Layer<K, V>>> = None;
    // Merging to the largest size first copies each entry once in one call.
    for size in MERGED_LAYER_BLOCKS {
        let layers = result.as_deref().unwrap_or(layers);
        let small_layers = layers
            .iter()
            .rposition(|layer| layer.block_count() >= size)
            .map_or(0, |large_layer| large_layer + 1);
        let mut merged = layers[..small_layers].to_vec();
        let mut group_start = small_layers;
        let mut group_blocks = 0;
        for (index, layer) in layers.iter().enumerate().skip(small_layers) {
            group_blocks += layer.block_count();
            if group_blocks >= size {
                merged.push(merge(&layers[group_start..=index]));
                group_start = index + 1;
                group_blocks = 0;
            }
        }
        if group_start > small_layers {
            merged.extend_from_slice(&layers[group_start..]);
            result = Some(merged);
        }
    }
    result
}

/// Returns one layer with the visible entries of `layers`.
fn merge<K, V>(layers: &[Layer<K, V>]) -> Layer<K, V>
where
    K: Eq + Hash + Clone,
    V: IndexedByBlock + Clone,
{
    let [oldest, .., newest] = layers else {
        unreachable!("one small layer has too few blocks to complete a merged layer");
    };
    let mut entries = HashMap::with_capacity(layers.iter().map(|layer| layer.entries.len()).sum());
    entries.extend(layers.iter().flat_map(|layer| {
        layer
            .visible_entries()
            .map(|(key, value)| (key.clone(), value.clone()))
    }));
    Layer {
        first: oldest.first,
        last: newest.last,
        entries: Arc::new(entries),
    }
}

/// Compares the visible entries, however they are layered.
impl<K: Eq + Hash, V: IndexedByBlock + PartialEq> PartialEq for LayeredIndex<K, V> {
    fn eq(&self, other: &Self) -> bool {
        let entries = |index: &Self| {
            index
                .layers()
                .iter()
                .map(|layer| layer.visible_entries().count())
                .sum::<usize>()
        };
        entries(self) == entries(other)
            && self
                .layers()
                .iter()
                .flat_map(Layer::visible_entries)
                .all(|(key, value)| other.get(key) == Some(value))
    }
}

impl<K: Eq + Hash, V: IndexedByBlock + Eq> Eq for LayeredIndex<K, V> {}

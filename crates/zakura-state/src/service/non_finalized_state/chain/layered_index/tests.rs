//! Tests for [`LayeredIndex`].

use std::collections::BTreeMap;

use super::*;

/// The entries that every test block adds.
const BLOCK_ENTRIES: u32 = 3;

type Index = LayeredIndex<u32, TransactionLocation>;

fn location(height: u32, index: u32) -> TransactionLocation {
    let index = usize::try_from(index).expect("test indexes are small");
    TransactionLocation::from_usize(Height(height), index)
}

fn block_entries(height: u32) -> Vec<(u32, TransactionLocation)> {
    (0..BLOCK_ENTRIES)
        .map(|index| (height * BLOCK_ENTRIES + index, location(height, index)))
        .collect()
}

fn index_with_blocks(heights: impl IntoIterator<Item = u32>, merge: bool) -> Index {
    let mut index = Index::default();
    for height in heights {
        assert!(index.add_block(Height(height), block_entries(height)));
        if merge {
            index.merge_layers();
        }
    }
    index
}

/// Checks that `index` has the entries of the blocks at `heights`, and no others up to `max`.
fn assert_blocks(index: &Index, heights: std::ops::RangeInclusive<u32>, max: u32) {
    for height in 0..=max {
        for (key, value) in block_entries(height) {
            let expected = heights.contains(&height).then_some(&value);
            assert_eq!(index.get(&key), expected, "block {height} in {heights:?}");
        }
    }
}

#[test]
fn adding_a_block_shares_every_earlier_layer() {
    let mut index = index_with_blocks(0..=2, false);
    let snapshot = index.clone();
    assert!(index.add_block(Height(3), block_entries(3)));

    assert_blocks(&snapshot, 0..=2, 4);
    assert_blocks(&index, 0..=3, 4);
    for (layer, shared) in index.layers().iter().zip(snapshot.layers()) {
        assert!(Arc::ptr_eq(&layer.entries, &shared.entries));
    }
}

#[test]
fn removing_blocks_hides_their_entries_from_one_chain_only() {
    for merge in [false, true] {
        let index = index_with_blocks(0..=20, merge);
        let mut changed = index.clone();
        changed.remove_above(Height(17));
        changed.remove_below(Height(5));
        assert_blocks(&changed, 5..=17, 25);
        assert_blocks(&index, 0..=20, 25);

        // Replacement blocks can repeat some of the removed blocks' keys. Their other keys must
        // stay removed, even after a merge that spans the removed and replacement blocks.
        let reused = [0, 18 * BLOCK_ENTRIES, 20 * BLOCK_ENTRIES];
        let replacement = |height| (1_000 + height, location(height, 0));
        let entries = (0..)
            .zip(reused)
            .map(|(index, key)| (key, location(18, index)));
        assert!(changed.add_block(Height(18), entries.collect()));
        for height in 19..=30 {
            changed.merge_layers();
            assert!(changed.add_block(Height(height), vec![replacement(height)]));
        }
        for _ in 0..2 {
            for (index, key) in (0..).zip(reused) {
                assert_eq!(changed.get(&key), Some(&location(18, index)));
            }
            for height in (0..5).chain(18..=20) {
                for (key, _) in block_entries(height) {
                    assert!(changed.get(&key).is_none() || reused.contains(&key));
                }
            }
            for height in 19..=30 {
                let (key, value) = replacement(height);
                assert_eq!(changed.get(&key), Some(&value));
            }
            changed.merge_layers();
        }
        assert!(changed.layers().len() < 13, "the replacement blocks merged");
    }
}

#[test]
fn repeated_keys_are_rejected_wherever_the_first_one_is() {
    // Enough entries to split the lookups between tasks.
    let new_keys = 1_000_000..1_002_000;
    let entries = |repeated: Option<u32>| {
        new_keys
            .clone()
            .chain(repeated)
            .map(|key| (key, location(20, 0)))
            .collect::<Vec<_>>()
    };
    for merge in [false, true] {
        let index = index_with_blocks(0..=10, merge);
        assert!(index.clone().add_block(Height(20), entries(None)));
        for repeated in [0, 5 * BLOCK_ENTRIES, 10 * BLOCK_ENTRIES, new_keys.start] {
            assert!(!index.clone().add_block(Height(20), entries(Some(repeated))));
        }
    }
    let mut empty = Index::default();
    assert!(!empty.add_block(Height(20), entries(Some(new_keys.start))));
}

#[test]
fn merging_bounds_the_layers_and_changes_no_lookup() {
    let mut plain = Index::default();
    let mut merged = Index::default();
    let mut most_layers = 0;
    for height in 0..400_u32 {
        for index in [&mut plain, &mut merged] {
            assert!(index.add_block(Height(height), block_entries(height)));
            // A chain keeps a bounded number of blocks.
            index.remove_below(Height(height.saturating_sub(200)));
        }
        let before = merged.clone();
        merged.merge_layers();
        assert!(merged == before && merged == plain);
        most_layers = most_layers.max(merged.layers().len());
    }
    assert_blocks(&merged, 199..=399, 410);
    // Three layers below each merged size, and 200 blocks in layers of 64 with one cut short.
    assert!(most_layers <= 3 * 3 + 5, "{most_layers} layers");
    assert_eq!(plain.layers().len(), 201);

    // The merged layers don't keep the entries of the removed blocks for long.
    let held: usize = merged
        .layers()
        .iter()
        .map(|layer| layer.entries.len())
        .sum();
    let most_held = usize::try_from((201 + 128) * BLOCK_ENTRIES).expect("small test sizes");
    assert!(held <= most_held, "{held} entries");
}

#[test]
fn a_merge_does_not_change_the_layers_that_a_clone_took() {
    let index = index_with_blocks(0..=3, false);
    let clone = index.clone();
    index.merge_layers();
    assert_eq!(index.layers().len(), 1);
    assert_eq!(clone.layers().len(), 4);
    assert_eq!(index, clone);

    // The next change starts from the merged layers.
    let mut index = index;
    assert!(index.add_block(Height(4), block_entries(4)));
    assert_eq!(index.layers().len(), 2);
    assert_blocks(&index, 0..=4, 6);
}

#[test]
fn equality_compares_the_visible_entries() {
    let index = index_with_blocks(0..=5, true);
    let mut shorter = index.clone();
    shorter.remove_above(Height(4));
    assert_ne!(index, shorter);
    assert_ne!(shorter, index);
    assert_eq!(shorter, index_with_blocks(0..=4, false));

    // The same keys with one different value.
    let mut other = shorter;
    let mut entries: BTreeMap<_, _> = block_entries(5).into_iter().collect();
    entries.insert(5 * BLOCK_ENTRIES, location(5, 9));
    assert!(other.add_block(Height(5), entries.into_iter().collect()));
    assert_ne!(index, other);
}

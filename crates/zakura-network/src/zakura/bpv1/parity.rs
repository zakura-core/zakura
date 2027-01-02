//! Parity profile. Each stripe commits separately to source bytes and
//! a parity tree so full hits can check the body without producing parity.
pub(super) const MAX_BYTES: usize = {
    let n = zakura_chain::block::MAX_BLOCK_BYTES as usize / 32;
    if n < 65_533 {
        65_533
    } else if n > 599_967 {
        599_967
    } else {
        n
    }
};
pub(super) const MAX_AFTER_COINBASE: u32 = ((MAX_BYTES - 35) / 6) as u32;
#[cfg(not(zakura_sim))]
use rayon::prelude::*;
use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};
use std::sync::Arc;
use zakura_chain::transaction::{MAX_TRANSACTION_BYTES, MIN_TRANSPARENT_TX_SIZE};
use zakura_rt::collections::HashMap;

pub(super) mod sections;

#[cfg(not(zakura_sim))]
pub(super) fn jobs<T: IntoParallelIterator>(items: T) -> T::Iter {
    items.into_par_iter()
}

/// Keep the simulator's work on the thread that owns its clock and scheduler.
#[cfg(zakura_sim)]
pub(super) fn jobs<T: IntoIterator>(items: T) -> T::IntoIter {
    items.into_iter()
}

pub(super) use zakura_node_services::mempool::port::{
    PARITY_DOMAIN as VERSION, PARITY_SYMBOL_BYTES as WIDTH,
};
pub(super) type Digest = [u8; 32];
pub(super) type Pool = HashMap<[u8; 6], LocalTx>;

#[derive(Clone)]
pub(super) struct LocalTx {
    pub(super) bytes: Arc<[u8]>,
    pub(super) padded: Option<Digest>,
}
impl LocalTx {
    pub(super) fn new(bytes: Vec<u8>, cache: bool) -> Self {
        let padded = (cache && bytes.len() <= WIDTH)
            .then(|| digest(4, &[&bytes, &[0; WIDTH][..WIDTH - bytes.len()]]));
        Self {
            bytes: bytes.into(),
            padded,
        }
    }
}
pub(super) type Sources = Vec<Option<Vec<u8>>>;
mod worker;
pub(super) use worker::{recover_cached, CachedRow};

#[derive(Debug, Clone, Copy)]
pub(super) struct Extent {
    pub(super) tx: usize,
    pub(super) start: usize,
    pub(super) offset: usize,
    pub(super) len: usize,
}

pub(super) struct Layout {
    pub(super) k: usize,
    pub(super) r: usize,
    pub(super) stripes: usize,
    pub(super) hints: Vec<(usize, [u8; 6])>,
    pub(super) symbols: Vec<std::ops::Range<usize>>,
    pub(super) extents: Vec<Extent>,
}
impl Layout {
    pub(super) fn new(
        k: usize,
        r: usize,
        hints: Vec<(usize, [u8; 6])>,
        cap: usize,
    ) -> Option<Self> {
        if (k, r) != (64, 68)
            || hints.is_empty()
            || hints.len() > usize::try_from(MAX_AFTER_COINBASE).ok()?
        {
            return None;
        }
        let mut symbols = Vec::with_capacity(hints.len());
        let mut extents = Vec::with_capacity(hints.len());
        let mut offset = WIDTH;
        let mut bytes = 0usize;
        for (tx, &(len, _)) in hints.iter().enumerate() {
            if !(MIN_TRANSPARENT_TX_SIZE..=MAX_TRANSACTION_BYTES)
                .contains(&u64::try_from(len).ok()?)
            {
                return None;
            }
            bytes = bytes.checked_add(len)?;
            if bytes > cap {
                return None;
            }
            if len > WIDTH - offset {
                offset = WIDTH
            }
            let mut start = 0;
            while start < len {
                if offset == WIDTH {
                    if symbols.len() == 32768 {
                        return None;
                    }
                    symbols.push(extents.len()..extents.len());
                    offset = 0;
                }
                let take = (len - start).min(WIDTH - offset);
                symbols.last_mut()?.end += 1;
                extents.push(Extent {
                    tx,
                    start,
                    offset,
                    len: take,
                });
                offset += take;
                start += take;
            }
        }
        let stripes = symbols.len().div_ceil(k);
        if 3 + hints.len() * 6 + stripes * 32 > MAX_BYTES {
            return None;
        }
        Some(Self {
            k,
            r,
            stripes,
            hints,
            symbols,
            extents,
        })
    }
    /// Hash pool bytes in stripe order without allocating a padded block.
    pub(super) fn complete(&self, pool: &Pool, roots: &[Digest]) -> Option<Vec<Arc<[u8]>>> {
        let ordered: Vec<_> = self
            .hints
            .iter()
            .map(|(len, h)| pool.get(h).filter(|x| x.bytes.len() == *len))
            .collect::<Option<_>>()?;
        let valid = jobs(0..self.stripes).all(|s| {
            let mut hash = blake3::Hasher::new();
            hash.update(VERSION).update(&[0]);
            for i in 0..self.k {
                let extents = self
                    .symbols
                    .get(s + i * self.stripes)
                    .map_or(&[][..], |range| &self.extents[range.clone()]);
                if let [e] = extents {
                    let tx = ordered[e.tx];
                    if e.start == 0 && e.len == tx.bytes.len() {
                        if let Some(cached) = tx.padded {
                            hash.update(&cached);
                            continue;
                        }
                    }
                }
                let mut symbol = [0; WIDTH];
                for e in extents {
                    symbol[e.offset..e.offset + e.len]
                        .copy_from_slice(&ordered[e.tx].bytes[e.start..e.start + e.len]);
                }
                hash.update(&digest(4, &[&symbol]));
            }
            hash.finalize().as_bytes() == &roots[s]
        });
        valid.then(|| ordered.iter().map(|tx| tx.bytes.clone()).collect())
    }
    pub(super) fn local(&self, s: usize, pool: &Pool) -> Sources {
        (0..self.k)
            .map(|i| {
                let mut out = vec![0; WIDTH];
                if let Some(extents) = self.symbols.get(s + i * self.stripes) {
                    for e in &self.extents[extents.clone()] {
                        let (len, h) = self.hints[e.tx];
                        let bytes = &pool.get(&h)?.bytes;
                        if bytes.len() != len {
                            return None;
                        }
                        out[e.offset..e.offset + e.len]
                            .copy_from_slice(&bytes[e.start..e.start + e.len]);
                    }
                }
                Some(out)
            })
            .collect()
    }
}

pub(super) fn digest(domain: u8, items: &[&[u8]]) -> Digest {
    // Feed the complete symbol and its short prefix to BLAKE3 in one call.
    // Separate updates cost more than this copy on the 8 KiB hot path.
    if matches!(domain, 1 | 4) && items.iter().map(|x| x.len()).sum::<usize>() <= WIDTH + 3 {
        return symbol_digest(domain, items);
    }
    let mut h = blake3::Hasher::new();
    h.update(VERSION).update(&[domain]);
    for x in items {
        h.update(x);
    }
    *h.finalize().as_bytes()
}
fn symbol_digest(domain: u8, items: &[&[u8]]) -> Digest {
    let mut buf = [0u8; VERSION.len() + 4 + WIDTH];
    buf[..VERSION.len()].copy_from_slice(VERSION);
    buf[VERSION.len()] = domain;
    let mut end = VERSION.len() + 1;
    for item in items {
        buf[end..end + item.len()].copy_from_slice(item);
        end += item.len();
    }
    *blake3::hash(&buf[..end]).as_bytes()
}

pub(super) fn source_hash(source: &Sources) -> Digest {
    let mut h = blake3::Hasher::new();
    h.update(VERSION).update(&[0]);
    for x in source {
        h.update(&digest(4, &[x.as_ref().unwrap()]));
    }
    *h.finalize().as_bytes()
}
pub(super) fn leaf(s: usize, i: usize, data: &[u8]) -> Digest {
    digest(
        1,
        &[
            &u16::try_from(s).unwrap().to_le_bytes(),
            &[u8::try_from(i).unwrap()],
            data,
        ],
    )
}
pub(super) struct Stripe {
    pub(super) source: Digest,
    pub(super) tree: Vec<Digest>,
    pub(super) parity: Vec<Vec<u8>>,
}
fn fill_parents(tree: &mut [Digest]) {
    for i in (1..tree.len() / 2).rev() {
        tree[i] = digest(2, &[&tree[i * 2], &tree[i * 2 + 1]]);
    }
}

// The 68-shard profile pads the final 60 leaves with zero digests.
// Receivers reject indices outside the actual shard count.
fn parity_tree<'a>(s: usize, shards: impl ExactSizeIterator<Item = &'a [u8]>) -> Vec<Digest> {
    let width = shards.len().next_power_of_two();
    let mut tree = vec![[0; 32]; 2 * width];
    for (i, data) in shards.enumerate() {
        tree[width + i] = leaf(s, i, data);
    }
    fill_parents(&mut tree);
    tree
}

impl Stripe {
    pub(super) fn encode(s: usize, source: &Sources, r: usize) -> Self {
        let mut encoder = ReedSolomonEncoder::new(source.len(), r, WIDTH).unwrap();
        for x in source {
            encoder.add_original_shard(x.as_ref().unwrap()).unwrap();
        }
        let parity: Vec<_> = encoder
            .encode()
            .unwrap()
            .recovery_iter()
            .map(<[u8]>::to_vec)
            .collect();
        let tree = parity_tree(s, parity.iter().map(Vec::as_slice));
        Self {
            source: source_hash(source),
            parity,
            tree,
        }
    }
    #[cfg(test)]
    pub(super) fn proof(&self, i: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.append_proof(i, &mut bytes);
        bytes
    }

    pub(super) fn append_proof(&self, i: usize, out: &mut Vec<u8>) {
        let mut p = self.tree.len() / 2 + i;
        while p > 1 {
            out.extend_from_slice(&self.tree[p ^ 1]);
            p /= 2;
        }
    }
}
pub(super) fn verify(
    s: usize,
    i: usize,
    r: usize,
    data: &[u8],
    proof: &[u8],
    root: Digest,
) -> bool {
    if i >= r || data.len() != WIDTH || proof.len() != r.next_power_of_two().ilog2() as usize * 32 {
        return false;
    }
    let mut x = leaf(s, i, data);
    let mut pos = r.next_power_of_two() + i;
    for sibling in proof.as_chunks::<32>().0 {
        x = if pos.is_multiple_of(2) {
            digest(2, &[&x, sibling])
        } else {
            digest(2, &[sibling, &x])
        };
        pos /= 2;
    }
    x == root
}

pub(super) type Roots = (Digest, Digest);
#[test]
fn symbol_hash_matches_streaming_updates() {
    let data: Vec<_> = (0..WIDTH).map(|n| n.to_le_bytes()[0]).collect();
    for (domain, items) in [
        (4, vec![data.as_slice()]),
        (4, vec![&data[..7990], &data[7990..]]),
        (1, vec![&[42, 1][..], &[63][..], &data]),
    ] {
        let mut reference = blake3::Hasher::new();
        reference.update(VERSION).update(&[domain]);
        for item in &items {
            reference.update(item);
        }
        assert_eq!(digest(domain, &items), *reference.finalize().as_bytes());
    }
}

#[test]
fn parity_only_recovery_checks_both_roots_without_packet_proofs() {
    let source: Sources = (0..64)
        .map(|i| Some((0..WIDTH).map(|j| (i * 17 + j * 31) as u8).collect()))
        .collect();
    let stripe = Stripe::encode(42, &source, 68);
    let roots = (stripe.source, stripe.tree[1]);
    let mut shards: Sources = stripe.parity.into_iter().map(Some).collect();
    shards[64..].fill(None);
    let restore =
        |s, shards: &Sources, roots| recover_cached(s, vec![None; 64], shards, roots, vec![]);
    assert_eq!(restore(42, &shards, roots), Some(source));
    assert!(restore(43, &shards, roots).is_none());
    assert!(restore(42, &shards, ([0; 32], roots.1)).is_none());
    assert!(restore(42, &shards, (roots.0, [0; 32])).is_none());
    shards[3].as_mut().unwrap()[1] ^= 1;
    assert!(restore(42, &shards, roots).is_none());
    shards[3] = None;
    assert!(restore(42, &shards, roots).is_none());
}

#[test]
fn mixed_recovery_checks_even_unreceived_parity() {
    let mut source: Sources = (0..64).map(|n| Some(vec![n; WIDTH])).collect();
    let mut stripe = Stripe::encode(5, &source, 68);
    let mut parts = vec![None; 68];
    parts[3] = Some(stripe.parity[3].clone());
    source[12] = None;
    // The supplied shard and its proof agree with the tree, but the sender
    // committed to inconsistent bytes at a different index.
    stripe.parity[4][0] ^= 1;
    stripe.tree[128 + 4] = leaf(5, 4, &stripe.parity[4]);
    fill_parents(&mut stripe.tree);
    let root = stripe.tree[1];
    assert!(verify(5, 3, 68, &stripe.parity[3], &stripe.proof(3), root));
    assert!(recover_cached(5, source, &parts, (stripe.source, root), vec![]).is_none());
}

#[test]
fn repair_requires_both_roots() {
    let mut source: Sources = (0..64).map(|n| Some(vec![n; WIDTH])).collect();
    let stripe = Stripe::encode(5, &source, 68);
    let mut parts = vec![None; 68];
    parts[3] = Some(stripe.parity[3].clone());
    let roots = (stripe.source, stripe.tree[1]);
    source[12] = None;
    assert!(recover_cached(5, source.clone(), &parts, roots, vec![]).is_some());
    for bad in [([0; 32], roots.1), (roots.0, [0; 32])] {
        assert!(recover_cached(5, source.clone(), &parts, bad, vec![]).is_none());
    }
}

#[test]
fn any_64_of_68_recover_and_verify_the_complete_tree() {
    let source: Sources = (0..64).map(|i| Some(vec![i; WIDTH])).collect();
    let stripe = Stripe::encode(31, &source, 68);
    let roots = (stripe.source, stripe.tree[1]);
    for i in 0..68 {
        let proof = stripe.proof(i);
        assert_eq!(proof.len(), 224);
        assert!(verify(31, i, 68, &stripe.parity[i], &proof, roots.1));
        assert!(!verify(
            31,
            i,
            68,
            &stripe.parity[i],
            &proof[..192],
            roots.1
        ));
    }
    assert!(!verify(
        31,
        68,
        68,
        &stripe.parity[0],
        &stripe.proof(0),
        roots.1
    ));
    for skip in [[0, 1, 2, 3], [1, 15, 35, 67], [64, 65, 66, 67]] {
        let shards: Sources = stripe
            .parity
            .iter()
            .enumerate()
            .map(|(i, bytes)| (!skip.contains(&i)).then(|| bytes.clone()))
            .collect();
        assert_eq!(
            recover_cached(31, vec![None; 64], &shards, roots, vec![]).unwrap(),
            source
        );
        let mut bad = roots;
        bad.1[0] ^= 1;
        assert!(recover_cached(31, vec![None; 64], &shards, bad, vec![]).is_none());
    }
}

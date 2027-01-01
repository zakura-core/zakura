//! Reuse one set of buffers per Rayon worker. The decoder borrows immutable
//! pool hits and returns only the original buffers and restored symbols.
use super::*;
use reed_solomon_simd::engine::{tables, utils::xor, DefaultEngine, Engine};
use std::cell::RefCell;
use zakura_node_services::mempool::port::ParitySymbol;

pub(in crate::zakura::bpv1) type CachedRow = Vec<Option<Arc<ParitySymbol>>>;

thread_local! {
    static WORKER: RefCell<Worker> = RefCell::new(Worker::default());
}

#[derive(Default)]
struct Worker {
    encoder: Option<ReedSolomonEncoder>,
    decoder: Option<ReedSolomonDecoder>,
    basis: Option<ReedSolomonDecoder>,
    engine: Option<DefaultEngine>,
}

struct Row<'a> {
    source: &'a mut Sources,
    cache: &'a [Option<Arc<ParitySymbol>>],
}

impl Row<'_> {
    fn bytes(&self, i: usize) -> Option<&[u8]> {
        self.source[i]
            .as_deref()
            .or_else(|| self.cache.get(i)?.as_ref()?.bytes())
    }

    fn digest(&self) -> Option<Digest> {
        let mut h = blake3::Hasher::new();
        h.update(VERSION).update(&[0]);
        for i in 0..self.source.len() {
            if let Some(Some(hit)) = self.cache.get(i) {
                h.update(hit.digest());
            } else {
                h.update(&digest(4, &[self.bytes(i)?]));
            }
        }
        Some(*h.finalize().as_bytes())
    }
}

fn decoder(
    slot: &mut Option<ReedSolomonDecoder>,
    k: usize,
    r: usize,
    width: usize,
) -> Option<&mut ReedSolomonDecoder> {
    if let Some(dec) = slot {
        dec.reset(k, r, width).ok()?;
        Some(dec)
    } else {
        Some(slot.insert(ReedSolomonDecoder::new(k, r, width).ok()?))
    }
}

impl Worker {
    fn encoder(&mut self, k: usize, r: usize) -> Option<&mut ReedSolomonEncoder> {
        if let Some(enc) = &mut self.encoder {
            enc.reset(k, r, WIDTH).ok()?;
        } else {
            self.encoder = Some(ReedSolomonEncoder::new(k, r, WIDTH).ok()?);
        }
        self.encoder.as_mut()
    }

    fn full(&mut self, row: &mut Row<'_>, parity: &[Option<Vec<u8>>]) -> Option<()> {
        let k = row.source.len();
        let dec = decoder(&mut self.decoder, k, parity.len(), WIDTH)?;
        for i in 0..k {
            if let Some(bytes) = row.bytes(i) {
                dec.add_original_shard(i, bytes).ok()?;
            }
        }
        for (i, data) in parity.iter().enumerate() {
            if let Some(bytes) = data {
                dec.add_recovery_shard(i, bytes).ok()?;
            }
        }
        let restored = dec.decode().ok()?;
        for i in 0..k {
            if row.bytes(i).is_none() {
                row.source[i] = Some(restored.restored_original(i)?.to_vec());
            }
        }
        Some(())
    }

    // Solve all missing coefficients in one 64-byte decode. Each lane
    // represents a different held parity index. Multiplication then runs
    // only on the differences between held and known-source parity.
    fn sparse(
        &mut self,
        row: &mut Row<'_>,
        parity: &[Option<Vec<u8>>],
        missing: usize,
    ) -> Option<()> {
        let k = row.source.len();
        let r = parity.len();
        let dec = decoder(&mut self.basis, k, r, 64)?;
        let mut absent = Vec::with_capacity(missing);
        for slot in 0..k {
            if row.bytes(slot).is_some() {
                dec.add_original_shard(slot, [0; 64]).ok()?;
            } else {
                absent.push(slot);
            }
        }
        let held: Vec<_> = parity
            .iter()
            .enumerate()
            .filter_map(|(i, v)| Some((i, v.as_deref()?)))
            .take(missing)
            .collect();
        for (lane, &(i, bytes)) in held.iter().enumerate() {
            if bytes.len() != WIDTH {
                return None;
            }
            let mut unit = [0; 64];
            unit[lane] = 1;
            dec.add_recovery_shard(i, unit).ok()?;
        }
        let decoded = dec.decode().ok()?;
        let mut coefficients = [[0u8; 64]; 16];
        for (buf, &slot) in coefficients.iter_mut().zip(&absent) {
            buf.copy_from_slice(decoded.restored_original(slot)?);
        }
        drop(decoded);
        self.encoder(k, r)?;
        let enc = self.encoder.as_mut()?;
        for i in 0..k {
            enc.add_original_shard(row.bytes(i).unwrap_or(&[0; WIDTH]))
                .ok()?;
        }
        let known = enc.encode().ok()?;
        for &slot in &absent {
            row.source[slot] = Some(vec![0; WIDTH]);
        }
        let log = tables::get_exp_log().log.as_ref();
        let engine = self.engine.get_or_insert_with(DefaultEngine::new);
        for (lane, &(index, data)) in held.iter().enumerate() {
            let mut delta = [[0u8; 64]; WIDTH / 64];
            delta.as_flattened_mut().copy_from_slice(data);
            xor(&mut delta, known.recovery(index)?.as_chunks::<64>().0);
            for (coeff, &slot) in coefficients.iter().zip(&absent) {
                let factor = u16::from_le_bytes([coeff[lane], coeff[32 + lane]]);
                if factor != 0 {
                    let mut term = delta;
                    engine.mul(&mut term, log[usize::from(factor)]);
                    xor(row.source[slot].as_mut()?.as_chunks_mut::<64>().0, &term);
                }
            }
        }
        Some(())
    }

    fn restore(
        &mut self,
        s: usize,
        row: &mut Row<'_>,
        parity: &[Option<Vec<u8>>],
        roots: Roots,
        sparse: bool,
    ) -> Option<()> {
        let k = row.source.len();
        let r = parity.len();
        let missing = (0..k).filter(|&i| row.bytes(i).is_none()).count();
        if missing == 0 {
            return (row.digest()? == roots.0).then_some(());
        }
        if sparse && k == 64 && missing <= 16 {
            self.sparse(row, parity, missing)?;
        } else {
            self.full(row, parity)?;
        }
        if row.digest()? != roots.0 {
            return None;
        }
        if (k, r, missing) == (64, 64, 64) {
            let tree = parity_tree(
                s,
                parity
                    .iter()
                    .map(|v| v.as_deref().expect("all 64 parity shards decoded")),
            );
            return (tree[1] == roots.1).then_some(());
        }
        let encoder = self.encoder(k, r)?;
        for i in 0..k {
            encoder.add_original_shard(row.bytes(i)?).ok()?;
        }
        let encoded = encoder.encode().ok()?;
        (parity_tree(s, encoded.recovery_iter())[1] == roots.1).then_some(())
    }
}

pub(in crate::zakura::bpv1) fn recover_cached(
    s: usize,
    mut source: Sources,
    parity: &[Option<Vec<u8>>],
    roots: Roots,
    cache: CachedRow,
) -> Option<Sources> {
    let sparse = super::super::compact::private_switch("WAVE_CODEC_SPARSE");
    if cache.is_empty() && !sparse && !super::super::compact::private_switch("WAVE_CODEC_POOL") {
        return super::recover(s, source, parity, roots);
    }
    let mut row = Row {
        source: &mut source,
        cache: &cache,
    };
    WORKER.with_borrow_mut(|w| w.restore(s, &mut row, parity, roots, sparse))?;
    Some(source)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn symbols() -> Sources {
        (0..64usize)
            .map(|slot| {
                let symbol: Vec<_> = (0..WIDTH)
                    .map(|j| (slot * 37 + (slot + 17) * j + (j >> 5)).to_le_bytes()[0])
                    .collect();
                Some(symbol)
            })
            .collect()
    }

    #[test]
    fn pooled_and_sparse_workers_recover_arbitrary_indices_across_resets() {
        let source = symbols();
        let mut worker = Worker::default();
        for r in [64, 68] {
            let stripe = Stripe::encode(7, &source, r);
            let roots = (stripe.source, stripe.tree[1]);
            for m in (1..=16).chain([17, 32, 48, 64]) {
                let mut incomplete = source.clone();
                let mut shards = vec![None; r];
                for j in 0..m {
                    let index = (11 * m + 5 * j) % r;
                    shards[index] = Some(stripe.parity[index].clone());
                    incomplete[(17 * m + 3 * j) % 64] = None;
                }
                for sparse in [true, false] {
                    let mut row = Row {
                        source: &mut incomplete.clone(),
                        cache: &[],
                    };
                    worker.restore(7, &mut row, &shards, roots, sparse).unwrap();
                    assert_eq!(*row.source, source);
                }
                let mut row = Row {
                    source: &mut incomplete,
                    cache: &[],
                };
                shards[(11 * m) % r] = None;
                assert!(worker.restore(7, &mut row, &shards, roots, true).is_none());
            }
        }
    }

    #[test]
    fn sparse_worker_checks_unseen_parity_and_recovers_after_malformed_input() {
        let source = symbols();
        let mut worker = Worker::default();
        let mut stripe = Stripe::encode(9, &source, 64);
        let roots = (stripe.source, stripe.tree[1]);
        let mut shards = vec![None; 64];
        shards[51] = Some(stripe.parity[51].clone());
        stripe.parity[27][98] ^= 1;
        let bad_root = parity_tree(9, stripe.parity.iter().map(Vec::as_slice))[1];
        let check = |worker: &mut Worker, shards: &Sources, roots, wrong_hint| {
            let mut partial = source.clone();
            partial[3] = None;
            if wrong_hint {
                partial[5].as_mut().unwrap()[33] ^= 1;
            }
            let mut row = Row {
                source: &mut partial,
                cache: &[],
            };
            worker.restore(9, &mut row, shards, roots, true)
        };
        assert!(check(&mut worker, &shards, (roots.0, bad_root), false).is_none());
        assert!(check(&mut worker, &shards, roots, true).is_none());
        let mut malformed = shards.clone();
        malformed[51].as_mut().unwrap().pop();
        assert!(check(&mut worker, &malformed, roots, false).is_none());
        assert!(check(&mut worker, &shards, roots, false).is_some());
    }
}

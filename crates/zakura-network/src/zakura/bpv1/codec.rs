//! Systematic Reed–Solomon GF(2^16) stripe encoding, decoding, and re-encode
//! verification using `reed-solomon-simd` 3.1.
//!
//! Implements decision-10 (`bpv1-41`):
//! - When a stripe holds all `k` source parts, it assembles immediately without
//!   decoding; the re-encode check gates only serving regenerated parity.
//! - When decoding uses any parity part, all `n` parts are re-encoded and
//!   verified against the stripe's committed `stripe_root` before assembly or
//!   serving regenerated parts.
//!
//! A stripe check splits long parts into byte columns and codes them in
//! parallel. A node's stripe checks share one [`CoderPool`], which reuses the
//! Reed–Solomon work buffers across stripes.

use std::{cmp::Ordering, fmt, iter, mem, ops::Range, sync::Arc};

#[cfg(not(zakura_sim))]
use rayon::prelude::*;
use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};
use thiserror::Error;
use zakura_rt::sync::{Mutex, MutexGuard, PoisonError};

use super::{
    profile::{Coding, LayoutError, Profile},
    tree::{
        build_part_tree, build_stripe_verified_parts_with_leaves, encoding_id, ProofError,
        VerifiedPart,
    },
};

/// A fully encoded block body ready for seeding and serving by the proposer.
#[derive(Clone, Debug)]
pub struct EncodedBody {
    /// Derived coding parameters.
    pub coding: Coding,
    /// `encoding_id = T("encoding", coding)`.
    pub encoding_id: [u8; 32],
    /// Root of the part tree over all `stripes * n` parts.
    pub part_root: [u8; 32],
    /// All `stripes * n` verified parts in wire-index order (`0..stripes * n`).
    pub parts: Vec<VerifiedPart>,
}

/// Encodes `body_bytes` (the post-coinbase transaction bytes `B'`) into
/// systematic RS stripes and builds their part tree.
pub fn encode_body(
    profile: &Profile,
    body_bytes: &[u8],
    tx_count: u32,
) -> Result<EncodedBody, CodecError> {
    // Widening usize to u64 is lossless on supported targets.
    let coding = profile.derive_coding(body_bytes.len() as u64, tx_count)?;
    let part_len = coding.part_bytes as usize;
    let k = coding.k as usize;
    let n = coding.n as usize;
    let recovery_count = n - k;
    let stripes = coding.stripes as usize;

    let mut zero_part: Option<Arc<[u8]>> = None;
    let mut stripe_originals: Vec<Vec<Arc<[u8]>>> = Vec::with_capacity(stripes);
    let mut stripe_recovery: Vec<Vec<Arc<[u8]>>> = Vec::with_capacity(stripes);
    for stripe in 0..stripes {
        let mut originals = Vec::with_capacity(k);
        for slot in 0..k {
            let start = ((stripe * k + slot) * part_len).min(body_bytes.len());
            let end = (start + part_len).min(body_bytes.len());
            let len = end - start;
            let shard = if len == part_len {
                Arc::from(&body_bytes[start..end])
            } else if len == 0 {
                zero_part.get_or_insert_with(|| zeroed(part_len)).clone()
            } else {
                let mut buf = zeroed(part_len);
                Arc::get_mut(&mut buf).expect("freshly allocated Arc is uniquely owned")[..len]
                    .copy_from_slice(&body_bytes[start..end]);
                buf
            };
            originals.push(shard);
        }
        stripe_originals.push(originals);
        stripe_recovery.push((0..recovery_count).map(|_| zeroed(part_len)).collect());
    }

    if stripes > 0 && recovery_count > 0 {
        let columns = if part_len < PARALLEL_MIN_PART_BYTES {
            1
        } else {
            COLUMNS
        };
        let ranges = column_ranges(part_len, columns);
        let mut tasks: Vec<(&[Arc<[u8]>], Range<usize>, Vec<&mut [u8]>)> =
            Vec::with_capacity(stripes * ranges.len());
        for (originals, recovery) in stripe_originals.iter().zip(stripe_recovery.iter_mut()) {
            let mut per_col: Vec<Vec<&mut [u8]>> = (0..ranges.len())
                .map(|_| Vec::with_capacity(recovery_count))
                .collect();
            for parity_arc in recovery.iter_mut() {
                let slice = Arc::get_mut(parity_arc)
                    .expect("freshly allocated recovery Arc is uniquely owned");
                for (col_idx, chunk) in column_chunks(slice, &ranges).into_iter().enumerate() {
                    per_col[col_idx].push(chunk);
                }
            }
            for (range, chunks) in ranges.iter().cloned().zip(per_col) {
                tasks.push((originals.as_slice(), range, chunks));
            }
        }
        let encode_task = |(originals, range, chunks): (
            &[Arc<[u8]>],
            Range<usize>,
            Vec<&mut [u8]>,
        )|
         -> Result<(), CodecError> {
            let mut encoder = ReedSolomonEncoder::new(k, recovery_count, range.len())?;
            for orig in originals {
                encoder.add_original_shard(&orig[range.clone()])?;
            }
            let encoded = encoder.encode()?;
            for (dst, src) in chunks.into_iter().zip(encoded.recovery_iter()) {
                dst.copy_from_slice(src);
            }
            Ok(())
        };
        #[cfg(not(zakura_sim))]
        if tasks.len() > 1 {
            tasks.into_par_iter().try_for_each(encode_task)?;
        } else {
            tasks.into_iter().try_for_each(encode_task)?;
        }
        #[cfg(zakura_sim)]
        tasks.into_iter().try_for_each(encode_task)?;
    }

    let mut payloads: Vec<Arc<[u8]>> = Vec::with_capacity(stripes * n);
    for (originals, recovery) in stripe_originals.into_iter().zip(stripe_recovery) {
        payloads.extend(originals);
        payloads.extend(recovery);
    }

    let encoding_id = encoding_id(&coding);
    let (part_root, parts) = build_part_tree(&coding, &encoding_id, payloads)?;
    Ok(EncodedBody {
        coding,
        encoding_id,
        part_root,
        parts,
    })
}

/// Decodes a stripe from any `k` distinct [`VerifiedPart`]s (indexed by slot
/// `0..n`), re-encodes all `n` parts, and returns them once their recomputed
/// `stripe_root(stripe)` matches the held parts' `stripe_root` (bpv1-41).
///
/// Works for both parity-assisted decode and the low-priority re-encode check
/// after an all-systematic assembly (decision-10). A padding source part
/// (decision-18) needs no entry in `held`: the layout fixes it as zeros.
///
/// Parts of at least [`PARALLEL_MIN_PART_BYTES`] split into the `coders`
/// pool's [`max_columns`], which decode and re-encode in parallel on rayon's
/// global pool. Shorter parts code as one column on the calling thread.
pub fn decode_and_check_stripe(
    coding: &Coding,
    enc_id: &[u8; 32],
    stripe: u32,
    held: &[Option<VerifiedPart>],
    coders: &CoderPool,
) -> Result<Vec<VerifiedPart>, CodecError> {
    // Widening u32 to usize is lossless on supported targets.
    let columns = part_columns(coding.part_bytes as usize, coders.max_columns);
    decode_and_check_stripe_in_columns(coding, enc_id, stripe, held, columns, coders)
}

/// Parts at least this long split into up to [`COLUMNS`] columns that code in
/// parallel. Below it, the split costs more than the parallel work saves.
const PARALLEL_MIN_PART_BYTES: usize = 16 * 1024;

/// Columns a long part splits into. At the 65,536-byte part size, each column
/// codes 16,384 bytes, which the codec codes about as fast per byte as the
/// whole part. Eight columns checked an 8 MB stripe faster on 8 idle threads,
/// but slower on 2. Fleet nodes share their cores with a miner.
pub const COLUMNS: usize = 4;

/// The most columns one stripe check codes at once on a rayon pool of
/// `threads` threads: [`COLUMNS`], or one per thread on a smaller pool. The
/// simulator build codes one column, since every task there shares one OS
/// thread.
pub const fn max_columns(threads: usize) -> usize {
    if cfg!(zakura_sim) || threads <= 1 {
        1
    } else if threads < COLUMNS {
        threads
    } else {
        COLUMNS
    }
}

/// The columns a stripe check splits parts of `part_bytes` into, when it
/// codes at most `max_columns` columns at once.
fn part_columns(part_bytes: usize, max_columns: usize) -> usize {
    if part_bytes < PARALLEL_MIN_PART_BYTES {
        1
    } else {
        max_columns
    }
}

/// Threads in rayon's global pool, which stripe checks code columns on.
#[cfg(not(zakura_sim))]
pub fn coding_threads() -> usize {
    rayon::current_num_threads()
}

/// One thread: the simulator build codes on the run's thread and leaves
/// rayon's global pool alone.
#[cfg(zakura_sim)]
pub fn coding_threads() -> usize {
    1
}

/// Bytes in one block of the codec's shard layout. The codec codes every
/// 2-byte symbol position independently and lays symbols out in 64-byte
/// blocks. A column that starts on a block boundary therefore codes to the
/// same bytes as the matching range of the whole part.
const COLUMN_ALIGN: usize = 64;

/// [`decode_and_check_stripe`] with each part split into at most `columns`
/// columns. Every column count returns the same parts.
pub(crate) fn decode_and_check_stripe_in_columns(
    coding: &Coding,
    enc_id: &[u8; 32],
    stripe: u32,
    held: &[Option<VerifiedPart>],
    columns: usize,
    coders: &CoderPool,
) -> Result<Vec<VerifiedPart>, CodecError> {
    // Widening u32 to usize is lossless on supported targets.
    let k = coding.k as usize;
    let n = coding.n as usize;
    let part_len = coding.part_bytes as usize;
    if stripe >= coding.stripes || held.len() != n {
        return Err(CodecError::InvalidInput);
    }

    // Every held part must sit at its slot and share one stripe root. The first
    // one anchors the rebuilt parts' proofs above the stripe.
    // A padding part (decision-18) is all zeros by the layout, so it counts
    // as held without being stored. The root check below covers it.
    let is_padding = |slot: usize| {
        u32::try_from(slot)
            .ok()
            .and_then(|slot| coding.wire_index(stripe, slot))
            .is_some_and(|index| coding.is_padding(index))
    };
    let zero_part = held
        .iter()
        .take(k)
        .enumerate()
        .any(|(slot, part)| part.is_none() && is_padding(slot))
        .then(|| zeroed(part_len));
    let mut anchor: Option<&VerifiedPart> = None;
    let mut sources: Vec<Option<&[u8]>> = Vec::with_capacity(k);
    let mut recoveries: Vec<(usize, &[u8])> = Vec::with_capacity(n - k);
    for (slot, part) in held.iter().enumerate() {
        let Some(part) = part else {
            if slot < k {
                sources.push(zero_part.as_deref().filter(|_| is_padding(slot)));
            }
            continue;
        };
        if u32::try_from(slot)
            .ok()
            .and_then(|slot| coding.wire_index(stripe, slot))
            != Some(part.index())
            || part.payload().len() != part_len
        {
            return Err(CodecError::InvalidInput);
        }
        match anchor {
            Some(anchor) if anchor.stripe_root() != part.stripe_root() => {
                return Err(CodecError::CodewordCheckFailed);
            }
            Some(_) => {}
            None => anchor = Some(part),
        }
        if slot < k {
            sources.push(Some(part.payload()));
        } else {
            recoveries.push((slot - k, part.payload()));
        }
    }
    let have = sources.iter().flatten().count() + recoveries.len();
    let Some(anchor) = anchor.filter(|_| have >= k) else {
        return Err(CodecError::NotEnoughParts { needed: k, have });
    };

    // The source parts to restore, each with its wire length. The decoder
    // takes exactly `k` shards in total, so it takes the first held parity
    // parts up to the missing count.
    let missing = sources
        .iter()
        .enumerate()
        .filter(|(_, source)| source.is_none())
        .map(|(slot, _)| {
            // Widening u32 to usize is lossless on supported targets.
            let wire_len = u32::try_from(slot)
                .ok()
                .and_then(|slot| coding.wire_index(stripe, slot))
                .and_then(|index| coding.wire_len(index))
                .expect("the stripe and slot are in range, checked above")
                as usize;
            (slot, wire_len)
        })
        .collect::<Vec<_>>();
    recoveries.truncate(missing.len());

    // The columns write restored source parts and new parity parts straight
    // into their final buffers. A held parity part under `enc_id` keeps its
    // buffer, and the columns compare the re-encoded bytes with it instead.
    let mut restored: Vec<Arc<[u8]>> = missing.iter().map(|_| zeroed(part_len)).collect();
    let mut parity: Vec<Parity<'_>> = held[k..]
        .iter()
        .map(|part| match part {
            Some(part) if part.encoding_id() == *enc_id => Parity::Held(part),
            _ => Parity::New(zeroed(part_len)),
        })
        .collect();
    let ranges = column_ranges(part_len, columns);
    let mut jobs: Vec<Column<'_>> = ranges
        .iter()
        .map(|range| Column {
            range: range.clone(),
            restored: Vec::with_capacity(missing.len()),
            parity: Vec::with_capacity(n - k),
        })
        .collect();
    for buffer in &mut restored {
        let bytes = Arc::get_mut(buffer).expect("a new buffer has a single owner");
        for (job, chunk) in jobs.iter_mut().zip(column_chunks(bytes, &ranges)) {
            job.restored.push(chunk);
        }
    }
    for part in &mut parity {
        match part {
            Parity::Held(part) => {
                for job in &mut jobs {
                    job.parity
                        .push(ParityChunk::Check(&part.payload()[job.range.clone()]));
                }
            }
            Parity::New(buffer) => {
                let bytes = Arc::get_mut(buffer).expect("a new buffer has a single owner");
                for (job, chunk) in jobs.iter_mut().zip(column_chunks(bytes, &ranges)) {
                    job.parity.push(ParityChunk::Fill(chunk));
                }
            }
        }
    }
    let inputs = StripeInputs {
        recovery_count: n - k,
        sources: &sources,
        recoveries: &recoveries,
        missing: &missing,
        coders,
    };
    code_columns(&inputs, jobs)?;

    let mut precomputed_leaves: Vec<Option<[u8; 32]>> = vec![None; n];
    let mut payloads: Vec<Arc<[u8]>> = Vec::with_capacity(n);
    let mut restored = restored.into_iter();
    for (slot, part) in held[..k].iter().enumerate() {
        payloads.push(match (part, &zero_part) {
            (Some(part), _) => {
                if part.encoding_id() == *enc_id {
                    precomputed_leaves[slot] = Some(part.leaf_hash());
                }
                part.payload_arc()
            }
            (None, Some(zero_part)) if sources[slot].is_some() => Arc::clone(zero_part),
            (None, _) => restored
                .next()
                .expect("the columns restored every missing source part"),
        });
    }
    for (slot, part) in (k..).zip(parity) {
        payloads.push(match part {
            Parity::Held(part) => {
                precomputed_leaves[slot] = Some(part.leaf_hash());
                part.payload_arc()
            }
            Parity::New(payload) => payload,
        });
    }
    build_stripe_verified_parts_with_leaves(
        coding,
        enc_id,
        stripe,
        anchor,
        payloads,
        &precomputed_leaves,
    )
    .map_err(|_| CodecError::CodewordCheckFailed)
}

/// A new zero-filled payload, allocated once in its `Arc`.
fn zeroed(len: usize) -> Arc<[u8]> {
    iter::repeat_n(0, len).collect()
}

/// Splits `0..part_len` into at most `columns` non-empty contiguous ranges.
/// Every boundary falls on a multiple of [`COLUMN_ALIGN`]. The last range
/// takes any tail shorter than [`COLUMN_ALIGN`].
fn column_ranges(part_len: usize, columns: usize) -> Vec<Range<usize>> {
    let blocks = part_len / COLUMN_ALIGN;
    let columns = columns.clamp(1, blocks.max(1));
    (0..columns)
        .map(|column| {
            let start = blocks * column / columns * COLUMN_ALIGN;
            let end = if column + 1 == columns {
                part_len
            } else {
                blocks * (column + 1) / columns * COLUMN_ALIGN
            };
            start..end
        })
        .collect()
}

/// Splits `bytes` into one chunk per range of [`column_ranges`].
fn column_chunks<'a>(mut bytes: &'a mut [u8], ranges: &[Range<usize>]) -> Vec<&'a mut [u8]> {
    ranges
        .iter()
        .map(|range| {
            let (chunk, rest) = mem::take(&mut bytes).split_at_mut(range.len());
            bytes = rest;
            chunk
        })
        .collect()
}

/// A parity slot's output: a held part to compare with, or a new buffer.
enum Parity<'a> {
    /// A held parity part verified under the stripe's `encoding_id`.
    Held(&'a VerifiedPart),
    /// A buffer for the re-encoded part.
    New(Arc<[u8]>),
}

/// One parity slot's bytes within a column.
enum ParityChunk<'a> {
    /// The held part's bytes, which the re-encoded bytes must equal.
    Check(&'a [u8]),
    /// The new part's buffer, which takes the re-encoded bytes.
    Fill(&'a mut [u8]),
}

/// One column of a stripe: its byte range and its output chunks.
struct Column<'a> {
    /// The column's bytes within each part.
    range: Range<usize>,
    /// One chunk per missing source part, in slot order.
    restored: Vec<&'a mut [u8]>,
    /// One chunk per parity slot, in slot order.
    parity: Vec<ParityChunk<'a>>,
}

/// The held parts every column of a stripe codes from.
struct StripeInputs<'a> {
    /// Parity parts per stripe, `n - k`.
    recovery_count: usize,
    /// One entry per source slot: its bytes, or `None` when missing.
    sources: &'a [Option<&'a [u8]>],
    /// The held parity parts the decoder takes, as `(slot - k, bytes)`.
    recoveries: &'a [(usize, &'a [u8])],
    /// The missing source slots, each with its wire length.
    missing: &'a [(usize, usize)],
    /// The coders the columns code with.
    coders: &'a CoderPool,
}

impl StripeInputs<'_> {
    /// Restores the column's missing source bytes, then re-encodes its parity.
    /// It fills the new parity chunks and fails if a held parity chunk
    /// differs. Such a part would change the stripe root, so the root check
    /// would refuse the stripe anyway.
    fn code_column(&self, column: Column<'_>) -> Result<(), CodecError> {
        let Column {
            range,
            mut restored,
            parity,
        } = column;
        let original_count = self.sources.len();
        let width = range.len();
        self.coders.with_coders(|coders| {
            if !self.missing.is_empty() {
                let decoder = coders.decoder(original_count, self.recovery_count, width)?;
                for (slot, source) in self.sources.iter().enumerate() {
                    if let Some(source) = source {
                        decoder.add_original_shard(slot, &source[range.clone()])?;
                    }
                }
                for (offset, recovery) in self.recoveries {
                    decoder.add_recovery_shard(*offset, &recovery[range.clone()])?;
                }
                let result = decoder.decode()?;
                for (chunk, &(slot, wire_len)) in restored.iter_mut().zip(self.missing) {
                    chunk.copy_from_slice(
                        result
                            .restored_original(slot)
                            .ok_or(CodecError::CodewordCheckFailed)?,
                    );
                    // A trimmed source part crosses the wire without its tail, and every
                    // receiver hashes the tail as zeros (decision-18). Zeroing the restored
                    // tail makes the root check refuse a codeword whose tail is not zero,
                    // so this node never forwards a part no receiver can verify.
                    chunk[wire_len.saturating_sub(range.start).min(width)..].fill(0);
                }
            }

            let encoder = coders.encoder(original_count, self.recovery_count, width)?;
            let mut restored = restored.iter();
            for source in self.sources {
                match source {
                    Some(source) => encoder.add_original_shard(&source[range.clone()])?,
                    None => encoder.add_original_shard(
                        &**restored
                            .next()
                            .expect("each missing source slot has a restored chunk"),
                    )?,
                }
            }
            for (chunk, bytes) in parity.into_iter().zip(encoder.encode()?.recovery_iter()) {
                match chunk {
                    ParityChunk::Check(held) if held != bytes => {
                        return Err(CodecError::CodewordCheckFailed);
                    }
                    ParityChunk::Check(_) => {}
                    ParityChunk::Fill(chunk) => chunk.copy_from_slice(bytes),
                }
            }
            Ok(())
        })
    }
}

/// Codes `columns` in parallel on rayon's global pool, or in order on the
/// calling thread when there is one column. The simulator build always codes
/// in order, since every task there shares one OS thread.
fn code_columns(inputs: &StripeInputs<'_>, columns: Vec<Column<'_>>) -> Result<(), CodecError> {
    #[cfg(not(zakura_sim))]
    if columns.len() > 1 {
        return columns
            .into_par_iter()
            .try_for_each(|column| inputs.code_column(column));
    }
    columns
        .into_iter()
        .try_for_each(|column| inputs.code_column(column))
}

/// The Reed–Solomon coders that one node's stripe checks share.
///
/// Each coder keeps work buffers sized for the largest column it has coded.
/// Reusing them saves allocating and faulting in several MiB per column. The
/// pool keeps at most [`coder_holders`] idle coders, the most that its stripe
/// checks code with at once, and drops any other coder after use. The
/// `Propagation` reserve funds that many coders
/// ([`PropagationReserve`](super::memory::PropagationReserve)).
pub struct CoderPool {
    /// Idle coders, at most `cap`.
    idle: Mutex<Vec<Coders>>,
    /// The most columns one stripe check codes at once ([`max_columns`]).
    max_columns: usize,
    /// The most idle coders the pool keeps ([`coder_holders`]).
    cap: usize,
}

impl CoderPool {
    /// A pool for at most `decode_concurrency` stripe checks at once, which
    /// code their columns on a rayon pool of `threads` threads.
    pub const fn new(decode_concurrency: usize, threads: usize) -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            max_columns: max_columns(threads),
            cap: coder_holders(decode_concurrency, threads),
        }
    }

    /// Runs `f` with an idle coder, or a new one, and keeps the coder for
    /// the next column while the pool holds fewer than `cap`.
    fn with_coders<T>(&self, f: impl FnOnce(&mut Coders) -> T) -> T {
        let mut coders = self.lock().pop().unwrap_or_default();
        let result = f(&mut coders);
        let mut idle = self.lock();
        if idle.len() < self.cap {
            idle.push(coders);
        } else {
            // The surplus coder frees its buffers after the lock is released.
            drop(idle);
        }
        result
    }

    fn lock(&self) -> MutexGuard<'_, Vec<Coders>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for CoderPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoderPool")
            .field("max_columns", &self.max_columns)
            .field("cap", &self.cap)
            .finish_non_exhaustive()
    }
}

/// The most coders a [`CoderPool`]'s stripe checks hold at once: each of at
/// most `decode_concurrency` stripe checks codes at most [`max_columns`]
/// columns at once on a rayon pool of `threads` threads, each with one coder.
/// The stripe-job gate admits at least one check, as this count does.
pub const fn coder_holders(decode_concurrency: usize, threads: usize) -> usize {
    let checks = if decode_concurrency == 0 {
        1
    } else {
        decode_concurrency
    };
    checks.saturating_mul(max_columns(threads))
}

/// The most work-buffer bytes one pooled coder holds while a node checks
/// stripes of `profile` on a rayon pool of `threads` threads: a decoder and
/// an encoder, each sized for the widest column any coding of `profile`
/// splits into, at the most shards of any stripe.
pub fn coder_work_bytes(profile: &Profile, threads: usize) -> u64 {
    let (decoder_shards, encoder_shards) = (1..=profile.stripe_k)
        .map(|k| {
            // Widening u32 to usize is lossless on supported targets.
            let (k, r) = (k as usize, Profile::parity_parts(k) as usize);
            (decoder_work_shards(k, r), encoder_work_shards(k, r))
        })
        .fold((0, 0), |(decoder, encoder), (d, e)| {
            (decoder.max(d), encoder.max(e))
        });
    let widest = widest_column(profile, max_columns(threads));
    decoder_shards
        .saturating_add(encoder_shards)
        .saturating_mul(work_shard_bytes(widest))
}

/// The most work-buffer bytes one [`encode_body`] holds for `profile`: one
/// encoder, sized for a stripe of the largest coding's parts.
pub fn encode_work_bytes(profile: &Profile) -> u64 {
    let encoder_shards = (1..=profile.stripe_k)
        // Widening u32 to usize is lossless on supported targets.
        .map(|k| encoder_work_shards(k as usize, Profile::parity_parts(k) as usize))
        .max()
        .unwrap_or(0);
    // Widening u32 to usize is lossless on supported targets.
    let largest = profile.max_coding().part_bytes as usize;
    encoder_shards.saturating_mul(work_shard_bytes(largest))
}

/// The widest column that a stripe check of any coding of `profile` codes
/// when it codes at most `max_columns` columns at once. Every part size from
/// `s_min` to the largest coding's, in steps of `part_align`, is a coding's.
fn widest_column(profile: &Profile, max_columns: usize) -> usize {
    // Widening u32 to usize is lossless on supported targets.
    let (smallest, largest) = (
        profile.s_min as usize,
        profile.max_coding().part_bytes as usize,
    );
    (smallest..=largest)
        // Widening u32 to usize is lossless on supported targets.
        .step_by((profile.part_align as usize).max(1))
        .flat_map(|part| column_ranges(part, part_columns(part, max_columns)))
        .map(|range| range.len())
        .max()
        .unwrap_or(0)
}

// The work buffers `reed-solomon-simd` 3.1 allocates, as its source sizes them:
// - The default rate (`src/rate/rate_default.rs`, `use_high_rate`) codes
//   with the high-rate engine when the source count's next power of two
//   exceeds the parity count's, or equals it and the source count is at most
//   the parity count, and with the low-rate engine otherwise.
// - Each engine's encoder and decoder size their work in shards
//   (`src/rate/rate_high.rs` and `src/rate/rate_low.rs`, `work_count`).
// - `EncoderWork::reset` and `DecoderWork::reset` (`src/rate/encoder_work.rs`,
//   `src/rate/decoder_work.rs`) hold each shard in 64-byte blocks
//   (`src/engine/shards.rs`, `Shards::resize`).
// A decoder also holds a bit per shard, and each coder holds a boxed engine.
// Those few bytes are left out. No coder holds the GF(2^16) tables, about
// 8.5 MiB, which are process-wide statics.

/// Whether `reed-solomon-simd` codes `original_count` source shards and
/// `recovery_count` parity shards with its high-rate engine.
fn high_rate(original_count: usize, recovery_count: usize) -> bool {
    match original_count
        .next_power_of_two()
        .cmp(&recovery_count.next_power_of_two())
    {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => original_count <= recovery_count,
    }
}

/// Shards in an encoder's work buffer.
fn encoder_work_shards(original_count: usize, recovery_count: usize) -> u64 {
    let shards = if high_rate(original_count, recovery_count) {
        original_count.next_multiple_of(recovery_count.next_power_of_two())
    } else {
        recovery_count.next_multiple_of(original_count.next_power_of_two())
    };
    // Widening usize to u64 is lossless on supported targets.
    shards as u64
}

/// Shards in a decoder's work buffer.
fn decoder_work_shards(original_count: usize, recovery_count: usize) -> u64 {
    let shards = if high_rate(original_count, recovery_count) {
        recovery_count
            .next_power_of_two()
            .saturating_add(original_count)
            .next_power_of_two()
    } else {
        original_count
            .next_power_of_two()
            .saturating_add(recovery_count)
            .next_power_of_two()
    };
    // Widening usize to u64 is lossless on supported targets.
    shards as u64
}

/// Bytes one work shard of `shard_bytes` takes: whole 64-byte blocks.
fn work_shard_bytes(shard_bytes: usize) -> u64 {
    // Widening usize to u64 is lossless on supported targets.
    shard_bytes.div_ceil(64).saturating_mul(64) as u64
}

/// Reed–Solomon coders that one column codes with, and the work-buffer bytes
/// each holds.
///
/// A reset to a larger shape grows the work buffer as `Vec` does, to up to
/// twice the size it needs. A coder that needs more bytes than it holds is
/// built anew instead, at the size it needs. So each coder holds the bytes of
/// the largest shape it has coded.
#[derive(Default)]
struct Coders {
    decoder: Option<(ReedSolomonDecoder, u64)>,
    encoder: Option<(ReedSolomonEncoder, u64)>,
}

impl Coders {
    /// The decoder, reset to the given shape.
    fn decoder(
        &mut self,
        original_count: usize,
        recovery_count: usize,
        shard_bytes: usize,
    ) -> Result<&mut ReedSolomonDecoder, CodecError> {
        let needed = decoder_work_shards(original_count, recovery_count)
            .saturating_mul(work_shard_bytes(shard_bytes));
        let decoder = match self.decoder.take() {
            Some((mut decoder, held)) if needed <= held => {
                decoder.reset(original_count, recovery_count, shard_bytes)?;
                (decoder, held)
            }
            previous => {
                // The old buffers free before the new ones allocate.
                drop(previous);
                let decoder = ReedSolomonDecoder::new(original_count, recovery_count, shard_bytes)?;
                (decoder, needed)
            }
        };
        Ok(&mut self.decoder.insert(decoder).0)
    }

    /// The encoder, reset to the given shape.
    fn encoder(
        &mut self,
        original_count: usize,
        recovery_count: usize,
        shard_bytes: usize,
    ) -> Result<&mut ReedSolomonEncoder, CodecError> {
        let needed = encoder_work_shards(original_count, recovery_count)
            .saturating_mul(work_shard_bytes(shard_bytes));
        let encoder = match self.encoder.take() {
            Some((mut encoder, held)) if needed <= held => {
                encoder.reset(original_count, recovery_count, shard_bytes)?;
                (encoder, held)
            }
            previous => {
                // The old buffers free before the new ones allocate.
                drop(previous);
                let encoder = ReedSolomonEncoder::new(original_count, recovery_count, shard_bytes)?;
                (encoder, needed)
            }
        };
        Ok(&mut self.encoder.insert(encoder).0)
    }
}

/// Errors produced by BPv1 stripe encoding or decoding.
#[derive(Clone, Debug, PartialEq, Error)]
pub enum CodecError {
    /// Coding layout derivation failed.
    #[error(transparent)]
    Layout(#[from] LayoutError),
    /// Part tree or proof validation failed.
    #[error(transparent)]
    Proof(#[from] ProofError),
    /// Underlying Reed–Solomon error.
    #[error("Reed-Solomon codec error: {0}")]
    ReedSolomon(#[from] reed_solomon_simd::Error),
    /// Caller supplied fewer than `k` distinct verified parts.
    #[error("not enough parts to decode stripe: need {needed}, have {have}")]
    NotEnoughParts {
        /// Required source part count `k`.
        needed: usize,
        /// Available distinct verified parts.
        have: usize,
    },
    /// Invalid arguments passed to the codec.
    #[error("invalid codec input")]
    InvalidInput,
    /// Re-encoding all `n` parts did not reproduce the committed `stripe_root` (bpv1-41).
    #[error("re-encoded stripe does not match committed stripe root")]
    CodewordCheckFailed,
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;

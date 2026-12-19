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
//! parallel. Each thread reuses its Reed–Solomon work buffers across stripes.

use std::{cell::RefCell, iter, mem, ops::Range, sync::Arc};

#[cfg(not(zakura_sim))]
use rayon::prelude::*;
use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};
use thiserror::Error;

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

    // Each part is written once, into its final buffer, and the encoder
    // reads the source parts from there. Besides the parts, an encode holds
    // only its stripe's encoder.
    let mut payloads: Vec<Arc<[u8]>> = Vec::with_capacity((coding.stripes as usize) * n);
    for stripe in 0..coding.stripes as usize {
        let mut encoder = ReedSolomonEncoder::new(k, n - k, part_len)?;
        for slot in 0..k {
            let start = ((stripe * k + slot) * part_len).min(body_bytes.len());
            let end = (start + part_len).min(body_bytes.len());
            let mut shard = zeroed(part_len);
            Arc::get_mut(&mut shard).expect("a new buffer has a single owner")[..end - start]
                .copy_from_slice(&body_bytes[start..end]);
            encoder.add_original_shard(&*shard)?;
            payloads.push(shard);
        }
        payloads.extend(encoder.encode()?.recovery_iter().map(Arc::from));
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
/// Parts of at least [`PARALLEL_MIN_PART_BYTES`] split into up to [`COLUMNS`]
/// columns, which decode and re-encode in parallel on rayon's global pool.
/// Shorter parts code as one column on the calling thread.
pub fn decode_and_check_stripe(
    coding: &Coding,
    enc_id: &[u8; 32],
    stripe: u32,
    held: &[Option<VerifiedPart>],
) -> Result<Vec<VerifiedPart>, CodecError> {
    #[cfg(zakura_sim)]
    let columns = 1;
    #[cfg(not(zakura_sim))]
    let columns = if (coding.part_bytes as usize) < PARALLEL_MIN_PART_BYTES {
        1
    } else {
        COLUMNS.min(rayon::current_num_threads())
    };
    decode_and_check_stripe_in_columns(coding, enc_id, stripe, held, columns)
}

/// Parts at least this long split into up to [`COLUMNS`] columns that code in
/// parallel. Below it, the split costs more than the parallel work saves.
#[cfg(not(zakura_sim))]
const PARALLEL_MIN_PART_BYTES: usize = 16 * 1024;

/// Columns a long part splits into. At the 65,536-byte part size, each column
/// codes 16,384 bytes, which the codec codes about as fast per byte as the
/// whole part. Eight columns checked an 8 MB stripe faster on 8 idle threads,
/// but slower on 2. Fleet nodes share their cores with a miner.
#[cfg(not(zakura_sim))]
const COLUMNS: usize = 4;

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
        with_coders(|coders| {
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

/// Reed–Solomon coders that one thread reuses across stripe checks.
///
/// Each coder keeps work buffers sized for the largest column it has coded.
/// Reusing them saves allocating and faulting in several MiB per column.
#[derive(Default)]
struct Coders {
    decoder: Option<ReedSolomonDecoder>,
    encoder: Option<ReedSolomonEncoder>,
}

impl Coders {
    /// The decoder, reset to the given shape.
    fn decoder(
        &mut self,
        original_count: usize,
        recovery_count: usize,
        shard_bytes: usize,
    ) -> Result<&mut ReedSolomonDecoder, CodecError> {
        let decoder = match self.decoder.take() {
            Some(mut decoder) => {
                decoder.reset(original_count, recovery_count, shard_bytes)?;
                decoder
            }
            None => ReedSolomonDecoder::new(original_count, recovery_count, shard_bytes)?,
        };
        Ok(self.decoder.insert(decoder))
    }

    /// The encoder, reset to the given shape.
    fn encoder(
        &mut self,
        original_count: usize,
        recovery_count: usize,
        shard_bytes: usize,
    ) -> Result<&mut ReedSolomonEncoder, CodecError> {
        let encoder = match self.encoder.take() {
            Some(mut encoder) => {
                encoder.reset(original_count, recovery_count, shard_bytes)?;
                encoder
            }
            None => ReedSolomonEncoder::new(original_count, recovery_count, shard_bytes)?,
        };
        Ok(self.encoder.insert(encoder))
    }
}

thread_local! {
    /// This thread's [`Coders`].
    static CODERS: RefCell<Coders> = RefCell::new(Coders::default());
}

/// Runs `f` with this thread's [`Coders`]. It takes them out of the thread
/// local for the call, so a nested call gets fresh coders instead of a
/// borrow panic.
fn with_coders<T>(f: impl FnOnce(&mut Coders) -> T) -> T {
    let mut coders = CODERS.with(RefCell::take);
    let result = f(&mut coders);
    CODERS.with(|cell| cell.replace(coders));
    result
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

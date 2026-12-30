//! Canonical block assembly from admitted header, committed coinbase, and
//! decoded source stripes (bpv1-42).

use std::sync::Arc;

use thiserror::Error;
use zakura_chain::{
    block::{Block, Header},
    serialization::{ZcashDeserialize, ZcashSerialize},
    transaction::{Transaction, UnminedTx},
};

use super::{
    compact::{Compact, PoolBody},
    profile::{Coding, Profile},
};
use crate::zakura::wire_codec::{compact_size_len, write_compact_size};

/// Assembles a canonical block from the admitted `header`, committed
/// `coinbase_bytes`, and all `stripes` of `k` source parts (`stripe_sources`).
/// An empty body has no stripes, so its block is
/// `header || compactsize(1) || coinbase`.
///
/// Enforces bpv1-42:
/// - exact stripe and source-part counts;
/// - every padding byte after `coding.body_bytes` is `0x00`;
/// - `header || compactsize(tx_count) || coinbase || B'[..body_bytes]` fits
///   within `profile.max_block_bytes` under checked arithmetic;
/// - canonical bounded block parsing with zero trailing
///   bytes and `block.transactions.len() == coding.tx_count`.
pub fn assemble_block(
    profile: &Profile,
    header: &Header,
    coding: &Coding,
    coinbase_bytes: &[u8],
    stripe_sources: &[Vec<Arc<[u8]>>],
) -> Result<(Vec<u8>, Block), AssembleError> {
    let header_bytes = header
        .zcash_serialize_to_vec()
        .map_err(|_| AssembleError::InvalidHeader)?;
    assemble_with(
        profile,
        &header_bytes,
        coding,
        coinbase_bytes,
        stripe_sources,
        None,
        |block, chunks| (chunks.concat(), block),
    )
}

/// Parses the assembled block directly from the admitted `header_bytes`,
/// `coinbase_bytes` and verified parts, with the checks of
/// [`assemble_block`]. The header bytes pass through as they are, so the
/// caller need not parse and re-serialize them.
pub fn assemble_for_verifier(
    profile: &Profile,
    header_bytes: &[u8],
    coding: &Coding,
    coinbase_bytes: &[u8],
    stripe_sources: &[Vec<Arc<[u8]>>],
) -> Result<Block, AssembleError> {
    assemble_with_layout(
        profile,
        header_bytes,
        coding,
        coinbase_bytes,
        stripe_sources,
        None,
    )
}

pub(super) fn assemble_with_layout(
    profile: &Profile,
    header_bytes: &[u8],
    coding: &Coding,
    coinbase_bytes: &[u8],
    stripe_sources: &[Vec<Arc<[u8]>>],
    layout: Option<&Compact>,
) -> Result<Block, AssembleError> {
    assemble_with(
        profile,
        header_bytes,
        coding,
        coinbase_bytes,
        stripe_sources,
        layout,
        |block, _| block,
    )
}

/// A block whose transactions carry precomputed [`UnminedTxId`](zakura_chain::transaction::UnminedTxId)s.
#[derive(Debug)]
pub(super) struct PoolBlock {
    /// The admitted header.
    pub(super) header: Header,
    /// Every transaction in block order, the committed coinbase first.
    pub(super) transactions: Vec<UnminedTx>,
}

/// Output of canonical block assembly: either a pre-hashed [`PoolBlock`] carrying
/// every transaction's [`UnminedTx`] (so the verifier skips re-hashing `txid` and
/// `auth_digest`) or a plain [`Block`] from the canonical fallback parser.
#[derive(Debug)]
pub(super) enum AssembledBody {
    /// Pre-hashed transactions ready for `BodyStorePort::admit_from_mempool`.
    Unmined(PoolBlock),
    /// Plain canonical block ready for `BodyStorePort::admit_assembled`.
    Block(Block),
}

/// Assembles a canonical block using parallel boundary parsing + fused `UnminedTx`
/// hashing when `parallel` is enabled (via `Compact` hints or zero-allocation v7
/// boundary scanning on plain proposals), falling back to the canonical parser on
/// any mismatch.
pub(super) fn assemble_body_with_options(
    profile: &Profile,
    header_bytes: &[u8],
    coding: &Coding,
    coinbase_bytes: &[u8],
    stripe_sources: &[Vec<Arc<[u8]>>],
    layout: Option<&Compact>,
    parallel: bool,
) -> Result<AssembledBody, AssembleError> {
    let stripes = coding.stripes as usize;
    let k = coding.k as usize;
    let part_len = coding.part_bytes as usize;
    if stripe_sources.len() != stripes {
        return Err(AssembleError::IncompleteStripes {
            expected: stripes,
            actual: stripe_sources.len(),
        });
    }

    let padded_len = coding
        .padded_source_bytes()
        .ok_or(AssembleError::SizeOverflow)?;
    let body_bytes = usize::try_from(coding.body_bytes).map_err(|_| AssembleError::SizeOverflow)?;
    if body_bytes > padded_len {
        return Err(AssembleError::SizeOverflow);
    }

    let count_len = compact_size_len(coding.tx_count as usize);
    let total_len = header_bytes
        .len()
        .checked_add(count_len)
        .and_then(|v| v.checked_add(coinbase_bytes.len()))
        .and_then(|v| v.checked_add(body_bytes))
        .ok_or(AssembleError::SizeOverflow)?;
    if (total_len as u64) > profile.max_block_bytes {
        return Err(AssembleError::BlockTooLarge {
            total: total_len as u64,
            max: profile.max_block_bytes,
        });
    }

    let mut tx_count = Vec::with_capacity(count_len);
    write_compact_size(u64::from(coding.tx_count), &mut tx_count);
    let mut chunks = vec![header_bytes, tx_count.as_slice(), coinbase_bytes];

    let mut written_body = 0usize;
    for stripe in stripe_sources {
        if stripe.len() != k {
            return Err(AssembleError::IncompleteStripeParts {
                expected: k,
                actual: stripe.len(),
            });
        }
    }
    for part_index in 0..stripes * k {
        let (stripe, slot) = coding.source_slot(part_index);
        let part = &stripe_sources[stripe][slot];
        if part.len() != part_len {
            return Err(AssembleError::WrongPartLength {
                expected: part_len,
                actual: part.len(),
            });
        }
        if written_body < body_bytes {
            let take = (body_bytes - written_body).min(part_len);
            chunks.push(&part[..take]);
            written_body += take;
            if take < part_len && part[take..].iter().any(|&b| b != 0) {
                return Err(AssembleError::NonZeroPadding);
            }
        } else if part.iter().any(|&b| b != 0) {
            return Err(AssembleError::NonZeroPadding);
        }
    }

    if parallel {
        if let Some(pool_block) = parse_parallel_unmined(
            layout,
            coding,
            total_len,
            header_bytes,
            coinbase_bytes,
            &chunks[3..],
        ) {
            return Ok(AssembledBody::Unmined(pool_block));
        }
    }

    let (block, trailing) = Block::zcash_deserialize_bounded_from_slices(&chunks)
        .map_err(|_| AssembleError::CanonicalParseFailed)?;
    if trailing != 0 {
        return Err(AssembleError::TrailingBytes(trailing));
    }
    if block.transactions.len() != coding.tx_count as usize {
        return Err(AssembleError::TransactionCountMismatch {
            expected: coding.tx_count as usize,
            actual: block.transactions.len(),
        });
    }
    Ok(AssembledBody::Block(block))
}

/// Scans plain v7 transaction boundaries across `body` parts (or reads `layout` hints)
/// and parses + hashes every transaction into [`UnminedTx`] in one parallel Rayon pass.
/// Returns `None` on any non-v7 transaction, boundary mismatch, or parse failure so the
/// caller falls back to the canonical parser.
fn parse_parallel_unmined(
    layout: Option<&Compact>,
    coding: &Coding,
    total_len: usize,
    header: &[u8],
    coinbase: &[u8],
    body: &[&[u8]],
) -> Option<PoolBlock> {
    #[cfg(not(zakura_sim))]
    use rayon::prelude::*;
    use zakura_chain::{
        block::MAX_BLOCK_BYTES,
        serialization::TrustedPreallocate,
        transaction::v7::{scan_v7_tx_len_slices, V7TxScan},
    };

    if total_len as u64 > MAX_BLOCK_BYTES
        || u64::from(coding.tx_count) > Transaction::max_allocation()
    {
        return None;
    }
    let body_bytes = usize::try_from(coding.body_bytes).ok()?;
    let expected_non_cb = (coding.tx_count as usize).checked_sub(1)?;
    let size = coding.part_bytes as usize;
    let ranges: Vec<(usize, usize)> = if let Some(layout) = layout {
        if !layout.valid_layout(coding) {
            return None;
        }
        let mut offset = 0usize;
        layout
            .entries(coding)
            .map(|(len, _)| {
                let start = offset;
                offset += len;
                (start, len)
            })
            .collect()
    } else {
        let mut ranges = Vec::with_capacity(expected_non_cb);
        let mut offset = 0usize;
        while offset < body_bytes {
            match scan_v7_tx_len_slices(body, size, offset, body_bytes) {
                V7TxScan::Complete(len) => {
                    ranges.push((offset, len));
                    offset += len;
                    if ranges.len() > expected_non_cb {
                        return None;
                    }
                }
                V7TxScan::Incomplete | V7TxScan::Fallback => return None,
            }
        }
        if offset != body_bytes || ranges.len() != expected_non_cb {
            return None;
        }
        ranges
    };

    let header = parse_whole::<Header>(header)?;
    let parse_unmined = |mut bytes: &[u8]| -> Option<UnminedTx> {
        let len = bytes.len();
        let tx = Transaction::zcash_deserialize_bounded(&mut bytes).ok()?;
        bytes.is_empty().then(|| UnminedTx::from_parsed(tx, len))
    };
    let coinbase = parse_unmined(coinbase)?;
    #[cfg(not(zakura_sim))]
    let iter = ranges.par_iter().with_min_len(32);
    #[cfg(zakura_sim)]
    let iter = ranges.iter();
    let mut transactions = iter
        .map(|&(start, len)| {
            let first = body.get(start / size)?.get(start % size..)?;
            if let Some(bytes) = first.get(..len) {
                return parse_unmined(bytes);
            }
            let mut joined = Vec::with_capacity(len);
            joined.extend_from_slice(first);
            for part in body.get(start / size + 1..)? {
                joined.extend_from_slice(&part[..part.len().min(len - joined.len())]);
                if joined.len() == len {
                    return parse_unmined(&joined);
                }
            }
            None
        })
        .collect::<Option<Vec<_>>>()?;
    transactions.insert(0, coinbase);
    Some(PoolBlock {
        header,
        transactions,
    })
}

/// Returns the block that `body` and `parts` hold, where `parts` are the
/// payloads of `body.missing_parts`. Returns `None` if the header, the coinbase
/// or a transaction does not parse, or if the block breaks a limit that the
/// canonical parser enforces.
///
/// The hints of `coding`'s authenticated layout matched, so the transactions
/// serialize to `coding.body_bytes`. The verifier checks both header roots
/// against them, as it does for a block parsed from parts.
pub(super) fn assemble_from_pool(
    profile: &Profile,
    header_bytes: &[u8],
    coding: &Coding,
    coinbase_bytes: &[u8],
    body: &PoolBody,
    parts: &[Arc<[u8]>],
) -> Option<PoolBlock> {
    let tx_count = body.transactions.len().checked_add(1)?;
    // Widening usize to u64 is lossless on supported targets.
    let prefix = (header_bytes.len() + compact_size_len(tx_count) + coinbase_bytes.len()) as u64;
    if tx_count != coding.tx_count as usize
        || prefix.checked_add(coding.body_bytes)? > profile.max_block_bytes
    {
        return None;
    }
    let coinbase = parse_whole::<Transaction>(coinbase_bytes)?;
    let mut transactions = body.complete(coding, parts)?;
    transactions.insert(0, coinbase.into());
    Some(PoolBlock {
        header: parse_whole(header_bytes)?,
        transactions,
    })
}

/// Parses a value that must fill `bytes`.
fn parse_whole<T: ZcashDeserialize>(mut bytes: &[u8]) -> Option<T> {
    let value = T::zcash_deserialize(&mut bytes).ok()?;
    bytes.is_empty().then_some(value)
}

/// Parse verified bytes in block order. Only transactions across part
/// boundaries need a temporary buffer. The verifier still checks both roots.
pub(super) fn parse_by_length(
    layout: &Compact,
    coding: &Coding,
    total_len: usize,
    header: &[u8],
    coinbase: &[u8],
    body: &[&[u8]],
) -> Option<Block> {
    #[cfg(not(zakura_sim))]
    use rayon::prelude::*;
    use zakura_chain::{block::MAX_BLOCK_BYTES, serialization::TrustedPreallocate};

    if total_len as u64 > MAX_BLOCK_BYTES
        || u64::from(coding.tx_count) > Transaction::max_allocation()
        || !layout.valid_layout(coding)
    {
        return None;
    }
    let header = Arc::new(parse_whole::<Header>(header)?);
    let parse = |mut bytes: &[u8]| {
        let tx = Transaction::zcash_deserialize_bounded(&mut bytes).ok()?;
        bytes.is_empty().then(|| Arc::new(tx))
    };
    let coinbase = parse(coinbase)?;
    let size = coding.part_bytes as usize;
    let mut offset = 0;
    let ranges: Vec<_> = layout
        .entries(coding)
        .map(|(len, _)| {
            let start = offset;
            offset += len;
            (start, len)
        })
        .collect();
    #[cfg(not(zakura_sim))]
    let iter = ranges.par_iter().with_min_len(64);
    #[cfg(zakura_sim)]
    let iter = ranges.iter();
    let mut transactions = iter
        .map(|&(start, len)| {
            let first = body.get(start / size)?.get(start % size..)?;
            if let Some(bytes) = first.get(..len) {
                return parse(bytes);
            }
            let mut joined = Vec::with_capacity(len);
            joined.extend_from_slice(first);
            for part in body.get(start / size + 1..)? {
                joined.extend_from_slice(&part[..part.len().min(len - joined.len())]);
                if joined.len() == len {
                    return parse(&joined);
                }
            }
            None
        })
        .collect::<Option<Vec<_>>>()?;
    transactions.insert(0, coinbase);
    Some(Block {
        header,
        transactions,
    })
}

fn assemble_with<T>(
    profile: &Profile,
    header_bytes: &[u8],
    coding: &Coding,
    coinbase_bytes: &[u8],
    stripe_sources: &[Vec<Arc<[u8]>>],
    layout: Option<&Compact>,
    finish: impl FnOnce(Block, &[&[u8]]) -> T,
) -> Result<T, AssembleError> {
    let stripes = coding.stripes as usize;
    let k = coding.k as usize;
    let part_len = coding.part_bytes as usize;
    if stripe_sources.len() != stripes {
        return Err(AssembleError::IncompleteStripes {
            expected: stripes,
            actual: stripe_sources.len(),
        });
    }

    let padded_len = coding
        .padded_source_bytes()
        .ok_or(AssembleError::SizeOverflow)?;
    let body_bytes = usize::try_from(coding.body_bytes).map_err(|_| AssembleError::SizeOverflow)?;
    if body_bytes > padded_len {
        return Err(AssembleError::SizeOverflow);
    }

    // Check the total block size before parsing the body.
    // Widening u32 to usize is lossless on supported targets.
    let count_len = compact_size_len(coding.tx_count as usize);
    let total_len = header_bytes
        .len()
        .checked_add(count_len)
        .and_then(|v| v.checked_add(coinbase_bytes.len()))
        .and_then(|v| v.checked_add(body_bytes))
        .ok_or(AssembleError::SizeOverflow)?;
    // Widening usize to u64 is lossless on supported targets.
    if (total_len as u64) > profile.max_block_bytes {
        return Err(AssembleError::BlockTooLarge {
            total: total_len as u64,
            max: profile.max_block_bytes,
        });
    }

    let mut tx_count = Vec::with_capacity(count_len);
    write_compact_size(u64::from(coding.tx_count), &mut tx_count);
    let mut chunks = vec![header_bytes, tx_count.as_slice(), coinbase_bytes];

    let mut written_body = 0usize;
    for stripe in stripe_sources {
        if stripe.len() != k {
            return Err(AssembleError::IncompleteStripeParts {
                expected: k,
                actual: stripe.len(),
            });
        }
    }
    for part_index in 0..stripes * k {
        let (stripe, slot) = coding.source_slot(part_index);
        let part = &stripe_sources[stripe][slot];
        if part.len() != part_len {
            return Err(AssembleError::WrongPartLength {
                expected: part_len,
                actual: part.len(),
            });
        }
        if written_body < body_bytes {
            let take = (body_bytes - written_body).min(part_len);
            chunks.push(&part[..take]);
            written_body += take;
            if take < part_len && part[take..].iter().any(|&b| b != 0) {
                return Err(AssembleError::NonZeroPadding);
            }
        } else if part.iter().any(|&b| b != 0) {
            return Err(AssembleError::NonZeroPadding);
        }
    }
    // A bad hint must never invalidate a block. Retry the canonical parser
    // whenever the proposed boundaries fail to consume every byte exactly.
    if let Some(block) = layout.and_then(|layout| {
        parse_by_length(
            layout,
            coding,
            total_len,
            header_bytes,
            coinbase_bytes,
            &chunks[3..],
        )
    }) {
        return Ok(finish(block, &chunks));
    }
    let (block, trailing) = Block::zcash_deserialize_bounded_from_slices(&chunks)
        .map_err(|_| AssembleError::CanonicalParseFailed)?;
    if trailing != 0 {
        return Err(AssembleError::TrailingBytes(trailing));
    }
    if block.transactions.len() != coding.tx_count as usize {
        return Err(AssembleError::TransactionCountMismatch {
            expected: coding.tx_count as usize,
            actual: block.transactions.len(),
        });
    }
    Ok(finish(block, &chunks))
}

/// Errors returned while assembling a block from decoded source parts.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Error)]
pub enum AssembleError {
    /// Not every stripe is present.
    #[error("expected {expected} stripes, got {actual}")]
    IncompleteStripes {
        /// Expected stripe count.
        expected: usize,
        /// Supplied stripe count.
        actual: usize,
    },
    /// A stripe did not supply `k` source parts.
    #[error("expected {expected} source parts in stripe, got {actual}")]
    IncompleteStripeParts {
        /// Expected `k`.
        expected: usize,
        /// Supplied count.
        actual: usize,
    },
    /// A source part's length did not equal `S`.
    #[error("expected {expected}-byte part, got {actual}")]
    WrongPartLength {
        /// Profile `S`.
        expected: usize,
        /// Actual length.
        actual: usize,
    },
    /// Padding bytes past `coding.body_bytes` contained a non-zero byte.
    #[error("non-zero padding byte past body_bytes")]
    NonZeroPadding,
    /// Size arithmetic overflowed.
    #[error("block assembly size overflow")]
    SizeOverflow,
    /// Header serialization failed.
    #[error("failed to serialize admitted header")]
    InvalidHeader,
    /// Assembled block exceeded the profile's block-size cap.
    #[error("assembled block size {total} exceeds max {max}")]
    BlockTooLarge {
        /// Assembled size.
        total: u64,
        /// Profile cap.
        max: u64,
    },
    /// The canonical bounded block parser rejected the assembled bytes.
    #[error("assembled block failed canonical bounded parse")]
    CanonicalParseFailed,
    /// Trailing bytes remained after parsing the assembled block.
    #[error("assembled block had {0} trailing bytes")]
    TrailingBytes(usize),
    /// Parsed transaction count differed from `coding.tx_count`.
    #[error("expected {expected} transactions, parsed {actual}")]
    TransactionCountMismatch {
        /// `coding.tx_count`.
        expected: usize,
        /// Parsed transaction count.
        actual: usize,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_chain::{
        block::Height,
        parameters::NetworkUpgrade,
        serialization::ZcashSerialize,
        transaction::{
            v7::{V7Fields, ValueDeltas},
            Hash, LockTime,
        },
        transparent::{self, Output, PqInput, Script},
    };

    fn make_v7_tx(tag: u8, payload_len: usize) -> Transaction {
        let mut unlock = vec![0x4c, 0x01, tag];
        unlock.resize(payload_len.max(8), tag);
        Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            inputs: Vec::new(),
            outputs: vec![Output {
                value: 10_000u64.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            lock_time: LockTime::unlocked(),
            expiry_height: Height(500),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 1_000.try_into().unwrap(),
                    fee: (-1_000).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: transparent::OutPoint {
                        hash: Hash([tag; 32]),
                        index: 0,
                    },
                    sequence: 0,
                    unlock_script: Script::new(&unlock),
                }],
                pq_sighash_variant: transparent::PqSighashVariant::Individual,
                pq_outputs: Vec::new(),
            }),
        }
    }

    fn stripes_from_body(coding: &Coding, body: &[u8]) -> Vec<Vec<Arc<[u8]>>> {
        let part_len = coding.part_bytes as usize;
        let padded_len = coding.padded_source_bytes().unwrap();
        let mut padded = vec![0u8; padded_len];
        padded[..body.len()].copy_from_slice(body);
        let mut out = vec![Vec::with_capacity(coding.k as usize); coding.stripes as usize];
        for (i, chunk) in padded.chunks_exact(part_len).enumerate() {
            let (stripe, _slot) = coding.source_slot(i);
            out[stripe].push(Arc::from(chunk));
        }
        out
    }

    #[test]
    fn assemble_plain_v7_parallel_matches_canonical_and_checks_padding() {
        let genesis =
            Block::zcash_deserialize(&zakura_test::vectors::BLOCK_MAINNET_GENESIS_BYTES[..])
                .unwrap();
        let header_bytes = genesis.header.zcash_serialize_to_vec().unwrap();
        let coinbase_bytes = genesis.transactions[0].zcash_serialize_to_vec().unwrap();

        let mut body = Vec::new();
        let mut expected_txs = vec![genesis.transactions[0].clone()];
        for i in 0..12u8 {
            let tx = make_v7_tx(i + 1, 900 + usize::from(i) * 137);
            body.extend_from_slice(&tx.zcash_serialize_to_vec().unwrap());
            expected_txs.push(Arc::new(tx));
        }

        let profile = Profile::W2;
        let coding = profile
            .derive_coding(body.len() as u64, expected_txs.len() as u32)
            .unwrap();
        let stripes = stripes_from_body(&coding, &body);

        let canonical = assemble_for_verifier(
            &profile,
            &header_bytes,
            &coding,
            &coinbase_bytes,
            &stripes,
        )
        .unwrap();

        let fast = assemble_body_with_options(
            &profile,
            &header_bytes,
            &coding,
            &coinbase_bytes,
            &stripes,
            None,
            true,
        )
        .unwrap();

        let AssembledBody::Unmined(pool_block) = fast else {
            panic!("expected parallel plain v7 Unmined PoolBlock");
        };
        assert_eq!(pool_block.header, *canonical.header);
        assert_eq!(pool_block.transactions.len(), canonical.transactions.len());
        for (u, c) in pool_block.transactions.iter().zip(&canonical.transactions) {
            assert_eq!(u.transaction(), c);
            assert_eq!(u.id(), c.unmined_id());
        }

        // Flipping a padding byte past body_bytes MUST reject with NonZeroPadding.
        let mut bad_stripes = stripes.clone();
        let last_stripe = bad_stripes.last_mut().unwrap();
        let last_part = last_stripe.last_mut().unwrap();
        let mut mutated = last_part.to_vec();
        *mutated.last_mut().unwrap() = 0x01;
        *last_part = Arc::from(mutated);
        assert_eq!(
            assemble_body_with_options(
                &profile,
                &header_bytes,
                &coding,
                &coinbase_bytes,
                &bad_stripes,
                None,
                true,
            )
            .unwrap_err(),
            AssembleError::NonZeroPadding
        );

        // Wrong tx_count must fall back to canonical and match canonical's exact error.
        let mut bad_coding = coding;
        bad_coding.tx_count += 1;
        let canonical_err = assemble_for_verifier(
            &profile,
            &header_bytes,
            &bad_coding,
            &coinbase_bytes,
            &stripes,
        )
        .unwrap_err();
        assert_eq!(
            assemble_body_with_options(
                &profile,
                &header_bytes,
                &bad_coding,
                &coinbase_bytes,
                &stripes,
                None,
                true,
            )
            .unwrap_err(),
            canonical_err
        );
    }
}

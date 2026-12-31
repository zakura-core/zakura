//! Split compact metadata: a small announcement commits to a [`Manifest`], and
//! the hints and part hashes follow in pieces that each verify on their own.
//!
//! A piece never names its block in its digest, because the proposer prepares
//! the manifest before anyone solves the block. The frame carries the hash.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use zakura_chain::block;
use zakura_node_services::mempool::port::TxHint;

use super::{
    compact::{entries, Compact, ENTRY, MAX_BYTES, MODE},
    peer::BitSet,
    profile::Coding,
    tree::Bpv1Hash,
    wire::message_type,
};
use crate::zakura::{
    wire_codec::{BoundedReader, LeU16, LeU32, WireError, U8},
    FRAME_HEADER_BYTES,
};

/// When a node works on the pieces of a split announcement. The wire bytes are
/// the same in every mode.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub enum HintMode {
    /// Once every piece is here.
    #[default]
    Buffer,
    /// Looks each verified piece up at once and asks peers for its gaps.
    Lookup,
    /// Also relays each verified piece at once.
    Forward,
}

/// The manifest format this node writes and reads.
const MANIFEST_VERSION: u8 = 1;

/// The most bytes one piece carries. A piece then fits wherever a part fits:
/// the data stream's frame cap and the room of a session's early record.
pub(super) const MAX_PIECE_BYTES: usize = 64 * 1024;

/// The part hashes in each piece of the table except the last.
const HASHES_PER_PIECE: usize = MAX_PIECE_BYTES / 32;

/// The most pieces that carry hints.
const MAX_HINT_PIECES: usize = 256;

/// The most hints one piece carries.
pub(super) const MAX_PIECE_ENTRIES: usize = MAX_PIECE_BYTES / ENTRY;

/// The most pieces of the part hash table.
const MAX_TABLE_PIECES: usize = MAX_BYTES.div_ceil(MAX_PIECE_BYTES);

/// The most pieces of one block.
pub(super) const MAX_PIECES: usize = MAX_HINT_PIECES + MAX_TABLE_PIECES;

/// Version, entries per piece, hints, body bytes and hint pieces.
const FIXED_BYTES: usize = 1 + 2 + 4 + 8 + 2;

/// The longest encoded [`Manifest`].
pub(super) const MAX_MANIFEST_BYTES: usize =
    FIXED_BYTES + MAX_HINT_PIECES * (4 + 32) + MAX_TABLE_PIECES * 32;

/// The shortest encoded [`Manifest`]: one hint piece and one table piece.
pub(super) const MIN_MANIFEST_BYTES: usize = FIXED_BYTES + (4 + 32) + 32;

static MANIFEST: Bpv1Hash = Bpv1Hash::new("manifest");
static HINTS: Bpv1Hash = Bpv1Hash::new("hints");
static TABLE: Bpv1Hash = Bpv1Hash::new("table");

/// The hints of one piece.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct HintPiece {
    /// The body offset, after the coinbase, of the piece's first transaction.
    offset: u32,
    digest: [u8; 32],
}

/// Commits to each piece of one [`Compact`].
///
/// The pieces cover the bytes after the mode byte in order: first the hints,
/// then the part hashes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Manifest(Arc<Fields>);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Fields {
    /// The hints in each hint piece except the last.
    entries_per_piece: u16,
    /// The hints of the whole block: every transaction after the coinbase.
    hints: u32,
    body_bytes: u64,
    hint_pieces: Vec<HintPiece>,
    table_pieces: Vec<[u8; 32]>,
}

impl Manifest {
    /// Whether `coding` splits into pieces of `entries` hints within the
    /// format's bounds.
    pub(super) fn can_split(coding: &Coding, entries: u16) -> bool {
        let entries = usize::from(entries);
        Compact::size(coding).is_some()
            && u32::try_from(coding.body_bytes).is_ok()
            && (1..=MAX_PIECE_ENTRIES).contains(&entries)
            && (hints(coding) as usize).div_ceil(entries) <= MAX_HINT_PIECES
    }

    /// Commits to `compact` in pieces of `entries` hints.
    pub(super) fn prepare(coding: &Coding, compact: &Compact, entries: u16) -> Option<Self> {
        if !Self::can_split(coding, entries) || !compact.valid_layout(coding) {
            return None;
        }
        let mut fields = Fields {
            entries_per_piece: entries,
            hints: hints(coding),
            body_bytes: coding.body_bytes,
            hint_pieces: Vec::new(),
            table_pieces: Vec::new(),
        };
        let mut offset = 0u32;
        let split = hint_bytes(coding);
        for (piece, bytes) in compact.0[1..split]
            .chunks(usize::from(entries) * ENTRY)
            .enumerate()
        {
            let digest = fields.hint_digest(piece, offset, bytes);
            fields.hint_pieces.push(HintPiece { offset, digest });
            // The layout check bounds the sum by the body, which fits u32.
            offset = offset.checked_add(u32::try_from(span(bytes)?).ok()?)?;
        }
        for (piece, bytes) in compact.0[split..].chunks(MAX_PIECE_BYTES).enumerate() {
            fields.table_pieces.push(table_digest(piece, bytes));
        }
        Some(Self(Arc::new(fields)))
    }

    /// Check the complete candidate including the piece boundaries and offsets.
    #[cfg(test)]
    pub(super) fn matches_compact(&self, coding: &Coding, compact: &Compact) -> bool {
        Self::prepare(coding, compact, self.0.entries_per_piece).as_ref() == Some(self)
    }

    /// This manifest, but with the digest of `bytes` for `piece`.
    #[cfg(test)]
    pub(super) fn commit_to(mut self, piece: usize, bytes: &[u8]) -> Self {
        let fields = Arc::make_mut(&mut self.0);
        if let Some(offset) = fields.hint_pieces.get(piece).map(|hint| hint.offset) {
            fields.hint_pieces[piece].digest = fields.hint_digest(piece, offset, bytes);
        } else {
            let table = piece - fields.hint_pieces.len();
            fields.table_pieces[table] = table_digest(table, bytes);
        }
        self
    }

    /// Whether the manifest describes a body of layout `coding`.
    pub(super) fn fits(&self, coding: &Coding) -> bool {
        let Fields {
            entries_per_piece,
            hints: count,
            body_bytes,
            hint_pieces,
            table_pieces,
        } = &*self.0;
        Self::can_split(coding, *entries_per_piece)
            && *count == hints(coding)
            && *body_bytes == coding.body_bytes
            && hint_pieces.len() == (*count as usize).div_ceil(usize::from(*entries_per_piece))
            && table_pieces.len() == table_piece_count(coding)
            && hint_pieces.first().is_some_and(|piece| piece.offset == 0)
            && hint_pieces
                .windows(2)
                .all(|pair| pair[0].offset < pair[1].offset)
            && hint_pieces
                .last()
                .is_some_and(|piece| u64::from(piece.offset) < coding.body_bytes)
    }

    /// The digest that the coinbase commitment covers.
    pub(super) fn digest(&self) -> [u8; 32] {
        let mut bytes = Vec::with_capacity(self.encoded_len());
        self.encode(&mut bytes);
        MANIFEST.hash(&[&bytes])
    }

    pub(super) fn encoded_len(&self) -> usize {
        FIXED_BYTES + self.0.hint_pieces.len() * (4 + 32) + self.0.table_pieces.len() * 32
    }

    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        let fields = &*self.0;
        out.push(MANIFEST_VERSION);
        out.extend_from_slice(&fields.entries_per_piece.to_le_bytes());
        out.extend_from_slice(&fields.hints.to_le_bytes());
        out.extend_from_slice(&fields.body_bytes.to_le_bytes());
        // Preparation and decoding bound the count by `MAX_HINT_PIECES`.
        out.extend_from_slice(&(fields.hint_pieces.len() as u16).to_le_bytes());
        for piece in &fields.hint_pieces {
            out.extend_from_slice(&piece.offset.to_le_bytes());
            out.extend_from_slice(&piece.digest);
        }
        for digest in &fields.table_pieces {
            out.extend_from_slice(digest);
        }
    }

    /// Reads the manifest of a body of layout `coding`. The caller's layout
    /// bounds every count, so no count of the peer drives an allocation.
    pub(super) fn decode(
        reader: &mut BoundedReader<'_>,
        coding: &Coding,
    ) -> Result<Self, WireError> {
        if reader.read::<U8>()? != MANIFEST_VERSION {
            return Err(WireError::OutOfRange("manifest version"));
        }
        let entries_per_piece = reader.read::<LeU16>()?;
        let hints = reader.read::<LeU32>()?;
        let body_bytes = u64::from_le_bytes(reader.array("manifest body bytes")?);
        let count = usize::from(reader.read::<LeU16>()?);
        let tables = table_piece_count(coding);
        if !(1..=MAX_HINT_PIECES).contains(&count) || tables > MAX_TABLE_PIECES {
            return Err(WireError::OutOfRange("manifest pieces"));
        }
        let mut hint_pieces = Vec::with_capacity(count);
        for _ in 0..count {
            hint_pieces.push(HintPiece {
                offset: reader.read::<LeU32>()?,
                digest: reader.array("hint piece digest")?,
            });
        }
        let mut table_pieces = Vec::with_capacity(tables);
        for _ in 0..tables {
            table_pieces.push(reader.array("table piece digest")?);
        }
        let manifest = Self(Arc::new(Fields {
            entries_per_piece,
            hints,
            body_bytes,
            hint_pieces,
            table_pieces,
        }));
        manifest
            .fits(coding)
            .then_some(manifest)
            .ok_or(WireError::OutOfRange("compact extent"))
    }

    /// How many pieces the block has.
    pub(super) fn pieces(&self) -> usize {
        self.0.hint_pieces.len() + self.0.table_pieces.len()
    }

    /// Where `piece` lies in the [`Compact`]'s bytes.
    fn range(&self, piece: usize) -> Option<Range<usize>> {
        let fields = &*self.0;
        let split = 1 + fields.hints as usize * ENTRY;
        if piece < fields.hint_pieces.len() {
            let size = usize::from(fields.entries_per_piece) * ENTRY;
            let start = 1 + piece * size;
            return Some(start..(start + size).min(split));
        }
        let table = piece - fields.hint_pieces.len();
        (table < fields.table_pieces.len()).then(|| {
            let start = split + table * MAX_PIECE_BYTES;
            // Only the last piece is short. Its frame then fixes its length,
            // which `accepts` compares with the layout's.
            start..start + MAX_PIECE_BYTES
        })
    }

    /// Whether `bytes` are the committed bytes of `piece`.
    pub(super) fn accepts(&self, piece: usize, bytes: &[u8]) -> bool {
        let fields = &*self.0;
        match fields.hint_pieces.get(piece) {
            Some(hint) => fields.hint_digest(piece, hint.offset, bytes) == hint.digest,
            None => fields
                .table_pieces
                .get(piece - fields.hint_pieces.len())
                .is_some_and(|digest| {
                    table_digest(piece - fields.hint_pieces.len(), bytes) == *digest
                }),
        }
    }

    /// The frames that carry each piece of `compact` for `block_id`.
    pub(super) fn frames(&self, block_id: block::Hash, compact: &Compact) -> Vec<PieceFrame> {
        (0..self.pieces())
            .filter_map(|piece| {
                let range = self.range(piece)?;
                let end = range.end.min(compact.0.len());
                // `MAX_PIECES` bounds the index.
                PieceFrame::new(block_id, piece as u16, compact.0.get(range.start..end)?)
            })
            .collect()
    }
}

impl Fields {
    fn hint_digest(&self, piece: usize, offset: u32, bytes: &[u8]) -> [u8; 32] {
        // `MAX_HINT_PIECES` bounds the index and `Compact::size` the hints.
        let index = piece as u32;
        let first = index.wrapping_mul(u32::from(self.entries_per_piece));
        let count = (bytes.len() / ENTRY) as u32;
        HINTS.hash(&[
            &index.to_le_bytes(),
            &first.to_le_bytes(),
            &count.to_le_bytes(),
            &u64::from(offset).to_le_bytes(),
            bytes,
        ])
    }
}

fn table_digest(piece: usize, bytes: &[u8]) -> [u8; 32] {
    // `MAX_TABLE_PIECES` bounds the index and `Compact::size` the hashes.
    let first = (piece * HASHES_PER_PIECE) as u32;
    let count = (bytes.len() / 32) as u32;
    TABLE.hash(&[
        &(piece as u32).to_le_bytes(),
        &first.to_le_bytes(),
        &count.to_le_bytes(),
        bytes,
    ])
}

/// The transactions after the coinbase, each of which has one hint.
fn hints(coding: &Coding) -> u32 {
    coding.tx_count.saturating_sub(1)
}

/// Where the part hashes start in a [`Compact`]'s bytes.
fn hint_bytes(coding: &Coding) -> usize {
    1 + hints(coding) as usize * ENTRY
}

fn table_piece_count(coding: &Coding) -> usize {
    // Widening u32 to usize is lossless on supported targets.
    (coding.total_parts().unwrap_or(0) as usize).div_ceil(HASHES_PER_PIECE)
}

/// The body bytes that the hints in `bytes` cover.
fn span(bytes: &[u8]) -> Option<u64> {
    bytes
        .as_chunks::<ENTRY>()
        .0
        .iter()
        .try_fold(0, |sum, entry| {
            let len = u32::from_le_bytes(entry[..4].try_into().expect("four length bytes"));
            u64::checked_add(sum, u64::from(len))
        })
}

/// The authenticated hints of one piece.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HintRun {
    /// The first hint's place among the block's hints.
    pub(super) first: usize,
    /// Where its transaction starts in the body after the coinbase.
    pub(super) offset: usize,
    /// The body bytes that the hints cover.
    pub(super) bytes: u64,
    pub(super) entries: Vec<(usize, TxHint)>,
}

/// One piece in the frame that every peer gets, encoded once.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PieceFrame {
    piece: u16,
    bytes: Bytes,
}

impl PieceFrame {
    pub(super) fn new(block_id: block::Hash, piece: u16, body: &[u8]) -> Option<Self> {
        let payload = 32 + 2 + body.len();
        let mut bytes = Vec::with_capacity(FRAME_HEADER_BYTES + payload);
        bytes.extend_from_slice(&message_type::COMPACT_HINTS.to_le_bytes());
        bytes.extend_from_slice(&0u16.to_le_bytes());
        bytes.extend_from_slice(&u32::try_from(payload).ok()?.to_le_bytes());
        bytes.extend_from_slice(&block_id.0);
        bytes.extend_from_slice(&piece.to_le_bytes());
        bytes.extend_from_slice(body);
        Some(Self {
            piece,
            bytes: bytes.into(),
        })
    }

    /// The piece's index.
    pub(super) fn piece(&self) -> usize {
        usize::from(self.piece)
    }

    /// The bytes that the block's manifest commits to.
    pub(super) fn body(&self) -> &[u8] {
        &self.bytes[FRAME_HEADER_BYTES + 32 + 2..]
    }

    /// The frame with its header, shared by every peer that gets it.
    pub(super) fn wire(&self) -> Bytes {
        self.bytes.clone()
    }
}

/// What storing a piece did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Stored {
    /// Other pieces are still missing.
    More,
    /// Every piece is here.
    Last,
    /// The proposer committed to a length that the layout has no place for.
    Misfit,
}

/// The pieces of one admitted block that arrived so far.
#[derive(Clone, Debug)]
pub(super) struct Pieces {
    manifest: Manifest,
    /// The [`Compact`]'s bytes, zero where a piece is missing.
    bytes: Vec<u8>,
    held: BitSet,
}

impl Pieces {
    /// Waits for every piece of `manifest`, which `coding` admitted.
    pub(super) fn new(manifest: Manifest, coding: &Coding) -> Option<Self> {
        let mut bytes = vec![0; Compact::size(coding)?];
        bytes[0] = MODE;
        Some(Self {
            held: BitSet::with_bits(manifest.pieces()),
            manifest,
            bytes,
        })
    }

    /// The manifest to check `piece` with, or `None` if the block needs no
    /// copy of it.
    pub(super) fn wants(&self, piece: usize) -> Option<&Manifest> {
        (piece < self.manifest.pieces() && !self.held.get(piece)).then_some(&self.manifest)
    }

    /// Stores the bytes that the manifest accepted for `piece`, which
    /// [`Self::wants`] named.
    pub(super) fn store(&mut self, piece: usize, body: &[u8]) -> Stored {
        let Some(range) = self.manifest.range(piece) else {
            return Stored::Misfit;
        };
        let range = range.start..range.end.min(self.bytes.len());
        if range.len() != body.len() {
            return Stored::Misfit;
        }
        if self.held.set(piece) {
            self.bytes[range].copy_from_slice(body);
        }
        // `MAX_PIECES` bounds the count.
        if self.held.count_ones() as usize == self.manifest.pieces() {
            Stored::Last
        } else {
            Stored::More
        }
    }

    /// The hints of `piece`, whose bytes the manifest accepted. `None` for a
    /// piece of the part hash table, and for hints that do not reach exactly to
    /// the next piece's offset, which [`Self::join`] refuses later.
    pub(super) fn hints(&self, piece: usize, body: &[u8]) -> Option<HintRun> {
        let fields = &*self.manifest.0;
        let start = u64::from(fields.hint_pieces.get(piece)?.offset);
        let end = fields
            .hint_pieces
            .get(piece + 1)
            .map_or(fields.body_bytes, |next| u64::from(next.offset));
        (start.checked_add(span(body)?)? == end).then(|| HintRun {
            first: piece * usize::from(fields.entries_per_piece),
            // `can_split` bounds the body by u32.
            offset: start as usize,
            bytes: end - start,
            entries: entries(body).collect(),
        })
    }

    /// The frames of the pieces that are here.
    pub(super) fn frames(&self, block_id: block::Hash) -> Vec<PieceFrame> {
        (0..self.manifest.pieces())
            .filter(|&piece| self.held.get(piece))
            .filter_map(|piece| {
                let range = self.manifest.range(piece)?;
                let end = range.end.min(self.bytes.len());
                // `MAX_PIECES` bounds the index.
                PieceFrame::new(block_id, piece as u16, &self.bytes[range.start..end])
            })
            .collect()
    }

    /// The bytes the pieces occupy.
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Joins the pieces. `None` if the proposer committed to hints that do not
    /// add up to the body, or to other offsets than the hints give.
    pub(super) fn join(self, coding: &Coding) -> Option<Compact> {
        let compact = Compact(self.bytes.into());
        let mut offset = 0;
        for (piece, hint) in self.manifest.0.hint_pieces.iter().enumerate() {
            if u64::from(hint.offset) != offset {
                return None;
            }
            offset += span(&compact.0[self.manifest.range(piece)?])?;
        }
        compact.valid_layout(coding).then_some(compact)
    }
}

/// A well-formed manifest of a body of layout `coding`, with false digests.
#[cfg(test)]
pub(super) fn sample_manifest(coding: &Coding, entries: u16) -> Manifest {
    let count = hints(coding).div_ceil(u32::from(entries));
    let manifest = Manifest(Arc::new(Fields {
        entries_per_piece: entries,
        hints: hints(coding),
        body_bytes: coding.body_bytes,
        hint_pieces: (0..count)
            .map(|offset| HintPiece {
                offset,
                digest: [0x5a; 32],
            })
            .collect(),
        table_pieces: vec![[0xa5; 32]; table_piece_count(coding)],
    }));
    assert!(manifest.fits(coding));
    manifest
}

//! ZIP-244 effect digests shared by typed transactions and finalized archive rows.
//! Both readers supply canonical field bytes. Keep the version rules and the
//! ordering within each digest here, independent of how the bytes were read.
use super::*;

pub(super) fn header_digest(
    version: Zip244Version,
    branch: u32,
    lock_time: u32,
    expiry_height: u32,
) -> Blake2bHash {
    let fields = [
        version.header(),
        version.version_group_id(),
        branch,
        lock_time,
        expiry_height,
    ];
    node_params(ZCASH_HEADERS_HASH_PERSONALIZATION)
        .hash(fields.map(u32::to_le_bytes).as_flattened())
}

pub(super) struct TransparentInputs {
    prevouts: State,
    sequence: State,
}

impl TransparentInputs {
    pub(super) fn new() -> Self {
        Self {
            prevouts: hasher(ZCASH_PREVOUTS_HASH_PERSONALIZATION),
            sequence: hasher(ZCASH_SEQUENCE_HASH_PERSONALIZATION),
        }
    }

    pub(super) fn input(&mut self, write_prevout: impl FnOnce(&mut State), sequence: u32) {
        write_prevout(&mut self.prevouts);
        self.sequence.update(&sequence.to_le_bytes());
    }

    pub(super) fn finish(self, outputs: Blake2bHash) -> [Blake2bHash; 3] {
        [self.prevouts.finalize(), self.sequence.finalize(), outputs]
    }
}

pub(super) fn output_hasher() -> State {
    hasher(ZCASH_OUTPUTS_HASH_PERSONALIZATION)
}

pub(super) struct SpendFields {
    pub cv: [u8; 32],
    pub nullifier: [u8; 32],
    pub rk: [u8; 32],
}

pub(super) fn spend_digest(
    version: Zip244Version,
    anchor: [u8; 32],
    spends: impl Iterator<Item = SpendFields>,
) -> Blake2bHash {
    let mut compact = hasher(ZCASH_SAPLING_SPENDS_COMPACT_HASH_PERSONALIZATION);
    let mut noncompact = hasher(version.sapling_spends_noncompact_personalization());
    for spend in spends {
        compact.update(&spend.nullifier);
        noncompact.update(&spend.cv);
        if version.sapling_spends_txid_includes_anchor() {
            noncompact.update(&anchor);
        }
        noncompact.update(&spend.rk);
    }
    let parts = [compact.finalize(), noncompact.finalize()];
    node_params(ZCASH_SAPLING_SPENDS_HASH_PERSONALIZATION)
        .hash(parts.map(node_bytes).as_flattened())
}

/// The ciphertexts stay borrowed even when the source is a sparse archive row.
pub(super) struct NoteFields<'a> {
    pub cv: [u8; 32],
    pub commitment: [u8; 32],
    pub key: [u8; 32],
    pub ciphertext: &'a [u8; 580],
    pub outgoing: &'a [u8; 80],
}

pub(super) struct ActionFields<'a> {
    pub nullifier: [u8; 32],
    pub rk: [u8; 32],
    pub note: NoteFields<'a>,
}

/// The compact part of an encrypted output is also its Sapling recovery leaf.
pub(crate) fn compact_note(
    commitment: &[u8; 32],
    key: &[u8; 32],
    ciphertext: &[u8; 580],
) -> [u8; 64 + COMPACT_CIPHERTEXT_LEN] {
    let mut compact = [0; 64 + COMPACT_CIPHERTEXT_LEN];
    compact[..32].copy_from_slice(commitment);
    compact[32..64].copy_from_slice(key);
    compact[64..].copy_from_slice(&ciphertext[..COMPACT_CIPHERTEXT_LEN]);
    compact
}

/// Sapling outputs and Orchard-style actions split encrypted notes identically.
struct NoteDigests {
    compact: State,
    memos: State,
    noncompact: State,
}

impl NoteDigests {
    // Group adjacent fields before feeding each hasher. This keeps the
    // number of updates per output independent of the source representation.
    fn note(&mut self, note: &NoteFields<'_>) {
        let compact = compact_note(&note.commitment, &note.key, note.ciphertext);
        let (memo, tag) = note.ciphertext[COMPACT_CIPHERTEXT_LEN..].split_at(512);
        let mut suffix = [0; 96];
        suffix[..16].copy_from_slice(tag);
        suffix[16..].copy_from_slice(note.outgoing);
        self.compact.update(&compact);
        self.memos.update(memo);
        self.noncompact.update(&suffix);
    }

    fn finish(self) -> [Blake2bHash; 3] {
        [
            self.compact.finalize(),
            self.memos.finalize(),
            self.noncompact.finalize(),
        ]
    }
}

pub(super) fn output_digest<'a>(outputs: impl Iterator<Item = NoteFields<'a>>) -> Blake2bHash {
    let mut notes = NoteDigests {
        compact: hasher(ZCASH_SAPLING_OUTPUTS_COMPACT_HASH_PERSONALIZATION),
        memos: hasher(ZCASH_SAPLING_OUTPUTS_MEMOS_HASH_PERSONALIZATION),
        noncompact: hasher(ZCASH_SAPLING_OUTPUTS_NONCOMPACT_HASH_PERSONALIZATION),
    };
    for note in outputs {
        notes.noncompact.update(&note.cv);
        notes.note(&note);
    }
    node_params(ZCASH_SAPLING_OUTPUTS_HASH_PERSONALIZATION)
        .hash(notes.finish().map(node_bytes).as_flattened())
}

pub(super) fn sapling_digest(
    spends: Option<Blake2bHash>,
    outputs: Option<Blake2bHash>,
    balance: &[u8; 8],
) -> [u8; 32] {
    let mut bytes = [0; 72];
    bytes[..32].copy_from_slice(&spends.map_or(*EMPTY_SAPLING_SPENDS_HASH, node_bytes));
    bytes[32..64].copy_from_slice(&outputs.map_or(*EMPTY_SAPLING_OUTPUTS_HASH, node_bytes));
    bytes[64..].copy_from_slice(balance);
    node_bytes(node_params(ZCASH_SAPLING_HASH_PERSONALIZATION).hash(&bytes))
}

pub(super) fn action_digests<'a>(
    format: BundleCommitmentFormat,
    actions: impl Iterator<Item = ActionFields<'a>>,
) -> [Blake2bHash; 3] {
    let p = format.personalizations();
    let mut notes = NoteDigests {
        compact: hasher(p.actions_compact),
        memos: hasher(p.actions_memos),
        noncompact: hasher(p.actions_noncompact),
    };
    for action in actions {
        notes.compact.update(&action.nullifier);
        notes
            .noncompact
            .update([action.note.cv, action.rk].as_flattened());
        notes.note(&action.note);
    }
    notes.finish()
}

pub(super) fn bundle_digest(
    format: BundleCommitmentFormat,
    actions: [Blake2bHash; 3],
    flags: u8,
    balance: &[u8; 8],
    anchor: &[u8; 32],
) -> [u8; 32] {
    // The bundle commits to three digests and a fixed-width trailer. Hash
    // those bytes together, omitting the anchor for formats that exclude it.
    let mut bytes = [0; 3 * 32 + 1 + 8 + 32];
    bytes[..96].copy_from_slice(actions.map(node_bytes).as_flattened());
    bytes[96] = flags;
    bytes[97..105].copy_from_slice(balance);
    let input = if format.includes_anchor_in_txid_digest() {
        bytes[105..].copy_from_slice(anchor);
        &bytes[..]
    } else {
        &bytes[..105]
    };
    node_bytes(node_params(format.personalizations().bundle).hash(input))
}

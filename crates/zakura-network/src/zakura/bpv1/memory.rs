//! BPv1's memory under the node budget (`02 §3`, `§4`, `§8`).
//!
//! - The `Propagation` reserve covers what BPv1 holds for its concurrent
//!   blocks: the block table's parts and metadata, the proposer's encodings,
//!   assembled blocks until their verdict, and the Reed–Solomon coders'
//!   scratch. Proof-of-work bounds each of them, so the reserve is held in
//!   full and never waits on bulk.
//! - Each admitted session holds its base from `Consumer::Sessions`: its
//!   unsolicited receive credit, its output gates for `Want` serving and
//!   pushes, its held frames and its early records.

use zakura_chain::block::MAX_BLOCK_BYTES;
use zakura_node_services::block_memory::MAX_DECODED_BLOCK_BYTES;

use super::{
    blocks::BlockTable,
    config::{ZakuraBpv1Config, BPV1_SESSION_HELD_OUTPUT_BYTES},
    peer::EARLY_CONTROL_BYTES,
    profile::{Coding, Profile, PART_PROOF_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH},
    proposer::MAX_PREPARED_ENCODINGS,
    wire::{BPV1_CONTROL_BUDGET, BPV1_DATA_BUDGET},
};
use crate::zakura::FRAME_HEADER_BYTES;

/// Bytes a `Part` payload carries besides its padded part and proof: the
/// block hash, the index and the sibling count.
const PART_PREFIX_BYTES: u64 = 32 + 4 + 1;

/// Bytes one assembled block holds from assembly until its verdict: the
/// largest block's raw bytes, which assembly parses and keeps until the
/// verdict, plus its worst-case decoded block.
pub const ASSEMBLED_BLOCK_BYTES: u64 = MAX_BLOCK_BYTES + MAX_DECODED_BLOCK_BYTES;

/// The most bytes the Merkle paths of one prepared encoding hold: a txid
/// path and an auth-data path of the deepest W2 depth, 32 bytes a sibling.
// Widening usize to u64 is lossless on supported targets.
const MAX_ENCODING_PATH_BYTES: u64 = (2 * W2_MAX_COMMITMENT_PATH_DEPTH * 32) as u64;

/// The most work-buffer bytes one Reed–Solomon coder holds while it codes a
/// stripe of `coding`.
///
/// The bound counts shards, not the codec's buffer layout. An FFT
/// Reed–Solomon coder over GF(2^16), such as `reed-solomon-simd`, transforms
/// power-of-two chunks of the `n` shards, so an encoder or a decoder works
/// on at most `2 × next_pow2(n)` shards, whatever the split between source
/// and parity. Each shard is a part rounded up to the codec's SIMD block,
/// which `part_bytes + 64` covers. A stripe that splits into columns codes
/// the same shards in pieces, and only its last column is partial, so its
/// column coders together stay within this bound.
pub fn coder_scratch_bytes(coding: &Coding) -> u64 {
    u64::from(coding.n)
        .next_power_of_two()
        .saturating_mul(2)
        .saturating_mul(u64::from(coding.part_bytes).saturating_add(64))
}

/// The `Propagation` reserve's terms with BPv1 on.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PropagationReserve {
    /// What the block table retains: the part buffer budget, the pending and
    /// admitting metadata budgets, and a largest `HeaderMeta` and encoding
    /// per concurrent block ([`BlockTable::retained_bound`]).
    pub table: u64,
    /// The proposer's prepared encodings, as many encodes in flight, and one
    /// restore of an evicted encoding, each with its Merkle paths.
    /// [`ProposerState`](super::proposer::ProposerState) bounds the first
    /// two at [`MAX_PREPARED_ENCODINGS`] each.
    pub proposer: u64,
    /// Assembled blocks until their verdict: one per concurrent block, plus
    /// one per block a next block displaces (`bpv1-83`). A displaced block
    /// keeps its assembled block in the verifier until its verdict, and each
    /// block above the next height is displaced at most once
    /// ([`BlockTable::max_owed_verdicts`]).
    pub assembled: u64,
    /// Reed–Solomon scratch: a decoder and an encoder for each of the
    /// `decode_concurrency` stripe jobs, which decode and then re-encode,
    /// plus an encoder for each encode in flight and the restore
    /// ([`coder_scratch_bytes`]).
    pub coder_scratch: u64,
}

impl PropagationReserve {
    /// The reserve's terms for `config` under `profile`.
    pub fn new(config: &ZakuraBpv1Config, profile: Profile) -> Self {
        let block_config = config.block_config(profile, Default::default());
        let coding = profile.max_coding();
        // Widening usize to u64 is lossless on supported targets.
        let encodes = MAX_PREPARED_ENCODINGS as u64 + 1;
        let encodings = encodes + MAX_PREPARED_ENCODINGS as u64;
        let stripe_jobs = config.decode_concurrency as u64;
        let coder = coder_scratch_bytes(&coding);
        Self {
            table: BlockTable::retained_bound(&block_config),
            proposer: encodings.saturating_mul(
                coding
                    .encoded_bytes()
                    .saturating_add(MAX_ENCODING_PATH_BYTES),
            ),
            // Widening usize to u64 is lossless on supported targets.
            assembled: (BlockTable::max_owed_verdicts(&block_config) as u64)
                .saturating_mul(ASSEMBLED_BLOCK_BYTES),
            coder_scratch: stripe_jobs
                .saturating_mul(2)
                .saturating_add(encodes)
                .saturating_mul(coder),
        }
    }

    /// The whole reserve.
    pub const fn total(&self) -> u64 {
        self.table
            .saturating_add(self.proposer)
            .saturating_add(self.assembled)
            .saturating_add(self.coder_scratch)
    }
}

/// One BPv1 session's base, which `Consumer::Sessions` funds at admission.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionBase {
    /// Unsolicited receive credit on both streams. Pushes and pulled parts
    /// share the data stream's `Part` row, so the whole share stays
    /// unsolicited.
    pub receive: u64,
    /// The output gates that queue `Want` serving, pushes and
    /// announcements, the frames each stream's writer holds outside them,
    /// and the early records (`early_peer_bytes_cap` of data records plus the
    /// control records at their cap).
    pub session: u64,
}

impl SessionBase {
    /// The base of one session under `config`.
    pub fn new(config: &ZakuraBpv1Config) -> Self {
        Self {
            receive: BPV1_CONTROL_BUDGET
                .receive
                .unsolicited
                .saturating_add(BPV1_DATA_BUDGET.receive.unsolicited),
            session: BPV1_CONTROL_BUDGET
                .output
                .saturating_add(BPV1_DATA_BUDGET.output)
                .saturating_add(BPV1_SESSION_HELD_OUTPUT_BYTES)
                .saturating_add(config.early_node_bytes_cap(1))
                .saturating_add(EARLY_CONTROL_BYTES),
        }
    }
}

/// The most frame bytes one block's parts take on one connection, when one
/// peer pushes or serves every coded part of the largest block. The base
/// send window holds this much, so one block never waits on window growth;
/// BPv1 checks that when it starts.
pub fn block_push_bytes(profile: Profile) -> u64 {
    let coding = profile.max_coding();
    // Widening usize to u64 is lossless on supported targets.
    let frame = u64::from(coding.part_bytes)
        .saturating_add(PART_PREFIX_BYTES)
        .saturating_add(PART_PROOF_BYTES)
        .saturating_add(FRAME_HEADER_BYTES as u64);
    u64::from(coding.stripes)
        .saturating_mul(u64::from(coding.n))
        .saturating_mul(frame)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Mainnet reserve's terms at the default BPv1 config, so a change
    /// to any of them shows here and in `docs/changelog/params.md`.
    #[test]
    fn the_mainnet_reserve_terms_match_their_derivations() {
        let config = ZakuraBpv1Config::default();
        let coding = Profile::W2.max_coding();
        assert_eq!(coding.encoded_bytes(), 2_735_488);
        assert_eq!(coder_scratch_bytes(&coding), 8_028_160);

        let reserve = PropagationReserve::new(&config, Profile::W2);
        assert_eq!(
            reserve,
            PropagationReserve {
                // 32 MiB of parts, 8 MiB of each metadata budget, and 4 ×
                // (2,006,272 B of `HeaderMeta` + 2,735,488 B of encoding).
                table: 69_298_688,
                // 33 × (2,735,488 B of encoding + 2,048 B of paths).
                proposer: 90_338_688,
                // 8 × 26,000,000 B.
                assembled: 208_000_000,
                // (2 × 2 stripe-job coders + 17 encoders) × 8,028,160 B.
                coder_scratch: 168_591_360,
            }
        );
        assert_eq!(reserve.total(), 536_228_736);
    }
}

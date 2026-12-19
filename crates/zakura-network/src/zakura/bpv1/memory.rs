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
//! - [`Leased`] is the IO shell's side: it holds each machine beside the
//!   `Propagation` lease that covers it and resizes the lease to the size
//!   the machine reports. [`Bpv1Memory`] leases each encode and each
//!   assembled block.

use std::ops::Deref;

use zakura_chain::block::MAX_BLOCK_BYTES;
use zakura_node_services::block_memory::MAX_DECODED_BLOCK_BYTES;

use super::{
    blocks::BlockTable,
    config::{ZakuraBpv1Config, BPV1_SESSION_HELD_OUTPUT_BYTES},
    peer::EARLY_CONTROL_BYTES,
    profile::{Coding, Profile, PART_PROOF_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH},
    proposer::{ProposerState, MAX_PREPARED_ENCODINGS},
    wire::{BPV1_CONTROL_BUDGET, BPV1_DATA_BUDGET},
};
use crate::zakura::{
    memory::{Consumer, MemoryPool, PoolLease},
    FRAME_HEADER_BYTES,
};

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
    /// [`ProposerState`] bounds the first two at [`MAX_PREPARED_ENCODINGS`]
    /// each.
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

/// The pool that funds BPv1's `Propagation` leases.
pub(super) struct Bpv1Memory {
    pool: MemoryPool,
}

impl Bpv1Memory {
    /// Funds BPv1 from `pool`'s `Consumer::Propagation`.
    pub(super) fn new(pool: MemoryPool) -> Self {
        Self { pool }
    }

    /// `machine` with an empty `Propagation` lease, which its first change
    /// sizes.
    pub(super) fn leased<M>(&self, machine: M) -> Leased<M> {
        Leased {
            machine,
            lease: self.pool.empty_lease(Consumer::Propagation, None),
        }
    }

    /// A lease of `bytes` for one encode or one assembled block, or `None`
    /// when the reserve is full. A caller that gets `None` skips the work as
    /// a local limit: the template gets no commitment, or the block falls
    /// back to native block sync.
    pub(super) fn lease(&self, bytes: u64) -> Option<PoolLease> {
        let lease = self
            .pool
            .try_acquire(Consumer::Propagation, None, bytes)
            .ok();
        if lease.is_none() {
            metrics::counter!("zakura.p2p.bpv1.propagation.work_refused").increment(1);
        }
        lease
    }
}

/// A pure machine whose held bytes one `Propagation` lease covers.
pub(super) trait LeaseSized {
    /// The bytes the machine's lease covers now.
    fn lease_bytes(&self) -> u64;
}

impl LeaseSized for BlockTable {
    fn lease_bytes(&self) -> u64 {
        BlockTable::lease_bytes(self)
    }
}

impl LeaseSized for ProposerState {
    fn lease_bytes(&self) -> u64 {
        self.prepared_bytes()
    }
}

/// A machine and the `Propagation` lease that covers what it holds.
///
/// The shell keeps it inside the machine's lock, so the lock order is
/// structural: the machine's lock, then the pool's. Reads go through
/// `Deref`. Only [`Self::change`] changes the machine, and it resizes the
/// lease before it returns, so sizes apply in the order the machine reports
/// them.
///
/// The reserve covers every such lease, so a refused resize is a sizing bug:
/// it counts `zakura.p2p.bpv1.propagation.lease_refused`, and tests and the
/// simulator panic on it.
pub(super) struct Leased<M> {
    machine: M,
    lease: PoolLease,
}

impl<M: LeaseSized> Leased<M> {
    /// Runs `change` on the machine, then resizes the lease to what the
    /// machine now holds. A refused resize keeps the lease's size.
    pub(super) fn change<R>(&mut self, change: impl FnOnce(&mut M) -> R) -> R {
        let result = change(&mut self.machine);
        let bytes = self.machine.lease_bytes();
        if self.lease.bytes() != bytes && self.lease.try_grow_to(bytes).is_err() {
            metrics::counter!("zakura.p2p.bpv1.propagation.lease_refused").increment(1);
            #[cfg(any(test, zakura_sim))]
            panic!("Propagation refused a {bytes}-byte BPv1 lease that its reserve covers (mem-5)");
        }
        result
    }

    /// The bytes the machine holds beyond its lease, which only a refused
    /// resize leaves.
    #[cfg(any(test, zakura_sim))]
    pub(super) fn unfunded_bytes(&self) -> u64 {
        self.machine
            .lease_bytes()
            .saturating_sub(self.lease.bytes())
    }
}

impl<M> Deref for Leased<M> {
    type Target = M;

    fn deref(&self) -> &M {
        &self.machine
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::NODE_PROFILE;

    /// The Mainnet reserve's terms at the default BPv1 config, which the
    /// specs quote, so a change to any of them shows here and in
    /// `docs/changelog/params.md`. Each of the eight owed verdicts holds a
    /// 2 MB raw block and its 24 MB decoded worst case.
    #[test]
    fn the_mainnet_reserve_terms_match_their_derivations() {
        let config = ZakuraBpv1Config::default();
        let coding = NODE_PROFILE.max_coding();
        assert_eq!(coding.encoded_bytes(), 2_735_488);
        assert_eq!(coder_scratch_bytes(&coding), 8_028_160);
        assert_eq!(ASSEMBLED_BLOCK_BYTES, 26_000_000);

        let reserve = PropagationReserve::new(&config, NODE_PROFILE);
        assert_eq!(
            reserve,
            PropagationReserve {
                // 32 MiB of parts, 8 MiB of each metadata budget, and 4 ×
                // (2,006,272 B of `HeaderMeta` + 2,735,488 B of encoding).
                table: 69_298_688,
                // 33 × (2,735,488 B of encoding + 2,048 B of paths).
                proposer: 90_338_688,
                // 8 × 26,000,000 B.
                assembled: 8 * ASSEMBLED_BLOCK_BYTES,
                // (2 × 2 stripe-job coders + 17 encoders) × 8,028,160 B.
                coder_scratch: 168_591_360,
            }
        );
        assert_eq!(reserve.total(), 536_228_736);
    }
}

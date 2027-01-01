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
    blocks::{BlockConfig, BlockTable},
    codec::{coder_holders, coder_work_bytes, encode_work_bytes},
    config::{ZakuraBpv1Config, BPV1_SESSION_HELD_OUTPUT_BYTES},
    overlap::overlap,
    peer::EARLY_CONTROL_BYTES,
    profile::{Profile, PART_PROOF_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH},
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
pub(super) const MAX_ENCODING_PATH_BYTES: u64 = (2 * W2_MAX_COMMITMENT_PATH_DEPTH * 32) as u64;

/// Two body buffers cover source serialization and verified output.
/// Allow 32 times the metadata cap for lookup tables, proof paths and the tree.
pub(super) const COMPACT_WORK_BYTES: u64 =
    2 * MAX_BLOCK_BYTES + 32 * super::compact::MAX_BYTES as u64;

/// The `Propagation` reserve's terms with BPv1 on.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PropagationReserve {
    /// What the block table retains: the part buffer budget, the pending and
    /// admitting metadata budgets, and a largest `HeaderMeta` and encoding
    /// per concurrent block ([`BlockTable::retained_bound`]).
    pub table: u64,
    /// The proposer's prepared encodings, as many encodes in flight, and one
    /// restore of an evicted encoding, including Merkle paths and compact metadata.
    /// [`ProposerState`] bounds the first two at [`MAX_PREPARED_ENCODINGS`]
    /// each.
    pub proposer: u64,
    /// Assembled blocks until their verdict: one per concurrent block, plus
    /// one per block a next block displaces (`bpv1-83`). A displaced block
    /// keeps its assembled block in the verifier until its verdict, and each
    /// block above the next height is displaced at most once
    /// ([`BlockTable::max_owed_verdicts`]).
    pub assembled: u64,
    /// Compact workers and Reed–Solomon work buffers including the stripe jobs' shared coders
    /// ([`coder_holders`] of [`coder_work_bytes`] each), and an encoder for
    /// each encode in flight and the restore ([`encode_work_bytes`]).
    pub coder_scratch: u64,
}

impl PropagationReserve {
    /// The reserve's terms for `config` under `profile`, on a node whose
    /// stripe checks code on `coding_threads` threads
    /// ([`coding_threads`](super::codec::coding_threads)).
    pub fn new(config: &ZakuraBpv1Config, profile: Profile, coding_threads: usize) -> Self {
        let block_config = BlockConfig {
            tree_use: overlap().tree_use,
            slices: overlap().slices,
            ..config.block_config(profile, Default::default())
        };
        let coding = profile.max_coding();
        // Widening usize to u64 is lossless on supported targets.
        let encodes = MAX_PREPARED_ENCODINGS as u64 + 1;
        let encodings = encodes + MAX_PREPARED_ENCODINGS as u64;
        // Widening usize to u64 is lossless on supported targets.
        let holders = coder_holders(config.decode_concurrency, coding_threads) as u64;
        let proposal_metadata = if config.compact_proposals {
            super::compact::MAX_BYTES as u64
        } else {
            0
        };
        let workers = if config.compact_reuse {
            block_config.max_concurrent_blocks as u64
        } else {
            0
        };
        Self {
            table: BlockTable::retained_bound(&block_config),
            proposer: encodings.saturating_mul(
                coding
                    .encoded_bytes()
                    .saturating_add(MAX_ENCODING_PATH_BYTES)
                    .saturating_add(proposal_metadata),
            ),
            // Widening usize to u64 is lossless on supported targets.
            assembled: (BlockTable::max_owed_verdicts(&block_config) as u64)
                .saturating_mul(ASSEMBLED_BLOCK_BYTES),
            coder_scratch: holders
                .saturating_mul(coder_work_bytes(&profile, coding_threads))
                .saturating_add(COMPACT_WORK_BYTES.saturating_mul(workers))
                .saturating_add(encodes.saturating_mul(encode_work_bytes(&profile))),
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
        let metadata = if overlap().parity {
            super::wire::METADATA_BUDGET.output
        } else {
            0
        };
        Self {
            receive: BPV1_CONTROL_BUDGET
                .receive
                .unsolicited
                .saturating_add(BPV1_DATA_BUDGET.receive.unsolicited)
                .saturating_add(metadata),
            session: BPV1_CONTROL_BUDGET
                .output
                .saturating_add(BPV1_DATA_BUDGET.output)
                .saturating_add(BPV1_SESSION_HELD_OUTPUT_BYTES)
                .saturating_add(metadata)
                .saturating_add(if overlap().parity {
                    u64::from(super::wire::METADATA_FRAME_CAP)
                } else {
                    0
                })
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

// The simulator build codes one column a check, so its figures differ.
#[cfg(all(test, not(zakura_sim)))]
mod tests {
    use super::*;
    use crate::zakura::bpv1::{config::DEFAULT_DECODE_CONCURRENCY, NODE_PROFILE};

    /// Check the published Mainnet terms and the private profiles independently.
    #[test]
    fn the_mainnet_reserve_terms_match_their_derivations() {
        let config = ZakuraBpv1Config::default();
        let (stripes, part, metadata, jobs, meta_budget): (u64, u64, u64, u64, u64) =
            match MAX_BLOCK_BYTES {
                32_000_000 => (8, 65_536, 73_725, 16, 20 << 20),
                64_000_000 => (16, 65_536, 163_837, 16, 20 << 20),
                128_000_000 => (31, 65_536, 327_677, 4, 20 << 20),
                256_000_000 => (62, 65_536, 589_821, 4, 20 << 20),
                4_000_000 => (1, 62_528, 65_533, 16, 16 << 20),
                _ => (1, 31_296, 65_533, 16, 16 << 20),
            };
        let encoded = stripes * 86 * (part + 512);
        let encoder = 64 * part;
        let part_budget = (32 << 20).max(4 * stripes * 86 * 65_536);
        assert_eq!(NODE_PROFILE.max_coding().encoded_bytes(), encoded);
        assert_eq!(encode_work_bytes(&NODE_PROFILE), encoder);
        assert_eq!(ASSEMBLED_BLOCK_BYTES, 13 * MAX_BLOCK_BYTES);

        for threads in [8, 32] {
            // Each stripe job codes four columns at once.
            let holders = coder_holders(config.decode_concurrency, threads);
            assert_eq!(holders, 4 * DEFAULT_DECODE_CONCURRENCY);
            // The widest column is a whole small part or a quarter of a large part.
            let column = 16_320.max(part.div_ceil(4 * 64) * 64);
            let coder = (128 + 64) * column;
            assert_eq!(coder_work_bytes(&NODE_PROFILE, threads), coder);
            let table = part_budget + meta_budget + 4 * (2_006_304 + metadata + encoded);
            let proposer = (2 * jobs + 1) * (encoded + 2_048);
            let assembled = 8 * ASSEMBLED_BLOCK_BYTES;
            let coder_scratch = holders as u64 * coder + (jobs + 1) * encoder;
            for compact_proposals in [false, true] {
                for compact_reuse in [false, true] {
                    let config = ZakuraBpv1Config {
                        compact_proposals,
                        compact_reuse,
                        ..config.clone()
                    };
                    let reserve = PropagationReserve::new(&config, NODE_PROFILE, threads);
                    let proposer =
                        proposer + u64::from(compact_proposals) * (2 * jobs + 1) * metadata;
                    let coder_scratch = coder_scratch
                        + u64::from(compact_reuse) * 4 * (2 * MAX_BLOCK_BYTES + 32 * metadata);
                    assert_eq!(
                        reserve,
                        PropagationReserve {
                            table,
                            proposer,
                            assembled,
                            coder_scratch
                        }
                    );
                    assert_eq!(
                        reserve.total(),
                        table + proposer + assembled + coder_scratch
                    );
                }
            }
        }
    }
}

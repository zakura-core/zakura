//! BPv1 funds concurrent recovery jobs, prepared proposals and queues
//! from the node's propagation reserve. Each session funds its stream
//! windows and output buffers from the session reserve.

use std::ops::Deref;

use zakura_chain::block::MAX_BLOCK_BYTES;
use zakura_node_services::block_memory::MAX_DECODED_BLOCK_BYTES;

use super::{
    blocks::BlockTable,
    config::{ZakuraBpv1Config, BPV1_SESSION_HELD_OUTPUT_BYTES},
    peer::EARLY_CONTROL_BYTES,
    profile::{Profile, PART_PROOF_BYTES},
    wire::{BPV1_CONTROL_BUDGET, BPV1_DATA_BUDGET, METADATA_BUDGET},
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

/// Two body buffers cover source serialization and verified output.
/// Allow 32 times the metadata cap for lookup tables, proof paths and the tree.
pub(super) const COMPACT_WORK_BYTES: u64 =
    2 * MAX_BLOCK_BYTES + 32 * super::compact::MAX_BYTES as u64;

/// Memory the node reserves for BPv1 propagation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PropagationReserve {
    /// Parity proposals, recovery jobs, queues and restore scratch in bytes.
    pub parity: u64,
}

impl PropagationReserve {
    /// The parity service sizes its queues and jobs from the build's block limit.
    /// Earlier profiles and decoder settings do not allocate additional workers.
    pub const fn new(
        _config: &ZakuraBpv1Config,
        _profile: Profile,
        _coding_threads: usize,
    ) -> Self {
        Self {
            parity: super::service::parity::RESERVE,
        }
    }

    /// The whole reserve in bytes.
    pub const fn total(&self) -> u64 {
        self.parity
    }
}

/// One BPv1 session's base, which `Consumer::Sessions` funds at admission.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct SessionBase {
    /// Unsolicited receive credit on all three streams. Pushes and pulled parts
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
                .saturating_add(BPV1_DATA_BUDGET.receive.unsolicited)
                .saturating_add(METADATA_BUDGET.receive.unsolicited),
            session: BPV1_CONTROL_BUDGET
                .output
                .saturating_add(BPV1_DATA_BUDGET.output)
                .saturating_add(METADATA_BUDGET.output)
                .saturating_add(BPV1_SESSION_HELD_OUTPUT_BYTES)
                .saturating_add(super::service::parity::SESSION_WRITES)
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
    pub(super) fn leased(&self, machine: BlockTable) -> LeasedTable {
        LeasedTable {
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
pub(super) struct LeasedTable {
    machine: BlockTable,
    lease: PoolLease,
}

impl LeasedTable {
    /// Runs `change` on the machine, then resizes the lease to what the
    /// machine now holds. A refused resize keeps the lease's size.
    pub(super) fn change<R>(&mut self, change: impl FnOnce(&mut BlockTable) -> R) -> R {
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

impl Deref for LeasedTable {
    type Target = BlockTable;

    fn deref(&self) -> &BlockTable {
        &self.machine
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::bpv1::{
        parity::WIDTH,
        service::parity::{PREPARED, RESERVE},
        test_support::propagation_pool,
        NODE_PROFILE,
    };

    #[test]
    fn production_reserve_funds_concurrent_parity_work_and_queues() {
        let config = ZakuraBpv1Config::default();
        let memory = Bpv1Memory::new(propagation_pool(&config, NODE_PROFILE));
        let stripes = (2 * MAX_BLOCK_BYTES).div_ceil(64 * WIDTH as u64).min(512);
        let receiver = stripes * 68 * WIDTH as u64 * 5 + (16 << 20);
        let proposal = stripes * 68 * (WIDTH as u64 + 128) + (2 << 20);

        let _receivers = [(); 4].map(|_| memory.lease(receiver).unwrap());
        let _cached = [(); PREPARED].map(|_| memory.lease(proposal).unwrap());
        let _scratch = memory.lease(MAX_BLOCK_BYTES).unwrap();
        let _restore = memory.lease(proposal).unwrap();
        let queues = RESERVE - 4 * receiver - (PREPARED as u64 + 1) * proposal - MAX_BLOCK_BYTES;
        assert!(queues > 0);
        let _queues = memory.lease(queues).unwrap();
        assert!(memory.lease(1).is_none());
    }
}

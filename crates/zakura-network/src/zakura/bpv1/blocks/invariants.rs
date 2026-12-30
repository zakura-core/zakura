//! `BlockTable` Watch invariants, checked by the
//! tests and the fuzz replay after every step.

use super::*;

/// The fuzz property that `bpv1_block` registers. Every failed invariant names it,
/// so a campaign reports which property broke.
const BLOCK_REPLAY: &str = "bpv1/block-replay";

impl BlockTable {
    /// Checks every `BlockTable` Watch invariant.
    pub fn assert_invariants(&self) {
        assert!(
            self.pending.len() <= MAX_PENDING_META_COUNT,
            "{BLOCK_REPLAY}: bpv1-11 pending meta count {} > cap {}",
            self.pending.len(),
            MAX_PENDING_META_COUNT
        );
        assert!(
            self.pending_bytes <= MAX_PENDING_META_BYTES,
            "{BLOCK_REPLAY}: bpv1-11 pending meta bytes {} > cap {}",
            self.pending_bytes,
            MAX_PENDING_META_BYTES
        );
        // Envelopes that running checks hold stay charged after their
        // entries leave.
        let recomputed_pending: usize = self
            .pending
            .values()
            .map(PendingMetaEntry::charged_bytes)
            .chain(self.pending_checks.values().copied())
            .sum();
        assert_eq!(
            self.pending_bytes, recomputed_pending,
            "{BLOCK_REPLAY}: pending_bytes accounting mismatch"
        );

        for entry in self.pending.values() {
            let (held, _) = self.pending_held_by(entry.from_peer);
            assert!(
                held <= MAX_PENDING_META_PER_PEER,
                "{BLOCK_REPLAY}: bpv1-11 peer holds {held} pending meta > cap {}",
                MAX_PENDING_META_PER_PEER
            );
        }
        assert!(
            self.admitting.len() <= MAX_ADMITTING_META_COUNT,
            "{BLOCK_REPLAY}: bpv1-10 admitting meta count {} > cap {}",
            self.admitting.len(),
            MAX_ADMITTING_META_COUNT
        );
        assert!(
            self.admitting_bytes() <= MAX_ADMITTING_META_BYTES,
            "{BLOCK_REPLAY}: bpv1-10 admitting meta bytes {} > cap {}",
            self.admitting_bytes(),
            MAX_ADMITTING_META_BYTES
        );
        assert!(self.compact_jobs.len() <= self.config.max_concurrent_blocks);
        assert!(
            self.compact_jobs
                .values()
                .map(|(_, charge)| charge)
                .sum::<u64>()
                <= self.config.part_buffer_bytes
        );

        // Each stripe's verifying counts are its part charges by slot.
        for (block_id, block) in &self.blocks {
            let mut charged: HashMap<(u32, u32), u32> = HashMap::new();
            if let Some(total) = block.pending_bytes_cache {
                assert_eq!(total, block.part_charges.values().sum::<u64>());
            }
            for &(index, _, _) in block.part_charges.keys() {
                if let Some(at) = block.meta.coding.split_index(index) {
                    *charged.entry(at).or_default() += 1;
                }
            }
            // A stripe job's input charge is its stripe's share of the
            // block's stored charge.
            assert_eq!(
                block.stored_charge,
                block.stripes.iter().map(|st| st.stored_charge).sum::<u64>(),
                "{BLOCK_REPLAY}: stored charge of {block_id:?} differs from its stripes' sum"
            );
            for (s_idx, st) in block.stripes.iter().enumerate() {
                for (&slot, &count) in &st.verifying {
                    assert_eq!(
                        charged.remove(&(s_idx as u32, slot)),
                        Some(count),
                        "{BLOCK_REPLAY}: verifying count of {block_id:?} stripe {s_idx} slot {slot}"
                    );
                }
            }
            assert!(
                charged.is_empty(),
                "{BLOCK_REPLAY}: part charges of {block_id:?} without a verifying count: {charged:?}"
            );
        }
        // bpv1-52: charged part bytes stay within the part buffer budget.
        assert!(
            self.part_buffer_bytes() <= self.config.part_buffer_bytes,
            "{BLOCK_REPLAY}: bpv1-52 part buffer {} > budget {}",
            self.part_buffer_bytes(),
            self.config.part_buffer_bytes
        );

        // The `Propagation` lease the IO shell holds covers every retained
        // byte, and the reserve sized from `retained_bound` covers the lease.
        assert!(
            self.retained_bytes() <= self.lease_bytes()
                && self.lease_bytes() <= Self::retained_bound(&self.config),
            "{BLOCK_REPLAY}: retained bytes {} > lease {} or lease > bound {}",
            self.retained_bytes(),
            self.lease_bytes(),
            Self::retained_bound(&self.config)
        );

        // bpv1-50: every indexed header, unknown-parent, or commitment job
        // belongs to its admitting or pending entry, so finished or abandoned
        // work leaves no lease.
        for (work_id, block_id) in &self.work_to_block {
            assert!(
                self.admitting
                    .get(block_id)
                    .is_some_and(|entry| entry.work_id == *work_id)
                    || self
                        .pending
                        .get(block_id)
                        .is_some_and(|entry| entry.checking == Some(*work_id)),
                "{BLOCK_REPLAY}: bpv1-50 work index holds a job no entry owns"
            );
        }

        let non_retired = self
            .blocks
            .values()
            .filter(|b| b.phase != BlockPhase::Retired)
            .count();
        assert!(
            non_retired <= self.config.max_concurrent_blocks,
            "{BLOCK_REPLAY}: concurrent non-retired blocks {} > cap {}",
            non_retired,
            self.config.max_concurrent_blocks
        );

        // mem-5: the reserve funds every assembled block until its verdict.
        let verdicts = self
            .blocks
            .values()
            .filter(|b| b.verify_work_id.is_some())
            .count()
            .saturating_add(self.owed_verdicts.len());
        assert!(
            verdicts <= Self::max_owed_verdicts(&self.config),
            "{BLOCK_REPLAY}: owed verdicts {} > bound {}",
            verdicts,
            Self::max_owed_verdicts(&self.config)
        );

        for block in self.blocks.values() {
            if block.phase == BlockPhase::Retired {
                assert!(block.meta.compact.is_none() && block.compact_work.is_none());
                assert_eq!(
                    block.retained_part_count(),
                    0,
                    "{BLOCK_REPLAY}: bpv1-46 retired block must hold zero part buffers"
                );
                assert!(
                    !block.body_claimed,
                    "{BLOCK_REPLAY}: retired block must not hold body claim"
                );
                assert_eq!(
                    block.charged_bytes(),
                    0,
                    "{BLOCK_REPLAY}: retired block must hold no part charges"
                );
                // bpv1-50: retirement returns every worker lease.
                assert!(
                    block.verify_work_id.is_none()
                        && block.stripes.iter().all(|st| st.job.is_none()),
                    "{BLOCK_REPLAY}: bpv1-50 retired block still holds worker leases"
                );
                continue;
            }
            if block.phase == BlockPhase::Fallback {
                assert_eq!(block.repair_round, 0);
                assert!(!block.body_claimed);
            }
            // bpv1-63: only a verifying block has a submission in flight, or a
            // collecting block whose body the verifier got from the pool.
            assert!(
                block.verify_work_id.is_none()
                    || block.phase == BlockPhase::Verifying
                    || (block.phase == BlockPhase::Collecting && block.from_pool),
                "{BLOCK_REPLAY}: bpv1-63 a {:?} block holds a verifier submission",
                block.phase
            );
            assert!(
                block.pool_body.is_none()
                    || (block.phase == BlockPhase::Collecting && block.verify_work_id.is_none()),
                "{BLOCK_REPLAY}: a {:?} block still holds pool transactions",
                block.phase
            );
            // bpv1-82: every verifying block has a verification deadline.
            assert!(
                block.phase != BlockPhase::Verifying || block.verify_deadline.is_some(),
                "{BLOCK_REPLAY}: bpv1-82 a verifying block has no deadline"
            );
            for st in &block.stripes {
                // Only a collecting block owes parts, so only its claims and
                // pending pushes hold a peer's pull room.
                assert!(
                    block.phase == BlockPhase::Collecting
                        || (st.claims.is_empty() && st.incoming.is_empty()),
                    "{BLOCK_REPLAY}: a {:?} block holds pull claims or pending pushes",
                    block.phase
                );
                // bpv1-28 budgets pulls. A decode may end with more than `k`
                // parts held, and a `Fallback` block keeps them to serve but
                // pulls nothing, so only a collecting stripe is bound.
                if block.phase == BlockPhase::Collecting && !st.assemblable && !st.decoding() {
                    assert!(
                        st.held_count.saturating_add(st.claims.len() as u32) <= block.meta.coding.k,
                        "{BLOCK_REPLAY}: bpv1-28 held ({}) + pending ({}) > k ({})",
                        st.held_count,
                        st.claims.len(),
                        block.meta.coding.k
                    );
                }
                // Padding slots (decision-18) count as held without a stored part.
                let k = block.meta.coding.k;
                let actual_held = (0..block.meta.coding.n)
                    .filter(|&slot| st.has(slot, k))
                    .count() as u32;
                assert_eq!(
                    actual_held, st.held_count,
                    "{BLOCK_REPLAY}: held_count accounting mismatch"
                );
                assert!(
                    (st.padding_from..k).all(|slot| st.held[slot as usize].is_none()),
                    "{BLOCK_REPLAY}: a padding slot never stores a part"
                );
                // bpv1-64 / bpv1-69: a pending seed or push names an unheld,
                // unclaimed slot.
                for &slot in st.incoming.keys() {
                    assert!(
                        !st.has(slot, k) && !st.claims.contains_key(&slot),
                        "{BLOCK_REPLAY}: bpv1-64 pending push on a held or claimed slot"
                    );
                }
            }
        }
    }
}

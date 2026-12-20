//! Node-wide owners for work that legacy TCP peers can start.
//!
//! # Capacity and progress contract
//!
//! Nothing in this module waits, so no caller can wait for capacity while it holds a
//! lock or an earlier reservation. Each limit acts only on work that a conformant
//! peer cannot be waiting for:
//!
//! | Owner | Refusal |
//! | --- | --- |
//! | [`InboundBudget::try_charge`] | Unsolicited work drops, as it does when a queue is full. |
//! | [`InboundBudget::charge_committed`] | Never refuses. A response the node asked for cannot wait or drop without timing out a conformant peer. |
//!
//! # Static partitions
//!
//! Two limits need no counter here, because their callers' own limits derive them.
//!
//! **Inbound service calls (C.1 to C.4, C.9 to C.11, L.mempool).** Every caller holds
//! a clone of one inbound service. One call per TCP connection can run at once,
//! because `Connection` awaits each call before it reads the next message.
//! `peerset_total_connection_limit` bounds the connections.
//!
//! Every request kind therefore has at most `peerset_total_connection_limit` calls at
//! once. A semaphore of that size per kind could never refuse a conformant caller, so
//! this module has none. The `LoadShed`
//! buffer in `zakurad` sheds calls above its queue, and the state's read pools own each
//! lookup's backend work, including work that outlives a dropped caller.
//!
//! `a_tcp_connection_runs_one_inbound_call_at_a_time` tests this boundary.
//!
//! **TCP handshakes (L.handshake).** The `ActiveConnectionCounter`s own the aggregate
//! bound. The accept loop and the crawler reserve a connection before its handshake
//! starts, and they stop at their limits, so `peerset_total_connection_limit` bounds
//! the unfinished handshakes. `HANDSHAKE_TIMEOUT` ends each one. The codec's handshake
//! body limit bounds its buffer, and the user-agent limit bounds its decoded `version`.
//!
//! The `crawler_peer_limit_*` and `listener_peer_limit_*` tests exercise the counters.
//! `the_handshake_limit_covers_every_command` and `a_long_user_agent_stops_at_its_length`
//! exercise the codec's limits.

use std::sync::Arc;

use zakura_rt::sync::atomic::{AtomicU64, Ordering};

/// Decoded `block` and `tx` bytes that unsolicited TCP work may retain across this node,
/// from decoding until the connection hands the payload to the inbound service or to
/// its client.
///
/// Later owners, such as mempool verification, keep the decoded payload outside this
/// budget. A connection handles one message at a time, so this bound applies only to a
/// node whose connections all hold large transactions at once. This is an unmeasured
/// choice.
pub(crate) const TCP_INBOUND_RETAINED_BYTES: u64 = 128 * 1024 * 1024;

/// The heap bytes of a vector's own allocation.
pub(crate) fn vec_retained_bytes<T>(items: &Vec<T>) -> u64 {
    // Widening usize to u64 is lossless on supported targets.
    items.capacity().saturating_mul(std::mem::size_of::<T>()) as u64
}

/// Decoded bytes one budget's unsolicited work may retain.
///
/// This is one partition of the node's decoded ingress. Each budget has one owner, so
/// a flood on one protocol cannot refuse a conformant request on the other.
#[derive(Clone, Debug)]
pub(crate) struct InboundBudget {
    used: Arc<AtomicU64>,
    capacity: u64,
}

impl InboundBudget {
    /// Create one budget. Clones share its capacity.
    pub(crate) fn new(capacity: u64) -> Self {
        Self {
            used: Arc::new(AtomicU64::new(0)),
            capacity,
        }
    }

    /// Charge `bytes` now, or nothing. A larger item clamps to the whole budget, so
    /// it can still enter an idle budget. An empty item always enters.
    // Rust 1.99 deprecates std's `fetch_update` for `try_update`, which the
    // 1.97 MSRV lacks. The simulator's atomic keeps its own `fetch_update`.
    #[allow(deprecated)]
    pub(crate) fn try_charge(&self, bytes: u64) -> Option<InboundCharge> {
        let bytes = bytes.min(self.capacity);
        if bytes == 0 {
            return Some(self.charge_of(0));
        }
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.capacity)
            })
            .ok()
            .map(|_| self.charge_of(bytes))
    }

    /// Charge the exact `bytes` of work the node already committed to, even above the
    /// capacity. Unsolicited work then refuses until this charge ends.
    ///
    /// The caller bounds this work itself. A TCP connection has one outstanding
    /// request and serves one request at a time. Additions saturate at `u64::MAX`
    /// and record only the delta added to `used`, keeping `used` equal to the sum
    /// of live charges without wrapping.
    #[allow(deprecated)]
    pub(crate) fn charge_committed(&self, bytes: u64) -> InboundCharge {
        if bytes == 0 {
            return self.charge_of(0);
        }
        match self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let next = used.saturating_add(bytes);
                (next != used).then_some(next)
            }) {
            Ok(prev) => self.charge_of(prev.saturating_add(bytes) - prev),
            Err(_) => self.charge_of(0),
        }
    }

    fn charge_of(&self, bytes: u64) -> InboundCharge {
        InboundCharge {
            used: self.used.clone(),
            bytes,
        }
    }

    /// Bytes currently charged.
    #[cfg(test)]
    pub(crate) fn used(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    /// Bytes that unsolicited work can still charge.
    #[cfg(test)]
    pub(crate) fn available(&self) -> u64 {
        self.capacity.saturating_sub(self.used())
    }
}

/// Bytes charged to one [`InboundBudget`] until this charge drops.
#[derive(Debug)]
pub(crate) struct InboundCharge {
    used: Arc<AtomicU64>,
    bytes: u64,
}

impl InboundCharge {
    /// Combine `other`, which must come from this charge's budget.
    pub(crate) fn merge(&mut self, mut other: InboundCharge) {
        debug_assert!(Arc::ptr_eq(&self.used, &other.used));
        debug_assert!(self.bytes.checked_add(other.bytes).is_some());
        self.bytes = self.bytes.saturating_add(other.bytes);
        other.bytes = 0;
    }
}

impl Drop for InboundCharge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.used.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A budget admits within its capacity and refuses without changing its charge.
    #[test]
    fn a_saturated_budget_refuses_unsolicited_work() {
        let budget = InboundBudget::new(10);
        let held = budget.try_charge(6).expect("the budget is idle");
        assert!(budget.try_charge(5).is_none());
        assert_eq!(budget.used(), 6);
        drop(held);
        assert_eq!(budget.used(), 0);
    }

    /// A committed charge exceeds the capacity instead of refusing or waiting, and
    /// unsolicited work refuses until the committed charge ends.
    #[test]
    fn committed_work_is_charged_above_the_capacity() {
        let budget = InboundBudget::new(10);
        let mut committed = budget.charge_committed(25);
        committed.merge(budget.charge_committed(5));
        assert_eq!(budget.used(), 30);
        assert_eq!(budget.available(), 0);
        assert!(budget.try_charge(1).is_none());
        assert!(
            budget.try_charge(0).is_some(),
            "an empty item always enters"
        );
        drop(committed);
        assert_eq!(budget.used(), 0);
        assert!(budget.try_charge(1).is_some());
    }

    /// A budget clamps an item larger than itself, so the item enters when idle.
    #[test]
    fn the_inbound_budget_clamps_one_oversized_item() {
        let budget = InboundBudget::new(10);
        let held = budget
            .try_charge(u64::MAX)
            .expect("an idle budget admits it");
        assert_eq!(budget.available(), 0);
        assert!(budget.try_charge(1).is_none());
        drop(held);
        assert_eq!(budget.available(), 10);
    }

    /// Committed charges near `u64::MAX` saturate without wrapping `used`, continue
    /// refusing unsolicited work, and release back to zero cleanly after `merge`.
    #[test]
    fn committed_charges_saturate_without_wrapping_or_leaking_on_merge() {
        let budget = InboundBudget::new(10);
        let mut first = budget.charge_committed(u64::MAX - 5);
        let second = budget.charge_committed(10);
        let third = budget.charge_committed(10);

        assert_eq!(budget.used(), u64::MAX);
        assert_eq!(budget.available(), 0);
        assert!(
            budget.try_charge(1).is_none(),
            "a saturated budget must never wrap and admit unsolicited work"
        );

        first.merge(second);
        first.merge(third);
        drop(first);

        assert_eq!(
            budget.used(),
            0,
            "dropping merged saturated charges must not leak accounting"
        );
        assert_eq!(budget.available(), 10);
        assert!(budget.try_charge(1).is_some());
    }
}

//! Per-peer delivery of the latest local serving range.

use super::{regulated::status_sender::announces_new_tip, BlockSyncStatus, Duration, Instant};

const QUEUE_RETRY_INTERVAL: Duration = Duration::from_millis(100);

/// A queued frame is the delivery boundary of the ordered, reliable stream.
/// This tracks whether the peer still needs the latest local status, and when
/// another attempt can succeed. The connection's Status cadence owns pacing and
/// the unsent value, so a failed attempt leaves no stale retry payload here.
#[derive(Debug)]
pub(super) struct StatusDelivery {
    last_queued: Option<BlockSyncStatus>,
    retry_at: Instant,
    /// The Status a cadence deferral held back, and when. A Status with a
    /// higher tip is due at once, since the connection's cadence sends a new
    /// tip a second after the previous Status, not a correction's 30 s later.
    deferred: Option<(BlockSyncStatus, Instant)>,
}

impl StatusDelivery {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            last_queued: None,
            retry_at: now,
            deferred: None,
        }
    }

    /// A send is due only while a range change or handshake remains pending.
    pub(super) fn next_deadline(
        &self,
        latest: BlockSyncStatus,
        received_status: bool,
    ) -> Option<Instant> {
        if self.last_queued == Some(latest) && received_status {
            return None;
        }
        match self.deferred {
            Some((deferred, deferred_at)) if announces_new_tip(Some(&deferred), &latest) => {
                Some(self.retry_at.min(deferred_at))
            }
            _ => Some(self.retry_at),
        }
    }

    /// `status` entered the connection's queue at `now`.
    ///
    /// Any earlier deadline belonged to a Status this one supersedes, so the
    /// next change is due at once and the connection's cadence decides when it
    /// may go out. A held-over deadline would hold a later tip until a
    /// correction's 30 s interval.
    pub(super) fn queued(&mut self, status: BlockSyncStatus, now: Instant) {
        self.last_queued = Some(status);
        self.retry_at = now;
        self.deferred = None;
    }

    /// The cadence held back `status` at `now` and allows the next send at `at`.
    pub(super) fn deferred_until(&mut self, status: BlockSyncStatus, now: Instant, at: Instant) {
        self.retry_at = at;
        self.deferred = Some((status, now));
    }

    /// Back off a full queue or an unwritten previous Status without waiting
    /// for the next cadence interval.
    ///
    /// This drops any cadence deferral, whose time has passed, so a new tip
    /// waits for the back-off instead of retrying at once.
    pub(super) fn queue_full(&mut self, now: Instant) {
        self.retry_at = now + QUEUE_RETRY_INTERVAL;
        self.deferred = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::block_sync::{block, MAX_BS_RESPONSE_BYTES};

    fn status(low: u32, high: u32) -> BlockSyncStatus {
        BlockSyncStatus {
            servable_low: block::Height(low),
            servable_high: block::Height(high),
            tip_hash: block::Hash([0; 32]),
            max_blocks_per_response: 1,
            max_inflight_requests: 1,
            max_response_bytes: MAX_BS_RESPONSE_BYTES,
        }
    }

    #[test]
    fn a_deferred_correction_retries_at_the_cadence_deadline() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        let initial = status(1_000, 6_000);
        assert_eq!(delivery.next_deadline(initial, true), Some(now));
        delivery.queued(initial, now);
        assert_eq!(delivery.next_deadline(initial, true), None);
        let correction = status(1_000, 6_001);
        assert_eq!(delivery.next_deadline(correction, true), Some(now));
        let cadence = now + Duration::from_secs(30);
        delivery.deferred_until(correction, now, cadence);
        assert_eq!(delivery.next_deadline(correction, true), Some(cadence));
        // A pruning change or a lower tip keeps the deferral.
        let pruned = status(1_000, 5_999);
        assert_eq!(delivery.next_deadline(pruned, true), Some(cadence));
        let pruned = status(1_001, 6_001);
        assert_eq!(delivery.next_deadline(pruned, true), Some(cadence));
        // A new tip is due at once; the connection's cadence decides when it
        // may go out.
        let new_tip = status(1_000, 6_002);
        assert_eq!(delivery.next_deadline(new_tip, true), Some(now));
        delivery.queued(correction, now);
        assert_eq!(delivery.next_deadline(correction, true), None);
    }

    #[test]
    fn queue_pressure_retries_the_latest_range_at_its_own_deadline() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        let initial = status(1_000, 6_000);
        delivery.queued(initial, now);
        let full_at = now + Duration::from_secs(30);
        delivery.queue_full(full_at);
        let latest = status(1_002, 6_002);
        let deadline = full_at + QUEUE_RETRY_INTERVAL;
        assert_eq!(delivery.next_deadline(latest, true), Some(deadline));
        assert_eq!(delivery.last_queued, Some(initial));

        delivery.queue_full(deadline);
        assert_eq!(
            delivery.next_deadline(latest, true),
            Some(deadline + QUEUE_RETRY_INTERVAL)
        );
        delivery.queued(latest, now);
        assert_eq!(delivery.next_deadline(latest, true), None);
    }

    /// Queue pressure on a new tip backs off instead of reusing an older
    /// cadence deferral, whose time is already past.
    #[test]
    fn queue_pressure_after_a_deferral_backs_off_a_new_tip() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        delivery.queued(status(1_000, 6_000), now);
        let deferred = status(1_000, 6_001);
        delivery.deferred_until(deferred, now, now + Duration::from_secs(1));
        let new_tip = status(1_000, 6_002);
        let pressure_at = now + Duration::from_secs(2);
        assert_eq!(delivery.next_deadline(new_tip, true), Some(now));

        delivery.queue_full(pressure_at);
        assert_eq!(
            delivery.next_deadline(new_tip, true),
            Some(pressure_at + QUEUE_RETRY_INTERVAL)
        );
    }

    /// A tip that goes out early past a deferred correction leaves no deadline
    /// behind: the next tip is due at once, not at the correction's interval.
    #[test]
    fn an_early_tip_clears_a_superseded_correction_deadline() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        delivery.queued(status(1_000, 6_000), now);
        let correction = status(1_001, 6_000);
        let cadence = now + Duration::from_secs(30);
        delivery.deferred_until(correction, now, cadence);

        let tip_at = now + Duration::from_secs(2);
        let tip = status(1_001, 6_001);
        assert_eq!(delivery.next_deadline(tip, true), Some(now));
        delivery.queued(tip, tip_at);

        let next_tip = status(1_001, 6_002);
        assert_eq!(delivery.next_deadline(next_tip, true), Some(tip_at));
    }

    #[test]
    fn unchanged_status_retries_only_until_the_peer_supplies_its_status() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        let latest = status(1_000, 6_000);
        assert_eq!(delivery.next_deadline(latest, false), Some(now));
        delivery.queued(latest, now);
        // The handshake keeps an unchanged Status due. The connection's cadence
        // paces the resend; see the reactor test for that deferral.
        assert_eq!(delivery.next_deadline(latest, false), Some(now));
        assert_eq!(delivery.next_deadline(latest, true), None);
    }

    #[test]
    fn returning_to_the_queued_range_cancels_a_failed_correction() {
        let now = Instant::now();
        let mut delivery = StatusDelivery::new(now);
        let initial = status(1_000, 6_000);
        delivery.queued(initial, now);
        delivery.queue_full(now);
        assert!(delivery.next_deadline(status(1_001, 6_001), true).is_some());
        assert_eq!(delivery.next_deadline(initial, true), None);
    }
}

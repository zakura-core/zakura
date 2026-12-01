//! Status cadence and the latest received advertisement live with the connection.

use zakura_rt::{
    sync::{Mutex, PoisonError},
    time::Instant,
};

use super::wire::Message;
use crate::zakura::{
    block_sync::{state::RateMeter, BlockSyncStatus, MSG_BS_STATUS},
    regulation::{CadenceSendError, CadenceSender, RowSend},
    FramedSend, OrderedSendError,
};
use std::time::Duration;

/// The soonest a Status that announces no new tip follows the previous
/// Status. A new tip follows the row's one-second cadence instead.
const CORRECTION_INTERVAL: Duration = Duration::from_secs(30);

/// Whether `latest` announces blocks that `previous` did not: a higher
/// servable tip. A lower tip or a pruned low end is a correction and waits
/// for [`CORRECTION_INTERVAL`].
///
/// A different tip block at the same height is not a new tip. Receivers do not
/// act on `tip_hash`, but every Status they apply still makes their reactor
/// recompute candidate state, so sending hash-only changes every second would
/// cost peers work for nothing.
pub(in crate::zakura::block_sync) fn announces_new_tip(
    previous: Option<&BlockSyncStatus>,
    latest: &BlockSyncStatus,
) -> bool {
    previous.is_none_or(|previous| latest.servable_high > previous.servable_high)
}

/// What one attempt did with the latest local Status.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum StatusSend {
    Queued,
    /// The connection's cadence allows the next Status at this instant.
    /// This is legal pacing, not queue pressure.
    Deferred(Instant),
    /// The previous Status frame has not finished its transport write.
    Unwritten,
    /// The stream's outbound queue has no free slot.
    QueueFull,
}

/// How a connection paces the Status frames it receives. A stream-6
/// replacement resumes this pacing, so a reopened stream gets no fresh
/// Status allowance.
#[derive(Clone, Debug)]
pub(in crate::zakura::block_sync) struct InboundStatusPacing {
    /// Paces Status application, with one extra range change per window.
    pub(in crate::zakura::block_sync) apply_meter: RateMeter,
    /// Paces our Status replies.
    pub(in crate::zakura::block_sync) reply_meter: RateMeter,
    /// Whether the current window still allows one immediate range change.
    pub(in crate::zakura::block_sync) range_bypass_available: bool,
    /// The latest received Status that the apply meter deferred.
    pub(in crate::zakura::block_sync) pending: Option<BlockSyncStatus>,
}

/// The inbound Status state that outlives one stream-6 session.
#[derive(Clone, Debug)]
pub(in crate::zakura::block_sync) struct ReceivedStatus {
    /// The last Status that a routine applied. It was paced when it arrived,
    /// so a replacement routine applies it again without spending a meter.
    pub(in crate::zakura::block_sync) applied: BlockSyncStatus,
    pub(in crate::zakura::block_sync) pacing: InboundStatusPacing,
}

#[derive(Debug)]
pub(crate) struct StatusSender {
    sender: Mutex<OutboundStatus>,
    received: Mutex<StoredStatus>,
    max_inflight_requests: u32,
    /// How long a Status that announces no new tip waits after the previous one.
    correction_interval: Duration,
}

/// The outbound Status cadence and the tip of the last Status it queued.
#[derive(Debug)]
struct OutboundStatus {
    cadence: CadenceSender<Message>,
    /// The last Status queued, as given before the serving limit applied.
    queued: Option<BlockSyncStatus>,
}

/// The stored inbound Status state and the routine generation that owns it.
#[derive(Debug, Default)]
struct StoredStatus {
    /// The newest routine generation that read or wrote the state. A
    /// replacement cancels its predecessor without waiting for it, so the
    /// state refuses writes from an older generation.
    owner: u64,
    status: Option<ReceivedStatus>,
}

impl StatusSender {
    /// A connection's sender, advertising at most `max_inflight_requests`; see
    /// [`super::session::serving_max_inflight_requests`]. A Status that
    /// announces no new tip waits at least `interval` after the previous one,
    /// or [`CORRECTION_INTERVAL`] if that is longer.
    pub(crate) fn new(max_inflight_requests: u32, interval: Duration) -> Self {
        Self {
            sender: Mutex::new(OutboundStatus {
                cadence: CadenceSender::new(),
                queued: None,
            }),
            received: Mutex::new(StoredStatus::default()),
            max_inflight_requests,
            correction_interval: CORRECTION_INTERVAL.max(interval),
        }
    }

    /// `status` as this connection sends it, with the serving in-flight limit applied.
    pub(crate) fn advertised(&self, status: BlockSyncStatus) -> BlockSyncStatus {
        BlockSyncStatus {
            max_inflight_requests: status.max_inflight_requests.min(self.max_inflight_requests),
            ..status
        }
    }

    /// Store this connection's inbound Status pacing for a later stream-6
    /// session, with the Status just applied, if any. Pacing without an
    /// applied Status has nothing to resume, so it is not kept. A write from
    /// a `generation` older than the state's owner changes nothing, so a
    /// cancelled routine cannot restore pacing its replacement already spent.
    pub(in crate::zakura::block_sync) fn record_received(
        &self,
        generation: u64,
        applied: Option<BlockSyncStatus>,
        pacing: InboundStatusPacing,
    ) {
        let mut stored = self.received.lock().unwrap_or_else(PoisonError::into_inner);
        if generation < stored.owner {
            return;
        }
        stored.owner = generation;
        match (applied, stored.status.as_mut()) {
            (Some(applied), _) => stored.status = Some(ReceivedStatus { applied, pacing }),
            (None, Some(received)) => received.pacing = pacing,
            (None, None) => {}
        }
    }

    /// The inbound Status state that an earlier stream-6 session stored.
    /// Reading makes `generation` the owner, so later writes from older
    /// routines are refused. An older `generation` reads nothing.
    pub(in crate::zakura::block_sync) fn received(
        &self,
        generation: u64,
    ) -> Option<ReceivedStatus> {
        let mut stored = self.received.lock().unwrap_or_else(PoisonError::into_inner);
        if generation < stored.owner {
            return None;
        }
        stored.owner = generation;
        stored.status.clone()
    }

    /// Replace the pending Status and queue it if the cadence allows.
    ///
    /// A Status that [announces a new tip](announces_new_tip) over the last
    /// queued one goes out once the row's one-second interval has passed.
    /// Other changes, such as pruning, wait for the correction interval.
    pub(crate) fn try_send(
        &self,
        status: BlockSyncStatus,
        send: &FramedSend,
    ) -> Result<StatusSend, OrderedSendError> {
        let mut sender = self.sender.lock().unwrap_or_else(PoisonError::into_inner);
        let OutboundStatus { cadence, queued } = &mut *sender;
        cadence
            .update(Message::Status(self.advertised(status)))
            .map_err(|error| OrderedSendError::Encode(error.into()))?;
        let row = u16::from(MSG_BS_STATUS);
        let sent = if announces_new_tip(queued.as_ref(), &status) {
            cadence.send_row(row, send)
        } else {
            cadence.send_row_after(row, send, self.correction_interval)
        };
        if sent == Ok(RowSend::Queued) {
            *queued = Some(status);
        }
        match sent {
            Ok(RowSend::Queued) => Ok(StatusSend::Queued),
            Ok(RowSend::DeferredUntil(at)) => Ok(StatusSend::Deferred(at)),
            Ok(RowSend::Unwritten) => Ok(StatusSend::Unwritten),
            Ok(RowSend::QueueFull) => Ok(StatusSend::QueueFull),
            Ok(RowSend::Idle) => unreachable!("the Status row was updated above"),
            Err(CadenceSendError::Closed) => Err(OrderedSendError::Closed),
            Err(error) => Err(OrderedSendError::Encode(error.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{super::wire::RULES, *};
    use crate::zakura::{block_sync::BlockSyncMessage, framed_channel, Cadence, MessageRole};
    use std::{sync::Arc, time::Duration};
    use zakura_chain::block;

    /// The Status row's cadence, which every receiver observes.
    const STATUS_CADENCE: Cadence = match RULES[0].role {
        MessageRole::Announcement { cadence } => cadence,
        _ => panic!("the first block-sync row is the Status announcement"),
    };

    #[tokio::test(start_paused = true)]
    async fn replacements_and_range_corrections_share_the_connection_cadence() {
        let sender = Arc::new(StatusSender::new(u32::MAX, Duration::ZERO));
        let (old_send, mut old_recv) = framed_channel(4);
        let original = BlockSyncStatus {
            servable_high: block::Height(10),
            ..BlockSyncStatus::default()
        };
        let sent_at = Instant::now();
        assert_eq!(
            sender.try_send(original, &old_send).unwrap(),
            StatusSend::Queued
        );
        old_recv.recv().await.unwrap();
        let replacement = sender.clone();
        let (new_send, mut new_recv) = framed_channel(4);
        let correction = BlockSyncStatus {
            servable_high: block::Height(3),
            ..original
        };
        // A cadence deferral is legal pacing, not queue pressure.
        let due = StatusSend::Deferred(sent_at + Duration::from_secs(30));
        assert_eq!(replacement.try_send(correction, &new_send).unwrap(), due);
        tokio::time::advance(Duration::from_secs(29)).await;
        assert_eq!(replacement.try_send(correction, &new_send).unwrap(), due);
        assert!(new_recv.try_recv().is_err());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            replacement.try_send(correction, &new_send).unwrap(),
            StatusSend::Queued
        );
        assert_eq!(
            BlockSyncMessage::decode_frame(new_recv.recv().await.unwrap()).unwrap(),
            BlockSyncMessage::Status(correction)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_status_writer_retains_only_one_frame_and_the_latest_update() {
        let sender = StatusSender::new(u32::MAX, Duration::ZERO);
        let (send, mut recv) = framed_channel(8);
        sender.try_send(BlockSyncStatus::default(), &send).unwrap();
        for height in 1..=50 {
            tokio::time::advance(Duration::from_secs(30)).await;
            assert_eq!(
                sender
                    .try_send(
                        BlockSyncStatus {
                            servable_high: block::Height(height),
                            ..BlockSyncStatus::default()
                        },
                        &send
                    )
                    .unwrap(),
                StatusSend::Unwritten
            );
        }
        assert_eq!(
            send.capacity(),
            7,
            "one unwritten frame survives repeated updates"
        );
        recv.recv().await.unwrap();
        let latest = BlockSyncStatus {
            servable_high: block::Height(50),
            ..BlockSyncStatus::default()
        };
        sender.try_send(latest, &send).unwrap();
        assert_eq!(
            BlockSyncMessage::decode_frame(recv.recv().await.unwrap()).unwrap(),
            BlockSyncMessage::Status(latest)
        );
    }

    /// A configured interval longer than the correction interval slows
    /// corrections, and a shorter one cannot speed them up. Neither holds a
    /// new tip past the row's cadence.
    #[tokio::test(start_paused = true)]
    async fn a_configured_interval_only_slows_corrections() {
        for (configured, interval) in [
            (Duration::from_secs(1), CORRECTION_INTERVAL),
            (Duration::from_secs(60), Duration::from_secs(60)),
        ] {
            let sender = StatusSender::new(u32::MAX, configured);
            let (send, mut recv) = framed_channel(4);
            let sent_at = Instant::now();
            let status = BlockSyncStatus::default();
            assert_eq!(sender.try_send(status, &send).unwrap(), StatusSend::Queued);
            recv.recv().await.unwrap();
            assert_eq!(
                sender.try_send(status, &send).unwrap(),
                StatusSend::Deferred(sent_at + interval)
            );
            tokio::time::advance(STATUS_CADENCE.send_interval).await;
            assert_eq!(
                sender.try_send(at(1, 1), &send).unwrap(),
                StatusSend::Queued
            );
            recv.recv().await.unwrap();
            tokio::time::advance(interval).await;
            assert_eq!(
                sender.try_send(at(1, 1), &send).unwrap(),
                StatusSend::Queued
            );
        }
    }

    fn at(high: u32, hash: u8) -> BlockSyncStatus {
        BlockSyncStatus {
            servable_high: block::Height(high),
            tip_hash: block::Hash([hash; 32]),
            ..BlockSyncStatus::default()
        }
    }

    /// A new tip goes out a second after the previous Status, the row's
    /// cadence; corrections that announce no new blocks wait 30 s.
    #[tokio::test(start_paused = true)]
    async fn a_new_tip_follows_the_row_cadence_and_corrections_wait() {
        let sender = StatusSender::new(u32::MAX, Duration::from_secs(30));
        let (send, mut recv) = framed_channel(8);
        let first_at = Instant::now();
        assert_eq!(
            sender.try_send(at(10, 1), &send).unwrap(),
            StatusSend::Queued
        );
        recv.recv().await.unwrap();

        // Too soon after the previous Status: due when the row's interval ends.
        tokio::time::advance(Duration::from_millis(500)).await;
        let due = StatusSend::Deferred(first_at + STATUS_CADENCE.send_interval);
        assert_eq!(sender.try_send(at(11, 2), &send).unwrap(), due);
        tokio::time::advance(Duration::from_millis(500)).await;
        let tip_at = Instant::now();
        assert_eq!(
            sender.try_send(at(11, 2), &send).unwrap(),
            StatusSend::Queued
        );
        assert_eq!(
            BlockSyncMessage::decode_frame(recv.recv().await.unwrap()).unwrap(),
            BlockSyncMessage::Status(at(11, 2))
        );

        // A different block at the same height, a lower tip and a pruned low
        // end announce no new height, so they wait for the correction interval.
        let due = StatusSend::Deferred(tip_at + CORRECTION_INTERVAL);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(sender.try_send(at(11, 3), &send).unwrap(), due);
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(sender.try_send(at(10, 1), &send).unwrap(), due);
        let pruned = BlockSyncStatus {
            servable_low: block::Height(5),
            ..at(11, 3)
        };
        assert_eq!(sender.try_send(pruned, &send).unwrap(), due);
        assert!(recv.try_recv().is_err());
    }

    /// Announcing a new tip every second sends every one, and a receiver that
    /// reads them promptly never finds its Status bucket empty.
    #[tokio::test(start_paused = true)]
    async fn a_tip_every_second_goes_out_without_exhausting_the_receiver() {
        use crate::zakura::regulation::{CadenceBuckets, CadenceCharge};

        let sender = StatusSender::new(u32::MAX, CORRECTION_INTERVAL);
        let (send, mut recv) = framed_channel(8);
        let mut receiver = CadenceBuckets::new(crate::zakura::RealClock);
        for height in 1..=600 {
            assert_eq!(
                sender.try_send(at(height, 0), &send).unwrap(),
                StatusSend::Queued
            );
            recv.recv().await.unwrap();
            assert_eq!(receiver.charge(0, &RULES[0]), CadenceCharge::Admit);
            tokio::time::advance(STATUS_CADENCE.send_interval).await;
        }
    }

    /// Statuses queued during a transport stall all arrive when it ends, so the
    /// receiver charges them together. The row's capacity holds a tip every
    /// second through the ten-minute outage it is sized for. A longer stall
    /// only records exhaustion on the receiver.
    #[tokio::test(start_paused = true)]
    async fn statuses_buffered_by_a_stall_arrive_together() {
        use crate::zakura::regulation::{CadenceBuckets, CadenceCharge};

        async fn stalled(stall_secs: u32) -> (usize, usize) {
            let sender = StatusSender::new(u32::MAX, CORRECTION_INTERVAL);
            let (send, mut recv) = framed_channel(8);
            let mut buffered = 0;
            for second in 0..=stall_secs {
                if sender.try_send(at(second + 1, 0), &send).unwrap() == StatusSend::Queued {
                    // The transport accepts the write, but the frame waits there.
                    recv.recv().await.unwrap();
                    buffered += 1;
                }
                tokio::time::advance(Duration::from_secs(1)).await;
            }
            let mut receiver = CadenceBuckets::new(crate::zakura::RealClock);
            let exhausted = (0..buffered)
                .filter(|_| receiver.charge(0, &RULES[0]) == CadenceCharge::Exhausted)
                .count();
            (buffered, exhausted)
        }

        let capacity = usize::try_from(STATUS_CADENCE.capacity).unwrap();
        assert_eq!(stalled(600).await, (601, 0));
        assert_eq!(stalled(602).await, (capacity + 1, 1));
    }

    /// Regulated Status carries the serving limit without lowering smaller advertisements.
    #[tokio::test]
    async fn status_advertises_at_most_the_serving_limit() {
        let sender = StatusSender::new(2816, Duration::ZERO);
        let (send, mut recv) = framed_channel(4);
        let status = BlockSyncStatus {
            max_inflight_requests: 32_000,
            ..BlockSyncStatus::default()
        };
        sender.try_send(status, &send).unwrap();
        assert_eq!(
            BlockSyncMessage::decode_frame(recv.recv().await.unwrap()).unwrap(),
            BlockSyncMessage::Status(BlockSyncStatus {
                max_inflight_requests: 2816,
                ..status
            })
        );
        let small = BlockSyncStatus {
            max_inflight_requests: 100,
            ..status
        };
        assert_eq!(sender.advertised(small), small);
    }
}

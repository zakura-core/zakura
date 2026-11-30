//! A peer routine's part in the native genesis fetch.
//!
//! While zakurad's fetch is armed, the routine sends one genesis request per
//! fetch round, after its peer's `Status`. It never retries a request that
//! failed in the same round: another session, a reconnect, or zakurad's next
//! round asks again. Scheduled work starts above the verified tip, so height 0
//! on this stream is only ever the genesis request. Its body goes to the fetch,
//! never to the work queue or the sequencer.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::time::Instant;

use super::PeerRoutine;
use crate::zakura::{
    block_sync::{
        genesis::{GenesisFetchHandle, GENESIS_HEIGHT},
        regulated::live_requester::GenesisRequestWrite,
        BlockSyncMessage,
    },
    SinkReject,
};

/// This routine's part in the native genesis fetch.
#[derive(Debug, Default)]
pub(super) struct GenesisLane {
    /// The fetch, while zakurad holds it. `None` on a node that had genesis at
    /// startup, and after zakurad drops the fetch, so the routine then touches
    /// no shared state for genesis.
    fetch: Option<GenesisFetchHandle>,
    /// The fetch round zakurad armed, as this routine last saw it.
    armed: Option<u64>,
    /// The last round this session requested genesis in.
    requested: Option<u64>,
    /// When the unanswered request expires.
    deadline: Option<Instant>,
}

impl GenesisLane {
    /// Wait until zakurad arms, disarms or drops the fetch, then follow it.
    /// Never completes once the fetch is gone.
    pub(super) async fn follow_fetch(&mut self) {
        let Some(fetch) = &mut self.fetch else {
            return std::future::pending().await;
        };
        match fetch.round_changed().await {
            Some(round) => self.armed = round,
            None => self.drop_fetch(),
        }
    }

    fn drop_fetch(&mut self) {
        self.fetch = None;
        self.armed = None;
    }
}

impl PeerRoutine {
    /// Let this routine request genesis while `fetch` is armed.
    pub(in crate::zakura::block_sync) fn with_genesis_fetch(
        mut self,
        fetch: Option<GenesisFetchHandle>,
    ) -> Self {
        if let Some(mut fetch) = fetch {
            if let Some(round) = fetch.current_round() {
                self.genesis.armed = round;
                self.genesis.fetch = Some(fetch);
            }
        }
        self
    }

    /// When the unanswered genesis request expires.
    pub(super) fn genesis_deadline(&self) -> Option<Instant> {
        self.genesis.deadline
    }

    /// Abandon an overdue genesis request. Then request genesis from this peer
    /// if the fetch is armed, the peer sent its `Status`, and this session has
    /// not requested in this round.
    ///
    /// A request that local capacity refuses is retried on this routine's next
    /// wake, which comes at least every `BBR_TRACE_INTERVAL`.
    pub(super) fn drive_genesis(&mut self, now: Instant) {
        if self
            .genesis
            .deadline
            .is_some_and(|deadline| now >= deadline)
        {
            // The peer still owes the ending. The requester's retirement
            // deadline bounds that wait like any abandoned exchange.
            self.io.requester.retire(GENESIS_HEIGHT, false);
            self.genesis.deadline = None;
        }
        let Some(round) = self.genesis.armed else {
            return;
        };
        if self.genesis.deadline.is_some()
            || self.genesis.requested == Some(round)
            || !self.state.received_status
        {
            return;
        }
        let Some(hash) = self.genesis.fetch.as_ref().map(GenesisFetchHandle::hash) else {
            return;
        };
        if self.send_genesis_request(hash) {
            self.genesis.requested = Some(round);
            self.genesis.deadline = Some(now + self.config.request_timeout);
        }
    }

    /// Send `GetBlocks { start_height: 0, count: 1 }`, authorizing exactly one
    /// response block whose header hashes to `hash`. Returns whether the
    /// request entered the transport queue.
    fn send_genesis_request(&self, hash: block::Hash) -> bool {
        let request_sender = self.io.session.request_sender();
        let Ok(capacity) = self.io.acquire_request_capacity(&request_sender) else {
            return false;
        };
        let Ok(writer) = self.io.requester.reserve(
            GENESIS_HEIGHT,
            &[hash],
            self.state.max_response_bytes,
            capacity.entry,
            capacity.exchange,
        ) else {
            return false;
        };
        let request = BlockSyncMessage::GetBlocks {
            start_height: GENESIS_HEIGHT,
            count: 1,
        };
        let Ok(frame) = request.encode_frame() else {
            self.io.requester.retire(GENESIS_HEIGHT, true);
            return false;
        };
        let slot = capacity.slot;
        let mut sent = false;
        let published = writer.publish(|| {
            sent = slot.send_request(frame, Arc::new(GenesisRequestWrite(writer.clone())));
        });
        if !(published && sent) {
            self.io.requester.retire(GENESIS_HEIGHT, true);
            return false;
        }
        true
    }

    /// Decode the genesis body in `payload` and hand it to the fetch. The
    /// requester already matched its header to the genesis hash. A body that
    /// arrives after its request expired, or after zakurad dropped the fetch,
    /// is dropped undecoded.
    pub(super) fn handle_genesis_body(&mut self, payload: Vec<u8>) -> Result<(), SinkReject> {
        if self.genesis.deadline.take().is_none() {
            return Ok(());
        }
        let Some(fetch) = &self.genesis.fetch else {
            return Ok(());
        };
        let (block, _) = self.decode_authorized_body(payload, GENESIS_HEIGHT)?;
        fetch.deliver(block);
        Ok(())
    }

    /// End the genesis request: its peer sent the range's ending.
    pub(super) fn end_genesis_request(&mut self) {
        self.genesis.deadline = None;
    }
}

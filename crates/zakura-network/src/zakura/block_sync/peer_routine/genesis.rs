//! A peer routine's part in the native genesis fetch.
//!
//! While zakurad's fetch is armed, the routine sends one genesis request per
//! fetch round, after its peer's `Status`, within the peer's advertised
//! inflight and response-byte limits and the network's genesis byte bound. It
//! never retries a request that failed in the same round: another session, a
//! reconnect, or zakurad's next round asks again. Scheduled work starts above
//! the verified tip, so height 0 on this stream is only ever the genesis
//! request. Its body is validated under a node-wide decode concurrency bound
//! and handed to the fetch, never to the work queue or the sequencer.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::{sync::mpsc, time::Instant};

use super::PeerRoutine;
use crate::zakura::{
    block_sync::{
        genesis::{GenesisFetchHandle, GenesisSupplier, GENESIS_HEIGHT},
        regulated::live_requester::GenesisRequestWrite,
        sequencer_task::SequencedBody,
        BlockSyncMessage,
    },
    regulation::SlotPermit,
    SinkReject,
};

/// Bounded decode capacity held while decoding and checking a genesis body.
///
/// The inner permits are RAII drop guards held until decode finishes.
#[allow(dead_code)]
enum GenesisDecodePermit {
    /// One slot from the node-wide genesis decode budget while the fetch lives.
    Slot(SlotPermit),
    /// Normal body-decode permit for a late abandoned genesis body after the
    /// fetch has already ended.
    Sequencer(mpsc::OwnedPermit<SequencedBody>),
}

/// This routine's part in the native genesis fetch.
#[derive(Debug, Default)]
pub(super) struct GenesisLane {
    /// The fetch, while zakurad holds it. `None` on a node that had genesis at
    /// startup, and after zakurad drops the fetch, so the routine then touches
    /// no shared state for genesis.
    fetch: Option<GenesisFetchHandle>,
    /// Connection close handle handed to zakurad with a delivered genesis block.
    supplier: Option<GenesisSupplier>,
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
        self.supplier = None;
        self.armed = None;
    }
}

impl PeerRoutine {
    /// Let this routine request genesis while `fetch` is armed.
    pub(in crate::zakura::block_sync) fn with_genesis_fetch(
        mut self,
        fetch: Option<GenesisFetchHandle>,
        supplier: Option<GenesisSupplier>,
    ) -> Self {
        if let Some(mut fetch) = fetch {
            if let Some(round) = fetch.current_round() {
                self.genesis.armed = round;
                self.genesis.fetch = Some(fetch);
                self.genesis.supplier = supplier;
            }
        }
        self
    }

    /// When the unanswered genesis request expires.
    pub(super) fn genesis_deadline(&self) -> Option<Instant> {
        self.genesis.deadline
    }

    /// Whether a genesis exchange is still unanswered or awaiting its ending on
    /// this session.
    pub(super) fn genesis_request_live(&self) -> bool {
        self.genesis.deadline.is_some() || self.io.requester.has_live_range(GENESIS_HEIGHT)
    }

    /// Abandon an overdue genesis request. Then request genesis from this peer
    /// if the fetch is armed, the peer sent its `Status`, its advertised limits
    /// can serve genesis, no earlier height-0 exchange is still retiring, and
    /// this session has not requested in this round.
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
            || self.requester_stop().is_some()
            || self.io.requester.has_live_range(GENESIS_HEIGHT)
        {
            return;
        }
        let Some(fetch) = self.genesis.fetch.as_ref() else {
            return;
        };
        if fetch
            .min_bytes()
            .is_some_and(|min| self.state.max_response_bytes < min)
        {
            return;
        }
        let hash = fetch.hash();
        let max_body_bytes = self.state.max_response_bytes.min(fetch.max_bytes());
        let was_stopped = self.requester_stop().is_some();
        if self.send_genesis_request(hash, max_body_bytes) {
            self.genesis.requested = Some(round);
            self.genesis.deadline = Some(now + self.config.request_timeout);
            if self.requester_stop().is_some() != was_stopped {
                self.publish_slot_diagnostics();
            }
        }
    }

    /// Send `GetBlocks { start_height: 0, count: 1 }`, authorizing exactly one
    /// response block whose header hashes to `hash` and whose serialized body
    /// fits `max_body_bytes`. Returns whether the request entered the transport
    /// queue.
    fn send_genesis_request(&self, hash: block::Hash, max_body_bytes: u32) -> bool {
        let request_sender = self.io.session.request_sender();
        let Ok(capacity) = self.io.acquire_request_capacity(&request_sender) else {
            return false;
        };
        let Ok(writer) = self.io.requester.reserve(
            GENESIS_HEIGHT,
            &[hash],
            max_body_bytes,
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

    /// Acquire bounded decode capacity for a genesis body while pausing the
    /// ending retirement clock. Returns `Ok(None)` only on local cancellation
    /// without a remote stream failure.
    async fn acquire_genesis_decode_permit(
        &self,
    ) -> Result<Option<GenesisDecodePermit>, SinkReject> {
        if let Some(fetch) = self.genesis.fetch.clone() {
            let _read_pause = self.io.requester.pause_reading();
            let slot = fetch.decode_slot();
            zakura_rt::pin!(slot);
            let permit = zakura_rt::select! {
                biased;
                () = self.io.cancel.cancelled() => {
                    if self.io.recv.failure().is_none() {
                        return Ok(None);
                    }
                    // A remote close cannot excuse an unvalidated body.
                    slot.await
                }
                permit = &mut slot => permit,
            };
            return Ok(Some(GenesisDecodePermit::Slot(permit)));
        }

        let permit = self
            .io
            .reserve_body_decode_permit(self.state.published_free_slots);
        zakura_rt::pin!(permit);
        let permit = zakura_rt::select! {
            biased;
            () = self.io.cancel.cancelled() => {
                if self.io.recv.failure().is_none() {
                    return Ok(None);
                }
                // A remote close cannot excuse an unvalidated body.
                permit.await?
            }
            permit = &mut permit => permit?,
        };
        Ok(Some(GenesisDecodePermit::Sequencer(permit)))
    }

    /// Decode and verify the genesis body in `payload` under bounded decode
    /// capacity, then hand it to the fetch if still armed. The requester
    /// already matched its header to the genesis hash and enforced the genesis
    /// byte bound. Even a late body arriving after `request_timeout` (or after
    /// the fetch ended) is validated so malformed or forged bodies still
    /// disconnect the peer; a valid late body still completes an armed fetch.
    pub(super) async fn handle_genesis_body(&mut self, payload: Vec<u8>) -> Result<(), SinkReject> {
        let Some(decode_permit) = self.acquire_genesis_decode_permit().await? else {
            return Ok(());
        };
        self.genesis.deadline = None;
        let block = self.decode_authorized_genesis_body(&payload)?;
        drop(decode_permit);
        if let Some(fetch) = &self.genesis.fetch {
            fetch.deliver(block, self.genesis.supplier.clone());
        }
        Ok(())
    }

    /// End the genesis request: its peer sent the range's ending.
    pub(super) fn end_genesis_request(&mut self) {
        self.genesis.deadline = None;
    }
}

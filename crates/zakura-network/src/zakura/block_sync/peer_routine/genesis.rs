//! A peer routine's part in the native genesis fetch.
//!
//! Scheduled work starts above the verified tip, so height 0 on this stream is
//! only ever the genesis request. Its body goes to the [`GenesisFetch`], never to
//! the work queue or the sequencer.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::time::Instant;

use super::PeerRoutine;
use crate::zakura::{
    block_sync::{
        genesis::{GenesisClaim, GenesisFetch, GENESIS_CLAIM_POLL, GENESIS_HEIGHT},
        regulated::live_requester::GenesisRequestWrite,
        BlockSyncMessage,
    },
    SinkReject,
};

/// This routine's part in the native genesis fetch.
#[derive(Debug, Default)]
pub(super) struct GenesisLane {
    fetch: Option<GenesisFetch>,
    /// The live request's claim and deadline.
    live: Option<(GenesisClaim, Instant)>,
}

impl PeerRoutine {
    /// Let this routine request genesis while `fetch` is armed.
    pub(in crate::zakura::block_sync) fn with_genesis_fetch(
        mut self,
        fetch: Option<GenesisFetch>,
    ) -> Self {
        self.genesis.fetch = fetch;
        self
    }

    /// When this routine next acts on the genesis fetch: the live request's
    /// deadline, or a claim poll while the fetch is armed.
    pub(super) fn genesis_wake(&self, now: Instant) -> Option<Instant> {
        if let Some((_, deadline)) = &self.genesis.live {
            return Some(*deadline);
        }
        self.genesis
            .fetch
            .as_ref()
            .filter(|fetch| fetch.is_armed())
            .map(|_| now + GENESIS_CLAIM_POLL)
    }

    /// Fail an overdue genesis request. Then request genesis from this peer if
    /// it sent its `Status` and this routine claims the fetch.
    pub(super) fn drive_genesis(&mut self, now: Instant) {
        if self
            .genesis
            .live
            .as_ref()
            .is_some_and(|(_, deadline)| now >= *deadline)
        {
            // The peer still owes the ending. The requester's retirement
            // deadline bounds that wait like any abandoned exchange.
            self.io.requester.retire(GENESIS_HEIGHT, false);
            self.fail_genesis(now);
        }
        if self.genesis.live.is_some() || !self.state.received_status {
            return;
        }
        let Some(claim) = self
            .genesis
            .fetch
            .as_ref()
            .and_then(|fetch| fetch.try_claim(&self.io.peer, self.io.generation, now))
        else {
            return;
        };
        // An unsent request drops its claim without a backoff, so a later poll
        // or another routine retries.
        if self.send_genesis_request(claim.hash()) {
            self.genesis.live = Some((claim, now + self.config.request_timeout));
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

    /// Hand the genesis body in `payload` to the fetch. The requester already
    /// matched its header to the genesis hash. A body that arrives after its
    /// request failed is dropped undecoded.
    pub(super) fn handle_genesis_body(&mut self, payload: Vec<u8>) -> Result<(), SinkReject> {
        let Some((claim, _)) = self.genesis.live.take() else {
            return Ok(());
        };
        match self.decode_authorized_body(payload, GENESIS_HEIGHT) {
            Ok((block, _)) => {
                claim.deliver(block);
                Ok(())
            }
            Err(reject) => {
                claim.fail(Instant::now());
                Err(reject)
            }
        }
    }

    /// Release a live genesis request and back its peer off.
    pub(super) fn fail_genesis(&mut self, now: Instant) {
        if let Some((claim, _)) = self.genesis.live.take() {
            claim.fail(now);
        }
    }
}

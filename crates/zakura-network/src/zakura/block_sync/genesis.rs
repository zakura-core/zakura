//! Native genesis fetch: one `GetBlocks { start_height: 0, count: 1 }` on stream 6.
//!
//! Header sync and block sync both anchor at genesis, so a node whose state lacks
//! genesis must get it first. zakurad arms a [`GenesisFetch`] and awaits the block.
//! One peer routine at a time claims the fetch and requests height 0 with the
//! network's genesis hash as the only expected header. The routine's requester
//! refuses any other header before it decodes the body, and a delivered block
//! never enters the work queue or the sequencer.

use std::{sync::Arc, time::Duration};

use zakura_chain::block;
use zakura_rt::{
    collections::HashMap,
    sync::{Mutex, MutexGuard, Notify, PoisonError},
    time::Instant,
};

use super::ZakuraPeerId;

/// How long a peer that failed a genesis request waits before it may claim again.
const GENESIS_PEER_BACKOFF: Duration = Duration::from_secs(30);

/// How often a routine rechecks an armed fetch that it could not claim.
pub(super) const GENESIS_CLAIM_POLL: Duration = Duration::from_secs(1);

/// The height a genesis request asks for.
pub(super) const GENESIS_HEIGHT: block::Height = block::Height(0);

/// A shared request for the network's genesis block from native peers.
///
/// Cloning shares the same fetch. Block-sync routines serve it while it is
/// armed, and [`Self::fetch`] arms it.
#[derive(Clone, Debug)]
pub struct GenesisFetch {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    hash: block::Hash,
    machine: Mutex<GenesisMachine>,
    delivered: Notify,
}

/// The fetch's decisions, without IO.
#[derive(Debug, Default)]
struct GenesisMachine {
    /// Whether a caller waits for a block that nobody delivered yet.
    armed: bool,
    /// The routine that holds the only live request, by peer and session generation.
    holder: Option<(ZakuraPeerId, u64)>,
    /// Peers whose last request failed, and when each may claim again.
    /// Only a claim holder can add an entry, and entries expire, so the map holds
    /// at most the peers that failed in the last [`GENESIS_PEER_BACKOFF`].
    backoff: HashMap<ZakuraPeerId, Instant>,
    /// A block delivered after its caller stopped waiting.
    delivered: Option<Arc<block::Block>>,
}

impl GenesisMachine {
    /// Take a delivered block, or arm the fetch.
    fn take_or_arm(&mut self) -> Option<Arc<block::Block>> {
        let delivered = self.delivered.take();
        self.armed = delivered.is_none();
        delivered
    }

    /// Give the only live request to `(peer, generation)` if the fetch is
    /// armed, nobody holds it, and the peer is not backing off.
    fn try_claim(&mut self, peer: &ZakuraPeerId, generation: u64, now: Instant) -> bool {
        self.backoff.retain(|_, until| *until > now);
        if !self.armed || self.holder.is_some() || self.backoff.contains_key(peer) {
            return false;
        }
        self.holder = Some((peer.clone(), generation));
        true
    }

    /// End `(peer, generation)`'s claim. A failure backs the peer off until
    /// `GENESIS_PEER_BACKOFF` after `failed_at`.
    fn release(&mut self, peer: &ZakuraPeerId, generation: u64, failed_at: Option<Instant>) {
        if !self.holds(peer, generation) {
            return;
        }
        self.holder = None;
        if let Some(now) = failed_at {
            self.backoff
                .insert(peer.clone(), now + GENESIS_PEER_BACKOFF);
        }
    }

    /// Store `block` from `(peer, generation)` and disarm. Returns whether the
    /// claim was still live.
    fn deliver(&mut self, peer: &ZakuraPeerId, generation: u64, block: Arc<block::Block>) -> bool {
        if !self.holds(peer, generation) {
            return false;
        }
        self.holder = None;
        self.armed = false;
        self.delivered = Some(block);
        true
    }

    fn holds(&self, peer: &ZakuraPeerId, generation: u64) -> bool {
        self.holder
            .as_ref()
            .is_some_and(|(holder, held)| holder == peer && *held == generation)
    }
}

impl GenesisFetch {
    /// An idle fetch for the block whose hash is `genesis_hash`.
    pub fn new(genesis_hash: block::Hash) -> Self {
        Self {
            shared: Arc::new(Shared {
                hash: genesis_hash,
                machine: Mutex::default(),
                delivered: Notify::new(),
            }),
        }
    }

    /// The hash every delivered block has.
    pub fn genesis_hash(&self) -> block::Hash {
        self.shared.hash
    }

    /// Arm the fetch and wait for a peer to deliver genesis.
    ///
    /// The returned block's header hashes to [`Self::genesis_hash`], and its
    /// transactions match its Merkle root. Consensus checks remain the caller's.
    /// Dropping the future keeps the fetch armed, and the next call returns a
    /// block delivered in between.
    pub async fn fetch(&self) -> Arc<block::Block> {
        loop {
            let delivered = self.shared.delivered.notified();
            let mut delivered = std::pin::pin!(delivered);
            delivered.as_mut().enable();
            if let Some(block) = self.lock().take_or_arm() {
                return block;
            }
            delivered.await;
        }
    }

    /// Whether a caller waits for genesis.
    pub(super) fn is_armed(&self) -> bool {
        self.lock().armed
    }

    /// Claim the only live genesis request for `peer`'s session `generation`.
    pub(super) fn try_claim(
        &self,
        peer: &ZakuraPeerId,
        generation: u64,
        now: Instant,
    ) -> Option<GenesisClaim> {
        self.lock()
            .try_claim(peer, generation, now)
            .then(|| GenesisClaim {
                fetch: self.clone(),
                peer: peer.clone(),
                generation,
            })
    }

    /// Deliver `block` as a peer routine does: wait until a caller arms the
    /// fetch, claim it, then deliver.
    #[cfg(any(test, feature = "zakura-testkit"))]
    pub async fn serve_as_peer(&self, block: Arc<block::Block>) {
        let peer = ZakuraPeerId::new(vec![0xee; 32]).expect("a 32-byte id is within bounds");
        loop {
            if let Some(claim) = self.try_claim(&peer, 0, Instant::now()) {
                return claim.deliver(block);
            }
            zakura_rt::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn lock(&self) -> MutexGuard<'_, GenesisMachine> {
        self.shared
            .machine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// One routine's right to the only live genesis request.
///
/// Dropping the claim releases the fetch without backing the peer off, so a
/// session that ends for an unrelated reason does not penalize its peer.
#[derive(Debug)]
pub(super) struct GenesisClaim {
    fetch: GenesisFetch,
    peer: ZakuraPeerId,
    generation: u64,
}

impl GenesisClaim {
    /// The header hash the request expects.
    pub(super) fn hash(&self) -> block::Hash {
        self.fetch.genesis_hash()
    }

    /// Release the fetch and back this peer off: it answered without genesis,
    /// answered wrongly, or missed the deadline.
    pub(super) fn fail(self, now: Instant) {
        self.fetch
            .lock()
            .release(&self.peer, self.generation, Some(now));
    }

    /// Hand `block`, whose header the requester matched to [`Self::hash`], to
    /// the waiting caller.
    pub(super) fn deliver(self, block: Arc<block::Block>) {
        if self
            .fetch
            .lock()
            .deliver(&self.peer, self.generation, block)
        {
            self.fetch.shared.delivered.notify_waiters();
        }
    }
}

impl Drop for GenesisClaim {
    fn drop(&mut self) {
        self.fetch.lock().release(&self.peer, self.generation, None);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(byte: u8) -> ZakuraPeerId {
        ZakuraPeerId::new(vec![byte; 32]).expect("test peer id is within bounds")
    }

    #[test]
    fn one_peer_holds_the_request_and_a_failure_backs_it_off() {
        let now = Instant::now();
        let mut machine = GenesisMachine::default();
        assert!(
            !machine.try_claim(&peer(1), 1, now),
            "an idle fetch is never claimed"
        );

        assert_eq!(machine.take_or_arm(), None);
        assert!(machine.try_claim(&peer(1), 1, now));
        assert!(
            !machine.try_claim(&peer(2), 1, now),
            "one request at a time"
        );

        machine.release(&peer(1), 1, Some(now));
        assert!(
            !machine.try_claim(&peer(1), 2, now),
            "a failed peer backs off"
        );
        assert!(
            machine.try_claim(&peer(2), 1, now),
            "another peer takes over"
        );

        machine.release(&peer(2), 1, None);
        assert!(
            machine.try_claim(&peer(1), 2, now + GENESIS_PEER_BACKOFF),
            "the backoff expires"
        );
        assert!(machine.backoff.is_empty(), "expired backoff entries leave");
    }

    #[test]
    fn only_the_holder_delivers_and_delivery_disarms() {
        let now = Instant::now();
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let mut machine = GenesisMachine::default();
        machine.take_or_arm();
        assert!(machine.try_claim(&peer(1), 1, now));

        assert!(
            !machine.deliver(&peer(1), 2, block.clone()),
            "an old session of the holder cannot deliver"
        );
        machine.release(&peer(1), 2, Some(now));
        assert!(machine.holds(&peer(1), 1), "an old session cannot release");

        assert!(machine.deliver(&peer(1), 1, block.clone()));
        assert!(!machine.armed);
        assert!(
            !machine.try_claim(&peer(2), 1, now),
            "a delivered fetch stops"
        );
        assert_eq!(machine.take_or_arm(), Some(block));
        assert!(
            !machine.armed,
            "taking a delivered block leaves the fetch idle"
        );
    }

    #[tokio::test]
    async fn a_block_delivered_while_nobody_waits_reaches_the_next_fetch() {
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let fetch = GenesisFetch::new(block.hash());
        let waiting = tokio::time::timeout(Duration::from_millis(10), fetch.fetch()).await;
        assert!(waiting.is_err(), "nothing delivered yet");
        assert!(fetch.is_armed(), "a dropped wait keeps the fetch armed");

        let claim = fetch
            .try_claim(&peer(1), 1, Instant::now())
            .expect("the armed fetch is free");
        assert_eq!(claim.hash(), block.hash());
        claim.deliver(block.clone());

        assert_eq!(fetch.fetch().await, block);
    }
}

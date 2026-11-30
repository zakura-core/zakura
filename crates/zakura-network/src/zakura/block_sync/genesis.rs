//! Native genesis fetch: `GetBlocks { start_height: 0, count: 1 }` on stream 6.
//!
//! Header sync and block sync both anchor at genesis, so a node whose state lacks
//! genesis must get it first. zakurad creates a [`GenesisFetch`] only in that
//! case, and awaits the block. While the fetch is armed, every block-sync peer
//! routine asks its peer for height 0 once per fetch round, with the network's
//! genesis hash as the only expected header. The first block that passes the
//! routine's checks is delivered, and later blocks are dropped. Genesis is about
//! 2 KB, so asking every peer at once costs little, and a slow or malicious peer
//! cannot delay an honest one.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::sync::{watch, Mutex, MutexGuard, Notify, PoisonError};

/// The height a genesis request asks for.
pub(super) const GENESIS_HEIGHT: block::Height = block::Height(0);

/// A fetch round: the number of times zakurad armed the fetch, or `None`
/// while a delivered block waits or after zakurad took it.
type Round = Option<u64>;

/// zakurad's request for the network's genesis block from native peers.
///
/// The fetch starts armed. Peer routines serve it through
/// [`GenesisFetchHandle`]s. Dropping the fetch ends it for every routine.
#[derive(Debug)]
pub struct GenesisFetch {
    shared: Arc<Shared>,
    rounds: watch::Sender<Round>,
    last_round: u64,
}

/// A peer routine's view of the [`GenesisFetch`].
#[derive(Clone, Debug)]
pub struct GenesisFetchHandle {
    shared: Arc<Shared>,
    rounds: watch::Receiver<Round>,
}

#[derive(Debug)]
struct Shared {
    hash: block::Hash,
    /// The first block delivered in the current round.
    delivered: Mutex<Option<Arc<block::Block>>>,
    delivered_notify: Notify,
}

impl GenesisFetch {
    /// An armed fetch for the block whose hash is `genesis_hash`.
    pub fn new(genesis_hash: block::Hash) -> Self {
        let (rounds, _) = watch::channel(Some(1));
        Self {
            shared: Arc::new(Shared {
                hash: genesis_hash,
                delivered: Mutex::new(None),
                delivered_notify: Notify::new(),
            }),
            rounds,
            last_round: 1,
        }
    }

    /// The hash every delivered block has.
    pub fn genesis_hash(&self) -> block::Hash {
        self.shared.hash
    }

    /// A handle for the block-sync peer routines.
    pub fn handle(&self) -> GenesisFetchHandle {
        GenesisFetchHandle {
            shared: Arc::clone(&self.shared),
            rounds: self.rounds.subscribe(),
        }
    }

    /// Wait for a peer to deliver genesis, and disarm the fetch.
    ///
    /// A call after a taken block arms a new round, so every connected peer is
    /// asked again. The returned block's header hashes to
    /// [`Self::genesis_hash`], and its transactions match its Merkle root.
    /// Consensus checks remain the caller's. Dropping the future keeps the
    /// round armed, and the next call returns a block delivered in between.
    pub async fn fetch(&mut self) -> Arc<block::Block> {
        loop {
            let delivered = self.shared.delivered_notify.notified();
            let mut delivered = std::pin::pin!(delivered);
            delivered.as_mut().enable();
            {
                let mut slot = self.shared.lock();
                if let Some(block) = slot.take() {
                    // Disarm under the slot lock, so no later block is stored.
                    self.rounds.send_replace(None);
                    return block;
                }
            }
            if self.rounds.borrow().is_none() {
                self.last_round = self.last_round.saturating_add(1);
                self.rounds.send_replace(Some(self.last_round));
            }
            delivered.await;
        }
    }

    /// Start a new round while no block waits, so every connected peer is
    /// asked again, including peers that answered `RangeUnavailable` or
    /// timed out in the current round and may hold genesis now.
    pub fn ask_again(&mut self) {
        let slot = self.shared.lock();
        if slot.is_some() || self.rounds.borrow().is_none() {
            return;
        }
        self.last_round = self.last_round.saturating_add(1);
        self.rounds.send_replace(Some(self.last_round));
    }
}

impl GenesisFetchHandle {
    /// The header hash a genesis request expects.
    pub(super) fn hash(&self) -> block::Hash {
        self.shared.hash
    }

    /// The armed round, and mark it seen. `None` when the fetch has ended.
    pub(super) fn current_round(&mut self) -> Option<Round> {
        self.rounds.has_changed().ok()?;
        Some(*self.rounds.borrow_and_update())
    }

    /// Wait for zakurad to arm or disarm the fetch. Returns the new round, or
    /// `None` once zakurad dropped the fetch.
    pub(super) async fn round_changed(&mut self) -> Option<Round> {
        self.rounds.changed().await.ok()?;
        Some(*self.rounds.borrow_and_update())
    }

    /// Hand `block`, whose header the requester matched to [`Self::hash`], to
    /// zakurad. Keeps it only if the fetch is armed and no block was delivered
    /// in this round. Returns whether it was kept.
    pub(super) fn deliver(&self, block: Arc<block::Block>) -> bool {
        let mut slot = self.shared.lock();
        if slot.is_some() || self.rounds.borrow().is_none() {
            return false;
        }
        *slot = Some(block);
        drop(slot);
        self.shared.delivered_notify.notify_waiters();
        true
    }

    /// Deliver `block` as a peer routine does after its checks.
    #[cfg(any(test, feature = "zakura-testkit"))]
    pub fn serve_as_peer(&self, block: Arc<block::Block>) -> bool {
        self.deliver(block)
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Option<Arc<block::Block>>> {
        self.delivered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn the_first_block_of_a_round_is_delivered_and_the_rest_are_dropped() {
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let mut fetch = GenesisFetch::new(block.hash());
        let mut handle = fetch.handle();
        assert_eq!(
            handle.current_round(),
            Some(Some(1)),
            "a new fetch is armed"
        );
        assert_eq!(handle.hash(), block.hash());

        assert!(handle.deliver(block.clone()));
        assert!(!handle.deliver(block.clone()), "one block per round");
        assert_eq!(fetch.fetch().await, block);
        assert_eq!(handle.round_changed().await, Some(None), "taking disarms");
        assert!(
            !handle.deliver(block.clone()),
            "a disarmed fetch drops blocks"
        );
    }

    #[tokio::test]
    async fn fetching_again_arms_a_new_round() {
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let mut fetch = GenesisFetch::new(block.hash());
        let mut handle = fetch.handle();
        handle.deliver(block.clone());
        fetch.fetch().await;

        let waiting = tokio::time::timeout(Duration::from_millis(10), fetch.fetch()).await;
        assert!(waiting.is_err(), "nothing delivered in the new round yet");
        assert_eq!(handle.current_round(), Some(Some(2)));

        let waiting = tokio::time::timeout(Duration::from_millis(10), fetch.fetch()).await;
        assert!(waiting.is_err());
        assert_eq!(
            handle.current_round(),
            Some(Some(2)),
            "a dropped wait keeps its round"
        );

        assert!(handle.deliver(block.clone()));
        assert_eq!(fetch.fetch().await, block);
    }

    #[tokio::test]
    async fn dropping_the_fetch_ends_it_for_routines() {
        let fetch = GenesisFetch::new(block::Hash([1; 32]));
        let mut handle = fetch.handle();
        let mut late = fetch.handle();
        drop(fetch);
        assert_eq!(handle.round_changed().await, None);
        assert_eq!(late.current_round(), None);
    }
}

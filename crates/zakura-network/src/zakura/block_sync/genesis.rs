//! Native genesis fetch: `GetBlocks { start_height: 0, count: 1 }` on stream 6.
//!
//! Header sync and block sync both anchor at genesis, so a node whose state lacks
//! genesis must get it first. zakurad creates a [`GenesisFetch`] only in that
//! case, and awaits the block. While the fetch is armed, every block-sync peer
//! routine asks its peer for height 0 once per fetch round, with the network's
//! genesis hash as the only expected header and the network's genesis byte bound
//! as the reservation cap. Concurrent genesis decodes are bounded node-wide by
//! [`GENESIS_DECODE_CONCURRENCY`]. The first block that passes the routine's
//! checks is delivered together with its supplier's close handle, and later
//! blocks in the same round are dropped.

use std::sync::Arc;

use zakura_chain::{block, parameters::Network};
use zakura_rt::sync::{watch, CancellationToken, Mutex, MutexGuard, Notify, PoisonError};

use super::{ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION, ZAKURA_STREAM_BLOCK_SYNC};
use crate::zakura::{
    regulation::{SlotBudget, SlotPermit},
    CloseCause, CloseOutcome, CloseRow,
};

/// The height a genesis request asks for.
pub(super) const GENESIS_HEIGHT: block::Height = block::Height(0);

/// Node-wide limit on concurrent genesis body decodes across all peer routines.
///
/// Mainnet, default Testnet, and Regtest already cap genesis payloads to their
/// exact byte length (<= 1,692 B) at the transport precheck. Custom configured
/// testnets fall back to `MAX_BLOCK_BYTES` (2 MB); bounding decode concurrency
/// ensures 100+ simultaneous peers cannot multiply worst-case decoded heap.
const GENESIS_DECODE_CONCURRENCY: usize = 4;

/// `block::MAX_BLOCK_BYTES` as `u32`.
// `MAX_BLOCK_BYTES` is 2,000,000, which fits losslessly in `u32`.
const MAX_GENESIS_BYTES: u32 = block::MAX_BLOCK_BYTES as u32;

/// A fetch round: the number of times zakurad armed the fetch, or `None`
/// while a delivered block waits or after zakurad took it.
type Round = Option<u64>;

/// Connection close handle for the peer that delivered a genesis block.
///
/// Used when consensus verification proves a delivered genesis body was
/// tampered, disconnecting the supplier under [`CloseRow::BSYNC_CLOSE_18`] so it
/// cannot re-win subsequent rounds.
#[derive(Clone, Debug)]
pub(crate) struct GenesisSupplier {
    connection: CancellationToken,
    close_cause: CloseCause,
}

impl GenesisSupplier {
    /// Bind a supplier close handle to `connection` and its `close_cause`.
    pub(crate) fn new(connection: CancellationToken, close_cause: CloseCause) -> Self {
        Self {
            connection,
            close_cause,
        }
    }

    /// Close the delivering peer's connection for serving a tampered genesis body.
    pub(crate) fn reject_tampered(&self) {
        self.close_cause.record(CloseOutcome::fault(
            ZAKURA_STREAM_BLOCK_SYNC,
            ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
            CloseRow::BSYNC_CLOSE_18,
        ));
        self.connection.cancel();
    }
}

/// A genesis block delivered by a native peer, together with the handle to
/// disconnect that peer if consensus verification proves the body tampered.
#[derive(Debug)]
pub struct DeliveredGenesis {
    block: Arc<block::Block>,
    supplier: Option<GenesisSupplier>,
}

impl DeliveredGenesis {
    /// The delivered genesis block.
    pub fn block(&self) -> &Arc<block::Block> {
        &self.block
    }

    /// Consume the delivery and return the genesis block.
    pub fn into_block(self) -> Arc<block::Block> {
        self.block
    }

    /// Close the delivering peer's connection under [`CloseRow::BSYNC_CLOSE_18`]
    /// after consensus verification proved the delivered body was tampered.
    pub fn reject_tampered(self) {
        if let Some(supplier) = self.supplier {
            supplier.reject_tampered();
        }
    }
}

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
    /// Maximum serialized genesis block length accepted by reservations.
    max_bytes: u32,
    /// Exact serialized genesis block length when known for the network, so
    /// peers advertising a smaller `max_response_bytes` are not asked.
    min_bytes: Option<u32>,
    /// Node-wide decode concurrency cap for genesis bodies.
    decode_slots: SlotBudget,
    /// The first block delivered in the current round.
    delivered: Mutex<Option<DeliveredGenesis>>,
    delivered_notify: Notify,
}

impl GenesisFetch {
    /// An armed fetch configured for `network`'s genesis hash and byte bounds.
    pub fn for_network(network: &Network) -> Self {
        Self::with_bounds(
            network.genesis_hash(),
            network.genesis_block_max_bytes(),
            network.known_genesis_block_bytes(),
        )
    }

    /// An armed fetch for the block whose hash is `genesis_hash`, accepting
    /// serialized bodies up to `max_bytes` (clamped to `1..=MAX_BLOCK_BYTES`).
    pub fn new(genesis_hash: block::Hash, max_bytes: u32) -> Self {
        Self::with_bounds(genesis_hash, max_bytes, None)
    }

    /// Require peers' advertised `max_response_bytes` to fit `exact_bytes`, and
    /// cap reservations at `exact_bytes`.
    pub fn with_exact_bytes(self, exact_bytes: u32) -> Self {
        Self::with_bounds(self.shared.hash, exact_bytes, Some(exact_bytes))
    }

    fn with_bounds(genesis_hash: block::Hash, max_bytes: u32, min_bytes: Option<u32>) -> Self {
        let max_bytes = max_bytes.clamp(1, MAX_GENESIS_BYTES);
        let min_bytes = min_bytes.map(|bytes| bytes.clamp(1, max_bytes));
        let (rounds, _) = watch::channel(Some(1));
        Self {
            shared: Arc::new(Shared {
                hash: genesis_hash,
                max_bytes,
                min_bytes,
                decode_slots: SlotBudget::new(GENESIS_DECODE_CONCURRENCY)
                    .expect("GENESIS_DECODE_CONCURRENCY is non-zero and fits SlotBudget"),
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

    /// Maximum serialized genesis block bytes reserved on stream 6.
    pub fn max_bytes(&self) -> u32 {
        self.shared.max_bytes
    }

    /// Exact serialized genesis block bytes when known for this network.
    pub fn min_bytes(&self) -> Option<u32> {
        self.shared.min_bytes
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
    pub async fn fetch(&mut self) -> DeliveredGenesis {
        loop {
            let delivered = self.shared.delivered_notify.notified();
            let mut delivered = std::pin::pin!(delivered);
            delivered.as_mut().enable();
            {
                let mut slot = self.shared.lock();
                if let Some(delivery) = slot.take() {
                    // Disarm under the slot lock, so no later block is stored.
                    self.rounds.send_replace(None);
                    return delivery;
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

    /// Maximum serialized genesis block bytes authorized in a reservation.
    pub(super) fn max_bytes(&self) -> u32 {
        self.shared.max_bytes
    }

    /// Minimum `max_response_bytes` a peer must advertise to serve genesis,
    /// when the network's genesis size is known.
    pub(super) fn min_bytes(&self) -> Option<u32> {
        self.shared.min_bytes
    }

    /// Acquire one node-wide genesis decode slot.
    pub(super) async fn decode_slot(&self) -> SlotPermit {
        self.shared.decode_slots.reserve().await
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
    pub(super) fn deliver(
        &self,
        block: Arc<block::Block>,
        supplier: Option<GenesisSupplier>,
    ) -> bool {
        let mut slot = self.shared.lock();
        if slot.is_some() || self.rounds.borrow().is_none() {
            return false;
        }
        *slot = Some(DeliveredGenesis { block, supplier });
        drop(slot);
        self.shared.delivered_notify.notify_waiters();
        true
    }

    /// Deliver `block` as a peer routine does after its checks.
    #[cfg(any(test, feature = "zakura-testkit"))]
    pub fn serve_as_peer(&self, block: Arc<block::Block>) -> bool {
        self.deliver(block, None)
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Option<DeliveredGenesis>> {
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
        let mut fetch = GenesisFetch::for_network(&Network::new_regtest(Default::default()));
        let mut handle = fetch.handle();
        assert_eq!(
            handle.current_round(),
            Some(Some(1)),
            "a new fetch is armed"
        );
        assert_eq!(handle.hash(), block.hash());
        assert_eq!(fetch.max_bytes(), 382);
        assert_eq!(fetch.min_bytes(), Some(382));

        assert!(handle.deliver(block.clone(), None));
        assert!(!handle.deliver(block.clone(), None), "one block per round");
        assert_eq!(fetch.fetch().await.into_block(), block);
        assert_eq!(handle.round_changed().await, Some(None), "taking disarms");
        assert!(
            !handle.deliver(block.clone(), None),
            "a disarmed fetch drops blocks"
        );
    }

    #[tokio::test]
    async fn fetching_again_arms_a_new_round() {
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let mut fetch = GenesisFetch::for_network(&Network::new_regtest(Default::default()));
        let mut handle = fetch.handle();
        handle.deliver(block.clone(), None);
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

        assert!(handle.deliver(block.clone(), None));
        assert_eq!(fetch.fetch().await.into_block(), block);
    }

    #[tokio::test]
    async fn dropping_the_fetch_ends_it_for_routines() {
        let fetch = GenesisFetch::new(block::Hash([1; 32]), 1_692);
        let mut handle = fetch.handle();
        let mut late = fetch.handle();
        drop(fetch);
        assert_eq!(handle.round_changed().await, None);
        assert_eq!(late.current_round(), None);
    }

    #[tokio::test]
    async fn rejecting_a_tampered_delivery_closes_the_supplier_with_bsync_close_18() {
        let block = zakura_chain::block::genesis::regtest_genesis_block();
        let mut fetch = GenesisFetch::for_network(&Network::new_regtest(Default::default()));
        let handle = fetch.handle();
        let connection = CancellationToken::new();
        let close_cause = CloseCause::new();

        assert!(handle.deliver(
            block.clone(),
            Some(GenesisSupplier::new(
                connection.clone(),
                close_cause.clone()
            )),
        ));
        let delivered = fetch.fetch().await;
        assert_eq!(delivered.block(), &block);
        assert!(!connection.is_cancelled());

        delivered.reject_tampered();
        assert!(connection.is_cancelled());
        assert_eq!(
            close_cause.get(),
            Some(CloseOutcome::fault(
                ZAKURA_STREAM_BLOCK_SYNC,
                ZAKURA_REGULATED_BLOCK_SYNC_STREAM_VERSION,
                CloseRow::BSYNC_CLOSE_18,
            ))
        );
    }
}

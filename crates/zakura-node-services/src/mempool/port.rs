//! The pool port: how every caller reaches the pool core.
//!
//! The pool core is one task that owns the node's unmined transactions. The
//! legacy fetcher, RPC, wallets and `tx-relay` all reach it through a
//! [`PoolHandle`]. The core holds the matching [`PoolInbox`].
//!
//! # The contract
//!
//! A caller reserves before it fetches, and submits with the reservation:
//!
//! 1. [`PoolHandle::reserve`] takes one of the node's [`MAX_PENDING`] slots
//!    for one transaction id. It answers [`Unreserved`] when the id is already
//!    known or there is no room. Nothing is fetched without a reservation, so
//!    one count covers a transaction from its fetch to its verdict.
//! 2. [`PoolHandle::submit`] hands over the body. It answers exactly one
//!    [`Verdict`], which says what the body earned its supplier.
//! 3. Dropping a [`Reservation`] that was never submitted frees its slot.
//!
//! The core knows nothing about peers. Whoever sees a peer owns that peer's
//! state: its share of the slots, its cooldown, and who supplied a body. The
//! legacy adapter keeps today's per-peer limit and cooldowns, and `tx-relay`
//! keeps its own. Each applies a verdict's [`Charge`] to the peer that sent
//! the body, and charges nobody for a body that came from this node.
//!
//! A slot is held until the caller that reserved it submits its body or drops
//! the reservation, and at least until the verdict. So if a block mines the
//! id, or the pool turns off, while the caller's fetch is still out, that
//! fetch still holds its slot.
//!
//! A caller drops a reservation when it stops waiting for the body. If its
//! peer can still answer after that, the caller owns the bound on those late
//! bodies, and drops each one before it reaches the core. Holding the slot
//! instead would let peers that never answer fill the core.
//!
//! A caller whose reservation outlives its admission gets that admission's
//! verdict when it submits, as if it had come in time.
//!
//! Readers follow the pool without asking the core for work: the latest
//! [`PoolSnapshot`] and the numbered [`ChangeEntry`] log.

use std::{
    cmp::Reverse,
    collections::VecDeque,
    fmt,
    sync::{Arc, LazyLock},
    time::Duration,
};

use zakura_chain::{
    block,
    transaction::{self, UnminedTx, UnminedTxId, VerifiedUnminedTx},
    transparent,
};
use zakura_rt::{
    collections::{HashMap, HashSet},
    sync::{mpsc, oneshot, watch, CancellationToken, Mutex, PoisonError},
    time::{self, error::Elapsed, Instant},
};

use super::{EvictionCost, TransactionDependencies};
use crate::{block_memory::TransactionHandle, shared_map::SharedMap};

mod parity_cache;
pub use parity_cache::{ParitySymbol, PARITY_DOMAIN, PARITY_SYMBOL_BYTES};

#[cfg(test)]
mod tests;

/// Undecided transactions the core holds at once, node-wide. Leaves room for
/// local submissions and legacy peers beside full [`MAX_READMITTING`] and
/// [`MAX_RELAYED`] shares.
pub const MAX_PENDING: usize = 4_096;

/// Slots that pooled transactions can hold while they are verified again
/// after a reset. The rest of [`MAX_PENDING`] stays free for new admissions.
/// Provisional.
pub const MAX_READMITTING: usize = 1_024;

/// Slots that `tx-relay` fetches can hold at once, so a fetch window held
/// open by peers never takes the slots local submissions, legacy peers and
/// re-admissions need.
///
/// A fetch holds its slot from the request to the verdict, so this limit
/// divided by that time is the most transactions per second that the node can
/// admit. A node that admits fewer than its peers announce never catches up.
/// 128 MB of 8 kB transactions every 12 seconds is about 1,350 per second,
/// which this limit admits while each takes up to 1.5 seconds. The memory
/// pool's `Consumer::Tx`, not this limit, bounds the bytes of fetched bodies.
pub const MAX_RELAYED: usize = 2_048;

/// A reader that falls further behind must resynchronize from the snapshot.
/// The private 256 MB workload removes 32,039 spends in one batch. Reserve
/// 32,768 entries for that batch and 16,384 entries for concurrent changes.
pub const CHANGE_LOG_CAPACITY: usize = match zakura_chain::block::MAX_BLOCK_BYTES {
    256_000_000 => 524_288,
    _ => 24_384,
};

/// How long one verification can take. Provisional.
pub const T_VERIFY: Duration = Duration::from_secs(60);

/// How long a transaction waits for a missing parent, counted from the
/// first time one of its inputs is found missing. Today's wait for a pool
/// parent.
///
/// The wait is flat. It does not stop while a parent is being verified, and
/// waking the transaction or checking it again does not restart it. When it
/// ends, a parked transaction is rejected, and one whose inputs keep
/// arriving during its checks gets one more check and no more. A parent
/// that enters the pool runs a waiting transaction again at once only a few
/// times per tip, and after that at most every few seconds.
pub const T_PARK: Duration = Duration::from_secs(60);

/// Commands that can wait for the core. A full queue makes
/// [`PoolHandle::reserve`] and [`PoolHandle::submit`] wait.
pub const COMMAND_QUEUE: usize = 1_024;

/// Names one reservation to the core.
#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReservationId(pub u64);

/// The core's hold on a relayed fetch's memory lease. Dropping it tells the
/// caller, through its [`TxLeaseEnd`], that the core no longer counts the
/// fetch's bytes. The core shares it with each verification of the fetch's
/// transaction, so the lease ends only once the core and the last work that
/// holds the transaction's bytes drop it.
#[derive(Debug)]
pub struct TxLeaseHold {
    /// Dropped, never sent on: the drop is the signal.
    _ended: oneshot::Sender<()>,
}

/// Resolves once the core no longer counts a relayed fetch's bytes: its
/// transaction was decided and no verification work holds its bytes, or its
/// reservation ended without a body. The caller holds its memory lease until
/// then.
#[derive(Debug, Default)]
pub struct TxLeaseEnd(Option<oneshot::Receiver<()>>);

impl TxLeaseEnd {
    /// Waits until the core lets go of the lease. One the core never held
    /// has already ended.
    pub async fn ended(self) {
        if let Some(ended) = self.0 {
            // The hold's drop, or the core stopping, ends the lease.
            let _ = ended.await;
        }
    }
}

/// A slot in the core for one transaction id.
///
/// Dropping it frees the slot, unless the core has accepted it. That holds
/// while it waits inside a [`PoolCommand`] too, so a caller that is cancelled
/// in the middle of [`PoolHandle::submit`] leaks nothing.
///
/// A caller holds one for the length of one fetch or one delivery and then
/// submits or drops it. A drop puts one id on the port's release queue,
/// which the core empties before each command. The queue is as long as the
/// reservations callers dropped since then, so a caller that hoards
/// reservations and drops them together is the caller's bug to bound.
#[must_use = "dropping a reservation frees its slot"]
pub struct Reservation {
    id: ReservationId,
    tx_id: UnminedTxId,
    release: Option<mpsc::UnboundedSender<ReservationId>>,
    /// Cancelled when the core no longer needs this reservation's body.
    cancel: CancellationToken,
    /// When the core ends the admission. See [`Self::give_up_at`].
    give_up: Option<Instant>,
    /// When the core stops counting a relayed fetch's bytes. See
    /// [`Self::take_tx_lease_end`].
    tx_lease_end: TxLeaseEnd,
    /// What a relayed fetch's memory lease holds once its body decoded. See
    /// [`Self::with_tx_lease_bytes`].
    tx_lease_bytes: Option<u64>,
}

impl Reservation {
    /// Build the reservation the core granted. `release` is the port's
    /// release queue.
    pub fn granted(
        id: ReservationId,
        tx_id: UnminedTxId,
        release: mpsc::UnboundedSender<ReservationId>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            id,
            tx_id,
            release: Some(release),
            cancel,
            give_up: None,
            tx_lease_end: TxLeaseEnd::default(),
            tx_lease_bytes: None,
        }
    }

    /// Has the core end this reservation's admission at `at`, as a
    /// [`LocalFault::VerifyTimeout`], if it is still undecided then. A caller
    /// that frees its own per-peer state at a deadline sets it here, so the
    /// transaction is not still undecided in the core after the caller has
    /// let go of it. Without one, the admission ends only at the core's own
    /// limits, [`T_VERIFY`] and [`T_PARK`].
    pub fn give_up_at(mut self, at: Instant) -> Self {
        self.give_up = Some(at);
        self
    }

    /// When the core ends this reservation's admission, if its caller set a
    /// time. See [`Self::give_up_at`].
    pub fn give_up(&self) -> Option<Instant> {
        self.give_up
    }

    /// Tells the core that the relayed fetch's memory lease holds `bytes`,
    /// which cover the decoded body, so the core counts that many for the
    /// fetch from the submission on. The core fails a relayed body that no
    /// lease covers as [`LocalFault::WrongTransaction`] (`02 §7` item 7,
    /// `mem-7`).
    pub fn with_tx_lease_bytes(mut self, bytes: u64) -> Self {
        self.tx_lease_bytes = Some(bytes);
        self
    }

    /// What the relayed fetch's memory lease holds, if its caller said.
    /// See [`Self::with_tx_lease_bytes`].
    pub fn tx_lease_bytes(&self) -> Option<u64> {
        self.tx_lease_bytes
    }

    /// Cancelled when the core no longer needs the body this reservation
    /// was taken for, such as when a block mines the transaction while it is
    /// fetched. A caller that is fetching stops and drops the reservation,
    /// which frees its slot, as today's pool cancels the download.
    pub fn cancellation(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Takes the signal that the core no longer counts this relayed fetch's
    /// bytes. The caller holds its memory lease for the fetch until it
    /// resolves. A reservation that is not for a relayed fetch, or whose
    /// signal was taken, has one that has already ended.
    pub fn take_tx_lease_end(&mut self) -> TxLeaseEnd {
        std::mem::take(&mut self.tx_lease_end)
    }

    /// The core's name for this reservation.
    pub fn id(&self) -> ReservationId {
        self.id
    }

    /// The transaction id it was reserved for.
    pub fn tx_id(&self) -> UnminedTxId {
        self.tx_id
    }

    /// The core takes over: the outcome is now the core's to deliver, and
    /// dropping this no longer frees anything. Only the core calls this,
    /// when it takes the reservation out of a command.
    pub fn accept(mut self) -> ReservationId {
        self.release = None;
        self.id
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            // The core is gone if this fails, and its slots went with it.
            let _ = release.send(self.id);
        }
    }
}

impl fmt::Debug for Reservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservation")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Why [`PoolHandle::reserve`] granted nothing. The caller fetches nothing.
#[derive(Clone, Debug)]
pub enum Unreserved {
    /// The pool is off, because the node is far from the tip.
    Inactive,
    /// The transaction is in the pool.
    Pooled,
    /// The id is already undecided: another caller reserved it and is
    /// bringing its body in. Today's `AlreadyQueued`.
    Pending,
    /// A cached rejection covers the id.
    Rejected(Rejection),
    /// [`MAX_PENDING`] is reached. The caller can try again later.
    NoRoom,
    /// The core has stopped.
    Stopped,
}

/// How long the core remembers a rejection, which is today's three lists.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RejectionScope {
    /// These exact bytes, until the tip changes.
    ExactTip,
    /// Any transaction with these effects, until the tip changes.
    EffectsTip,
    /// Any transaction with these effects, while this chain keeps growing.
    /// Each reason has its own list, as today.
    EffectsChain(ChainReason),
    /// Not remembered: a parent that never arrived, or a transaction a block
    /// already mined.
    Uncached,
}

/// Why a rejection holds for as long as the chain keeps growing. Today's
/// three chain-scoped lists.
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
pub enum ChainReason {
    /// The tip reached the transaction's expiry height.
    Expired,
    /// The best chain spent one of its inputs or revealed one of its
    /// nullifiers.
    DuplicateSpend,
    /// The best chain mined it.
    Mined,
}

/// What a rejected body earned the peer that sent it. The caller that knows
/// that peer applies it. A body that came from this node charges nobody,
/// whatever its charge.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Charge {
    /// Nothing. The failure does not show the supplier misbehaved.
    None,
    /// The caller refuses the supplier's transactions for a while, as
    /// today's cooldown does.
    Cooldown,
    /// The caller bans or disconnects the supplier.
    Ban,
}

/// The error a rejection carries, kept as today's callers see it.
pub type RejectionDetail = Arc<dyn std::error::Error + Send + Sync + 'static>;

/// A transaction the core refused, and why.
#[derive(Clone, Debug)]
pub struct Rejection {
    /// How long the rejection is remembered.
    pub scope: RejectionScope,
    /// What the body earned its supplier. See [`Charge`].
    pub charge: Charge,
    /// The height of the tip the core held when it decided. A charge was
    /// earned against this tip, so a caller that applies a cooldown can skip
    /// it once the best tip has moved on, as today's pool skips a cooldown
    /// for a failure verified at another height.
    pub tip: block::Height,
    /// Today's error value, for RPC and logs.
    pub detail: RejectionDetail,
}

/// A failure that says nothing about the transaction. Nobody is charged and
/// nothing is cached. The caller can submit again.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum LocalFault {
    /// The verification did not finish before its deadline, or its
    /// submitter's deadline passed. See [`Reservation::give_up_at`].
    VerifyTimeout,
    /// The verification job panicked.
    VerifyPanicked,
    /// A state lookup failed.
    StateUnavailable,
    /// The pool turned off while the transaction was undecided.
    Deactivated,
    /// The reservation was no longer valid when the body arrived.
    StaleReservation,
    /// The body is not the transaction the reservation names.
    WrongTransaction,
    /// The core has stopped.
    Stopped,
}

/// The one answer to a submission.
#[derive(Clone, Debug)]
pub enum Verdict {
    /// The transaction is in the pool.
    Admitted,
    /// The core refused the transaction.
    Rejected(Rejection),
    /// The pool has no submission slot or no room to park a relayed body.
    NoRoom,
    /// A failure on this node.
    LocalFault(LocalFault),
}

/// A best-chain tip.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ChainTip {
    /// The tip block's hash.
    pub hash: block::Hash,
    /// The tip block's height.
    pub height: block::Height,
}

/// A block that joined the best chain.
///
/// It carries its transactions, not only their ids. The core removes the
/// pool transactions that spend what these spend, and an id cannot find a
/// conflict with a transaction that was never in the pool. They are the
/// handles the state already holds, not copies.
#[derive(Clone, Debug)]
pub struct ConnectedBlock {
    /// The block's hash.
    pub hash: block::Hash,
    /// The block's height.
    pub height: block::Height,
    /// The block's transactions, in block order.
    pub transactions: Vec<TransactionHandle>,
    /// The mined ids of `transactions`, in the same order.
    pub transaction_hashes: Arc<[transaction::Hash]>,
}

/// One change to the best chain, as the state's tip watch reports it.
#[derive(Clone, Debug)]
pub enum ChainEvent {
    /// The best chain grew by this one block.
    Grow(ConnectedBlock),
    /// A single tip left the chain. Its verified replacement shares the
    /// same parent and can include one additional block.
    Reorg {
        /// The former tip, including its transactions for readmission.
        disconnected: ConnectedBlock,
        /// The winning branch in height order.
        connected: Vec<ConnectedBlock>,
    },
    /// The tip changed some other way: a reorg, several blocks at once, or a
    /// block whose successor is verified under new rules. Nothing names the
    /// blocks that changed, so the core checks every pooled and parked
    /// transaction again at this tip.
    Reset(ChainTip),
}

/// A position in the change log. The first entry is 1, and 0 is "before any
/// entry".
#[derive(Copy, Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ChangeSeq(pub u64);

/// Why a transaction left the pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RemovalReason {
    /// A block on the best chain mined it.
    Mined,
    /// A block mined a transaction that spends what it spends.
    Conflicted,
    /// Its expiry height passed.
    Expired,
    /// The pool was full and it had the lowest fee rate.
    Evicted,
    /// A transaction it depends on left the pool without being mined.
    Invalidated,
    /// The tip was reset. The core verifies it again, and adds it again if
    /// it passes.
    Reset,
    /// The pool turned off.
    Deactivated,
}

/// One change, in the order the core made it.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Change {
    /// The transaction entered the pool.
    Added(UnminedTxId),
    /// The transaction left the pool.
    Removed {
        /// The transaction.
        id: UnminedTxId,
        /// Why it left.
        reason: RemovalReason,
    },
    /// A submitted transaction was rejected and never entered the pool.
    /// Today's change stream reports this as `Invalidated`.
    ///
    /// A fetch that its reservation's owner reports as failed is logged as
    /// `Refused` for that id too, so a caller that was told another caller
    /// is fetching it ([`Unreserved::Pending`]) learns the id is free
    /// again. tx-relay ends such a wait when it reads this.
    Refused(UnminedTxId),
}

/// One numbered entry of the change log.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ChangeEntry {
    /// The entry's position.
    pub seq: ChangeSeq,
    /// The batch it was published in. A batch is one input to the core.
    pub batch: u64,
    /// The change.
    pub change: Change,
}

/// What a reader gets for its cursor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChangesSince {
    /// Every entry after the cursor, in order. Empty when the reader is up
    /// to date.
    Entries(Vec<ChangeEntry>),
    /// The reader fell off the log. It reads the snapshot and continues from
    /// the snapshot's [`PoolSnapshot::last_change`].
    ///
    /// The snapshot cannot give back a lost [`Change::Refused`], because a
    /// refused transaction was never in the pool. A reader that owes its
    /// subscribers every refusal ends their stream here, as today's change
    /// stream does when a subscriber lags.
    Resync,
}

/// The numbered changes the core has published, newest last.
#[derive(Debug, Default)]
pub struct ChangeLog {
    entries: VecDeque<ChangeEntry>,
    last: ChangeSeq,
    batches: u64,
}

impl ChangeLog {
    /// Append one batch and return the position of its last entry. An empty
    /// batch still counts as a batch.
    pub fn append(&mut self, changes: impl IntoIterator<Item = Change>) -> ChangeSeq {
        self.batches = self.batches.saturating_add(1);
        for change in changes {
            self.last = ChangeSeq(self.last.0.saturating_add(1));
            if self.entries.len() == CHANGE_LOG_CAPACITY {
                self.entries.pop_front();
            }
            self.entries.push_back(ChangeEntry {
                seq: self.last,
                batch: self.batches,
                change,
            });
        }
        self.last
    }

    /// The position of the newest entry.
    pub fn last(&self) -> ChangeSeq {
        self.last
    }

    /// Every entry after `cursor`, up to and including `upto`.
    pub fn between(&self, cursor: ChangeSeq, upto: ChangeSeq) -> ChangesSince {
        match self.since(cursor) {
            ChangesSince::Entries(mut entries) => {
                entries.retain(|entry| entry.seq <= upto);
                ChangesSince::Entries(entries)
            }
            ChangesSince::Resync => ChangesSince::Resync,
        }
    }

    /// Every entry after `cursor`. A read visits only those entries: the log
    /// numbers its entries one after another, so the first one after
    /// `cursor` sits at a known offset from the oldest.
    pub fn since(&self, cursor: ChangeSeq) -> ChangesSince {
        if cursor >= self.last {
            return ChangesSince::Entries(Vec::new());
        }
        let oldest = self.entries.front().map_or(self.last, |entry| entry.seq);
        if cursor.0.saturating_add(1) < oldest.0 {
            return ChangesSince::Resync;
        }
        // The checks above put `cursor + 1` in `oldest..=last`, and the log
        // holds at most `CHANGE_LOG_CAPACITY` entries, so the offset fits.
        let start = usize::try_from(cursor.0.saturating_add(1).saturating_sub(oldest.0))
            .unwrap_or(self.entries.len())
            .min(self.entries.len());
        ChangesSince::Entries(self.entries.range(start..).copied().collect())
    }
}

/// A short name for a transaction in a compact block, which lists one for each
/// of its transactions.
///
/// It is the first eight bytes of a hash of the mined id and the auth digest.
/// Two transactions share a name only by chance, or because their author
/// searched for the pair with about 2^32 hashes. A shared name only makes a
/// receiver fetch the part of the block that carries the transaction. A double
/// spend does the same for less work.
///
/// The name depends on the transaction alone. So a reader finds a block's
/// transactions in an index, and never hashes the whole pool for one block.
#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
pub struct TxHint(pub [u8; 8]);

impl From<UnminedTxId> for TxHint {
    fn from(id: UnminedTxId) -> Self {
        let mut hasher = TX_HINT_HASHER.clone();
        hasher.update(&id.mined_id().0);
        if let Some(auth_digest) = id.auth_digest() {
            hasher.update(&auth_digest.0);
        }
        let hash = *hasher.finalize().as_bytes();
        Self(*hash.first_chunk().expect("a BLAKE3 hash has 32 bytes"))
    }
}

/// The hasher of every [`TxHint`], with its context already absorbed.
static TX_HINT_HASHER: LazyLock<blake3::Hasher> =
    LazyLock::new(|| blake3::Hasher::new_derive_key("Zakura BPv1 tx-hint-v1"));

/// What a [`TxHint`] says of the pool.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum Hinted {
    /// It names the transaction with this mined id.
    One(transaction::Hash),
    /// This many transactions had the same hint at once, less those that left.
    /// It names none of them.
    Several(u32),
}

/// The private parity experiment maintains one extra snapshot index at most.
/// Width eight uses the normal hint index without any additional storage.
pub fn parity_hint_width() -> usize {
    static WIDTH: LazyLock<usize> = LazyLock::new(|| {
        if cfg!(zakura_sim)
            || block::MAX_BLOCK_BYTES != 256_000_000
            || std::env::var_os("WAVE_PARITY").as_deref() != Some(std::ffi::OsStr::new("1"))
        {
            return 8;
        }
        match std::env::var("WAVE_PARITY_HINT_BYTES").as_deref() {
            Ok("8") => 8,
            Ok("5") => 5,
            _ => 6,
        }
    });
    *WIDTH
}

#[derive(Clone, Debug)]
enum PrefixEntry {
    Unique(transaction::Hash),
    Ambiguous(Vec<transaction::Hash>),
}

#[derive(Clone, Debug)]
struct PrefixIndex {
    width: usize,
    entries: SharedMap<TxHint, PrefixEntry>,
}

impl PrefixIndex {
    fn new(width: usize) -> Self {
        Self {
            width,
            entries: SharedMap::default(),
        }
    }

    fn key(&self, mut hint: TxHint) -> TxHint {
        hint.0[self.width..].fill(0);
        hint
    }

    fn add(&mut self, hint: TxHint, id: transaction::Hash) {
        let key = self.key(hint);
        match self.entries.get_mut(&key) {
            Some(entry) => match entry {
                PrefixEntry::Unique(old) => *entry = PrefixEntry::Ambiguous(vec![*old, id]),
                PrefixEntry::Ambiguous(ids) => ids.push(id),
            },
            None => {
                self.entries.insert(key, PrefixEntry::Unique(id));
            }
        }
    }

    fn remove(&mut self, hint: TxHint, id: transaction::Hash) {
        let key = self.key(hint);
        if let Some(PrefixEntry::Ambiguous(ids)) = self.entries.get_mut(&key) {
            ids.retain(|&other| other != id);
            if let [only] = ids.as_slice() {
                let remaining = *only;
                self.entries.insert(key, PrefixEntry::Unique(remaining));
            }
        } else {
            self.entries.remove(&key);
        }
    }
}

/// The pool at one moment. Immutable once published.
#[derive(Clone, Debug)]
pub struct PoolSnapshot {
    /// Whether the pool is on. An inactive pool is empty, and a reader
    /// answers as today's inactive pool does, which is not how an empty
    /// active pool answers.
    pub active: bool,
    /// The tip the pool is valid for.
    pub tip: ChainTip,
    /// The newest change this snapshot includes.
    pub last_change: ChangeSeq,
    /// The dependencies between the transactions.
    pub dependencies: TransactionDependencies,
    /// A later snapshot shares every partition its changes leave alone, so
    /// publishing one costs the size of the change, not of the pool.
    by_mined_id: SharedMap<transaction::Hash, Arc<VerifiedUnminedTx>>,
    by_hint: SharedMap<TxHint, Hinted>,
    prefixes: PrefixIndex,
    parity: Option<parity_cache::ParityCache>,
    spent: SharedMap<transparent::OutPoint, ()>,
}

impl PoolSnapshot {
    /// Build a snapshot of `transactions` and its lookup indexes.
    pub fn new(
        tip: ChainTip,
        last_change: ChangeSeq,
        transactions: Vec<VerifiedUnminedTx>,
        dependencies: TransactionDependencies,
    ) -> Self {
        let mut snapshot = Self {
            active: true,
            tip,
            last_change,
            dependencies,
            by_mined_id: SharedMap::default(),
            by_hint: SharedMap::default(),
            prefixes: PrefixIndex::new(parity_hint_width()),
            parity: parity_cache::ParityCache::configured(),
            spent: SharedMap::default(),
        };
        for tx in transactions {
            snapshot.insert(Arc::new(tx));
        }
        snapshot
    }

    /// The snapshot after `changes`, built from `self`, the one before them.
    ///
    /// Only the transactions `changes` add or remove are touched. The rest
    /// stay shared with `self`. `pooled` looks up a transaction the pool now
    /// holds.
    ///
    /// # Panics
    ///
    /// If `pooled` lacks a transaction that `changes` add and don't remove
    /// again.
    pub fn after<'a>(
        &self,
        tip: ChainTip,
        last_change: ChangeSeq,
        changes: &[Change],
        pooled: impl Fn(&transaction::Hash) -> Option<&'a VerifiedUnminedTx>,
        dependencies: TransactionDependencies,
    ) -> Self {
        let mut next = self.clone();
        next.apply_changes(tip, last_change, changes, pooled, dependencies);
        next
    }

    /// Updates `self` in place with `changes`, keeping untouched entries and
    /// their shared transaction bodies. See [`Self::after`].
    ///
    /// # Panics
    ///
    /// If `pooled` lacks a transaction that `changes` add and don't remove
    /// again.
    pub fn apply_changes<'a>(
        &mut self,
        tip: ChainTip,
        last_change: ChangeSeq,
        changes: &[Change],
        pooled: impl Fn(&transaction::Hash) -> Option<&'a VerifiedUnminedTx>,
        dependencies: TransactionDependencies,
    ) {
        // Only where a transaction ends up counts: one step can add and
        // remove the same one.
        let mut pooled_now: HashMap<transaction::Hash, bool> = HashMap::new();
        for change in changes {
            match change {
                Change::Added(id) => pooled_now.insert(id.mined_id(), true),
                Change::Removed { id, .. } => pooled_now.insert(id.mined_id(), false),
                Change::Refused(_) => None,
            };
        }
        self.active = true;
        self.tip = tip;
        self.last_change = last_change;
        self.dependencies = dependencies;
        // Every old entry goes before any new one: a transaction that
        // leaves can share an outpoint with one that arrives in its place.
        for id in pooled_now.keys() {
            if let Some(old) = self.by_mined_id.remove(id) {
                if let Some(cache) = &mut self.parity {
                    cache.remove(&old.transaction.id());
                }
                for outpoint in old.transaction.transaction().spent_outpoints() {
                    self.spent.remove(&outpoint);
                }
                let hint = old.transaction.id().into();
                self.remove_hint(hint);
                if self.prefixes.width != 8 {
                    self.prefixes.remove(hint, *id);
                }
            }
        }
        for (id, now_pooled) in pooled_now {
            if now_pooled {
                let tx = pooled(&id).expect("a transaction the log added and kept is pooled");
                self.insert(Arc::new(tx.clone()));
            }
        }
    }

    /// Indexes `tx`.
    fn insert(&mut self, tx: Arc<VerifiedUnminedTx>) {
        for outpoint in tx.transaction.transaction().spent_outpoints() {
            self.spent.insert(outpoint, ());
        }
        let id = tx.transaction.id();
        let hint = id.into();
        self.add_hint(hint, id.mined_id());
        if self.prefixes.width != 8 {
            self.prefixes.add(hint, id.mined_id());
        }
        if let Some(cache) = &mut self.parity {
            cache.insert(&tx.transaction);
        }
        self.by_mined_id.insert(id.mined_id(), tx);
    }

    /// The transaction `mined_id`, whose hint is `hint`, entered the pool.
    fn add_hint(&mut self, hint: TxHint, mined_id: transaction::Hash) {
        match self.by_hint.get_mut(&hint) {
            Some(hinted) => {
                *hinted = Hinted::Several(match hinted {
                    Hinted::One(_) => 2,
                    Hinted::Several(count) => count.saturating_add(1),
                });
            }
            None => {
                self.by_hint.insert(hint, Hinted::One(mined_id));
            }
        }
    }

    /// A transaction that `hint` stood for left the pool.
    fn remove_hint(&mut self, hint: TxHint) {
        match self.by_hint.get_mut(&hint) {
            Some(Hinted::Several(count)) if *count > 1 => *count -= 1,
            _ => {
                self.by_hint.remove(&hint);
            }
        }
    }

    /// The pooled transaction that `hint` names, if it names one alone.
    pub fn hinted(&self, hint: &TxHint) -> Option<&VerifiedUnminedTx> {
        match self.by_hint.get(hint)? {
            Hinted::One(id) => self.transaction(id),
            Hinted::Several(_) => None,
        }
    }

    /// Find a unique local candidate. Recovery still authenticates the source bytes.
    pub fn hinted_prefix(&self, hint: &TxHint, width: usize) -> Option<&VerifiedUnminedTx> {
        if width == 8 {
            return self.hinted(hint);
        }
        if width != self.prefixes.width {
            return None;
        }
        match self.prefixes.entries.get(&self.prefixes.key(*hint))? {
            PrefixEntry::Unique(id) => self.transaction(id),
            PrefixEntry::Ambiguous(_) => None,
        }
    }

    /// The transactions, in no particular order.
    pub fn transactions(&self) -> impl Iterator<Item = &VerifiedUnminedTx> + '_ {
        self.by_mined_id.iter().map(|(_, tx)| &**tx)
    }

    /// The transactions, in the order block templates consider them: by
    /// descending ancestor-package fee per cost, then ascending insertion
    /// time and mined id.
    ///
    /// Each package is the transaction and its distinct unconfirmed
    /// ancestors. The order does not itself put parents before children.
    ///
    /// This sorts the whole pool. Only the reader that needs the order pays
    /// for it, not every admission.
    pub fn transactions_by_mining_priority(&self) -> Vec<&Arc<VerifiedUnminedTx>> {
        let mut scored = Vec::with_capacity(self.len());
        scored.extend(
            self.by_mined_id
                .iter()
                .map(|(id, tx)| ((Reverse(self.package_score(id, tx)), tx.time, id), tx)),
        );
        scored.sort_unstable_by_key(|&(key, _)| key);
        scored.into_iter().map(|(_, tx)| tx).collect()
    }

    /// The fee per cost of `tx`, whose mined id is `id`, and its distinct
    /// unconfirmed ancestors together.
    fn package_score(&self, id: &transaction::Hash, tx: &VerifiedUnminedTx) -> EvictionCost {
        let score = |tx: &VerifiedUnminedTx| EvictionCost::new(tx.miner_fee.into(), tx.cost());
        let parents = |id| {
            self.dependencies
                .dependencies()
                .get(id)
                .into_iter()
                .flatten()
        };
        let mut total = score(tx);
        // Admission bounds a dependency group to a few transactions, so this
        // walk and its linear lookups are short.
        let mut ancestors: Vec<&transaction::Hash> = parents(id).collect();
        let mut next = 0;
        while let Some(&ancestor) = ancestors.get(next) {
            next += 1;
            if let Some(tx) = self.transaction(ancestor) {
                total = total.combine(score(tx));
            }
            for parent in parents(ancestor) {
                if !ancestors.contains(&parent) {
                    ancestors.push(parent);
                }
            }
        }
        total
    }

    /// How many transactions the pool holds.
    pub fn len(&self) -> usize {
        self.by_mined_id.len()
    }

    /// Whether the pool holds no transaction.
    pub fn is_empty(&self) -> bool {
        self.by_mined_id.is_empty()
    }

    /// The snapshot of a pool that is off. The core publishes one when it
    /// turns off, and a new active one when it turns on, though no
    /// transaction changed.
    pub fn inactive(tip: ChainTip, last_change: ChangeSeq) -> Self {
        Self {
            active: false,
            ..Self::new(
                tip,
                last_change,
                Vec::new(),
                TransactionDependencies::default(),
            )
        }
    }

    /// The pooled transaction with this mined id.
    pub fn transaction(&self, id: &transaction::Hash) -> Option<&VerifiedUnminedTx> {
        self.by_mined_id.get(id).map(|tx| &**tx)
    }

    /// The output a pooled transaction creates at `outpoint`, legacy or post-quantum (PQ).
    pub fn created_output(
        &self,
        outpoint: &transparent::OutPoint,
    ) -> Option<transparent::CreatedOutput> {
        transparent::created_output(
            self.transaction(&outpoint.hash)?.transaction.transaction(),
            outpoint.index,
        )
    }

    /// Whether a pooled transaction spends `outpoint`.
    pub fn spends(&self, outpoint: &transparent::OutPoint) -> bool {
        self.spent.contains_key(outpoint)
    }
}

/// What the core takes from callers.
#[derive(Debug)]
pub enum PoolCommand {
    /// [`PoolHandle::reserve`].
    Reserve {
        /// The transaction id.
        tx_id: UnminedTxId,
        /// Whether a `tx-relay` fetch asks, which also needs room under
        /// [`MAX_RELAYED`].
        relayed: bool,
        /// Where the answer goes.
        reply: oneshot::Sender<Result<Reservation, Unreserved>>,
    },
    /// [`PoolHandle::submit`].
    Submit {
        /// The reservation the body arrives under. Still armed: if this
        /// command is dropped before the core takes it, the slot is freed.
        reservation: Reservation,
        /// The body.
        transaction: UnminedTx,
        /// Where the verdict goes.
        reply: oneshot::Sender<Verdict>,
    },
    /// [`PoolHandle::fetch_failed`]. The reservation is still armed.
    FetchFailed(Reservation),
    /// A reservation was dropped before the core accepted it. No caller
    /// sends this. [`PoolInbox::next`] yields it.
    Released(ReservationId),
    /// [`PoolHandle::known_ids`].
    KnownIds {
        /// The ids to check.
        ids: HashSet<UnminedTxId>,
        /// The ids the core already knows.
        reply: oneshot::Sender<HashSet<UnminedTxId>>,
    },
    /// [`PoolHandle::rejected_ids`].
    RejectedIds {
        /// The ids to check.
        ids: HashSet<UnminedTxId>,
        /// The ids a cached rejection covers.
        reply: oneshot::Sender<HashSet<UnminedTxId>>,
    },
}

/// The pool as one reader sees it: a snapshot, and the changes that lead up
/// to exactly that snapshot from the reader's cursor.
#[derive(Clone, Debug)]
pub struct PoolView {
    /// The snapshot.
    pub snapshot: Arc<PoolSnapshot>,
    /// The entries after the reader's cursor, none newer than the
    /// snapshot's [`PoolSnapshot::last_change`].
    pub changes: ChangesSince,
}

/// What readers share with the core.
#[derive(Debug, Default)]
struct Shared {
    log: Mutex<ChangeLog>,
}

/// The callers' side of the port. Cheap to clone.
///
/// Every command takes an absolute `deadline` and answers `Err(Elapsed)` if
/// the core has not taken the command and replied by then. The command is
/// tried once first, so a core with room still answers at a passed deadline.
/// A command the core already took still runs: the deadline only ends the
/// caller's wait.
#[derive(Clone, Debug)]
pub struct PoolHandle {
    max_transaction_bytes: u64,
    commands: mpsc::Sender<PoolCommand>,
    snapshot: watch::Receiver<Option<Arc<PoolSnapshot>>>,
    shared: Arc<Shared>,
}

/// Read-only access to the pool: the latest snapshot and the change log.
/// Unlike a [`PoolHandle`], it sends no commands, so holding one does not
/// keep the core running. A verifier the core owns, and a reader that waits
/// for the core to stop, use one.
#[derive(Clone, Debug)]
pub struct PoolReader {
    snapshot: watch::Receiver<Option<Arc<PoolSnapshot>>>,
    shared: Arc<Shared>,
}

impl PoolReader {
    /// The latest snapshot, or `None` until the core has published one.
    pub fn snapshot(&self) -> Option<Arc<PoolSnapshot>> {
        self.snapshot.borrow().clone()
    }

    /// Wait for a snapshot newer than the last one this reader saw. Returns
    /// `false` when the core has stopped.
    pub async fn snapshot_changed(&mut self) -> bool {
        self.snapshot.changed().await.is_ok()
    }

    /// See [`PoolHandle::view`].
    pub fn view(&self, cursor: ChangeSeq) -> Option<PoolView> {
        view(&self.shared, &self.snapshot, cursor)
    }
}

/// The latest snapshot with the changes after `cursor` that it includes.
fn view(
    shared: &Shared,
    snapshot: &watch::Receiver<Option<Arc<PoolSnapshot>>>,
    cursor: ChangeSeq,
) -> Option<PoolView> {
    let log = shared.log.lock().unwrap_or_else(PoisonError::into_inner);
    // The core publishes under this lock, so the snapshot read here is the
    // one the log's newest entry belongs to, or an older one.
    let snapshot = snapshot.borrow().clone()?;
    let changes = log.between(cursor, snapshot.last_change);
    Some(PoolView { snapshot, changes })
}

/// The core's side of the port.
#[derive(Debug)]
pub struct PoolInbox {
    commands: mpsc::Receiver<PoolCommand>,
    releases: mpsc::UnboundedReceiver<ReservationId>,
    release_handle: mpsc::UnboundedSender<ReservationId>,
    snapshot: watch::Sender<Option<Arc<PoolSnapshot>>>,
    shared: Arc<Shared>,
}

/// Create the port. The network takes the handle at startup, and the core
/// takes the inbox when it starts. Until the core publishes its first
/// snapshot, [`PoolHandle::snapshot`] is `None` and commands wait.
pub fn pool_port() -> (PoolHandle, PoolInbox) {
    pool_port_with_limit(u64::MAX)
}

/// Create a port that tells relay the mempool's serialized transaction size limit in bytes.
pub fn pool_port_with_limit(max_transaction_bytes: u64) -> (PoolHandle, PoolInbox) {
    let (commands_tx, commands_rx) = mpsc::channel(COMMAND_QUEUE);
    let (release_tx, release_rx) = mpsc::unbounded_channel();
    let (snapshot_tx, snapshot_rx) = watch::channel(None);
    let shared = Arc::new(Shared::default());
    (
        PoolHandle {
            max_transaction_bytes,
            commands: commands_tx,
            snapshot: snapshot_rx,
            shared: shared.clone(),
        },
        PoolInbox {
            commands: commands_rx,
            releases: release_rx,
            release_handle: release_tx,
            snapshot: snapshot_tx,
            shared,
        },
    )
}

/// `wait`, unless `deadline` passes first. Tokio's timeout polls `wait`
/// before its timer, so an answer that is ready still arrives.
async fn by<T>(
    deadline: Instant,
    wait: impl std::future::Future<Output = T>,
) -> Result<T, Elapsed> {
    time::timeout(deadline.saturating_duration_since(Instant::now()), wait).await
}

impl PoolHandle {
    /// Maximum serialized transaction size in bytes for relay announcements.
    pub fn max_transaction_bytes(&self) -> u64 {
        self.max_transaction_bytes
    }

    /// Reserve one of the node's slots for `tx_id` before fetching or
    /// delivering its body, waiting until `deadline`. See [`PoolHandle`].
    pub async fn reserve(
        &self,
        tx_id: UnminedTxId,
        deadline: Instant,
    ) -> Result<Result<Reservation, Unreserved>, Elapsed> {
        self.reserve_as(tx_id, false, deadline).await
    }

    /// [`Self::reserve`] for a `tx-relay` fetch, which also needs room under
    /// [`MAX_RELAYED`]. The caller leases the body's bytes when the body
    /// arrives and names the lease with [`Reservation::with_tx_lease_bytes`].
    /// The core counts those bytes until it decides the transaction or the
    /// reservation ends, and [`Reservation::take_tx_lease_end`] says when.
    pub async fn reserve_relayed(
        &self,
        tx_id: UnminedTxId,
        deadline: Instant,
    ) -> Result<Result<Reservation, Unreserved>, Elapsed> {
        self.reserve_as(tx_id, true, deadline).await
    }

    /// Sends a reserve command and waits for its answer until `deadline`.
    async fn reserve_as(
        &self,
        tx_id: UnminedTxId,
        relayed: bool,
        deadline: Instant,
    ) -> Result<Result<Reservation, Unreserved>, Elapsed> {
        by(deadline, async {
            let (reply, answer) = oneshot::channel();
            let command = PoolCommand::Reserve {
                tx_id,
                relayed,
                reply,
            };
            if self.commands.send(command).await.is_err() {
                return Err(Unreserved::Stopped);
            }
            answer.await.unwrap_or(Err(Unreserved::Stopped))
        })
        .await
    }

    /// Submit the body `reservation` was taken for, and wait until
    /// `deadline` for its verdict. See [`PoolHandle`].
    ///
    /// Cancelling this before the core takes the command frees the slot.
    pub async fn submit(
        &self,
        reservation: Reservation,
        transaction: UnminedTx,
        deadline: Instant,
    ) -> Result<Verdict, Elapsed> {
        if transaction.id() != reservation.tx_id() {
            // Dropping the reservation frees its slot.
            return Ok(Verdict::LocalFault(LocalFault::WrongTransaction));
        }
        by(deadline, async {
            let (reply, verdict) = oneshot::channel();
            let command = PoolCommand::Submit {
                reservation,
                transaction,
                reply,
            };
            if self.commands.send(command).await.is_err() {
                return Verdict::LocalFault(LocalFault::Stopped);
            }
            verdict
                .await
                .unwrap_or(Verdict::LocalFault(LocalFault::Stopped))
        })
        .await
    }

    /// Submit as [`Self::submit`] does, but hand the body to the core's
    /// queue now or not at all, so the caller holds no body once this
    /// returns. With the queue full the body and the reservation are
    /// dropped, which frees the slot, and the verdict is `NoRoom`. The
    /// verdict is awaited until `deadline`. See [`PoolHandle`].
    pub fn submit_now(
        &self,
        reservation: Reservation,
        transaction: UnminedTx,
        deadline: Instant,
    ) -> impl std::future::Future<Output = Result<Verdict, Elapsed>> + Send + 'static {
        /// What became of the command, without the body.
        enum Sent {
            Queued(oneshot::Receiver<Verdict>),
            Answered(Verdict),
        }
        let sent = if transaction.id() != reservation.tx_id() {
            Sent::Answered(Verdict::LocalFault(LocalFault::WrongTransaction))
        } else {
            let (reply, verdict) = oneshot::channel();
            let command = PoolCommand::Submit {
                reservation,
                transaction,
                reply,
            };
            match self.commands.try_send(command) {
                Ok(()) => Sent::Queued(verdict),
                Err(mpsc::error::TrySendError::Full(_)) => Sent::Answered(Verdict::NoRoom),
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    Sent::Answered(Verdict::LocalFault(LocalFault::Stopped))
                }
            }
        };
        async move {
            match sent {
                Sent::Queued(verdict) => {
                    by(deadline, async {
                        verdict
                            .await
                            .unwrap_or(Verdict::LocalFault(LocalFault::Stopped))
                    })
                    .await
                }
                Sent::Answered(verdict) => Ok(verdict),
            }
        }
    }

    /// Report that the fetch `reservation` was taken for ended without a
    /// body. The slot is freed, as by a drop, and the failure reaches the
    /// change log, as a failed download reaches today's change stream.
    ///
    /// A caller that only stops waiting, and may still get the body, drops
    /// the reservation and does not call this.
    ///
    /// If `deadline` passes first, the reservation is dropped, which still
    /// frees the slot, and only the refusal goes unlogged. See [`PoolHandle`].
    pub async fn fetch_failed(&self, reservation: Reservation, deadline: Instant) {
        // If the core is gone the reservation is dropped with the command.
        let _ = by(
            deadline,
            self.commands.send(PoolCommand::FetchFailed(reservation)),
        )
        .await;
    }

    /// The members of `ids` that a cached rejection covers, waiting until
    /// `deadline`. Takes no slot and answers the same whether or not the core
    /// has room. Empty when the core has stopped. See [`PoolHandle`].
    pub async fn rejected_ids(
        &self,
        ids: HashSet<UnminedTxId>,
        deadline: Instant,
    ) -> Result<HashSet<UnminedTxId>, Elapsed> {
        by(deadline, async {
            let (reply, answer) = oneshot::channel();
            let command = PoolCommand::RejectedIds { ids, reply };
            if self.commands.send(command).await.is_err() {
                return HashSet::new();
            }
            answer.await.unwrap_or_default()
        })
        .await
    }

    /// The members of `ids` that [`Self::reserve`] would refuse without
    /// taking a slot: pooled, undecided, waiting to be verified again after a
    /// reset, or covered by a cached rejection. A caller that shares out
    /// slots of its own asks this first, so an id someone else is bringing
    /// in costs none of them. Waits until `deadline`, and is empty when the
    /// core has stopped. See [`PoolHandle`].
    pub async fn known_ids(
        &self,
        ids: HashSet<UnminedTxId>,
        deadline: Instant,
    ) -> Result<HashSet<UnminedTxId>, Elapsed> {
        by(deadline, async {
            let (reply, answer) = oneshot::channel();
            let command = PoolCommand::KnownIds { ids, reply };
            if self.commands.send(command).await.is_err() {
                return HashSet::new();
            }
            answer.await.unwrap_or_default()
        })
        .await
    }

    /// The latest snapshot, or `None` until the core has attached and
    /// published one.
    pub fn snapshot(&self) -> Option<Arc<PoolSnapshot>> {
        self.snapshot.borrow().clone()
    }

    /// A reader of the snapshot that does not keep the core running.
    pub fn reader(&self) -> PoolReader {
        PoolReader {
            snapshot: self.snapshot.clone(),
            shared: self.shared.clone(),
        }
    }

    /// Wait for a snapshot newer than the last one this handle saw. Returns
    /// `false` when the core has stopped.
    pub async fn snapshot_changed(&mut self) -> bool {
        self.snapshot.changed().await.is_ok()
    }

    /// The latest snapshot with the changes after `cursor` that it
    /// includes, or `None` until the core has published one.
    ///
    /// A reader that announces or serves from the log uses this, so it never
    /// sees an addition ahead of the snapshot that holds the transaction.
    /// Its next cursor is the snapshot's [`PoolSnapshot::last_change`].
    pub fn view(&self, cursor: ChangeSeq) -> Option<PoolView> {
        view(&self.shared, &self.snapshot, cursor)
    }
}

impl PoolInbox {
    /// The snapshot last published, or `None` before the first.
    pub fn published(&self) -> Option<Arc<PoolSnapshot>> {
        self.snapshot.borrow().clone()
    }

    /// The next thing a caller did, or `None` once every handle is gone.
    ///
    /// A dropped reservation arrives as [`PoolCommand::Released`] and wakes
    /// this as any command does, so an idle core still frees the slot and
    /// answers anyone waiting on it. Releases come first, so a freed slot is
    /// seen by the next reservation.
    pub async fn next(&mut self) -> Option<PoolCommand> {
        zakura_rt::select! {
            biased;
            Some(released) = self.releases.recv() => Some(PoolCommand::Released(released)),
            command = self.commands.recv() => command,
        }
    }

    /// What [`Self::next`] would yield now, without waiting: a dropped
    /// reservation first, then a queued command.
    pub fn try_next(&mut self) -> Option<PoolCommand> {
        if let Ok(released) = self.releases.try_recv() {
            return Some(PoolCommand::Released(released));
        }
        self.commands.try_recv().ok()
    }

    /// The next command, or `None` once every handle is gone. This does not
    /// wake for a dropped reservation. The core's task uses [`Self::next`].
    #[cfg(test)]
    pub(crate) async fn command(&mut self) -> Option<PoolCommand> {
        self.commands.recv().await
    }

    /// A reservation that was dropped before the core accepted it, if one is
    /// waiting. The core drains these before it answers a command, so a
    /// freed slot is seen by the next reservation.
    #[cfg(test)]
    pub(crate) fn released(&mut self) -> Option<ReservationId> {
        self.releases.try_recv().ok()
    }

    /// Grant a reservation whose drop the core will hear about, and which
    /// the core cancels through `cancel`.
    pub fn grant(
        &self,
        id: ReservationId,
        tx_id: UnminedTxId,
        cancel: CancellationToken,
    ) -> Reservation {
        Reservation::granted(id, tx_id, self.release_handle.clone(), cancel)
    }

    /// [`Self::grant`] for a relayed fetch whose bytes the core counts until
    /// it drops the returned hold. The caller learns of the drop through
    /// [`Reservation::take_tx_lease_end`].
    pub fn grant_relayed(
        &self,
        id: ReservationId,
        tx_id: UnminedTxId,
        cancel: CancellationToken,
    ) -> (Reservation, TxLeaseHold) {
        let (hold, ended) = oneshot::channel();
        let mut reservation = self.grant(id, tx_id, cancel);
        reservation.tx_lease_end = TxLeaseEnd(Some(ended));
        (reservation, TxLeaseHold { _ended: hold })
    }

    /// Publish one batch: append `changes` to the log, then publish the
    /// snapshot `build` makes for the position of the batch's last entry.
    ///
    /// Both happen under the log's lock, so [`PoolHandle::view`] never pairs
    /// a snapshot with entries newer than it.
    ///
    /// The core publishes a batch before it starts the jobs that batch
    /// calls for. A verification that looks an unmined output up therefore
    /// reads a pool at least as new as the one that started it.
    pub fn publish(
        &self,
        changes: impl IntoIterator<Item = Change>,
        build: impl FnOnce(ChangeSeq) -> PoolSnapshot,
    ) {
        self.publish_batches([changes], build);
    }

    /// Publish several batches, in order, and one snapshot for the position
    /// of the last batch's last entry. Readers see the batches as separate
    /// batches, and no snapshot between them. See [`Self::publish`].
    pub fn publish_batches<C: IntoIterator<Item = Change>>(
        &self,
        batches: impl IntoIterator<Item = C>,
        build: impl FnOnce(ChangeSeq) -> PoolSnapshot,
    ) {
        let mut log = self
            .shared
            .log
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut last = log.last();
        for changes in batches {
            last = log.append(changes);
        }
        let snapshot = Arc::new(build(last));
        self.snapshot.send_replace(Some(snapshot));
    }

    /// Publish several batches, in order, updating the stored snapshot slot in
    /// place via `update`. See [`Self::publish_batches`].
    pub fn publish_batches_in_place<C: IntoIterator<Item = Change>>(
        &self,
        batches: impl IntoIterator<Item = C>,
        update: impl FnOnce(&mut Option<Arc<PoolSnapshot>>, ChangeSeq),
    ) {
        let mut log = self
            .shared
            .log
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut last = log.last();
        for changes in batches {
            last = log.append(changes);
        }
        self.snapshot.send_modify(|slot| update(slot, last));
    }
}

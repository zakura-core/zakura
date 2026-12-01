//! Shared body-ownership claims between v2 block fronts.
//!
//! Body claims live in one hash map behind a non-awaited `Mutex`
//! (`SharedBodyClaims`), so BPv1 and native `block_sync` share them without
//! coupling `block_sync` to BPv1 or changing any legacy path (`dual-1`).
//!
//! Every entry carries an expiry deadline, so a dead entry can never pin a
//! height (`bpv1-57`). An entry is one of two kinds:
//!
//! - A **claim**. BPv1 claims a body before headerchain sees its header, until
//!   its reconstruction deadline, and extends the claim to its verification
//!   deadline once the block assembles (`bpv1-44`, `bpv1-82`).
//! - A **reservation**. Native block sync reserves a body for BPv1 when it
//!   learns a header in BPv1's window before BPv1 claims the body. The
//!   reservation lasts BPv1's metadata grace. BPv1 turns it into a claim when
//!   the block's `HeaderMeta` arrives.
//!
//! Native block sync reserves each hash at most once, so BPv1 delays a body by
//! at most one grace before its claim, and never after a release. Releasing an
//! entry for any reason but [`BodyClaimRelease::Committed`], or installing a
//! claim or reservation with an earlier expiry, bumps one watch generation, so
//! native block sync wakes immediately to fetch the missing body or to re-arm
//! its claim-expiry timer.

use std::{sync::Arc, time::Duration};

use zakura_chain::block;
// The simulator parks a task on a contended `zakura_rt` mutex. A std mutex
// would block the run's only thread while its holder waits at a preemption
// point, such as block sync's start under `if_all_unclaimed`.
use zakura_rt::{
    collections::{HashMap, HashSet},
    sync::{watch, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

/// Reason a body claim is released.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum BodyClaimRelease {
    /// Block committed (or delivered as duplicate); native sync does not need to fetch.
    Committed,
    /// BPv1 gave up (deadline, repair exhausted, re-encode fail, or root mismatch);
    /// native block sync should fetch the body immediately.
    Fallback,
    /// Block retired or consensus-invalid.
    Retired,
    /// Every copy of the block's metadata failed its commitment check.
    FailedMeta,
    /// BPv1 parked the block's metadata because headerchain lacks its parent.
    /// Native block sync can't fetch the body either, and the retry claims it
    /// again.
    Parked,
}

/// The heights whose bodies BPv1 may fetch, as BPv1 last published them.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct Bpv1Window {
    /// BPv1 admits heights strictly above this one (`bpv1-7`).
    pub low_exclusive: u32,
    /// BPv1 admits heights up to and including this one (`bpv1-76`).
    pub high_inclusive: u32,
    /// How long native block sync reserves a body in the window for BPv1.
    pub grace: Duration,
}

impl Bpv1Window {
    fn contains(&self, height: u32) -> bool {
        self.low_exclusive < height && height <= self.high_inclusive
    }

    /// Whether the window holds no height, as while the node catches up.
    fn is_empty(&self) -> bool {
        self.high_inclusive <= self.low_exclusive
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum EntryKind {
    /// Native block sync holds the body for BPv1's `HeaderMeta`.
    Reserved,
    /// BPv1 owns the body download.
    Claimed,
}

#[derive(Copy, Clone, Debug)]
struct Entry {
    kind: EntryKind,
    expiry: Instant,
}

/// The most hashes that [`Table::seen`] and [`Table::released`] each hold.
/// BPv1's window spans `2 × PROPAGATION_DEPTH` heights, so honest forks stay
/// far below it. A peer's statuses can name hashes that never become blocks.
/// At the cap nothing new is reserved, and both syncs fetch at once. A mark
/// that the cap refuses still stops reservations, through
/// [`Table::unmarked_through`], and a release record it refuses stops claims,
/// through [`Table::unrecorded_through`].
const MAX_SEEN: usize = 1024;

#[derive(Debug, Default)]
struct Table {
    entries: HashMap<block::Hash, Entry>,
    /// Hashes seen reserved or claimed, or released for a reason other than
    /// [`BodyClaimRelease::Committed`], by the window's top when last seen.
    /// They are never reserved again. A hash leaves when BPv1's window moves
    /// above that top.
    seen: HashMap<block::Hash, u32>,
    /// The highest window top under which [`Self::see`] could not record a
    /// hash at the cap. Nothing at or below it is reserved until BPv1's
    /// window moves above it, so a skipped mark never lets a hash be reserved
    /// again.
    unmarked_through: Option<u32>,
    /// Hashes released for a reason other than
    /// [`BodyClaimRelease::Committed`] or [`BodyClaimRelease::Parked`], by
    /// the window's top at the release. Native block sync owns their bodies,
    /// so they are never claimed again, and they leave as [`Self::seen`]
    /// does. Holds at most [`MAX_SEEN`].
    released: HashMap<block::Hash, u32>,
    /// The highest window top under which a release could not record its
    /// hash in [`Self::released`] at the cap. No claim is installed until
    /// BPv1's window moves above it, so a dropped record never lets a
    /// released body be claimed again.
    unrecorded_through: Option<u32>,
    window: Option<Bpv1Window>,
    /// The node ids of the peers with a live BPv1 session. Only they send
    /// this node `HeaderMeta`.
    bpv1_peers: HashSet<[u8; 32]>,
}

impl Table {
    fn prune(&mut self, now: Instant) -> usize {
        let before = self.entries.len();
        self.entries.retain(|_, entry| now < entry.expiry);
        before - self.entries.len()
    }

    /// Records `hash` in [`Self::seen`] at the window's top, or raises an
    /// existing mark to it. At the cap, raises [`Self::unmarked_through`] to
    /// the top instead. Records nothing while BPv1 publishes no window.
    ///
    /// The mark never uses a caller's height: header sync's height comes from
    /// a peer's status, and no header in the window lies above its top.
    fn see(&mut self, hash: block::Hash) {
        let Some(window) = self.window else {
            return;
        };
        let height = window.high_inclusive;
        if let Some(marked) = self.seen.get_mut(&hash) {
            *marked = (*marked).max(height);
            return;
        }
        if self.seen.len() < MAX_SEEN {
            self.seen.insert(hash, height);
        } else {
            self.unmarked_through = self.unmarked_through.max(Some(height));
        }
    }

    fn is_live(&self, hash: &block::Hash, now: Instant) -> bool {
        self.live_kind(hash, now).is_some()
    }

    fn live_kind(&self, hash: &block::Hash, now: Instant) -> Option<EntryKind> {
        self.entries
            .get(hash)
            .filter(|entry| now < entry.expiry)
            .map(|entry| entry.kind)
    }
}

/// Shared, cheaply cloneable table of body claims and reservations, each
/// keyed by block hash with an expiry deadline.
///
/// The internal `Mutex` is never held across an `.await`.
#[derive(Clone, Debug)]
pub struct SharedBodyClaims {
    table: Arc<Mutex<Table>>,
    /// Bumped on a release for any reason but [`BodyClaimRelease::Committed`],
    /// when a new claim or reservation installs an earlier expiry deadline,
    /// and when a prune
    /// removes an expired entry. A holder's expiry timer may have been armed
    /// for that entry, so its removal must wake the holder.
    generation_tx: Arc<watch::Sender<u64>>,
}

impl Default for SharedBodyClaims {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedBodyClaims {
    /// Creates a new shared body-claims set.
    pub fn new() -> Self {
        let (generation_tx, _rx) = watch::channel(0u64);
        Self {
            table: Arc::new(Mutex::new(Table::default())),
            generation_tx: Arc::new(generation_tx),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Claims `hash` for BPv1 until `deadline`, judging expiry at `now`.
    ///
    /// Returns `true` if the claim is newly installed, replaces an expired
    /// entry, or replaces a live reservation. Returns `false` if a live claim
    /// already exists, `deadline` has passed, `hash` was released for a
    /// reason other than [`BodyClaimRelease::Committed`] or
    /// [`BodyClaimRelease::Parked`], a release that the cap could not record
    /// is still in BPv1's window, or BPv1's window is empty.
    pub fn claim_at(&self, hash: block::Hash, deadline: Instant, now: Instant) -> bool {
        let earlier_expiry = {
            let mut table = self.lock();
            // The comparison includes expired entries, which block sync's
            // timer may still be armed for.
            let earlier = table.entries.values().all(|entry| deadline < entry.expiry);
            let pruned = table.prune(now) > 0;
            let claimed = table
                .entries
                .get(&hash)
                .is_some_and(|entry| entry.kind == EntryKind::Claimed);
            // BPv1 admits nothing in an empty window, and a release's record
            // there is gone at the next window, so a peer could otherwise
            // resend metadata to claim the body again.
            let empty_window = table.window.is_some_and(|window| window.is_empty());
            if now >= deadline
                || claimed
                || empty_window
                || table.released.contains_key(&hash)
                || table.unrecorded_through.is_some()
            {
                drop(table);
                if pruned {
                    self.bump_generation();
                }
                return false;
            }
            table.entries.insert(
                hash,
                Entry {
                    kind: EntryKind::Claimed,
                    expiry: deadline,
                },
            );
            earlier || pruned
        };
        if earlier_expiry {
            self.bump_generation();
        }
        true
    }

    /// Moves the live claim on `hash` to expire at `deadline`, judging expiry
    /// at `now`.
    ///
    /// Returns `true` if a live claim existed and `deadline` is later than its
    /// expiry. A reservation never extends. A later expiry needs no wake:
    /// block sync's timer fires at the earlier one, finds the hash still
    /// claimed, and re-arms.
    pub fn extend_at(&self, hash: block::Hash, deadline: Instant, now: Instant) -> bool {
        let mut table = self.lock();
        match table.entries.get_mut(&hash) {
            Some(entry)
                if entry.kind == EntryKind::Claimed
                    && now < entry.expiry
                    && entry.expiry < deadline =>
            {
                entry.expiry = deadline;
                true
            }
            _ => false,
        }
    }

    /// Releases `hash`. Unless the block committed, notifies subscribers so
    /// native block sync can fetch the body immediately, and hands the body
    /// to native block sync for as long as the window holds it: a later
    /// [`Self::defer_to_bpv1`] never reserves it, and a later
    /// [`Self::claim_at`] never claims it, so metadata that BPv1 keeps
    /// rejecting cannot keep native block sync off the body. A
    /// [`BodyClaimRelease::Parked`] release notifies and marks the same way,
    /// but leaves the body claimable for BPv1's retry.
    pub fn release(&self, hash: block::Hash, reason: BodyClaimRelease) -> bool {
        let removed = {
            let mut table = self.lock();
            if reason != BodyClaimRelease::Committed {
                table.see(hash);
            }
            if !matches!(
                reason,
                BodyClaimRelease::Committed | BodyClaimRelease::Parked
            ) {
                if let Some(window) = table.window {
                    let top = window.high_inclusive;
                    // Like a mark, a record keeps the highest top, so a
                    // release under a lower window never ends it early.
                    if let Some(recorded) = table.released.get_mut(&hash) {
                        *recorded = (*recorded).max(top);
                    } else if table.released.len() < MAX_SEEN {
                        table.released.insert(hash, top);
                    } else {
                        table.unrecorded_through = table.unrecorded_through.max(Some(top));
                    }
                }
            }
            table.entries.remove(&hash).is_some()
        };
        if reason != BodyClaimRelease::Committed {
            self.bump_generation();
        }
        removed
    }

    /// Publishes the heights BPv1 may fetch. `None` turns reservations off.
    ///
    /// Forgets the hashes that native block sync saw at or below the new
    /// window: native block sync never reserves those heights again.
    pub fn set_bpv1_window(&self, window: Option<Bpv1Window>) {
        let mut table = self.lock();
        if let Some(window) = window {
            table
                .seen
                .retain(|_, height| *height > window.low_exclusive);
            table
                .released
                .retain(|_, height| *height > window.low_exclusive);
            if table
                .unmarked_through
                .is_some_and(|height| height <= window.low_exclusive)
            {
                table.unmarked_through = None;
            }
            if table
                .unrecorded_through
                .is_some_and(|height| height <= window.low_exclusive)
            {
                table.unrecorded_through = None;
            }
        }
        table.window = window;
    }

    /// Records whether the peer with node id `peer` has a live BPv1 session.
    /// Without any, no `HeaderMeta` can arrive, so nothing is reserved.
    pub fn set_bpv1_peer(&self, peer: [u8; 32], live: bool) {
        let mut table = self.lock();
        if live {
            table.bpv1_peers.insert(peer);
        } else {
            table.bpv1_peers.remove(&peer);
        }
    }

    /// Whether the peer with node id `peer` has a live BPv1 session, so it
    /// sends this node `HeaderMeta` for the blocks it admits.
    pub fn is_bpv1_peer(&self, peer: &[u8; 32]) -> bool {
        self.lock().bpv1_peers.contains(peer)
    }

    /// Native block sync asks whether to skip the needed body `hash` at
    /// `height` for now, judging expiry at `now`. Header sync asks the same
    /// before it fetches the header `hash` from a BPv1 peer, so the header
    /// and the body share one reservation.
    ///
    /// Returns `true` while a live claim covers `hash`, or a live reservation
    /// covers it and `height` lies in BPv1's window: header sync reserves at
    /// a peer's height, and native block sync's height is the header's own.
    /// A live reservation asked about outside the window ends. If no entry
    /// covers it, and native block sync never saw it covered before,
    /// and `height` lies in BPv1's window while BPv1 is live, reserves it for
    /// the window's grace and returns `true`. Otherwise returns `false`, and
    /// native block sync fetches the body.
    ///
    /// A new reservation with the earliest expiry bumps the generation, as a
    /// claim does: header sync and native block sync both reserve, and the
    /// other holder's expiry timer was armed before this reservation existed.
    pub fn defer_to_bpv1(&self, hash: block::Hash, height: u32, now: Instant) -> bool {
        let earliest_expiry = {
            let mut table = self.lock();
            if let Some(kind) = table.live_kind(&hash, now) {
                table.see(hash);
                let in_window = table.window.is_some_and(|window| window.contains(height));
                if kind == EntryKind::Claimed || in_window {
                    return true;
                }
                // BPv1 fetches no body outside its window, so the
                // reservation ends here. The queue and the writer check only
                // the hash, and would skip the body until it expired.
                table.entries.remove(&hash);
                drop(table);
                self.bump_generation();
                return false;
            }
            if table.seen.contains_key(&hash) {
                table.see(hash);
                return false;
            }
            if table.seen.len() >= MAX_SEEN
                || table
                    .unmarked_through
                    .is_some_and(|through| height <= through)
                || table.bpv1_peers.is_empty()
            {
                return false;
            }
            let Some(window) = table.window.filter(|window| window.contains(height)) else {
                return false;
            };
            let expiry = now + window.grace;
            // The comparison includes expired entries, which a holder's
            // timer may still be armed for.
            let earliest = table.entries.values().all(|entry| expiry < entry.expiry);
            table.entries.insert(
                hash,
                Entry {
                    kind: EntryKind::Reserved,
                    expiry,
                },
            );
            table.see(hash);
            earliest
        };
        if earliest_expiry {
            self.bump_generation();
        }
        true
    }

    /// Runs `transition` only if no hash in `hashes` holds a live claim or
    /// reservation at `now`, and returns its result.
    ///
    /// The claims lock stays held during `transition`, so a concurrent claim
    /// lands either before the check or after the transition. `transition`
    /// must not call back into this table.
    pub fn if_all_unclaimed<'a, T>(
        &self,
        hashes: impl IntoIterator<Item = &'a block::Hash>,
        now: Instant,
        transition: impl FnOnce() -> T,
    ) -> Option<T> {
        let table = self.lock();
        hashes
            .into_iter()
            .all(|hash| !table.is_live(hash, now))
            .then(transition)
    }

    /// Returns `true` iff `hash` currently has an unexpired claim or
    /// reservation.
    pub fn is_claimed(&self, hash: block::Hash, now: Instant) -> bool {
        self.lock().is_live(&hash, now)
    }

    /// Prunes expired entries (`now >= deadline`) and returns how many expired.
    pub fn prune_expired(&self, now: Instant) -> usize {
        let pruned = self.lock().prune(now);
        if pruned > 0 {
            self.bump_generation();
        }
        pruned
    }

    /// Prunes expired entries at `now`, as [`Self::prune_expired`] does, and
    /// returns the earliest remaining expiry, which lies after `now`.
    pub fn next_live_expiry(&self, now: Instant) -> Option<Instant> {
        let (pruned, next) = {
            let mut table = self.lock();
            let pruned = table.prune(now);
            (
                pruned,
                table.entries.values().map(|entry| entry.expiry).min(),
            )
        };
        if pruned > 0 {
            self.bump_generation();
        }
        next
    }

    /// Earliest expiry deadline across entries, for timer wakeups.
    pub fn next_expiry(&self) -> Option<Instant> {
        self.lock().entries.values().map(|entry| entry.expiry).min()
    }

    /// Subscribes to the wake generation. Native block sync re-queries needed
    /// bodies and re-arms its claim-expiry timer on every change.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation_tx.subscribe()
    }

    fn bump_generation(&self) {
        self.generation_tx
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn claim_blocks_until_release_or_deadline_expiry() {
        let claims = SharedBodyClaims::new();
        let mut rx = claims.subscribe();
        let t0 = Instant::now();
        let h = block::Hash([0xAA; 32]);

        assert!(claims.claim_at(h, t0 + Duration::from_secs(10), t0));
        assert!(!claims.claim_at(h, t0 + Duration::from_secs(10), t0));
        assert!(claims.is_claimed(h, t0 + Duration::from_secs(5)));
        assert!(!claims.is_claimed(h, t0 + Duration::from_secs(10)));
        // The first claim installed the earliest expiry, which also bumps the generation.
        assert!(rx.has_changed().unwrap());
        rx.mark_unchanged();

        // Releasing with Fallback notifies subscriber immediately.
        assert!(claims.release(h, BodyClaimRelease::Fallback));
        assert!(!claims.is_claimed(h, t0));
        assert!(rx.has_changed().unwrap());
    }

    #[test]
    fn retired_release_wakes_and_committed_release_does_not() {
        let claims = SharedBodyClaims::new();
        let mut rx = claims.subscribe();
        let t0 = Instant::now();
        let (a, b) = (block::Hash([0xAA; 32]), block::Hash([0xBB; 32]));
        assert!(claims.claim_at(a, t0 + Duration::from_secs(10), t0));
        assert!(claims.claim_at(b, t0 + Duration::from_secs(10), t0));
        rx.mark_unchanged();

        assert!(claims.release(a, BodyClaimRelease::Committed));
        assert!(
            !rx.has_changed().unwrap(),
            "a committed body needs no fetch"
        );
        assert!(claims.release(b, BodyClaimRelease::Retired));
        assert!(rx.has_changed().unwrap(), "a retired claim frees the body");
    }

    #[test]
    fn extending_a_live_claim_moves_its_expiry_later_only() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let h = block::Hash([0xAA; 32]);
        let (early, late) = (t0 + Duration::from_secs(10), t0 + Duration::from_secs(30));

        assert!(!claims.extend_at(h, late, t0), "no claim to extend");
        assert!(claims.claim_at(h, early, t0));
        let mut rx = claims.subscribe();
        rx.mark_unchanged();
        assert!(
            !claims.extend_at(h, early, t0),
            "an equal expiry is no extension"
        );
        assert!(claims.extend_at(h, late, t0));
        assert!(!rx.has_changed().unwrap(), "a later expiry wakes nobody");
        assert!(claims.is_claimed(h, early));
        assert_eq!(claims.next_expiry(), Some(late));
        assert!(
            !claims.extend_at(h, early, t0),
            "an extension never shortens"
        );

        assert!(claims.release(h, BodyClaimRelease::Fallback));
        assert!(
            !claims.extend_at(h, late, t0),
            "a released claim stays released"
        );
        assert!(claims.claim_at(h, early, t0));
        assert!(
            !claims.extend_at(h, late, early),
            "an expired claim stays expired"
        );
    }

    #[test]
    fn transition_runs_only_while_every_hash_is_unclaimed() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let (a, b) = (block::Hash([0xAA; 32]), block::Hash([0xBB; 32]));
        assert_eq!(claims.if_all_unclaimed([&a, &b], t0, || 7), Some(7));
        assert!(claims.claim_at(b, t0 + Duration::from_secs(10), t0));
        assert_eq!(claims.if_all_unclaimed([&a, &b], t0, || 7), None);
        assert_eq!(
            claims.if_all_unclaimed([&a, &b], t0 + Duration::from_secs(10), || 7),
            Some(7),
            "an expired claim does not block the transition",
        );
    }

    fn window(low_exclusive: u32, high_inclusive: u32) -> Option<Bpv1Window> {
        Some(Bpv1Window {
            low_exclusive,
            high_inclusive,
            grace: Duration::from_secs(1),
        })
    }

    #[test]
    fn native_reserves_a_body_in_the_window_once() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let h = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 116));

        assert!(
            !claims.defer_to_bpv1(h, 101, t0),
            "no live BPv1 session, no reservation"
        );
        assert!(!claims.is_bpv1_peer(&[7; 32]));
        claims.set_bpv1_peer([7; 32], true);
        assert!(
            !claims.defer_to_bpv1(h, 84, t0),
            "the window excludes its low"
        );
        assert!(!claims.defer_to_bpv1(h, 117, t0), "above the window");
        assert!(
            claims.defer_to_bpv1(h, 116, t0),
            "the window includes its high"
        );
        assert!(claims.is_claimed(h, t0));
        assert_eq!(claims.next_expiry(), Some(t0 + Duration::from_secs(1)));
        assert!(claims.defer_to_bpv1(h, 116, t0), "the reservation is live");

        let t1 = t0 + Duration::from_secs(1);
        assert!(!claims.is_claimed(h, t1), "the reservation expires");
        assert_eq!(claims.prune_expired(t1), 1);
        assert!(
            !claims.defer_to_bpv1(h, 116, t1),
            "native block sync reserves each hash once"
        );
    }

    #[test]
    fn bpv1_claim_upgrades_a_reservation_and_a_reservation_never_extends() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let h = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.defer_to_bpv1(h, 101, t0));
        let late = t0 + Duration::from_secs(15);
        assert!(
            !claims.extend_at(h, late, t0),
            "a reservation never extends"
        );

        assert!(
            claims.claim_at(h, late, t0),
            "a claim replaces a reservation"
        );
        assert!(
            !claims.claim_at(h, late, t0),
            "a claim does not replace a claim"
        );
        assert!(claims.is_claimed(h, t0 + Duration::from_secs(10)));
        assert!(claims.extend_at(h, late + Duration::from_secs(1), t0));
    }

    #[test]
    fn native_never_reserves_a_body_it_saw_claimed() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let h = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.claim_at(h, t0 + Duration::from_secs(15), t0));
        assert!(claims.defer_to_bpv1(h, 101, t0), "the claim is live");

        assert!(claims.release(h, BodyClaimRelease::Fallback));
        assert!(
            !claims.defer_to_bpv1(h, 101, t0),
            "a released body goes to native block sync at once"
        );
    }

    #[test]
    fn a_moving_window_forgets_marks_below_it() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let (a, b) = (block::Hash([0xAA; 32]), block::Hash([0xBB; 32]));
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.defer_to_bpv1(a, 90, t0));
        let t1 = t0 + Duration::from_secs(1);
        claims.prune_expired(t1);
        claims.set_bpv1_window(window(90, 120));
        assert!(claims.defer_to_bpv1(b, 100, t1));

        claims.set_bpv1_window(window(116, 148));
        assert_eq!(
            claims.lock().seen.keys().collect::<Vec<_>>(),
            [&b],
            "a's mark sat at the old top, 116"
        );
        let t2 = t1 + Duration::from_secs(1);
        assert!(!claims.defer_to_bpv1(b, 117, t2), "b's mark sits at 120");

        claims.set_bpv1_window(None);
        let c = block::Hash([0xCC; 32]);
        assert!(
            !claims.defer_to_bpv1(c, 101, t2),
            "no window, no reservation"
        );
    }

    #[test]
    fn any_prune_of_an_expired_entry_wakes_subscribers() {
        let claims = SharedBodyClaims::new();
        let mut generation = claims.subscribe();
        let t0 = Instant::now();
        let (a, b, c) = (
            block::Hash([0xAA; 32]),
            block::Hash([0xBB; 32]),
            block::Hash([0xCC; 32]),
        );
        let t1 = t0 + Duration::from_secs(1);
        assert!(claims.claim_at(a, t1, t0));
        generation.borrow_and_update();

        // Another holder's claim prunes `a`, whose expiry a timer may still wait for.
        assert!(claims.claim_at(b, t1 + Duration::from_secs(9), t1));
        assert!(generation.has_changed().unwrap(), "the claim's prune wakes");
        generation.borrow_and_update();

        assert!(claims.claim_at(c, t1 + Duration::from_secs(1), t1));
        generation.borrow_and_update();
        let t2 = t1 + Duration::from_secs(1);
        assert_eq!(
            claims.next_live_expiry(t2),
            Some(t1 + Duration::from_secs(9)),
            "the earliest expiry after the prune"
        );
        assert!(generation.has_changed().unwrap(), "the read's prune wakes");
        generation.borrow_and_update();
        assert_eq!(claims.prune_expired(t2), 0);
        assert!(
            !generation.has_changed().unwrap(),
            "a prune that removes nothing does not wake"
        );
    }

    /// Header sync and native block sync both reserve. A holder arms its
    /// expiry timer from [`SharedBodyClaims::next_expiry`] before the other
    /// holder's reservation exists, so the earliest one must wake it.
    #[test]
    fn a_reservation_with_the_earliest_expiry_wakes_subscribers() {
        let claims = SharedBodyClaims::new();
        let mut generation = claims.subscribe();
        let t0 = Instant::now();
        let (a, b, c) = (
            block::Hash([0xAA; 32]),
            block::Hash([0xBB; 32]),
            block::Hash([0xCC; 32]),
        );
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        let e = block::Hash([0xEE; 32]);
        assert!(claims.claim_at(e, t0 + Duration::from_secs(15), t0));
        generation.borrow_and_update();

        assert!(claims.defer_to_bpv1(a, 101, t0));
        assert!(
            generation.has_changed().unwrap(),
            "the reservation expires before the claim"
        );
        generation.borrow_and_update();

        assert!(claims.defer_to_bpv1(a, 101, t0));
        assert!(
            !generation.has_changed().unwrap(),
            "a live reservation installs nothing"
        );

        assert!(claims.claim_at(b, t0 + Duration::from_millis(500), t0));
        generation.borrow_and_update();
        assert!(claims.defer_to_bpv1(c, 102, t0));
        assert!(
            !generation.has_changed().unwrap(),
            "an earlier claim's timer fires first and re-arms"
        );

        let t1 = t0 + Duration::from_millis(100);
        assert!(claims.release(b, BodyClaimRelease::Committed));
        let d = block::Hash([0xDD; 32]);
        assert!(claims.defer_to_bpv1(d, 103, t1));
        assert!(
            !generation.has_changed().unwrap(),
            "`a` and `c` still expire before `d`"
        );
        assert_eq!(claims.next_expiry(), Some(t0 + Duration::from_secs(1)));
    }

    #[test]
    fn a_release_before_native_asks_still_hands_the_body_over_at_once() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let (released, committed) = (block::Hash([0xAA; 32]), block::Hash([0xBB; 32]));
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.claim_at(released, t0 + Duration::from_secs(15), t0));
        assert!(claims.claim_at(committed, t0 + Duration::from_secs(15), t0));

        // Native block sync never asked while the claims were live.
        assert!(claims.release(released, BodyClaimRelease::Fallback));
        assert!(claims.release(committed, BodyClaimRelease::Committed));
        assert!(
            !claims.defer_to_bpv1(released, 101, t0),
            "a fallback release is never reserved afterwards"
        );
        assert!(
            claims.defer_to_bpv1(committed, 101, t0),
            "a committed release marks nothing"
        );

        claims.set_bpv1_window(window(116, 140));
        assert!(
            !claims.lock().seen.contains_key(&released),
            "the mark leaves with the window"
        );
    }

    #[test]
    fn a_full_seen_set_reserves_nothing() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        for index in 0..MAX_SEEN {
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(&u64::try_from(index).unwrap().to_le_bytes());
            assert!(claims.defer_to_bpv1(block::Hash(bytes), 101, t0));
        }
        assert!(
            !claims.defer_to_bpv1(block::Hash([0xFF; 32]), 101, t0),
            "at the cap, both syncs fetch at once"
        );
        assert_eq!(claims.lock().seen.len(), MAX_SEEN);
    }

    #[test]
    fn a_release_refuses_every_later_claim_until_the_window_passes() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_secs(15);
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        for (byte, reason) in [
            (0xAA, BodyClaimRelease::Fallback),
            (0xBB, BodyClaimRelease::Retired),
            (0xCC, BodyClaimRelease::FailedMeta),
        ] {
            let released = block::Hash([byte; 32]);
            assert!(claims.claim_at(released, deadline, t0));
            assert!(claims.release(released, reason));
            assert!(
                !claims.claim_at(released, deadline, t0),
                "{reason:?}: another copy's metadata cannot defer native block sync again"
            );
            assert!(!claims.is_claimed(released, t0));
            assert!(!claims.defer_to_bpv1(released, 101, t0));
        }

        let committed = block::Hash([0xDD; 32]);
        assert!(claims.claim_at(committed, deadline, t0));
        assert!(claims.release(committed, BodyClaimRelease::Committed));
        assert!(
            claims.claim_at(committed, deadline, t0),
            "a committed release hands nothing to native block sync"
        );

        claims.set_bpv1_window(window(116, 140));
        assert!(
            claims.claim_at(block::Hash([0xAA; 32]), deadline, t0),
            "the mark leaves with the window"
        );
    }

    /// A parked child's release wakes holders and marks the hash, but BPv1's
    /// retry still claims the body. Native block sync can't fetch it until
    /// headerchain knows the parent.
    #[test]
    fn a_parked_release_leaves_the_body_claimable() {
        let claims = SharedBodyClaims::new();
        let mut generation = claims.subscribe();
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_secs(15);
        let child = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.claim_at(child, deadline, t0));
        generation.borrow_and_update();

        assert!(claims.release(child, BodyClaimRelease::Parked));
        assert!(
            generation.has_changed().unwrap(),
            "the release wakes holders"
        );
        assert!(
            !claims.defer_to_bpv1(child, 101, t0),
            "the hash stays marked"
        );
        assert!(
            claims.claim_at(child, deadline, t0),
            "the retry claims the body again"
        );
    }

    /// A second release under a lower window top keeps the higher record, so
    /// the record stays until the window passes the block's earlier top.
    #[test]
    fn a_second_release_keeps_the_higher_record() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_secs(15);
        let hash = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(88, 120));
        assert!(claims.claim_at(hash, deadline, t0));
        assert!(claims.release(hash, BodyClaimRelease::Fallback));
        // A reorg lowers the window's top, and the block is released again.
        claims.set_bpv1_window(window(88, 116));
        claims.release(hash, BodyClaimRelease::Fallback);

        claims.set_bpv1_window(window(116, 148));
        assert!(
            !claims.claim_at(hash, deadline, t0),
            "the record still sits at 120"
        );
    }

    /// While the node catches up, BPv1's window holds no height, and a
    /// release's record would be gone at the next window. So no claim is
    /// installed, and a peer can't resend metadata to hold the body.
    #[test]
    fn an_empty_window_refuses_every_claim() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_secs(15);
        let hash = block::Hash([0xE1; 32]);
        // A header tip of 1,000 and a verified tip of 100 give `(984, 116]`.
        claims.set_bpv1_window(window(984, 116));
        assert!(!claims.claim_at(hash, deadline, t0));
        assert!(
            !claims.is_claimed(hash, t0),
            "native block sync keeps the body"
        );

        claims.set_bpv1_window(window(84, 116));
        assert!(
            claims.claim_at(hash, deadline, t0),
            "a window that holds heights takes claims again"
        );
    }

    /// A release that the full map cannot record stops every claim until the
    /// window moves above it, so a peer that fills the map cannot claim a
    /// released body again.
    #[test]
    fn a_release_past_the_cap_stops_claims_until_the_window_passes() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_secs(15);
        claims.set_bpv1_window(window(84, 116));
        for index in 0..MAX_SEEN {
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(&u64::try_from(index).unwrap().to_le_bytes());
            let filler = block::Hash(bytes);
            assert!(claims.claim_at(filler, deadline, t0));
            assert!(claims.release(filler, BodyClaimRelease::Fallback));
        }
        let dropped = block::Hash([0xAA; 32]);
        assert!(claims.claim_at(dropped, deadline, t0));
        assert!(claims.release(dropped, BodyClaimRelease::Fallback));
        assert!(
            !claims.lock().released.contains_key(&dropped),
            "the full map drops the record"
        );
        assert!(
            !claims.claim_at(dropped, deadline, t0),
            "native block sync keeps the body"
        );
        assert!(
            !claims.claim_at(block::Hash([0xBB; 32]), deadline, t0),
            "every claim waits for the window"
        );

        claims.set_bpv1_window(window(116, 148));
        assert!(
            claims.claim_at(dropped, deadline, t0),
            "the window moved above the dropped release"
        );
    }

    #[test]
    fn a_reservation_holds_only_a_body_in_the_window() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let hash = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(104, 116));
        claims.set_bpv1_peer([7; 32], true);
        // Header sync reserves at the height a peer's status names.
        assert!(claims.defer_to_bpv1(hash, 105, t0));
        let mut generation = claims.subscribe();
        generation.borrow_and_update();

        assert!(
            !claims.defer_to_bpv1(hash, 117, t0),
            "native block sync fetches a header above the window at once"
        );
        assert!(
            generation.has_changed().unwrap(),
            "ending the reservation wakes the holders"
        );
        assert!(
            !claims.is_claimed(hash, t0),
            "the queue and the writer see the reservation end"
        );
        assert!(
            !claims.defer_to_bpv1(hash, 105, t0),
            "the hash is reserved once"
        );

        let claimed = block::Hash([0xBB; 32]);
        assert!(claims.claim_at(claimed, t0 + Duration::from_secs(15), t0));
        assert!(
            claims.defer_to_bpv1(claimed, 117, t0),
            "a claim holds the body until BPv1 admits or releases it"
        );
    }

    #[test]
    fn a_mark_sits_at_the_window_top_whatever_height_a_peer_names() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let hash = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 116));
        claims.set_bpv1_peer([7; 32], true);
        // Header sync reserves at a peer's understated height, and the window
        // passes that height before native block sync asks at the header's.
        assert!(claims.defer_to_bpv1(hash, 86, t0));
        let expired = t0 + Duration::from_secs(1);
        claims.set_bpv1_window(window(90, 122));
        assert!(
            !claims.defer_to_bpv1(hash, 101, expired),
            "native block sync never reserves the body a second time"
        );

        // Asking again raises the mark to the new top, 122, and a peer's
        // height above the window cannot raise it further.
        assert!(!claims.defer_to_bpv1(hash, u32::MAX, expired));
        claims.set_bpv1_window(window(116, 148));
        assert!(claims.lock().seen.contains_key(&hash));
        claims.set_bpv1_window(window(122, 154));
        assert!(
            !claims.lock().seen.contains_key(&hash),
            "the mark leaves once the window passes its top"
        );
    }

    #[test]
    fn a_release_at_the_cap_is_never_reserved_after_the_window_moves() {
        let claims = SharedBodyClaims::new();
        let t0 = Instant::now();
        let released = block::Hash([0xAA; 32]);
        claims.set_bpv1_window(window(84, 100));
        claims.set_bpv1_peer([7; 32], true);
        assert!(claims.claim_at(released, t0 + Duration::from_secs(15), t0));
        for index in 0..MAX_SEEN {
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(&u64::try_from(index).unwrap().to_le_bytes());
            assert!(claims.defer_to_bpv1(block::Hash(bytes), 85, t0));
        }

        // The full set refuses the release's mark, made under a higher top.
        claims.set_bpv1_window(window(84, 116));
        assert!(claims.release(released, BodyClaimRelease::Fallback));
        assert!(!claims.lock().seen.contains_key(&released));

        // The window drops the filler marks but still holds the block.
        claims.set_bpv1_window(window(100, 132));
        assert!(claims.lock().seen.is_empty());
        assert!(
            !claims.defer_to_bpv1(released, 101, t0),
            "a release the cap could not mark is never reserved afterwards"
        );

        claims.set_bpv1_window(window(117, 141));
        assert!(
            claims.defer_to_bpv1(block::Hash([0xBB; 32]), 130, t0),
            "reservations resume once the window passes the skipped mark"
        );
    }
}

//! Worker permits for stripe jobs, with decodes strictly ahead of checks
//! (Plan 15 Fix 4.4).
//!
//! A [`StripeJob::Decode`] blocks its stripe's assembly. A
//! [`StripeJob::Check`] re-encodes a stripe that is already assemblable,
//! so it can wait (`decision-10`). The gate grants at most
//! `decode_concurrency` permits at once, as the shared semaphore before
//! it did. A freed permit goes to the oldest waiting decode, and to the
//! oldest waiting check when no decode waits and no block verification
//! is in flight. A check still waits for at most [`DECODES_PER_CHECK`]
//! decodes once verification finishes, because a regenerated pushed seed
//! goes out only after its stripe's check, and new blocks' decodes could
//! otherwise hold it back for as long as they keep coming.

use std::{collections::VecDeque, sync::Arc};

use zakura_rt::sync::{oneshot, Mutex, MutexGuard, PoisonError};

use super::blocks::StripeJob;

/// The most decodes that take a freed permit ahead of a waiting check.
pub const DECODES_PER_CHECK: usize = 4;

/// Permits for stripe jobs. Decodes take a freed permit before checks.
#[derive(Debug)]
pub struct StripeJobGate {
    state: Mutex<GateState>,
}

#[derive(Debug)]
struct GateState {
    /// Permits no job holds.
    free: usize,
    /// Waiting decodes, oldest first.
    decodes: VecDeque<DecodeWaiter>,
    bypasses: usize,
    /// Waiting checks, oldest first.
    checks: VecDeque<oneshot::Sender<StripeJobPermit>>,
    /// Decodes that took a permit while the oldest check waited.
    decodes_ahead: usize,
    /// Block verifications currently in flight; checks yield while positive.
    verifications: usize,
}

/// One stripe job's permit. Dropping it hands the permit to the next
/// waiting job, or frees it.
#[derive(Debug)]
pub struct StripeJobPermit {
    /// `None` once the permit passed to no one and must not be freed.
    gate: Option<Arc<StripeJobGate>>,
}

/// Keeps [`StripeJob::Check`] jobs queued while an assembled block is being
/// verified, so re-encoding parity parts does not compete with block
/// validation on the shared Rayon pool. [`StripeJob::Decode`] jobs are
/// unaffected.
#[derive(Debug)]
pub(crate) struct VerificationGuard {
    gate: Arc<StripeJobGate>,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum DecodeOrder {
    Prefix(zakura_chain::block::Hash, u32),
    Deadline(zakura_rt::time::Instant),
}

#[derive(Debug)]
struct DecodeWaiter {
    priority: Option<DecodeOrder>,
    tx: oneshot::Sender<StripeJobPermit>,
}

impl GateState {
    /// Give the oldest decode waiter a turn after at most four bypasses.
    /// Equal deadlines preserve arrival order within the block.
    fn next_decode(&mut self) -> Option<oneshot::Sender<StripeJobPermit>> {
        let head = self.decodes.front()?;
        let mut index = 0;
        if self.bypasses < DECODES_PER_CHECK {
            if let Some(DecodeOrder::Prefix(block, _)) = head.priority {
                index = self
                    .decodes
                    .iter()
                    .enumerate()
                    .filter_map(|(i, w)| {
                        let DecodeOrder::Prefix(id, stripe) = w.priority? else {
                            return None;
                        };
                        (id == block).then_some((stripe, i))
                    })
                    .min()?
                    .1;
            } else if let Some(DecodeOrder::Deadline(first)) = head.priority {
                let mut earliest = first;
                for (i, waiter) in self.decodes.iter().enumerate().skip(1) {
                    if let Some(DecodeOrder::Deadline(deadline)) = waiter.priority {
                        if deadline < earliest {
                            earliest = deadline;
                            index = i;
                        }
                    }
                }
            }
        }
        self.bypasses = if index == 0 { 0 } else { self.bypasses + 1 };
        self.decodes.remove(index).map(|w| w.tx)
    }
}

impl StripeJobGate {
    /// A gate that grants at most `permits` permits at once, and at least one.
    pub fn new(permits: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                free: permits.max(1),
                decodes: VecDeque::new(),
                bypasses: 0,
                checks: VecDeque::new(),
                decodes_ahead: 0,
                verifications: 0,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Marks one block verification as in flight until the returned guard drops.
    pub(crate) fn begin_verification(self: &Arc<Self>) -> VerificationGuard {
        let mut state = self.lock();
        state.verifications += 1;
        VerificationGuard {
            gate: Arc::clone(self),
        }
    }

    /// Waits for a permit to run `job`. A free permit is taken at once,
    /// except that [`StripeJob::Check`] waits while any block verification
    /// is in flight.
    pub async fn acquire(self: &Arc<Self>, job: StripeJob) -> StripeJobPermit {
        self.acquire_ranked(job, None).await
    }

    pub(super) async fn acquire_ranked(
        self: &Arc<Self>,
        job: StripeJob,
        priority: Option<DecodeOrder>,
    ) -> StripeJobPermit {
        let granted = {
            let mut state = self.lock();
            let may_take_free = match job {
                StripeJob::Decode => true,
                StripeJob::Check => state.verifications == 0,
            };
            if state.free > 0 && may_take_free {
                state.free -= 1;
                return StripeJobPermit {
                    gate: Some(Arc::clone(self)),
                };
            }
            let (tx, rx) = oneshot::channel();
            match job {
                StripeJob::Decode => state.decodes.push_back(DecodeWaiter { priority, tx }),
                StripeJob::Check => state.checks.push_back(tx),
            }
            rx
        };
        // The gate drops a waiter's sender only to send it a permit.
        granted
            .await
            .expect("the gate sends every waiter a permit before it drops its sender")
    }

    /// The number of jobs waiting for a permit, as `(decodes, checks)`.
    pub fn waiting(&self) -> (usize, usize) {
        let state = self.lock();
        (state.decodes.len(), state.checks.len())
    }

    /// Passes a released permit to the oldest waiting decode, else to the
    /// oldest waiting check (when no block verification is in flight), else
    /// frees it. The oldest check goes first once [`DECODES_PER_CHECK`]
    /// decodes went ahead of it and no verification is in flight. A waiter
    /// that stopped waiting is skipped.
    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut state = self.lock();
                let checks_allowed = state.verifications == 0;
                let check_due = checks_allowed && state.decodes_ahead >= DECODES_PER_CHECK;
                let next = if !state.decodes.is_empty() && (!check_due || state.checks.is_empty()) {
                    if checks_allowed && !state.checks.is_empty() {
                        state.decodes_ahead += 1;
                    }
                    state.next_decode()
                } else {
                    state.decodes_ahead = 0;
                    if checks_allowed {
                        state.checks.pop_front()
                    } else {
                        None
                    }
                };
                let Some(next) = next else {
                    state.free += 1;
                    return;
                };
                next
            };
            let permit = StripeJobPermit {
                gate: Some(Arc::clone(self)),
            };
            match next.send(permit) {
                Ok(()) => return,
                // The waiter is gone, so the permit goes to the next one.
                Err(mut unsent) => unsent.gate = None,
            }
        }
    }

    /// Ends one in-flight block verification and hands any free permits to
    /// waiting checks once no verification remains.
    fn end_verification(self: &Arc<Self>) {
        let mut to_wake = Vec::new();
        {
            let mut state = self.lock();
            state.verifications = state.verifications.saturating_sub(1);
            if state.verifications == 0 {
                while state.free > 0 && state.decodes.is_empty() {
                    let Some(check) = state.checks.pop_front() else {
                        break;
                    };
                    state.free -= 1;
                    state.decodes_ahead = 0;
                    to_wake.push(check);
                }
            }
        }
        for waiter in to_wake {
            let permit = StripeJobPermit {
                gate: Some(Arc::clone(self)),
            };
            if let Err(mut unsent) = waiter.send(permit) {
                // Hand this unused permit to the next waiting job, or free it.
                unsent.gate = None;
                self.release();
            }
        }
    }
}

impl Drop for VerificationGuard {
    fn drop(&mut self) {
        self.gate.end_verification();
    }
}

impl Drop for StripeJobPermit {
    fn drop(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.release();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    };

    use futures::task::noop_waker_ref;

    use super::{DecodeOrder, StripeJob, StripeJobGate, StripeJobPermit};

    type Acquire<'a> = Pin<Box<dyn Future<Output = StripeJobPermit> + 'a>>;

    /// Polls `acquire` once: the permit if the gate granted it.
    fn poll(acquire: &mut Acquire<'_>) -> Option<StripeJobPermit> {
        match acquire
            .as_mut()
            .poll(&mut Context::from_waker(noop_waker_ref()))
        {
            Poll::Ready(permit) => Some(permit),
            Poll::Pending => None,
        }
    }

    fn acquire(gate: &std::sync::Arc<StripeJobGate>, job: StripeJob) -> Acquire<'_> {
        Box::pin(gate.acquire(job))
    }

    #[test]
    fn earlier_deadline_preserves_fifo_ties_and_bounds_bypasses() {
        let gate = StripeJobGate::new(1);
        let held = poll(&mut acquire(&gate, StripeJob::Decode)).unwrap();
        let ranked = |deadline| -> Acquire<'_> {
            Box::pin(gate.acquire_ranked(StripeJob::Decode, Some(DecodeOrder::Deadline(deadline))))
        };
        let older = zakura_rt::time::Instant::now();
        let newer = older + std::time::Duration::from_millis(200);
        let mut head = ranked(newer);
        let mut second = ranked(newer);
        assert!(poll(&mut head).is_none());
        assert!(poll(&mut second).is_none());
        let mut first: Vec<_> = (0..5).map(|_| ranked(older)).collect();
        for job in &mut first {
            assert!(poll(job).is_none());
        }
        drop(held);
        for job in &mut first[..4] {
            drop(poll(job).unwrap());
        }
        drop(poll(&mut head).unwrap());
        drop(poll(&mut first[4]).unwrap());
        drop(poll(&mut second).unwrap());
        assert_eq!(gate.waiting(), (0, 0));
    }

    #[test]
    fn cancelled_deadline_waiter_returns_permit_to_survivor() {
        let gate = StripeJobGate::new(1);
        let held = poll(&mut acquire(&gate, StripeJob::Decode)).unwrap();
        let older = zakura_rt::time::Instant::now();
        let newer = older + std::time::Duration::from_millis(200);
        let mut next: Acquire<'_> =
            Box::pin(gate.acquire_ranked(StripeJob::Decode, Some(DecodeOrder::Deadline(newer))));
        let mut gone: Acquire<'_> =
            Box::pin(gate.acquire_ranked(StripeJob::Decode, Some(DecodeOrder::Deadline(older))));
        assert!(poll(&mut next).is_none());
        assert!(poll(&mut gone).is_none());
        drop(gone);
        drop(held);
        drop(poll(&mut next).unwrap());
        assert_eq!(gate.waiting(), (0, 0));
        assert!(poll(&mut acquire(&gate, StripeJob::Decode)).is_some());
    }

    #[test]
    fn prefix_priority_bounds_bypass_and_preserves_block_order() {
        let gate = StripeJobGate::new(1);
        let held = poll(&mut acquire(&gate, StripeJob::Decode)).unwrap();
        let ranked = |id, n| -> Acquire<'_> {
            Box::pin(gate.acquire_ranked(
                StripeJob::Decode,
                Some(DecodeOrder::Prefix(zakura_chain::block::Hash([id; 32]), n)),
            ))
        };
        let mut head = ranked(1, 10);
        let mut other = ranked(2, 0);
        assert!(poll(&mut head).is_none());
        assert!(poll(&mut other).is_none());
        let mut low: Vec<_> = (1..=5).map(|n| ranked(1, n)).collect();
        for job in &mut low {
            assert!(poll(job).is_none());
        }
        drop(held);
        for job in &mut low[..4] {
            drop(poll(job).unwrap());
        }
        drop(poll(&mut head).unwrap());
        drop(poll(&mut other).unwrap());
        drop(poll(&mut low[4]).unwrap());
        assert_eq!(gate.waiting(), (0, 0));
    }

    /// The gate grants at most its permit count at once, like the
    /// semaphore it replaces, whatever the jobs' kinds.
    #[test]
    fn grants_at_most_its_permits() {
        let gate = StripeJobGate::new(2);
        let first = poll(&mut acquire(&gate, StripeJob::Check)).expect("a permit is free");
        let second = poll(&mut acquire(&gate, StripeJob::Decode)).expect("a permit is free");
        let mut third = acquire(&gate, StripeJob::Decode);
        assert!(poll(&mut third).is_none(), "both permits are held");
        drop(first);
        assert!(poll(&mut third).is_some(), "a released permit passes on");
        drop(second);
        assert_eq!(gate.waiting(), (0, 0));
    }

    /// Plan 15 Fix 4.4: a freed permit goes to a waiting decode before an
    /// older waiting check, and to the check once no decode waits.
    #[test]
    fn a_waiting_decode_takes_a_freed_permit_before_an_older_check() {
        let gate = StripeJobGate::new(1);
        let running = poll(&mut acquire(&gate, StripeJob::Check)).expect("a permit is free");
        let mut check = acquire(&gate, StripeJob::Check);
        assert!(poll(&mut check).is_none());
        let mut first_decode = acquire(&gate, StripeJob::Decode);
        let mut second_decode = acquire(&gate, StripeJob::Decode);
        assert!(poll(&mut first_decode).is_none());
        assert!(poll(&mut second_decode).is_none());
        assert_eq!(gate.waiting(), (2, 1));

        drop(running);
        let decoding = poll(&mut first_decode).expect("the oldest decode goes first");
        assert!(poll(&mut check).is_none(), "the check yields to decodes");
        drop(decoding);
        let decoding = poll(&mut second_decode).expect("the next decode goes next");
        assert!(poll(&mut check).is_none(), "the check yields to decodes");
        drop(decoding);
        assert!(
            poll(&mut check).is_some(),
            "no decode waits, so the check runs"
        );
    }

    /// A decode that stopped waiting gives up its turn: the permit passes
    /// to the next waiter instead of leaking.
    #[test]
    fn a_cancelled_waiter_passes_its_turn_on() {
        let gate = StripeJobGate::new(1);
        let running = poll(&mut acquire(&gate, StripeJob::Decode)).expect("a permit is free");
        let mut cancelled = acquire(&gate, StripeJob::Decode);
        assert!(poll(&mut cancelled).is_none());
        let mut check = acquire(&gate, StripeJob::Check);
        assert!(poll(&mut check).is_none());
        drop(cancelled);
        drop(running);
        let checking = poll(&mut check).expect("the cancelled decode's turn passes on");
        drop(checking);
        assert!(
            poll(&mut acquire(&gate, StripeJob::Decode)).is_some(),
            "the permit is free again"
        );
    }

    /// A steady stream of decodes delays a waiting check by at most
    /// `DECODES_PER_CHECK` grants; the decodes then go on.
    #[test]
    fn a_check_waits_behind_at_most_decodes_per_check_decodes() {
        use super::DECODES_PER_CHECK;
        let gate = StripeJobGate::new(1);
        let mut running = poll(&mut acquire(&gate, StripeJob::Decode)).expect("a permit is free");
        let mut check = acquire(&gate, StripeJob::Check);
        assert!(poll(&mut check).is_none());
        for _ in 0..DECODES_PER_CHECK {
            // A new decode arrives behind each running one.
            let mut decode = acquire(&gate, StripeJob::Decode);
            assert!(poll(&mut decode).is_none());
            drop(running);
            running = poll(&mut decode).expect("the waiting decode goes first");
            assert!(poll(&mut check).is_none(), "the check yields to decodes");
        }
        let mut decode = acquire(&gate, StripeJob::Decode);
        assert!(poll(&mut decode).is_none());
        drop(running);
        let checking = poll(&mut check).expect("the check's turn came");
        assert!(
            poll(&mut decode).is_none(),
            "the decode waits for the check"
        );
        drop(checking);
        assert!(poll(&mut decode).is_some(), "decodes go on after the check");
    }

    /// Checks wait while any block verification is in flight, even when
    /// permits are free, while decodes still take free permits immediately.
    #[test]
    fn checks_yield_to_active_verifications_while_decodes_proceed() {
        let gate = StripeJobGate::new(2);
        let guard_one = gate.begin_verification();
        let guard_two = gate.begin_verification();

        let mut check = acquire(&gate, StripeJob::Check);
        assert!(
            poll(&mut check).is_none(),
            "check must wait while verification is active"
        );
        assert_eq!(gate.waiting(), (0, 1));

        let decode = poll(&mut acquire(&gate, StripeJob::Decode))
            .expect("decode must not be blocked by active verification");
        drop(decode);
        assert!(
            poll(&mut check).is_none(),
            "check still waits after decode releases while verification is active"
        );

        drop(guard_one);
        assert!(
            poll(&mut check).is_none(),
            "second verification keeps check waiting"
        );

        drop(guard_two);
        let checking =
            poll(&mut check).expect("check wakes as soon as the last verification finishes");
        drop(checking);
        assert_eq!(gate.waiting(), (0, 0));
    }

    /// A check cancelled while waiting on verification does not leak a permit
    /// when verification finishes.
    #[test]
    fn cancelled_check_under_verification_passes_permit_on() {
        let gate = StripeJobGate::new(1);
        let guard = gate.begin_verification();
        let mut cancelled = acquire(&gate, StripeJob::Check);
        let mut surviving = acquire(&gate, StripeJob::Check);
        assert!(poll(&mut cancelled).is_none());
        assert!(poll(&mut surviving).is_none());
        drop(cancelled);

        drop(guard);
        let checking = poll(&mut surviving)
            .expect("surviving check receives the permit when the earlier waiter dropped");
        drop(checking);
        assert!(
            poll(&mut acquire(&gate, StripeJob::Check)).is_some(),
            "permit is returned cleanly"
        );
    }
}

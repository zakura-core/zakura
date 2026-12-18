//! Worker permits for stripe jobs, with decodes strictly ahead of checks
//! (Plan 15 Fix 4.4).
//!
//! A [`StripeJob::Decode`] blocks its stripe's assembly. A
//! [`StripeJob::Check`] re-encodes a stripe that is already assemblable,
//! so it can wait (`decision-10`). The gate grants at most
//! `decode_concurrency` permits at once, as the shared semaphore before
//! it did. A freed permit goes to the oldest waiting decode, and to the
//! oldest waiting check when no decode waits. A check still waits for at
//! most [`DECODES_PER_CHECK`] decodes, because a regenerated pushed seed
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
    decodes: VecDeque<oneshot::Sender<StripeJobPermit>>,
    /// Waiting checks, oldest first.
    checks: VecDeque<oneshot::Sender<StripeJobPermit>>,
    /// Decodes that took a permit while the oldest check waited.
    decodes_ahead: usize,
}

/// One stripe job's permit. Dropping it hands the permit to the next
/// waiting job, or frees it.
#[derive(Debug)]
pub struct StripeJobPermit {
    /// `None` once the permit passed to no one and must not be freed.
    gate: Option<Arc<StripeJobGate>>,
}

impl StripeJobGate {
    /// A gate that grants at most `permits` permits at once, and at least one.
    pub fn new(permits: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                free: permits.max(1),
                decodes: VecDeque::new(),
                checks: VecDeque::new(),
                decodes_ahead: 0,
            }),
        })
    }

    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for a permit to run `job`. A free permit is taken at once:
    /// one is free only while no job waits.
    pub async fn acquire(self: &Arc<Self>, job: StripeJob) -> StripeJobPermit {
        let granted = {
            let mut state = self.lock();
            if state.free > 0 {
                state.free -= 1;
                return StripeJobPermit {
                    gate: Some(Arc::clone(self)),
                };
            }
            let (tx, rx) = oneshot::channel();
            match job {
                StripeJob::Decode => state.decodes.push_back(tx),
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
    /// oldest waiting check, else frees it. The oldest check goes first once
    /// [`DECODES_PER_CHECK`] decodes went ahead of it. A waiter that stopped
    /// waiting is skipped.
    fn release(self: &Arc<Self>) {
        loop {
            let next = {
                let mut state = self.lock();
                let check_due = state.decodes_ahead >= DECODES_PER_CHECK;
                let next = match state.decodes.pop_front() {
                    Some(decode) if !check_due || state.checks.is_empty() => {
                        if !state.checks.is_empty() {
                            state.decodes_ahead += 1;
                        }
                        Some(decode)
                    }
                    decode => {
                        if let Some(decode) = decode {
                            state.decodes.push_front(decode);
                        }
                        state.decodes_ahead = 0;
                        state.checks.pop_front()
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

    use super::{StripeJob, StripeJobGate, StripeJobPermit};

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
}

//! Serve's properties, one test each, then an operation-sequence proptest.

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Wake, Waker},
    time::Duration,
};

use tokio::sync::Semaphore;
use zakura_test::execution::ExecutionProbe;

use super::*;
use crate::zakura::regulation::OutputByteBudget;
use crate::zakura::{
    framed_channel,
    regulation::{
        test_family::{decode, Probe, GET},
        SlotBudget,
    },
    FramedRecv,
};

mod sequences;

/// What one test request makes `produce` do.
#[derive(Clone, Debug, Default)]
pub(super) struct Job {
    /// Parts to send before the ending.
    pub(super) parts: u32,
    /// Bytes of each part.
    pub(super) part_len: usize,
    /// Wait for a permit here before producing.
    pub(super) gate: Option<Arc<Semaphore>>,
    /// Wait for a permit here before each part.
    pub(super) per_part: Option<Arc<Semaphore>>,
    /// Run a blocking operation under this probe first.
    pub(super) blocking: Option<Arc<ExecutionProbe>>,
    /// Let the blocking operation outlive `produce`.
    pub(super) detach_blocking: bool,
    /// Fail locally after this many parts.
    pub(super) fail_after: Option<u32>,
    /// Return from `produce` after the ending and hold this gate, so the
    /// ending is queued while execution continues.
    pub(super) hold_after: Option<Arc<Semaphore>>,
    panic_cap: bool,
    panic_produce: bool,
}

/// A `Produce` that follows each request's [`Job`].
#[derive(Debug, Default)]
pub(super) struct Scripted;

impl Produce for Scripted {
    type Request = Job;
    type Message = Probe;

    fn response_cap(&self, job: &Job) -> ResponseCap {
        assert!(!job.panic_cap, "injected dispatch panic");
        ResponseCap {
            frames: job.parts,
            // A part's payload is its bytes plus a one-byte count; the ending
            // is four bytes.
            bytes: u64::from(job.parts) * (job.part_len as u64 + 1) + 4,
        }
    }

    async fn produce(
        &self,
        job: &Job,
        lease: WorkLease,
        mut sink: ResponseSink<Probe>,
    ) -> Result<Responded, ServeEnd> {
        assert!(!job.panic_produce, "injected producer panic");
        if let Some(probe) = job.blocking.clone() {
            let lease = lease.clone();
            let work = tokio::task::spawn_blocking(move || {
                let _lease = lease;
                probe.start().finish();
            });
            if !job.detach_blocking {
                work.await.expect("the blocking operation does not panic");
            }
        }
        if let Some(gate) = &job.gate {
            gate.acquire()
                .await
                .expect("test gates are never closed")
                .forget();
        }
        if lease.is_cancelled() {
            return Err(ServeEnd::Cancelled);
        }
        for part in 0..job.parts {
            if let Some(gate) = &job.per_part {
                gate.acquire()
                    .await
                    .expect("test gates are never closed")
                    .forget();
            }
            if job.fail_after == Some(part) {
                return Err(ServeEnd::LocalFault("scripted failure".into()));
            }
            sink.send(&Probe::Part(vec![7; job.part_len]))
                .map_err(|error| ServeEnd::LocalFault(error.to_string()))?;
        }
        let responded = sink
            .finish(&Probe::Done(job.parts))
            .map_err(|error| ServeEnd::LocalFault(error.to_string()))?;
        if let Some(gate) = &job.hold_after {
            gate.acquire()
                .await
                .expect("test gates are never closed")
                .forget();
        }
        Ok(responded)
    }

    fn local_failure(&self, _job: &Job, sent: SinkProgress) -> Probe {
        Probe::Failed(sent.frames)
    }
}

pub(super) const LIMITS: ServeLimits = ServeLimits {
    peer_output_responses: 128,
    node_output_responses: 256,
    node_execution: 2,
    peer_execution: 2,
    peer_output_bytes: 1 << 20,
    node_output_bytes: 1 << 20,
};

pub(super) fn capacity(limits: ServeLimits) -> ServeCapacity {
    ServeCapacity::new("test", &GET, limits).expect("the test limits are valid")
}

pub(super) fn peer(n: u8) -> ZakuraPeerId {
    ZakuraPeerId::new(vec![n; 32]).expect("32 bytes is a valid peer id")
}

/// One served session, its output, and its cancellation.
pub(super) struct Session<P: Produce = Scripted> {
    pub(super) serve: Serve<P>,
    pub(super) output: FramedRecv,
    pub(super) cancel: CancellationToken,
}

/// Both output orders, for properties that hold under either.
pub(super) const ORDERS: [OutputOrder; 2] = [OutputOrder::Admission, OutputOrder::Ready];

pub(super) fn session(capacity: &ServeCapacity, peer_n: u8, advertised: u32) -> Session {
    session_in(OutputOrder::Admission, capacity, peer_n, advertised)
}

/// [`session`], writing responses in `order`.
pub(super) fn session_in(
    order: OutputOrder,
    capacity: &ServeCapacity,
    peer_n: u8,
    advertised: u32,
) -> Session {
    let (send, output) = framed_channel(64);
    let cancel = CancellationToken::new();
    Session {
        serve: capacity.session_with_order(
            order,
            Arc::new(Scripted),
            &peer(peer_n),
            advertised,
            send,
            cancel.clone(),
            cancel.clone(),
            crate::zakura::CloseCause::default(),
        ),
        output,
        cancel,
    }
}

/// The next message the session writes.
pub(super) async fn next(output: &mut FramedRecv) -> Probe {
    let frame = tokio::time::timeout(Duration::from_secs(5), output.recv())
        .await
        .expect("the session writes within five seconds")
        .expect("the session's output stays open");
    decode(&frame)
}

/// Let every spawned task run until it waits.
pub(super) async fn settle() {
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
}

fn job() -> Job {
    Job::default()
}

fn gated(gate: &Arc<Semaphore>) -> Job {
    Job {
        gate: Some(gate.clone()),
        ..job()
    }
}

#[tokio::test]
async fn a_request_ends_with_its_parts_then_one_ending() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let mut session = session_in(order, &capacity, 1, 4);
        session
            .serve
            .admit(Job {
                parts: 2,
                part_len: 3,
                ..job()
            })
            .unwrap();
        assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 3]));
        assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 3]));
        assert_eq!(next(&mut session.output).await, Probe::Done(2));
        settle().await;
        assert!(
            session.output.try_recv().is_err(),
            "one ending, then nothing"
        );
        assert_eq!(session.serve.open(), 0);
        assert_eq!(capacity.node_output_held(), 0);
        assert_eq!(capacity.node_execution_held(), 0);
    }
}

#[tokio::test]
async fn output_is_whole_responses_in_admission_order() {
    let capacity = capacity(LIMITS);
    let mut session = session(&capacity, 1, 4);
    let first = Arc::new(Semaphore::new(0));
    session
        .serve
        .admit(Job {
            parts: 1,
            part_len: 1,
            ..gated(&first)
        })
        .unwrap();
    session
        .serve
        .admit(Job {
            parts: 1,
            part_len: 2,
            ..job()
        })
        .unwrap();
    // The second response is produced first but waits behind the first.
    settle().await;
    assert!(session.output.try_recv().is_err());
    first.add_permits(1);
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 1]));
    assert_eq!(next(&mut session.output).await, Probe::Done(1));
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 2]));
    assert_eq!(next(&mut session.output).await, Probe::Done(1));
}

#[tokio::test]
async fn ready_output_does_not_wait_for_an_earlier_response() {
    let capacity = capacity(LIMITS);
    let mut session = session_in(OutputOrder::Ready, &capacity, 1, 4);
    let first = Arc::new(Semaphore::new(0));
    session
        .serve
        .admit(Job {
            parts: 1,
            part_len: 1,
            ..gated(&first)
        })
        .unwrap();
    session
        .serve
        .admit(Job {
            parts: 1,
            part_len: 2,
            ..job()
        })
        .unwrap();
    // The second response is written whole while the first is still blocked.
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 2]));
    assert_eq!(next(&mut session.output).await, Probe::Done(1));
    settle().await;
    assert!(session.output.try_recv().is_err());
    assert_eq!(session.serve.open(), 1);
    first.add_permits(1);
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 1]));
    assert_eq!(next(&mut session.output).await, Probe::Done(1));
    assert_eq!(session.serve.open(), 0);
    session.cancel.cancel();
}

#[tokio::test]
async fn ready_output_interleaves_responses_and_returns_each_grant_at_its_last_write() {
    let capacity = capacity(LIMITS);
    let mut session = session_in(OutputOrder::Ready, &capacity, 1, 4);
    let first = Arc::new(Semaphore::new(0));
    let second = Arc::new(Semaphore::new(0));
    session
        .serve
        .admit(Job {
            parts: 2,
            part_len: 1,
            per_part: Some(first.clone()),
            ..job()
        })
        .unwrap();
    session
        .serve
        .admit(Job {
            parts: 1,
            part_len: 2,
            per_part: Some(second.clone()),
            ..job()
        })
        .unwrap();
    // Queue the first response's first part, the whole second response, then
    // the rest of the first response.
    for gate in [&first, &second, &first] {
        gate.add_permits(1);
        settle().await;
    }
    assert_eq!(capacity.node_execution_held(), 0);
    assert!(capacity.node_output_held() > 0, "nothing is written yet");
    // Each frame is written as it is read here. A response's slot returns only
    // with its ending, even though the later response ends first.
    for (message, unwritten_responses) in [
        (Probe::Part(vec![7; 1]), 2),
        (Probe::Part(vec![7; 2]), 2),
        (Probe::Done(1), 1),
        (Probe::Part(vec![7; 1]), 1),
        (Probe::Done(2), 0),
    ] {
        assert_eq!(next(&mut session.output).await, message);
        assert_eq!(
            capacity.node_output_responses.reserved(),
            unwritten_responses
        );
    }
    assert_eq!(capacity.node_output_held(), 0);
    assert_eq!(capacity.peer_held(&peer(1)), (0, 0));
    assert_eq!(session.serve.open(), 0);
    session.cancel.cancel();
}

#[tokio::test]
async fn ready_output_sends_a_local_failure_ending_past_a_blocked_response() {
    let capacity = capacity(LIMITS);
    let mut session = session_in(OutputOrder::Ready, &capacity, 1, 4);
    let blocked = Arc::new(Semaphore::new(0));
    session.serve.admit(gated(&blocked)).unwrap();
    session
        .serve
        .admit(Job {
            parts: 3,
            part_len: 1,
            fail_after: Some(2),
            ..job()
        })
        .unwrap();
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7]));
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7]));
    assert_eq!(next(&mut session.output).await, Probe::Failed(2));
    assert!(!session.cancel.is_cancelled());
    assert_eq!(session.serve.open(), 1);
    blocked.add_permits(1);
    assert_eq!(next(&mut session.output).await, Probe::Done(0));
    assert_eq!(session.serve.open(), 0);
    session.cancel.cancel();
}

#[tokio::test]
async fn peak_running_produce_steps_stay_within_node_slots() {
    let capacity = capacity(LIMITS);
    let probe = ExecutionProbe::new(true, false);
    let _release = probe.release_on_drop();
    let mut sessions: Vec<_> = (1..=3).map(|n| session(&capacity, n, 4)).collect();
    for session in &sessions {
        for _ in 0..4 {
            session
                .serve
                .admit(Job {
                    blocking: Some(probe.clone()),
                    ..job()
                })
                .unwrap();
        }
    }
    probe.wait_started(LIMITS.node_execution).await;
    settle().await;
    assert_eq!(probe.snapshot().running, LIMITS.node_execution);
    probe.release();
    for session in &mut sessions {
        for _ in 0..4 {
            assert_eq!(next(&mut session.output).await, Probe::Done(0));
        }
    }
    assert_eq!(probe.snapshot().peak_running, LIMITS.node_execution);
    assert_eq!(probe.snapshot().finished, 12);
}

#[tokio::test]
async fn exactly_limit_open_requests_never_fault_when_resent_at_each_ending() {
    let capacity = capacity(LIMITS);
    let mut session = session(&capacity, 1, 3);
    for _ in 0..3 {
        session.serve.admit(job()).unwrap();
    }
    for _ in 0..100 {
        for _ in 0..3 {
            assert_eq!(next(&mut session.output).await, Probe::Done(0));
            session.serve.admit(job()).unwrap();
        }
    }
    assert_eq!(capacity.over_limit_count(), 0);
}

#[tokio::test]
async fn requests_within_twice_the_limit_are_served_and_traced_and_one_more_faults() {
    let capacity = capacity(LIMITS);
    let mut session = session(&capacity, 1, 3);
    let gate = Arc::new(Semaphore::new(0));
    for _ in 0..6 {
        session.serve.admit(gated(&gate)).unwrap();
    }
    assert_eq!(capacity.over_limit_count(), 3);
    assert_eq!(
        session.serve.admit(gated(&gate)),
        Err(ServeViolation::OverCommitted { open: 7, limit: 3 })
    );
    gate.add_permits(6);
    for _ in 0..6 {
        assert_eq!(next(&mut session.output).await, Probe::Done(0));
    }
}

#[tokio::test]
async fn the_enforced_limit_is_the_highest_advertised() {
    let capacity = capacity(LIMITS);
    let session = session(&capacity, 1, 1);
    session.serve.advertise(3);
    session.serve.advertise(1);
    let gate = Arc::new(Semaphore::new(0));
    for _ in 0..6 {
        session.serve.admit(gated(&gate)).unwrap();
    }
    assert!(session.serve.admit(gated(&gate)).is_err());
    // The row's maximum caps any advertisement.
    session.serve.advertise(u32::MAX);
    for _ in 0..2 {
        session.serve.admit(gated(&gate)).unwrap();
    }
    assert!(session.serve.admit(gated(&gate)).is_err());
}

#[tokio::test]
async fn a_retired_sessions_running_jobs_do_not_count_against_the_next_session() {
    let capacity = capacity(LIMITS);
    let gate = Arc::new(Semaphore::new(0));
    let old = session(&capacity, 1, 2);
    for _ in 0..4 {
        old.serve.admit(gated(&gate)).unwrap();
    }
    settle().await;
    old.cancel.cancel();
    drop(old.serve);
    let mut new = session(&capacity, 1, 2);
    for _ in 0..4 {
        new.serve.admit(job()).unwrap();
    }
    // The old jobs still hold the peer's execution slots, which the new
    // session shares, so its jobs wait; they never fault.
    settle().await;
    assert_eq!(capacity.peer_held(&peer(1)).0, 2);
    gate.add_permits(4);
    for _ in 0..4 {
        assert_eq!(next(&mut new.output).await, Probe::Done(0));
    }
}

#[tokio::test]
async fn cancellation_lets_produce_finish_before_its_slot_returns() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let gate = Arc::new(Semaphore::new(0));
        let session = session_in(order, &capacity, 1, 4);
        session.serve.admit(gated(&gate)).unwrap();
        settle().await;
        session.cancel.cancel();
        settle().await;
        assert_eq!(
            capacity.node_execution_held(),
            1,
            "cancellation does not abort produce"
        );
        gate.add_permits(1);
        settle().await;
        assert_eq!(capacity.node_execution_held(), 0);
    }
}

#[tokio::test]
async fn cancellation_keeps_the_node_slot_until_the_work_ends() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let probe = ExecutionProbe::new(true, false);
        let _release = probe.release_on_drop();
        let session = session_in(order, &capacity, 1, 4);
        session
            .serve
            .admit(Job {
                blocking: Some(probe.clone()),
                ..job()
            })
            .unwrap();
        probe.wait_started(1).await;
        session.cancel.cancel();
        settle().await;
        assert_eq!(capacity.node_execution_held(), 1);
        probe.release();
        probe.wait_finished(1).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while capacity.node_execution_held() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the slot frees once the blocking operation ends");
    }
}

#[tokio::test]
async fn detached_work_keeps_peer_capacity_across_reconnect_after_output_drains() {
    let capacity = capacity(ServeLimits {
        peer_execution: 1,
        node_execution: 2,
        ..LIMITS
    });
    let probe = ExecutionProbe::new(true, false);
    let _release = probe.release_on_drop();
    let mut old = session(&capacity, 1, 4);
    old.serve
        .admit(Job {
            blocking: Some(probe.clone()),
            detach_blocking: true,
            ..job()
        })
        .unwrap();
    probe.wait_started(1).await;
    assert_eq!(next(&mut old.output).await, Probe::Done(0));
    old.cancel.cancel();
    drop(old);
    settle().await;
    assert_eq!(capacity.active_and_waiting(), (0, 0));
    assert_eq!(capacity.node_output_held(), 0);
    assert_eq!(capacity.node_output_responses.reserved(), 0);
    assert_eq!(capacity.node_execution_held(), 1);
    assert_eq!(probe.snapshot().running, 1);

    let mut new = session(&capacity, 1, 4);
    new.serve.admit(job()).unwrap();
    settle().await;
    assert_eq!(
        capacity.active_and_waiting(),
        (0, 1),
        "the reconnect waits on the old work's peer slot despite a free node slot"
    );
    assert!(new.output.try_recv().is_err());

    probe.release();
    probe.wait_finished(1).await;
    assert_eq!(next(&mut new.output).await, Probe::Done(0));
    settle().await;
    assert_eq!(capacity.node_execution_held(), 0);
    assert_eq!(capacity.node_output_held(), 0);
}

/// Record how many node slots are free when the peer slot's waiter wakes.
struct ObserveNode {
    node: SlotBudget,
    free_at_wake: AtomicUsize,
}

impl Wake for ObserveNode {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let free = usize::from(self.node.try_reserve().is_some());
        self.free_at_wake.store(free, Ordering::SeqCst);
    }
}

#[test]
fn the_node_slot_returns_before_the_peer_slot() {
    // #976's regression seed: a waiter that the freed peer slot admits must
    // find the node slot already returned.
    let peer = SlotBudget::new(1).unwrap();
    let node = SlotBudget::new(1).unwrap();
    let slots = ExecutionSlots::new(
        peer.try_reserve().unwrap(),
        node.try_reserve().unwrap(),
        PeerBudgets {
            output_responses: SlotBudget::new(1).unwrap(),
            execution: peer.clone(),
            output: OutputByteBudget::new(1).unwrap(),
        },
    );
    let observer = Arc::new(ObserveNode {
        node: node.clone(),
        free_at_wake: AtomicUsize::new(usize::MAX),
    });
    let waker = Waker::from(observer.clone());
    let mut waiting = std::pin::pin!(peer.reserve());
    assert!(waiting
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    drop(slots);
    assert_eq!(observer.free_at_wake.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_non_reading_peer_holds_output_bytes_but_no_execution_slot() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        // A one-frame output queue that nobody reads.
        let (send, _output) = framed_channel(1);
        let cancel = CancellationToken::new();
        let serve = capacity.session_with_order(
            order,
            Arc::new(Scripted),
            &peer(1),
            4,
            send,
            cancel.clone(),
            cancel.clone(),
            crate::zakura::CloseCause::default(),
        );
        for _ in 0..4 {
            serve
                .admit(Job {
                    parts: 3,
                    part_len: 64,
                    ..job()
                })
                .unwrap();
        }
        settle().await;
        assert_eq!(capacity.node_execution_held(), 0);
        assert!(capacity.node_output_held() > 0);
        assert_eq!(serve.open(), 0, "queued endings free their commitments");
        cancel.cancel();
    }
}

#[tokio::test]
async fn output_bytes_return_only_when_the_last_frame_is_written() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let mut session = session_in(order, &capacity, 1, 4);
        session
            .serve
            .admit(Job {
                parts: 2,
                part_len: 8,
                ..job()
            })
            .unwrap();
        settle().await;
        // Every frame sits in the transport queue; none is written.
        assert_eq!(capacity.node_execution_held(), 0);
        assert!(capacity.node_output_held() > 0);
        next(&mut session.output).await;
        next(&mut session.output).await;
        assert!(capacity.node_output_held() > 0, "the ending is unwritten");
        assert_eq!(capacity.node_output_responses.reserved(), 1);
        next(&mut session.output).await;
        assert_eq!(capacity.node_output_held(), 0);
        assert_eq!(capacity.peer_held(&peer(1)), (0, 0));
        assert_eq!(capacity.node_output_responses.reserved(), 0);
    }
}

/// `responses_written` resolves once the last frame is written, and once a
/// cancelled session drops its requests.
#[tokio::test]
async fn responses_written_waits_for_the_last_frame_or_cancellation() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let mut session = session_in(order, &capacity, 1, 4);
        let written = session.serve.responses_written();
        let unwritten = || futures::FutureExt::now_or_never(written.wait()).is_none();
        assert!(!unwritten(), "an idle session has nothing to write");
        session
            .serve
            .admit(Job {
                parts: 1,
                part_len: 8,
                ..job()
            })
            .unwrap();
        settle().await;
        assert!(unwritten());
        next(&mut session.output).await;
        assert!(unwritten(), "the ending is unwritten");
        next(&mut session.output).await;
        assert!(!unwritten());

        let gate = Arc::new(Semaphore::new(0));
        session.serve.admit(gated(&gate)).unwrap();
        settle().await;
        assert!(unwritten());
        session.cancel.cancel();
        gate.add_permits(1);
        settle().await;
        assert!(!unwritten(), "a cancelled session drops its requests");
    }
}

/// Tiny responses must stop on bookkeeping capacity before encoded bytes fill.
#[tokio::test]
async fn tiny_responses_with_a_blocked_writer_hold_response_slots() {
    for order in ORDERS {
        let capacity = capacity(ServeLimits {
            peer_output_responses: 32,
            node_output_responses: 64,
            peer_output_bytes: 64 * 1024,
            node_output_bytes: 64 * 1024,
            ..LIMITS
        });
        let (send, output) = framed_channel(1);
        let cancel = CancellationToken::new();
        let mut session = Session {
            serve: capacity.session_with_order(
                order,
                Arc::new(Scripted),
                &peer(1),
                4,
                send,
                cancel.clone(),
                cancel.clone(),
                crate::zakura::CloseCause::default(),
            ),
            output,
            cancel,
        };
        for _ in 0..32 {
            session.serve.admit(job()).unwrap();
            settle().await;
            assert_eq!(session.serve.open(), 0);
        }
        let peer_budgets = capacity.peer(&peer(1));
        assert_eq!(capacity.node_output_responses.reserved(), 32);
        assert_eq!(peer_budgets.output_responses.reserved(), 32);
        assert_eq!(capacity.node_output_held(), 32 * 12);
        assert_eq!(capacity.node_execution_held(), 0);

        // The reader still admits the bounded commitment margin without waiting.
        for _ in 0..8 {
            session.serve.admit(job()).unwrap();
            settle().await;
        }
        assert_eq!(session.serve.open(), 8);
        assert_eq!(capacity.node_output_held(), 32 * 12);
        assert!(!session.cancel.is_cancelled());

        // Completing one write lets exactly one waiting response run.
        assert_eq!(next(&mut session.output).await, Probe::Done(0));
        settle().await;
        assert_eq!(session.serve.open(), 7);
        assert_eq!(capacity.node_output_responses.reserved(), 32);
        assert_eq!(capacity.node_output_held(), 32 * 12);

        session.cancel.cancel();
        drop(session);
        settle().await;
        assert_eq!(capacity.node_output_responses.reserved(), 0);
        assert_eq!(peer_budgets.output_responses.reserved(), 0);
        assert_eq!(capacity.node_output_held(), 0);
    }
}

#[tokio::test]
async fn response_slots_bound_all_peers_and_survive_session_replacement() {
    let capacity = capacity(ServeLimits {
        peer_output_responses: 2,
        node_output_responses: 3,
        ..LIMITS
    });
    let old = session(&capacity, 1, 4);
    for _ in 0..2 {
        old.serve.admit(job()).unwrap();
        settle().await;
    }
    old.cancel.cancel();
    settle().await;
    // The transport still owns the old session's two unwritten endings.
    let replacement = session(&capacity, 1, 4);
    replacement.serve.admit(job()).unwrap();
    let mut other = session(&capacity, 2, 4);
    other.serve.admit(job()).unwrap();
    settle().await;
    assert_eq!(replacement.serve.open(), 1);
    assert_eq!(other.serve.open(), 0);
    assert_eq!(capacity.node_output_responses.reserved(), 3);
    other.serve.admit(job()).unwrap();
    settle().await;
    assert_eq!(other.serve.open(), 1);
    assert_eq!(capacity.node_output_held(), 3 * 12);
    next(&mut other.output).await;
    settle().await;
    assert_eq!(other.serve.open(), 0);
    drop(old);
    settle().await;
    assert_eq!(replacement.serve.open(), 0);
    replacement.cancel.cancel();
    other.cancel.cancel();
    drop(replacement);
    drop(other);
    settle().await;
    assert_eq!(capacity.node_output_responses.reserved(), 0);
}

#[tokio::test]
async fn a_retired_session_keeps_its_peer_budget_until_output_is_written() {
    let capacity = capacity(LIMITS);
    let Session {
        serve,
        mut output,
        cancel,
    } = session(&capacity, 1, 4);
    serve.admit(job()).unwrap();
    settle().await;
    cancel.cancel();
    drop(serve);
    settle().await;
    let held = capacity.node_output_held();
    assert!(held > 0, "the ending remains in the transport queue");
    assert_eq!(
        capacity.peer_held(&peer(1)),
        (0, held),
        "a reconnect must share the budget of the unwritten ending"
    );
    assert_eq!(next(&mut output).await, Probe::Done(0));
    assert!(output.recv().await.is_none());
    assert_eq!(capacity.peer_held(&peer(1)), (0, 0));
}

#[tokio::test]
async fn a_stalled_produce_on_one_peer_does_not_block_another() {
    let capacity = capacity(ServeLimits {
        peer_execution: 1,
        ..LIMITS
    });
    let gate = Arc::new(Semaphore::new(0));
    let stalled = session(&capacity, 1, 4);
    stalled.serve.admit(gated(&gate)).unwrap();
    stalled.serve.admit(gated(&gate)).unwrap();
    let mut other = session(&capacity, 2, 4);
    other.serve.admit(job()).unwrap();
    assert_eq!(next(&mut other.output).await, Probe::Done(0));
    gate.add_permits(2);
}

#[tokio::test]
async fn a_local_failure_after_a_prefix_sends_the_failure_ending() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let mut session = session_in(order, &capacity, 1, 4);
        session
            .serve
            .admit(Job {
                parts: 3,
                part_len: 1,
                fail_after: Some(2),
                ..job()
            })
            .unwrap();
        assert_eq!(next(&mut session.output).await, Probe::Part(vec![7]));
        assert_eq!(next(&mut session.output).await, Probe::Part(vec![7]));
        assert_eq!(next(&mut session.output).await, Probe::Failed(2));
        // The session stays usable.
        session.serve.admit(job()).unwrap();
        assert_eq!(next(&mut session.output).await, Probe::Done(0));
        assert!(!session.cancel.is_cancelled());
    }
}

#[tokio::test]
async fn the_ending_frees_the_commitment_before_execution_ends() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let session = session_in(order, &capacity, 1, 1);
        let hold = Arc::new(Semaphore::new(0));
        let completed = Completions::default();
        let completion = completed.track(1);
        let id = completion.id();
        session
            .serve
            .admit_tracked(
                Job {
                    hold_after: Some(hold.clone()),
                    ..job()
                },
                completion,
            )
            .unwrap();
        settle().await;
        let mut records = Vec::new();
        completed.drain(|id| records.push(id));
        assert_eq!(
            records,
            [id],
            "the ending completes before the producer exits"
        );
        assert_eq!(session.serve.open(), 0);
        assert_eq!(capacity.node_execution_held(), 1);
        hold.add_permits(1);
    }
}

#[tokio::test]
async fn cancelling_a_session_frees_every_budget() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let gate = Arc::new(Semaphore::new(0));
        let session = session_in(order, &capacity, 1, 4);
        for _ in 0..8 {
            session.serve.admit(gated(&gate)).unwrap();
        }
        settle().await;
        session.cancel.cancel();
        gate.add_permits(8);
        settle().await;
        assert_eq!(session.serve.open(), 0);
        assert_eq!(capacity.node_execution_held(), 0);
        assert_eq!(capacity.node_output_held(), 0);
        assert_eq!(capacity.peer_held(&peer(1)), (0, 0));
        assert_eq!(capacity.active_and_waiting(), (0, 0));
    }
}

/// A sink for one `Get`, its queued frames, and its session's commitments.
fn sink(
    cap: ResponseCap,
) -> (
    ResponseSink<Probe>,
    mpsc::UnboundedReceiver<ResponseFrame>,
    Arc<Commitments>,
) {
    let (sink, queued, commitments, _core) = sink_and_core(cap);
    (sink, queued, commitments)
}

/// [`sink`], and the core its serving task would keep.
fn sink_and_core(
    cap: ResponseCap,
) -> (
    ResponseSink<Probe>,
    mpsc::UnboundedReceiver<ResponseFrame>,
    Arc<Commitments>,
    Arc<Mutex<SinkCore>>,
) {
    let budget = OutputByteBudget::new(1).unwrap();
    let grant =
        || futures::FutureExt::now_or_never(budget.grant(0)).expect("an empty grant never waits");
    let commitments = Arc::new(Commitments {
        open: AtomicU32::new(1),
        limit: AtomicU32::new(1),
        tap: std::sync::OnceLock::new(),
    });
    let (frames, queued) = mpsc::unbounded_channel();
    let core = SinkCore::new(
        &GET,
        crate::zakura::regulation::test_family::RULES,
        cap,
        frames,
        Arc::new(ResponseGrants::new(
            super::NodeOutputGrant::Static(grant()),
            Some(SlotBudget::new(1).unwrap().try_reserve().unwrap()),
            grant(),
            SlotBudget::new(1).unwrap().try_reserve().unwrap(),
            capacity(LIMITS).peer(&peer(1)),
        )),
        Commitment(Some(commitments.clone()), None),
    );
    let core = Arc::new(Mutex::new(core));
    (ResponseSink::new(core.clone()), queued, commitments, core)
}

fn open(commitments: &Commitments) -> u32 {
    commitments.open.load(Ordering::Acquire)
}

#[test]
fn ending_publication_frees_the_count_before_a_peer_can_replace_its_request() {
    for tracked in [false, true] {
        let counts = Arc::new(Commitments {
            open: AtomicU32::new(1),
            limit: AtomicU32::new(1),
            tap: std::sync::OnceLock::new(),
        });
        let completed = Completions::default();
        let mut old = Commitment(Some(counts.clone()), tracked.then(|| completed.track(1)));
        let replacement = old
            .queue_ending(|| {
                // Publication can wake a writer on another thread before it returns.
                assert_eq!(counts.open.fetch_add(1, Ordering::AcqRel), 0);
                Ok::<_, ()>(Commitment(Some(counts.clone()), None))
            })
            .unwrap();
        if tracked {
            let mut records = Vec::new();
            completed.drain(|id| records.push(id));
            assert_eq!(records.len(), 1);
        }
        drop(old);
        assert_eq!(
            open(&counts),
            1,
            "the old commitment must not release twice"
        );
        drop(replacement);
        assert_eq!(open(&counts), 0);
    }
}

#[test]
fn failed_ending_publication_releases_its_commitment_once() {
    let (sink, queued, counts, core) = sink_and_core(ResponseCap {
        frames: 1,
        bytes: 64,
    });
    drop(queued);
    assert!(matches!(
        sink.finish(&Probe::Done(0)),
        Err(SinkError::Closed)
    ));
    assert_eq!(open(&counts), 0);
    drop(core);
    assert_eq!(
        open(&counts),
        0,
        "cleanup must not release an ended lease twice"
    );
}

#[test]
fn the_sink_refuses_messages_that_do_not_answer_the_request() {
    let (mut sink, mut queued, commitments) = sink(ResponseCap {
        frames: 4,
        bytes: 64,
    });
    for (message, refused) in [
        (
            Probe::Status(1),
            SinkError::NotAResponse { message_type: 5 },
        ),
        (Probe::Pong(1), SinkError::NotAResponse { message_type: 7 }),
        (Probe::Get(1), SinkError::NotAResponse { message_type: 1 }),
        (Probe::Done(1), SinkError::EndingOnSend { message_type: 3 }),
    ] {
        assert_eq!(sink.send(&message), Err(refused));
    }
    let (sink, _, _) = self::sink(ResponseCap {
        frames: 4,
        bytes: 64,
    });
    assert_eq!(
        sink.finish(&Probe::Part(vec![1])).unwrap_err(),
        SinkError::NotAnEnding { message_type: 2 }
    );
    assert!(queued.try_recv().is_err());
    assert_eq!(open(&commitments), 1);
}

#[test]
fn the_sink_keeps_room_for_the_largest_ending() {
    // Two one-byte parts take two bytes each; the ending takes four.
    let cap = ResponseCap {
        frames: 3,
        bytes: 2 + 2 + 4,
    };
    let (mut sink, mut queued, commitments, core) = sink_and_core(cap);
    sink.send(&Probe::Part(vec![1])).unwrap();
    sink.send(&Probe::Part(vec![1])).unwrap();
    // A third part fits the frame count, but not beside the ending.
    let sent = SinkProgress {
        frames: 2,
        bytes: 4,
    };
    assert_eq!(
        sink.send(&Probe::Part(vec![1])),
        Err(SinkError::OverCap { cap, sent })
    );
    assert_eq!(sink.progress(), sent);
    assert_eq!(open(&commitments), 1);
    sink.finish(&Probe::Done(2)).unwrap();
    assert_eq!(open(&commitments), 0, "the ending frees the commitment");
    // The serving task sees the ending and queues no failure ending.
    assert!(core.lock().unwrap().ended());
    let ends: Vec<_> = std::iter::from_fn(|| queued.try_recv().ok())
        .map(|frame| frame.ends)
        .collect();
    assert_eq!(ends, [false, false, true]);
}

#[test]
fn the_sink_refuses_frames_beyond_the_frame_budget() {
    let cap = ResponseCap {
        frames: 1,
        bytes: 1024,
    };
    let (mut sink, _queued, _) = sink(cap);
    sink.send(&Probe::Part(vec![1])).unwrap();
    assert!(matches!(
        sink.send(&Probe::Part(vec![1])),
        Err(SinkError::OverCap { .. })
    ));
}

#[test]
fn a_cap_below_the_ending_is_raised_to_hold_it() {
    for bytes in [0, 1, 3, u64::MAX] {
        let (sink, _queued, commitments) = sink(ResponseCap { frames: 0, bytes });
        assert_eq!(sink.cap().bytes, bytes.max(4));
        sink.finish(&Probe::Failed(0)).unwrap();
        assert_eq!(open(&commitments), 0);
    }
}

#[test]
fn a_part_the_row_allows_but_the_cap_refuses_queues_nothing() {
    for bytes in [0, 1, 32, 64, 65 + 4] {
        let (mut sink, mut queued, _) = sink(ResponseCap { frames: 1, bytes });
        let result = sink.send(&Probe::Part(vec![1; 64]));
        assert_eq!(result.is_ok(), bytes >= 65 + 4, "cap of {bytes} bytes");
        assert_eq!(queued.try_recv().is_ok(), result.is_ok());
    }
}

#[tokio::test]
#[allow(clippy::print_stderr)] // Report the retained-byte measurement with --nocapture.
async fn queued_requests_allocate_only_commitments_until_dispatch() {
    const COUNT: u32 = 64_000;
    // Exercise the production protocol ceiling without starting a producer.
    const REQUEST: crate::zakura::MessageRule = crate::zakura::MessageRule {
        role: crate::zakura::MessageRole::Request {
            max_in_flight: COUNT / 2,
            cadence: None,
        },
        ..GET
    };
    let capacity = ServeCapacity::new("queued-memory", &REQUEST, LIMITS).unwrap();
    let Session {
        serve,
        output: _output,
        cancel,
    } = session(&capacity, 1, COUNT / 2);
    let completions = Completions::default();
    let (_, allocations) = zakura_test::allocations::measure(|| {
        for key in 0..COUNT {
            serve
                .admit_tracked(job(), completions.track(u64::from(key)))
                .unwrap();
        }
    });
    assert_eq!(serve.open(), COUNT);
    // Includes queued jobs and completion leases without per-request channels.
    // A response channel per queued job alone used several KiB per request.
    let ceiling = usize::try_from(COUNT).unwrap() * 160;
    assert!(allocations.retained_bytes < ceiling, "{allocations:?}");
    eprintln!("queued requests={COUNT}, {allocations:?}");
    cancel.cancel();
    settle().await;
    assert_eq!(serve.open(), 0, "cancelled jobs release their commitments");
    let mut completed = 0;
    completions.drain(|_| completed += 1);
    assert_eq!(completed, COUNT);
}

#[tokio::test]
async fn serving_output_keeps_a_queue_slot_for_control_messages() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let (send, mut output) = framed_channel(4);
        let cancel = CancellationToken::new();
        let serve = capacity.session_with_order(
            order,
            Arc::new(Scripted),
            &peer(1),
            4,
            send.clone(),
            cancel.clone(),
            cancel.clone(),
            crate::zakura::CloseCause::default(),
        );
        serve
            .admit(Job {
                parts: 10,
                part_len: 1,
                ..job()
            })
            .unwrap();
        settle().await;
        let control = crate::zakura::wire_codec::encode_frame(&Probe::Ping(7)).unwrap();
        send.try_send(control)
            .expect("serving must leave room for our control traffic");
        let mut messages = Vec::new();
        for _ in 0..12 {
            messages.push(next(&mut output).await);
        }
        assert!(messages[..4].contains(&Probe::Ping(7)));
        assert_eq!(messages.last(), Some(&Probe::Done(10)));
        cancel.cancel();
    }
}

#[tokio::test]
async fn serving_panics_close_the_connection_even_with_a_blocked_writer() {
    for (order, panic_cap) in ORDERS
        .into_iter()
        .flat_map(|order| [(order, true), (order, false)])
    {
        let capacity = capacity(LIMITS);
        let (send, output) = framed_channel(1);
        let cancel = CancellationToken::new();
        let connection = CancellationToken::new();
        let close_cause = crate::zakura::CloseCause::default();
        let serve = capacity.session_with_order(
            order,
            Arc::new(Scripted),
            &peer(1),
            4,
            send.clone(),
            cancel.clone(),
            connection.clone(),
            close_cause.clone(),
        );
        let completed = Completions::default();
        let leases = [completed.track(1), completed.track(2), completed.track(3)];
        let expected = leases.each_ref().map(Completion::id);
        let [first, panicking, queued] = leases;
        // The first frame occupies the only queue slot. The writer waits for
        // another slot and cannot observe dispatch's channel closing.
        serve
            .admit_tracked(
                Job {
                    parts: 3,
                    part_len: 8,
                    ..job()
                },
                first,
            )
            .unwrap();
        settle().await;
        assert_eq!(send.capacity(), 0);
        assert!(!connection.is_cancelled());
        serve
            .admit_tracked(
                Job {
                    panic_cap,
                    panic_produce: !panic_cap,
                    ..job()
                },
                panicking,
            )
            .unwrap();
        serve.admit_tracked(job(), queued).unwrap();
        tokio::time::timeout(Duration::from_secs(5), connection.cancelled())
            .await
            .unwrap();
        assert!(cancel.is_cancelled());
        assert_eq!(close_cause.get(), Some(CloseOutcome::SERVICE_PANIC));
        settle().await;
        assert_eq!(serve.open(), 0);
        let mut records = Vec::new();
        completed.drain(|id| records.push(id));
        assert_eq!(records.len(), expected.len());
        for id in expected {
            assert_eq!(records.iter().filter(|record| **record == id).count(), 1);
        }
        drop(output);
        settle().await;
        assert_eq!(capacity.node_execution_held(), 0);
        assert_eq!(capacity.node_output_held(), 0);
        assert_eq!(capacity.node_output_responses.reserved(), 0);
        completed.drain(|_| panic!("late task cleanup cannot report completion twice"));
        let mut healthy = session(&capacity, 2, 4);
        healthy.serve.admit(job()).unwrap();
        assert!(matches!(next(&mut healthy.output).await, Probe::Done(0)));
        assert!(!healthy.cancel.is_cancelled());
        healthy.cancel.cancel();
    }
}

/// A writer spawned by the production session reports cleanup panics to the connection.
#[tokio::test]
async fn a_writer_panic_records_the_cause_and_cancels_the_connection() {
    #[derive(Debug)]
    struct PanicOnDrop;
    impl crate::zakura::SessionResources for PanicOnDrop {
        fn admitted(&self) {}
    }
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("injected writer cleanup panic");
        }
    }
    let capacity = capacity(LIMITS);
    let (send, mut output) = framed_channel(2);
    // The ordered writer is the only owner of these session resources.
    let send = send.with_session_resources(Some(Arc::new(PanicOnDrop)));
    let cancel = CancellationToken::new();
    let connection = CancellationToken::new();
    let close_cause = crate::zakura::CloseCause::default();
    let serve = capacity.session(
        Arc::new(Scripted),
        &peer(1),
        4,
        send,
        cancel.clone(),
        connection.clone(),
        close_cause.clone(),
    );
    serve.admit(job()).unwrap();
    assert_eq!(next(&mut output).await, Probe::Done(0));
    assert!(!connection.is_cancelled());
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), connection.cancelled())
        .await
        .unwrap();
    assert_eq!(close_cause.get(), Some(CloseOutcome::SERVICE_PANIC));
    assert_eq!(serve.open(), 0);
}

/// A one-slot legacy queue promises eventual control progress once serving drains.
#[tokio::test]
async fn one_slot_serving_drains_before_control_uses_the_slot() {
    for order in ORDERS {
        let capacity = capacity(LIMITS);
        let (send, mut output) = framed_channel(1);
        let cancel = CancellationToken::new();
        let serve = capacity.session_with_order(
            order,
            Arc::new(Scripted),
            &peer(1),
            4,
            send.clone(),
            cancel.clone(),
            cancel.clone(),
            crate::zakura::CloseCause::default(),
        );
        serve
            .admit(Job {
                parts: 2,
                part_len: 8,
                ..job()
            })
            .unwrap();
        for _ in 0..3 {
            next(&mut output).await;
        }
        tokio::time::timeout(
            Duration::from_secs(5),
            send.send(crate::zakura::wire_codec::encode_frame(&Probe::Ping(7)).unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(next(&mut output).await, Probe::Ping(7));
        assert!(!cancel.is_cancelled());
        cancel.cancel();
    }
}

#[test]
fn only_more_than_twice_the_limit_is_over_committed() {
    for limit in [0u32, 1, 2, 7, u32::MAX / 2, u32::MAX] {
        let margin = limit.saturating_mul(2);
        for open in [0u32, 1, limit, limit.saturating_add(1), margin] {
            if open > margin {
                continue;
            }
            assert_eq!(
                commitment_over_limit(open, limit),
                Ok(open > limit),
                "{open}/{limit}"
            );
        }
        if let Some(open) = limit.checked_mul(2).and_then(|twice| twice.checked_add(1)) {
            assert_eq!(
                commitment_over_limit(open, limit),
                Err(ServeViolation::OverCommitted { open, limit })
            );
        }
    }
}

/// [`Scripted`], logging the node execution slots held at each lease report.
#[derive(Debug)]
struct Leased {
    capacity: ServeCapacity,
    log: Arc<std::sync::Mutex<Vec<(&'static str, usize)>>>,
}

static SCRIPTED: Scripted = Scripted;

impl Produce for Leased {
    type Request = Job;
    type Message = Probe;

    fn response_cap(&self, job: &Job) -> ResponseCap {
        SCRIPTED.response_cap(job)
    }

    async fn produce(
        &self,
        job: &Job,
        lease: WorkLease,
        sink: ResponseSink<Probe>,
    ) -> Result<Responded, ServeEnd> {
        SCRIPTED.produce(job, lease, sink).await
    }

    fn local_failure(&self, job: &Job, sent: SinkProgress) -> Probe {
        SCRIPTED.local_failure(job, sent)
    }

    fn observe_lease(&self, _job: &Job) -> Option<ReleaseReport> {
        let held = self.capacity.node_execution_held();
        self.log.lock().unwrap().push(("acquired", held));
        let (capacity, log) = (self.capacity.clone(), self.log.clone());
        Some(ReleaseReport::new(move || {
            let held = capacity.node_execution_held();
            log.lock().unwrap().push(("released", held));
        }))
    }
}

/// A [`Leased`] session and its log.
fn leased(
    capacity: &ServeCapacity,
) -> (
    Session<Leased>,
    Arc<std::sync::Mutex<Vec<(&'static str, usize)>>>,
) {
    let log = Arc::default();
    let (send, output) = framed_channel(64);
    let cancel = CancellationToken::new();
    let serve = capacity.session_with_order(
        OutputOrder::Admission,
        Arc::new(Leased {
            capacity: capacity.clone(),
            log: Arc::clone(&log),
        }),
        &peer(1),
        4,
        send,
        cancel.clone(),
        cancel.clone(),
        crate::zakura::CloseCause::default(),
    );
    (
        Session {
            serve,
            output,
            cancel,
        },
        log,
    )
}

/// Dispatch reports each lease right after it takes the slots, before it can
/// take the next request's slots, and each release reports once both slots
/// returned. Two queued requests let dispatch take both requests' slots
/// before either task first runs.
#[tokio::test]
async fn each_lease_reports_while_it_holds_its_slots() {
    let capacity = capacity(LIMITS);
    let gate = Arc::new(Semaphore::new(0));
    let (mut session, log) = leased(&capacity);
    let logged = || log.lock().unwrap().clone();
    session.serve.admit(gated(&gate)).unwrap();
    session.serve.admit(gated(&gate)).unwrap();
    settle().await;
    assert_eq!(logged(), [("acquired", 1), ("acquired", 2)]);
    gate.add_permits(2);
    for _ in 0..2 {
        assert_eq!(next(&mut session.output).await, Probe::Done(0));
    }
    settle().await;
    assert_eq!(
        logged(),
        [
            ("acquired", 1),
            ("acquired", 2),
            ("released", 1),
            ("released", 0)
        ]
    );
}

/// A lease clone that `produce` leaves running keeps the slots, so the
/// release reports only once that clone drops.
#[tokio::test]
async fn a_leaked_lease_clone_delays_the_release_report() {
    let capacity = capacity(LIMITS);
    let probe = ExecutionProbe::new(true, false);
    let _release = probe.release_on_drop();
    let (mut session, log) = leased(&capacity);
    let logged = || log.lock().unwrap().clone();
    session
        .serve
        .admit(Job {
            blocking: Some(probe.clone()),
            detach_blocking: true,
            ..job()
        })
        .unwrap();
    assert_eq!(next(&mut session.output).await, Probe::Done(0));
    probe.wait_started(1).await;
    settle().await;
    assert_eq!(logged(), [("acquired", 1)]);
    probe.release();
    tokio::time::timeout(Duration::from_secs(5), async {
        while logged().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the release reports once the blocking operation ends");
    assert_eq!(logged(), [("acquired", 1), ("released", 0)]);
}

/// A pushed frame's output stays with its unpolled future, and dropping that
/// future returns the grants and takes no transport slot.
#[tokio::test]
async fn an_unpolled_push_send_returns_its_grants() {
    let capacity = capacity(LIMITS);
    let peer = peer(1);
    let push = capacity.push(&peer);
    let permit = push.acquire(8).await;
    assert!(capacity.node_output.granted() > 0);
    let (send, _output) = crate::zakura::transport::worker_framed_channel(1);
    let unpolled = permit.reserve_send(&send);
    assert!(
        capacity.node_output.granted() > 0,
        "the future owns the grants"
    );
    drop(unpolled);
    assert_eq!(capacity.node_output.granted(), 0);
    assert_eq!(send.capacity(), 1);
}

/// Every serving peer holds its whole output budget at once, as a fast reader does
/// because a grant reserves a response's cap until its write. None of it waits for
/// the node budget, so these peers can't pause each other.
#[test]
fn every_serving_peer_can_hold_its_output_budget_at_once() {
    const PEERS: u8 = 128;
    let limits = crate::zakura::regulation::sizing::serve_limits(
        1 << 20,
        Duration::from_millis(1),
        usize::from(PEERS),
    );
    let capacity = capacity(limits);
    let peer_bytes = u32::try_from(limits.peer_output_bytes).expect("64 MiB fits u32");
    let budgets: Vec<_> = (0..PEERS).map(|n| capacity.peer(&peer(n))).collect();
    let grants: Vec<_> = budgets
        .iter()
        .map(|budgets| {
            (
                budgets
                    .output
                    .try_grant(peer_bytes)
                    .expect("the peer budget is free"),
                capacity
                    .node_output
                    .try_grant(peer_bytes)
                    .expect("the node budget holds every peer's budget"),
            )
        })
        .collect();
    assert_eq!(capacity.node_output_held(), limits.node_output_bytes);
    drop(grants);
    assert_eq!(capacity.node_output_held(), 0);
}

/// A lookup's pruning reports each peer it removes and, read at that
/// removal's own decision, whether any of its budgets was still alive: peer
/// 1's session dropped its budgets but a bare output grant still holds its
/// byte pool, so the pruning removes it with a live budget, and peer 2,
/// whose budgets all dropped, is removed dead.
#[test]
fn pruning_reports_each_removal_with_its_liveness() {
    type Pruned = Vec<(Vec<ZakuraPeerId>, Vec<ZakuraPeerId>, Vec<ZakuraPeerId>)>;
    let pruned: Arc<std::sync::Mutex<Pruned>> = Arc::default();
    let record = pruned.clone();
    let capacity = capacity(LIMITS).with_reports(Some(ServeReports::new(
        move |expired, removed, removed_live| {
            record
                .lock()
                .expect("no test panics while holding it")
                .push((expired, removed, removed_live));
        },
        |_, _| {},
    )));
    let (live, dead) = (capacity.peer(&peer(1)), capacity.peer(&peer(2)));
    let grant = live.output.try_grant(1).expect("the peer budget is free");
    drop((live, dead));
    pruned
        .lock()
        .expect("no test panics while holding it")
        .clear();
    let _ = capacity.peer(&peer(3));
    let mut last = pruned
        .lock()
        .expect("no test panics while holding it")
        .pop()
        .expect("the lookup reported its pruning");
    last.0
        .sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    last.1
        .sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    assert_eq!(
        last,
        (
            vec![peer(1), peer(2)],
            vec![peer(1), peer(2)],
            vec![peer(1)]
        )
    );
    drop(grant);
}

/// Records each commitment transition a stream tap reports.
#[derive(Debug, Default)]
struct Transitions(std::sync::Mutex<Vec<crate::zakura::Transition>>);

impl crate::zakura::TransportObserver for Transitions {
    fn observe(&self, event: crate::zakura::TransportEvent) {
        if let crate::zakura::TransportEvent::Regulated { transition, .. } = event {
            self.0
                .lock()
                .expect("no test panics while holding it")
                .push(transition);
        }
    }
}

#[tokio::test]
async fn an_observed_session_reports_each_count_and_release_with_its_frame() {
    use crate::zakura::{ConnTap, StreamTap, Transition};

    let observer = Arc::new(Transitions::default());
    let conn = Arc::new(ConnTap::new(
        observer.clone(),
        "127.0.0.1:9".parse().expect("a valid socket address"),
    ));
    conn.registered(7);
    let tap = Arc::new(StreamTap::new(conn, 0));
    let capacity = capacity(LIMITS);
    let session = session(&capacity, 1, 4);
    tap.tag_frames();
    session.serve.observe_with(tap.clone(), GET.message_type);

    let first = Arc::new(Semaphore::new(0));
    let second = Arc::new(Semaphore::new(0));
    for gate in [&first, &second] {
        tap.header_read(GET.message_type, 0, 4);
        tap.queue_tag();
        tap.take_tag();
        session.serve.admit(gated(gate)).unwrap();
    }
    settle().await;
    first.add_permits(1);
    settle().await;

    let message_type = GET.message_type;
    assert_eq!(
        *observer.0.lock().expect("no test panics while holding it"),
        [
            Transition::CommitmentCounted {
                seq: Some(0),
                message_type,
            },
            Transition::CommitmentCounted {
                seq: Some(1),
                message_type,
            },
            Transition::CommitmentReleased { message_type },
        ],
    );
    assert_eq!(session.serve.open(), 1);
    second.add_permits(1);
}

/// Property mem-6 (`serve-shrinks-at-ending`) and mem-2 outbound coverage:
/// queuing an ending shrinks both node and peer output grants to the encoded
/// response bytes, and those encoded bytes remain covered until the last frame
/// finishes its transport write.
#[tokio::test]
async fn queuing_an_ending_shrinks_both_output_grants_to_encoded_bytes() {
    let request = Job {
        parts: 16,
        part_len: 64,
        fail_after: Some(1),
        ..job()
    };
    let cap_bytes = Scripted.response_cap(&request).output_bytes();
    let limits = ServeLimits {
        node_output_responses: 4,
        peer_output_responses: 4,
        node_execution: 2,
        peer_execution: 2,
        peer_output_bytes: cap_bytes * 2,
        node_output_bytes: cap_bytes * 2,
    };
    let capacity = capacity(limits);
    let peer_id = peer(1);
    let mut session = session(&capacity, 1, 4);
    let gate = Arc::new(Semaphore::new(0));
    session
        .serve
        .admit(Job {
            per_part: Some(gate.clone()),
            ..request
        })
        .unwrap();
    settle().await;
    // Before the ending is queued, both budgets hold the full response cap.
    assert_eq!(capacity.node_output_held(), cap_bytes);
    assert_eq!(capacity.peer_held(&peer_id).1, cap_bytes);

    // Let part 0 send and part 1 fail locally, queuing the `Failed(1)` ending.
    gate.add_permits(2);
    settle().await;
    let part_encoded = crate::zakura::wire_codec::encode_frame(&Probe::Part(vec![7; 64]))
        .unwrap()
        .payload
        .len() as u64
        + crate::zakura::FRAME_HEADER_BYTES as u64;
    let ending_encoded = crate::zakura::wire_codec::encode_frame(&Probe::Failed(1))
        .unwrap()
        .payload
        .len() as u64
        + crate::zakura::FRAME_HEADER_BYTES as u64;
    let expected = part_encoded + ending_encoded;
    assert!(expected < cap_bytes / 4);
    assert_eq!(capacity.node_output_held(), expected);
    assert_eq!(capacity.peer_held(&peer_id).1, expected);

    // Outbound bytes stay covered until the last frame finishes writing.
    assert_eq!(next(&mut session.output).await, Probe::Part(vec![7; 64]));
    assert_eq!(capacity.node_output_held(), expected);
    assert_eq!(capacity.peer_held(&peer_id).1, expected);

    assert_eq!(next(&mut session.output).await, Probe::Failed(1));
    assert_eq!(capacity.node_output_held(), 0);
    assert_eq!(capacity.peer_held(&peer_id), (0, 0));
    session.cancel.cancel();
}

#[tokio::test]
async fn serve_output_leases_from_serving_pool_before_execution_and_shrinks_at_ending() {
    use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};

    // A cap of several response slots leaves the ending's shrink visible
    // above the slot each lease keeps.
    let request = Job {
        parts: 256,
        part_len: 64,
        fail_after: Some(1),
        ..job()
    };
    let cap_bytes = Scripted.response_cap(&request).output_bytes();
    // Pool holds just enough for one response cap at a time (floor == cap_bytes, S == 0),
    // proving a second request waits on the serving pool BEFORE taking an execution slot.
    let pool_cfg = PoolConfig::new(cap_bytes, 0)
        .with_consumer(
            Consumer::Serving,
            ConsumerSpec::bulk(cap_bytes, cap_bytes, 1),
        )
        .with_serving_per_peer_cap(cap_bytes * 2);
    let mem_pool = MemoryPool::new(pool_cfg);

    let capacity = capacity(ServeLimits {
        node_output_responses: 4,
        peer_output_responses: 4,
        node_execution: 2,
        peer_execution: 2,
        peer_output_bytes: cap_bytes * 4,
        node_output_bytes: cap_bytes * 4,
    })
    .with_pool_backing(ServePoolBacking::Serving {
        pool: mem_pool.clone(),
        peer_floor: cap_bytes,
    });

    let peer1 = peer(1);
    let peer2 = peer(2);
    let mut s1 = session(&capacity, 1, 4);
    let mut s2 = session(&capacity, 2, 4);
    let gate = Arc::new(Semaphore::new(0));

    // Peer 1 admits a request that pauses before its parts, holding the entire pool cap.
    s1.serve
        .admit(Job {
            per_part: Some(gate.clone()),
            ..request.clone()
        })
        .unwrap();
    settle().await;
    assert_eq!(mem_pool.consumer_leased(Consumer::Serving), cap_bytes);
    assert_eq!(capacity.node_execution_held(), 1);

    // Peer 2 admits a request while the pool is full: it must wait on the
    // serving pool BEFORE taking the second execution slot (02 §5).
    s2.serve
        .admit(Job {
            parts: 0,
            part_len: 0,
            ..job()
        })
        .unwrap();
    settle().await;
    assert_eq!(
        capacity.node_execution_held(),
        1,
        "waiting on serving pool must not hold an execution slot"
    );

    // Let peer 1 send 1 part and fail locally; at the ending, its pool lease
    // shrinks immediately to the small encoded bytes (mem-6 / decision-11),
    // unblocking peer 2 without waiting for peer 1's transport write!
    gate.add_permits(2);
    assert_eq!(next(&mut s2.output).await, Probe::Done(0));
    settle().await;
    assert!(
        mem_pool.consumer_leased(Consumer::Serving) < cap_bytes / 2,
        "peer 1's serving-pool lease shrank at ending"
    );
    assert_eq!(mem_pool.serving_peer_leased(&peer2), 0);

    // Draining peer 1's frames returns all pool leases to 0.
    assert_eq!(next(&mut s1.output).await, Probe::Part(vec![7; 64]));
    assert_eq!(next(&mut s1.output).await, Probe::Failed(1));
    settle().await;
    assert_eq!(mem_pool.consumer_leased(Consumer::Serving), 0);
    assert_eq!(mem_pool.serving_peer_leased(&peer1), 0);

    s1.cancel.cancel();
    s2.cancel.cancel();
}

/// The pool's byte cap bounds the count of unsent pool-backed responses, as
/// the node-wide response slots bound the static path: each response leases
/// at least one response slot's bytes until its last frame is written.
#[tokio::test]
async fn pool_backed_responses_each_hold_a_response_slot_until_written() {
    use crate::zakura::memory::{Consumer, ConsumerSpec, MemoryPool, PoolConfig};

    let slot = crate::zakura::regulation::sizing::RESPONSE_SLOT_BYTES;
    let cap_bytes = 2 * slot;
    let mem_pool = MemoryPool::new(
        PoolConfig::new(cap_bytes, 0)
            .with_consumer(
                Consumer::Serving,
                ConsumerSpec::bulk(cap_bytes, cap_bytes, 1),
            )
            .with_serving_per_peer_cap(cap_bytes),
    );
    let capacity = capacity(LIMITS).with_pool_backing(ServePoolBacking::Serving {
        pool: mem_pool.clone(),
        peer_floor: cap_bytes,
    });
    let mut session = session(&capacity, 1, 4);
    let tiny = Job {
        parts: 0,
        part_len: 0,
        ..job()
    };
    assert!(Scripted.response_cap(&tiny).output_bytes() < slot);

    for _ in 0..3 {
        session.serve.admit(tiny.clone()).unwrap();
    }
    settle().await;
    assert_eq!(mem_pool.consumer_leased(Consumer::Serving), cap_bytes);
    assert_eq!(
        capacity.node_execution_held(),
        0,
        "the third response waits on the pool before execution"
    );

    // Writing the first response's frame frees its slot for the third.
    assert_eq!(next(&mut session.output).await, Probe::Done(0));
    settle().await;
    assert_eq!(mem_pool.consumer_leased(Consumer::Serving), cap_bytes);
    assert_eq!(next(&mut session.output).await, Probe::Done(0));
    assert_eq!(next(&mut session.output).await, Probe::Done(0));
    settle().await;
    assert_eq!(mem_pool.consumer_leased(Consumer::Serving), 0);
    session.cancel.cancel();
}

/// With serving capped at its floor, a peer that stops reading holds its
/// unwritten responses, and another peer's response of the same size is
/// still served (F-102).
#[tokio::test]
async fn a_peer_that_stops_reading_leaves_room_for_another_peers_largest_response() {
    use zakura_chain::parameters::Network;

    use crate::{
        config::{Config, P2pStack},
        zakura::{
            block_sync::LARGEST_SERVED_BLOCK_RESPONSE_BYTES,
            header_sync::v9::largest_header_page_bytes, memory::MemoryPlan,
        },
    };

    // A set value of one byte rises to serving's floor.
    let mut config = Config {
        network: Network::Mainnet,
        p2p_stack: P2pStack::Zakura,
        ..Config::default()
    };
    config.zakura.block_sync.node_serve_output_bytes = Some(1);
    let plan = MemoryPlan::size(16 << 30, &config, &Network::Mainnet).expect("16 GiB fits");
    let mem_pool = plan.build_pool();

    // The test family's largest response within one largest block response:
    // as many 64-byte parts as fit.
    let parts = |parts| Job {
        parts,
        part_len: 64,
        ..job()
    };
    let empty = Scripted.response_cap(&parts(0)).output_bytes();
    let per_part = Scripted.response_cap(&parts(1)).output_bytes() - empty;
    let count = u32::try_from((LARGEST_SERVED_BLOCK_RESPONSE_BYTES - empty) / per_part)
        .expect("a block response holds fewer than 2^32 parts");
    let large = parts(count);
    let bytes = Scripted.response_cap(&large).output_bytes();
    assert!(bytes <= LARGEST_SERVED_BLOCK_RESPONSE_BYTES);
    assert!(
        2 * bytes > largest_header_page_bytes(&Network::Mainnet),
        "two such responses exceed one largest response"
    );

    let capacity = capacity(ServeLimits {
        peer_output_bytes: 4 * bytes,
        node_output_bytes: 8 * bytes,
        ..LIMITS
    })
    .with_pool_backing(ServePoolBacking::Serving {
        pool: mem_pool.clone(),
        peer_floor: LARGEST_SERVED_BLOCK_RESPONSE_BYTES,
    });
    let stalled = session(&capacity, 1, 4);
    let mut reader = session(&capacity, 2, 4);

    // Peer 1 never reads, so its first response fills the frame queue and
    // keeps its output lease, and its second response waits for that lease.
    stalled.serve.admit(large.clone()).unwrap();
    stalled.serve.admit(large.clone()).unwrap();
    settle().await;
    assert_eq!(mem_pool.serving_peer_leased(&peer(1)), bytes);

    // Peer 2's response of the same size is still served whole.
    reader.serve.admit(large).unwrap();
    for _ in 0..count {
        assert_eq!(next(&mut reader.output).await, Probe::Part(vec![7; 64]));
    }
    assert_eq!(next(&mut reader.output).await, Probe::Done(count));
    stalled.cancel.cancel();
    reader.cancel.cancel();
}

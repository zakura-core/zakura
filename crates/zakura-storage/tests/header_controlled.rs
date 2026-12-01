//! The controlled header port: submission, enumeration, completion,
//! cancellation, timeout gates, lease ends, records and shutdown
//! (storage.md ST3.1 to ST3.4 and ST3.6).

use std::{
    cell::RefCell,
    future::Future,
    ops::Deref,
    pin::pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use zakura_chain::block;
use zakura_header_chain::{ErrorCategory, Frontier, HeaderWorkAuthority, SourceId};
use zakura_node_services::header_chain::{
    AcquirePath, AcquirePathReply, AdapterKey, ApplyHeaderTargetOutcome, LocatorReadPermit, Port,
    PortError, PreparedHeaderTarget, ReadPath, ReadPathReply, RetainedHeaderPath,
    SelectedChainMembership,
};
use zakura_rt::sync::Semaphore;
#[cfg(not(zakura_sim))]
use zakura_storage::header::controlled::BindError;
use zakura_storage::header::{
    controlled::{
        Commit, CompleteError, Completion, ControlledPort, Fact, FactKind, OpId, ResetKind,
        ResetRequest,
    },
    evidence::{
        CallerPresence, CapacityClass, ClassWaiters, ContinuationState, LeaseFact, LeaseKey,
        LeaseState, OperationStage, OwnerModel, PathPosition, RequestIdentity, ResultIdentity,
        RetentionEnd, SignalClass, Waiter,
    },
    fixture::HeaderFixture,
    lease::{LeaseEnd, MAX_PEER_CONTINUATIONS, MAX_RETAINED_PATH_LEASES},
    Fault, HeaderOp, Outcome, Release,
};

/// The engine outcome.
const ENGINE: Outcome = Outcome::Engine;
/// The `timeout` fault.
const TIMEOUT: Outcome = Outcome::Fault(Fault::Timeout);
/// The `unavailable` fault.
const UNAVAILABLE: Outcome = Outcome::Fault(Fault::Unavailable);
/// The `local-resource` fault.
const LOCAL_RESOURCE: Outcome = Outcome::Fault(Fault::LocalResource);

/// Counts its wakes.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Wakes {
    /// How many times it was woken.
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// Polls `future` once with `waker`.
fn poll<F: Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
    pin!(future).poll(&mut Context::from_waker(waker))
}

/// Polls `future` once, as a submission, and checks it waits.
fn submit<F: Future + Unpin>(future: &mut F) {
    assert!(
        poll(future, Waker::noop()).is_pending(),
        "a controlled call waits for its completion"
    );
}

/// Polls `future` once and returns its output.
fn ready<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("expected the future to be ready"),
    }
}

/// A controlled port whose every drained fact is checked, with the port's
/// actual owner state, against an [`OwnerModel`] (ST3-B+2). Dropping it
/// checks whatever the test left undrained.
struct Checked {
    port: ControlledPort,
    /// `None` once a test stops checking.
    model: RefCell<Option<OwnerModel>>,
}

impl Checked {
    /// A checked port over a new pristine one.
    fn new(fixture: &HeaderFixture) -> Self {
        Checked {
            port: ControlledPort::new(fixture),
            model: RefCell::new(Some(OwnerModel::new())),
        }
    }

    /// Stops checking, for a test that changes owner state outside the
    /// controlled operations on purpose.
    fn uncheck(&self) {
        self.model.replace(None);
    }

    /// The facts published since the last drain, once the model has applied
    /// them and matched the port's actual owner state. Panics if it can't.
    fn take_facts(&self) -> Vec<Fact> {
        let facts = self.port.take_facts();
        if let Some(model) = self.model.borrow_mut().as_mut() {
            let actual = self.port.owner_state();
            if let Err(failure) = model.check_boundary(&facts, &actual) {
                panic!("the owner model failed with {failure:?} on {facts:#?}");
            }
        }
        facts
    }
}

impl Deref for Checked {
    type Target = ControlledPort;

    fn deref(&self) -> &ControlledPort {
        &self.port
    }
}

impl Drop for Checked {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.take_facts();
        }
    }
}

/// A checked controlled port whose engine holds `count` headers on the
/// anchor, admitted through the engine port directly. Returns the port and
/// the headers' frontiers.
fn chain(count: u32) -> (Checked, Vec<Frontier>) {
    let fixture = HeaderFixture::regtest();
    let port = Checked::new(&fixture);
    let anchor = fixture.anchor();
    let headers = fixture.extend(anchor, count, 0);
    let prepared = prepared(&port, anchor, &headers, 1);
    assert_eq!(
        ready(port.engine().apply_header_target(prepared)).expect("fixture headers apply"),
        ApplyHeaderTargetOutcome::Applied
    );
    let frontiers = (1..=count)
        .zip(&headers)
        .map(|(height, header)| Frontier::new(block::Height(height), header.hash()))
        .collect();
    (port, frontiers)
}

/// `headers` on `parent`, prepared by the engine port directly.
fn prepared(
    port: &ControlledPort,
    parent: Frontier,
    headers: &[Arc<block::Header>],
    request_id: u64,
) -> PreparedHeaderTarget {
    let request = HeaderFixture::regtest().target_request(
        &port.engine().snapshot(),
        parent,
        headers,
        request_id,
    );
    ready(port.engine().prepare_header_target(request)).expect("fixture headers prepare")
}

/// A locator permit from `semaphore`.
fn permit(semaphore: &Arc<Semaphore>) -> LocatorReadPermit {
    LocatorReadPermit::new(
        semaphore
            .clone()
            .try_acquire_owned()
            .expect("the semaphore has a permit"),
    )
}

/// A path handle another adapter issued.
fn foreign_path(port: &ControlledPort, target: Frontier) -> RetainedHeaderPath {
    RetainedHeaderPath::from_adapter(
        &AdapterKey::new(),
        1,
        SourceId::from_digest([1; 32]),
        1,
        HeaderFixture::regtest().anchor(),
        target,
        HeaderWorkAuthority::for_target(&port.engine().snapshot(), target.hash),
        true,
    )
}

/// The pending operations' IDs, operations and enabled outcomes.
fn listed(port: &ControlledPort) -> Vec<(u64, HeaderOp, Vec<Outcome>)> {
    port.pending()
        .into_iter()
        .map(|op| (op.id.0, op.op, op.enabled))
        .collect()
}

/// D2: a call reaches storage on its first poll, not when it's made, so a
/// call dropped unpolled leaves nothing pending.
#[test]
fn a_call_is_submitted_on_its_first_poll() {
    let (port, chain) = chain(1);
    let unpolled = port.selected_chain_contains(chain[0].hash);
    assert!(port.pending().is_empty());
    drop(unpolled);
    assert!(port.pending().is_empty());

    let mut call = port.selected_chain_contains(chain[0].hash);
    submit(&mut call);
    assert_eq!(
        listed(&port),
        [(
            1,
            HeaderOp::SelectedChainContains,
            vec![ENGINE, UNAVAILABLE]
        )]
    );
}

/// ST3.1: IDs count up in submission order and are never reused, and the
/// listing is in ID order with each operation's contract outcomes. A request
/// that fails an adapter-side check offers only its rejection.
#[test]
fn ids_and_enumeration_are_canonical() {
    let (port, chain) = chain(2);
    let semaphore = Arc::new(Semaphore::new(1));
    let mut membership = port.selected_chain_contains(chain[1].hash);
    let mut locator = port.continuation_locator(permit(&semaphore));
    let mut foreign = port.read_header_path(
        foreign_path(&port, chain[1]),
        ReadPath {
            after_hash: HeaderFixture::regtest().anchor().hash,
            max_header_count: 1,
            want_tree_aux: false,
        },
    );
    let mut prepare = port.prepare_header_target(HeaderFixture::regtest().target_request(
        &port.engine().snapshot(),
        chain[1],
        &HeaderFixture::regtest().extend(chain[1], 1, 0),
        2,
    ));
    // Polled out of creation order: IDs follow submission.
    submit(&mut locator);
    submit(&mut membership);
    submit(&mut prepare);
    submit(&mut foreign);
    let expected = vec![
        (1, HeaderOp::ContinuationLocator, vec![ENGINE, UNAVAILABLE]),
        (
            2,
            HeaderOp::SelectedChainContains,
            vec![ENGINE, UNAVAILABLE],
        ),
        (
            3,
            HeaderOp::PrepareHeaderTarget,
            vec![ENGINE, LOCAL_RESOURCE],
        ),
        (4, HeaderOp::ReadHeaderPath, vec![Outcome::Rejected]),
    ];
    assert_eq!(listed(&port), expected);
    assert_eq!(listed(&port), expected, "listing has no side effects");

    port.complete(OpId(2), ENGINE)
        .expect("membership completes");
    // Taking the reply ends operation 2, and its ID stays used.
    ready(membership).expect("membership reads");
    let mut again = port.selected_chain_contains(chain[0].hash);
    submit(&mut again);
    let ids: Vec<_> = port.pending().iter().map(|op| op.id.0).collect();
    assert_eq!(ids, [1, 3, 4, 5]);

    assert!(matches!(
        port.complete(OpId(4), ENGINE),
        Err(CompleteError::Illegal(_))
    ));
    port.complete(OpId(4), Outcome::Rejected)
        .expect("a foreign handle gets its rejection");
    assert!(matches!(
        ready(foreign),
        Err(PortError::Unavailable { source: None })
    ));
}

/// ST3.1: an illegal outcome or an absent operation is refused and changes
/// nothing. The legal outcome then commits and wakes the caller once, and
/// a second completion of the same operation is refused.
#[test]
fn completing_twice_or_illegally_changes_nothing() {
    let (port, chain) = chain(1);
    let before = port.engine().snapshot();
    let digest = port.engine().state_digest();
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 2));
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    assert!(poll(&mut apply, &waker).is_pending());

    for illegal in [TIMEOUT, UNAVAILABLE, Outcome::Rejected] {
        assert!(matches!(
            port.complete(OpId(1), illegal),
            Err(CompleteError::Illegal(_))
        ));
    }
    assert_eq!(
        port.complete(OpId(2), ENGINE),
        Err(CompleteError::NotPending(OpId(2)))
    );
    assert_eq!(port.engine().snapshot(), before);
    assert_eq!(port.engine().state_digest(), digest);
    assert_eq!(
        listed(&port),
        [(1, HeaderOp::ApplyHeaderTarget, vec![ENGINE, LOCAL_RESOURCE])]
    );
    assert!(poll(&mut apply, &waker).is_pending());
    assert_eq!(wakes.count(), 0);

    let completion = port.complete(OpId(1), ENGINE).expect("apply completes");
    assert!(completion.delivered);
    assert_eq!(wakes.count(), 1);
    assert_eq!(
        port.engine().snapshot().frontiers.header_best.hash,
        next[0].hash()
    );
    assert_eq!(
        port.complete(OpId(1), ENGINE),
        Err(CompleteError::NotPending(OpId(1)))
    );
    assert!(matches!(
        poll(&mut apply, &waker),
        Poll::Ready(Ok(ApplyHeaderTargetOutcome::Applied))
    ));
    assert!(port.pending().is_empty());
}

/// ST3.2: the reactor drops its own permit clone and its future when its
/// locator request times out. The pending operation still holds its clone,
/// so the permit comes back only when the operation completes, whatever
/// the outcome.
#[test]
fn a_locator_permit_frees_at_completion_not_at_caller_cancel() {
    let (port, _) = chain(1);
    let semaphore = Arc::new(Semaphore::new(1));
    for outcome in [ENGINE, UNAVAILABLE] {
        let reactor_permit = permit(&semaphore);
        let mut call = port.continuation_locator(reactor_permit.clone());
        submit(&mut call);
        drop(reactor_permit);
        drop(call);
        assert_eq!(semaphore.available_permits(), 0);
        let pending = port.pending();
        assert_eq!(pending.len(), 1);
        assert!(!pending[0].caller_waiting);

        let completion = port
            .complete(pending[0].id, outcome)
            .expect("the locator completes");
        assert!(!completion.delivered, "nobody waits for the reply");
        assert_eq!(semaphore.available_permits(), 1);
        assert!(port.pending().is_empty());
    }
}

/// A delivered reply reaches its caller with the engine's result.
#[test]
fn a_completion_delivers_the_engine_result() {
    let (port, chain) = chain(2);
    let mut call = port.selected_chain_contains(chain[1].hash);
    submit(&mut call);
    port.complete(OpId(1), ENGINE)
        .expect("membership completes");
    assert!(matches!(
        ready(call),
        Ok(SelectedChainMembership::Selected(frontier)) if frontier == chain[1]
    ));
}

/// ST3.6: `timeout` opens exactly 30 s after submission, counted from the
/// first poll, and the gate tells the run when.
#[tokio::test(start_paused = true)]
async fn timeout_opens_at_the_adapter_deadline() {
    let (port, chain) = chain(1);
    let mut call = port.selected_chain_contains(chain[0].hash);
    tokio::time::advance(Duration::from_secs(10)).await;
    submit(&mut call);
    assert_eq!(port.next_gate(), Some(Duration::from_secs(30)));

    tokio::time::advance(Duration::from_secs(29)).await;
    assert_eq!(
        listed(&port),
        [(
            1,
            HeaderOp::SelectedChainContains,
            vec![ENGINE, UNAVAILABLE]
        )]
    );
    assert_eq!(port.next_gate(), Some(Duration::from_secs(1)));
    assert!(matches!(
        port.complete(OpId(1), TIMEOUT),
        Err(CompleteError::Illegal(_))
    ));

    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(
        listed(&port),
        [(
            1,
            HeaderOp::SelectedChainContains,
            vec![ENGINE, TIMEOUT, UNAVAILABLE]
        )]
    );
    assert_eq!(port.next_gate(), None);
    port.complete(OpId(1), TIMEOUT).expect("the gate is open");
    assert!(matches!(ready(call), Err(PortError::Timeout)));
}

/// ST3.6: prepare and apply have no adapter deadline, so even past the
/// 30 min VCT watchdog they never offer a timeout, and they open no gate.
#[tokio::test(start_paused = true)]
async fn prepare_and_apply_never_time_out() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut prepare = port.prepare_header_target(HeaderFixture::regtest().target_request(
        &port.engine().snapshot(),
        chain[0],
        &next,
        2,
    ));
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 3));
    submit(&mut prepare);
    submit(&mut apply);
    assert_eq!(port.next_gate(), None);
    tokio::time::advance(Duration::from_secs(31 * 60)).await;
    assert_eq!(
        listed(&port),
        [
            (
                1,
                HeaderOp::PrepareHeaderTarget,
                vec![ENGINE, LOCAL_RESOURCE]
            ),
            (2, HeaderOp::ApplyHeaderTarget, vec![ENGINE, LOCAL_RESOURCE]),
        ]
    );
    assert_eq!(port.next_gate(), None);

    let before = port.engine().snapshot();
    port.complete(OpId(2), LOCAL_RESOURCE)
        .expect("local-resource is legal at any time");
    assert!(matches!(
        ready(apply),
        Err(error) if error.category == ErrorCategory::LocalResourceOrStorage
    ));
    assert_eq!(
        port.engine().snapshot(),
        before,
        "a fault never runs the work"
    );
}

/// The kinds of every fact published since the last drain, in order.
fn kinds(port: &Checked) -> Vec<FactKind> {
    port.take_facts()
        .into_iter()
        .map(|fact| fact.kind)
        .collect()
}

/// The peer numbered `n`.
fn peer(n: u8) -> SourceId {
    SourceId::from_digest([n; 32])
}

/// `peer`'s acquire in `session` of the path from the anchor to `target`.
fn acquire(
    port: &ControlledPort,
    peer: SourceId,
    session_id: u64,
    target: Frontier,
) -> AcquirePath {
    AcquirePath {
        source: peer,
        session_id,
        scope: HeaderWorkAuthority::for_target(&port.engine().snapshot(), target.hash),
        target_tip_hash: target.hash,
        locator_hashes: vec![HeaderFixture::regtest().anchor().hash],
    }
}

/// A read of one page of `path` after the anchor.
fn first_page() -> ReadPath {
    ReadPath {
        after_hash: HeaderFixture::regtest().anchor().hash,
        max_header_count: 1,
        want_tree_aux: false,
    }
}

/// Submits `call`, completes it with the engine outcome, and returns its
/// reply and the completion.
fn run<F: Future + Unpin>(port: &ControlledPort, mut call: F) -> (F::Output, Completion) {
    submit(&mut call);
    let id = port.pending().last().expect("the call is pending").id;
    let completion = port
        .complete(id, ENGINE)
        .expect("the engine outcome is legal");
    (ready(call), completion)
}

/// Submits `call` and completes it with the engine outcome, for a call
/// whose reply doesn't matter. Returns the completion.
fn complete<F: Future + Unpin>(port: &ControlledPort, call: F) -> Completion {
    run(port, call).1
}

/// The leased path in `reply`.
fn acquired(reply: Result<AcquirePathReply, PortError>) -> RetainedHeaderPath {
    match reply {
        Ok(AcquirePathReply::Acquired(path)) => *path,
        other => panic!("expected a lease, got {other:?}"),
    }
}

/// The lease end of `peer`'s `path` for `release`.
fn ended(peer: SourceId, path: &RetainedHeaderPath, release: Release) -> LeaseEnd {
    LeaseEnd {
        peer,
        lease_id: path.handle_id(),
        release,
    }
}

/// ST3.3: an apply whose caller is gone still commits at its completion and
/// publishes on the watch. Only the reply is dropped.
#[test]
fn a_cancelled_apply_still_commits() {
    let (port, chain) = chain(1);
    let mut watch = port.selected_chain();
    watch.borrow_and_update();
    let before = port.engine().state_digest();
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let target = prepared(&port, chain[0], &next, 2);
    let owner = target.owner();
    let mut apply = port.apply_header_target(target);
    submit(&mut apply);
    drop(apply);

    let completion = port.complete(OpId(1), ENGINE).expect("apply completes");
    assert!(!completion.delivered);
    assert!(matches!(
        completion.request,
        RequestIdentity::ApplyHeaderTarget { owner: applied, .. } if applied == owner
    ));
    assert_eq!(completion.result, ResultIdentity::Applied);
    assert_eq!(
        port.engine().snapshot().frontiers.header_best.hash,
        next[0].hash()
    );
    assert!(watch
        .has_changed()
        .expect("the engine port holds the sender"));
    assert_ne!(completion.state_digest, before);
    assert_eq!(completion.state_digest, port.engine().state_digest());
    assert!(matches!(
        kinds(&port).as_slice(),
        [
            FactKind::Submitted {
                id: OpId(1),
                request: RequestIdentity::ApplyHeaderTarget { .. },
                ..
            },
            FactKind::CallerDropped { id: OpId(1) },
            FactKind::Completed(completion),
        ] if completion.id == OpId(1) && !completion.delivered
    ));
}

/// A committed apply's snapshot is published at its commit, while its reply
/// waits for its delivery, which wakes the caller and publishes `Completed`
/// with the state at delivery.
#[test]
fn a_commit_publishes_before_its_reply_is_delivered() {
    let (port, chain) = chain(1);
    let mut watch = port.selected_chain();
    watch.borrow_and_update();
    let next = HeaderFixture::regtest().extend(chain[0], 2, 0);
    let first = prepared(&port, chain[0], &next[..1], 2);
    let mut apply = port.apply_header_target(first);
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    assert!(poll(&mut apply, &waker).is_pending());
    port.take_facts();

    let Commit::Held {
        txn,
        generation,
        state_digest,
    } = port.commit(OpId(1)).expect("the apply commits")
    else {
        panic!("an apply that installs a snapshot holds its reply");
    };
    assert_eq!(
        port.engine().snapshot().frontiers.header_best.hash,
        next[0].hash()
    );
    assert!(watch
        .has_changed()
        .expect("the engine port holds the sender"));
    assert_eq!(state_digest, port.engine().state_digest());
    assert_eq!(wakes.count(), 0, "a commit doesn't wake the caller");
    assert!(poll(&mut apply, &waker).is_pending());
    assert!(port.pending().is_empty());
    let committed = port.committed();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].id, OpId(1));
    assert!(committed[0].caller_waiting);
    assert!(matches!(
        port.owner_state().operations[0].stage,
        OperationStage::Committed {
            caller_waiting: true
        }
    ));
    let facts: Vec<_> = port
        .take_facts()
        .into_iter()
        .map(|fact| (fact.txn, fact.kind))
        .collect();
    assert!(
        matches!(
            &facts[..],
            [(
                at,
                FactKind::Committed {
                    id: OpId(1),
                    generation: committed,
                    state_digest: digest,
                    ..
                }
            )] if *at == txn && *committed == generation && *digest == state_digest
        ),
        "{facts:?}"
    );

    // Another apply completes between the commit and the delivery.
    let tip = Frontier::new(block::Height(2), next[0].hash());
    let second = prepared(&port, tip, &next[1..], 3);
    complete(&port, port.apply_header_target(second));
    let completion = port.deliver(OpId(1)).expect("the reply is delivered");
    assert!(completion.delivered);
    assert_eq!(completion.outcome, ENGINE);
    assert_eq!(completion.result, ResultIdentity::Applied);
    assert!(completion.lease_ends.is_empty());
    assert_eq!(completion.state_digest, port.engine().state_digest());
    assert_ne!(completion.state_digest, state_digest);
    assert_eq!(wakes.count(), 1);
    assert!(port.committed().is_empty());
    assert_eq!(
        port.deliver(OpId(1)),
        Err(CompleteError::NotCommitted(OpId(1)))
    );
    assert!(matches!(
        poll(&mut apply, &waker),
        Poll::Ready(Ok(ApplyHeaderTargetOutcome::Applied))
    ));
    assert!(matches!(
        kinds(&port).as_slice(),
        [
            FactKind::Submitted { id: OpId(2), .. },
            FactKind::Completed(other),
            FactKind::ReplyTaken { id: OpId(2) },
            FactKind::Completed(delivered),
            FactKind::ReplyTaken { id: OpId(1) },
        ] if other.id == OpId(2) && **delivered == completion
    ));
}

/// A committed apply whose caller drops before its delivery is delivered to
/// nobody, and the commit stays.
#[test]
fn a_reply_delivered_after_its_caller_drops_is_abandoned() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 2));
    submit(&mut apply);
    assert!(matches!(port.commit(OpId(1)), Ok(Commit::Held { .. })));
    drop(apply);
    assert!(!port.committed()[0].caller_waiting);

    let completion = port.deliver(OpId(1)).expect("the reply is delivered");
    assert!(!completion.delivered);
    assert_eq!(
        port.engine().snapshot().frontiers.header_best.hash,
        next[0].hash()
    );
    assert!(port.owner_state().operations.is_empty());
    assert!(matches!(
        kinds(&port).as_slice(),
        [
            FactKind::Submitted { id: OpId(1), .. },
            FactKind::Committed { id: OpId(1), .. },
            FactKind::CallerDropped { id: OpId(1) },
            FactKind::Completed(completion),
        ] if !completion.delivered
    ));
}

/// Shutdown between a commit and its delivery drops the held reply, names
/// the apply among the dropped operations, and keeps the commit. The caller
/// is never woken.
#[test]
fn shutdown_drops_a_committed_reply() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 2));
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    assert!(poll(&mut apply, &waker).is_pending());
    assert!(matches!(port.commit(OpId(1)), Ok(Commit::Held { .. })));

    port.shut_down();
    assert!(port.committed().is_empty());
    assert_eq!(
        port.deliver(OpId(1)),
        Err(CompleteError::NotCommitted(OpId(1)))
    );
    assert_eq!(
        port.engine().snapshot().frontiers.header_best.hash,
        next[0].hash()
    );
    assert_eq!(wakes.count(), 0);
    assert!(poll(&mut apply, &waker).is_pending());
    assert_eq!(
        kinds(&port).last(),
        Some(&FactKind::ShutDown {
            dropped: vec![OpId(1)],
            callers_alive: vec![OpId(1)],
        })
    );
}

/// A commit holds a reply only when the apply installed a snapshot. A
/// replayed target changes nothing, so it completes in the same step. Only
/// an apply commits, and only a committed apply is delivered.
#[test]
fn a_commit_that_installs_nothing_completes_at_once() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let target = prepared(&port, chain[0], &next, 2);
    complete(&port, port.apply_header_target(target));
    let replay = prepared(&port, chain[0], &next, 3);
    let mut apply = port.apply_header_target(replay);
    submit(&mut apply);
    let digest = port.engine().state_digest();
    let Commit::Completed(completion) = port.commit(OpId(2)).expect("the replay runs") else {
        panic!("an apply that installs nothing completes at once");
    };
    assert!(completion.delivered);
    assert_eq!(completion.result, ResultIdentity::Applied);
    assert_eq!(completion.state_digest, digest);
    assert!(port.committed().is_empty());
    assert!(matches!(
        ready(apply),
        Ok(ApplyHeaderTargetOutcome::Applied)
    ));

    let mut membership = port.selected_chain_contains(chain[0].hash);
    submit(&mut membership);
    assert_eq!(
        port.commit(OpId(3)),
        Err(CompleteError::NotAnApply(OpId(3)))
    );
    assert_eq!(
        port.deliver(OpId(3)),
        Err(CompleteError::NotCommitted(OpId(3)))
    );
    assert_eq!(
        port.commit(OpId(9)),
        Err(CompleteError::NotPending(OpId(9)))
    );
    assert_eq!(listed(&port).len(), 1, "refusals change nothing");
    port.complete(OpId(3), ENGINE)
        .expect("membership completes");
    drop(membership);
}

/// An invalidation of the selected tip moves selection to its parent and
/// advances the header generation, and its reconsideration restores the
/// tip. Each is its own transaction with one `Reset` fact, and the watch
/// sees both.
#[test]
fn a_reset_invalidates_and_reconsiders_the_tip() {
    let (port, chain) = chain(3);
    let mut watch = port.selected_chain();
    watch.borrow_and_update();
    let before = port.engine().snapshot().header_generation;

    let invalidated = port
        .reset(ResetRequest::Invalidate { depth: 0 })
        .expect("the invalidation commits")
        .expect("the tip is above the anchor");
    let after = port.engine().snapshot();
    assert_eq!(after.frontiers.header_best, chain[1]);
    assert_ne!(after.header_generation, before);
    assert!(watch
        .has_changed()
        .expect("the engine port holds the sender"));
    assert!(
        matches!(
            invalidated,
            FactKind::Reset {
                kind: ResetKind::Invalidate,
                target,
                generation,
                ..
            } if target == chain[2].hash && generation == after.header_generation
        ),
        "{invalidated:?}"
    );

    let reconsidered = port
        .reset(ResetRequest::Reconsider)
        .expect("the reconsideration commits")
        .expect("an invalidation is in force");
    let restored = port.engine().snapshot();
    assert_eq!(restored.frontiers.header_best, chain[2]);
    assert!(matches!(
        reconsidered,
        FactKind::Reset {
            kind: ResetKind::Reconsider,
            target,
            ..
        } if target == chain[2].hash
    ));
    assert_eq!(
        port.reset(ResetRequest::Reconsider),
        Ok(None),
        "nothing is left to reconsider"
    );
    assert_eq!(kinds(&port), [invalidated, reconsidered]);
}

/// A deep invalidation is clamped to the lowest header above the anchor,
/// and a reset with the tip at the anchor, or after shutdown, does nothing
/// and publishes nothing.
#[test]
fn a_reset_clamps_its_depth_and_skips_what_it_cant_do() {
    let (port, chain) = chain(2);
    let fact = port
        .reset(ResetRequest::Invalidate { depth: 9 })
        .expect("the invalidation commits")
        .expect("the tip is above the anchor");
    assert!(matches!(fact, FactKind::Reset { target, .. } if target == chain[0].hash));
    let anchor = HeaderFixture::regtest().anchor();
    assert_eq!(port.engine().snapshot().frontiers.header_best, anchor);
    assert_eq!(
        port.reset(ResetRequest::Invalidate { depth: 0 }),
        Ok(None),
        "the tip is the anchor"
    );
    assert_eq!(kinds(&port).len(), 1);

    port.shut_down();
    port.take_facts();
    assert_eq!(port.reset(ResetRequest::Reconsider), Ok(None));
    assert!(port.take_facts().is_empty());
}

/// Retention can evict an invalidated branch, and its operator reason goes
/// with it. A reconsider then has nothing in force to remove, so it does
/// nothing rather than name the evicted header.
#[test]
fn a_reconsider_skips_an_evicted_invalidation() {
    let (port, chain) = chain(2);
    port.reset(ResetRequest::Invalidate { depth: 0 })
        .expect("the invalidation commits")
        .expect("the tip is above the anchor");
    port.take_facts();
    let fixture = HeaderFixture::regtest();
    let anchor = fixture.anchor();
    // More longer forks than the engine keeps candidate tips, so the
    // invalidated branch is evicted.
    for branch in 1..=12 {
        let fork = fixture.extend(anchor, 3, branch);
        let request = fixture.target_request(&port.engine().snapshot(), anchor, &fork, 10);
        let prepared =
            ready(port.engine().prepare_header_target(request)).expect("a fork prepares");
        ready(port.engine().apply_header_target(prepared)).expect("a fork applies");
    }
    assert!(
        matches!(
            ready(port.engine().selected_chain_contains(chain[1].hash)),
            Ok(SelectedChainMembership::NotRetained)
        ),
        "the invalidated tip is evicted"
    );
    assert_eq!(port.reset(ResetRequest::Reconsider), Ok(None));
    assert!(port.take_facts().is_empty());
}

/// A reset between a commit and its delivery shows in the delivery: its
/// `Completed` carries the generation after the reset, while `Committed`
/// keeps the commit's.
#[test]
fn a_delivery_after_a_reset_reports_the_new_generation() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 2));
    submit(&mut apply);
    let Ok(Commit::Held { generation, .. }) = port.commit(OpId(1)) else {
        panic!("the apply commits and holds its reply");
    };
    let Some(FactKind::Reset {
        generation: reset, ..
    }) = port
        .reset(ResetRequest::Invalidate { depth: 0 })
        .expect("the invalidation commits")
    else {
        panic!("the tip is above the anchor");
    };
    assert_ne!(reset, generation);
    let completion = port.deliver(OpId(1)).expect("the reply is delivered");
    assert_eq!(completion.generation, reset);
    assert!(matches!(
        ready(apply),
        Ok(ApplyHeaderTargetOutcome::Applied)
    ));
}

/// ST3.3: a read and a release from an old session, completing after the
/// same peer's new session took a lease, leave the new lease alone.
#[test]
fn late_work_from_an_old_session_leaves_the_new_lease() {
    let (port, chain) = chain(2);
    let target = chain[1];
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, target)),
    );
    let old = acquired(reply);
    let mut late_read = port.read_header_path(old.clone(), first_page());
    submit(&mut late_read);
    let (released, _) = run(&port, port.release_header_path(old.clone()));
    released.expect("the release succeeds");
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 2, target)),
    );
    let new = acquired(reply);

    let id = port.pending()[0].id;
    let completion = port.complete(id, ENGINE).expect("the late read completes");
    assert!(matches!(ready(late_read), Ok(ReadPathReply::Unavailable)));
    assert!(completion.lease_ends.is_empty());
    let (released, completion) = run(&port, port.release_header_path(old));
    released.expect("a stale release still succeeds");
    assert!(completion.lease_ends.is_empty());
    assert_eq!(port.engine().live_leases(), 1);

    let (page, _) = run(&port, port.read_header_path(new, first_page()));
    assert!(matches!(page, Ok(ReadPathReply::Page(_))));
}

/// ST3.4: releasing a path twice succeeds both times and ends the lease
/// once.
#[test]
fn a_repeated_release_ends_the_lease_once() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let path = acquired(reply);
    let (first, completion) = run(&port, port.release_header_path(path.clone()));
    first.expect("the release succeeds");
    assert_eq!(
        completion.lease_ends,
        [ended(peer(1), &path, Release::LeaseReleased)]
    );
    let (second, completion) = run(&port, port.release_header_path(path));
    second.expect("a repeat succeeds");
    assert!(completion.lease_ends.is_empty());
}

/// A handle whose scope isn't its lease's neither releases nor reads that
/// lease: the release succeeds and ends nothing, the read is unavailable,
/// and the handle with the lease's own scope still releases it.
#[test]
fn a_handle_with_another_scope_leaves_the_lease() {
    let (port, chain) = chain(2);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let path = acquired(reply);
    let mut rescoped = path.clone();
    rescoped.scope = HeaderWorkAuthority::for_target(&port.engine().snapshot(), chain[1].hash);
    assert_ne!(rescoped.scope, path.scope);
    let (released, completion) = run(&port, port.release_header_path(rescoped.clone()));
    released.expect("the release succeeds");
    assert!(completion.lease_ends.is_empty());
    let (read, completion) = run(&port, port.read_header_path(rescoped, first_page()));
    assert!(matches!(read, Ok(ReadPathReply::Unavailable)), "{read:?}");
    assert!(completion.lease_ends.is_empty());
    assert_eq!(port.owner_state().leases.len(), 1);
    let (released, completion) = run(&port, port.release_header_path(path.clone()));
    released.expect("the release succeeds");
    assert_eq!(
        completion.lease_ends,
        [ended(peer(1), &path, Release::LeaseReleased)]
    );
}

/// ST3.4 and D3: an `Acquired` reply nobody takes ends its lease, whether
/// the caller left before the completion or dropped the reply unread. The
/// peer can then acquire again instead of waiting on itself.
#[test]
fn an_abandoned_acquire_ends_its_lease() {
    let (port, chain) = chain(1);
    let mut gone = port.acquire_header_path(acquire(&port, peer(1), 1, chain[0]));
    submit(&mut gone);
    drop(gone);
    let completion = port
        .complete(OpId(1), ENGINE)
        .expect("the acquire completes");
    assert!(!completion.delivered);
    assert!(matches!(
        completion.lease_ends.as_slice(),
        [LeaseEnd {
            release: Release::LeaseAbandonedAcquire,
            ..
        }]
    ));
    assert_eq!(port.engine().live_leases(), 0);

    let mut unread = port.acquire_header_path(acquire(&port, peer(1), 1, chain[0]));
    submit(&mut unread);
    let completion = port
        .complete(OpId(2), ENGINE)
        .expect("the acquire completes");
    assert!(completion.delivered);
    assert_eq!(port.engine().live_leases(), 1);
    port.take_facts();
    drop(unread);
    assert_eq!(port.engine().live_leases(), 0);
    assert!(matches!(
        kinds(&port).as_slice(),
        [
            FactKind::Lease(LeaseFact::CapabilityEnded {
                release: Release::LeaseAbandonedAcquire,
                ..
            }),
            FactKind::Lease(LeaseFact::RetentionEnded {
                why: RetentionEnd::WithCapability,
                ..
            }),
            FactKind::ReplyDropped { id: OpId(2) },
        ]
    ));

    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    acquired(reply);
}

/// ST3.4: a read whose caller is gone still consumes its lease, so the slot
/// frees instead of leaking.
#[test]
fn a_cancelled_read_still_consumes_its_lease() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let path = acquired(reply);
    let mut read = port.read_header_path(path.clone(), first_page());
    submit(&mut read);
    drop(read);
    let completion = port.complete(OpId(2), ENGINE).expect("the read completes");
    assert_eq!(
        completion.lease_ends,
        [ended(peer(1), &path, Release::LeaseConsumedByRead)]
    );
    assert_eq!(port.engine().live_leases(), 0);
}

/// ST3.4: a released handle, and a handle forged with this port's key but
/// another lease ID, read nothing, and the forged read leaves the live
/// lease alone.
#[test]
fn released_and_forged_handles_cannot_read() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let released = acquired(reply);
    run(&port, port.release_header_path(released.clone()))
        .0
        .expect("the release succeeds");
    let (read, _) = run(&port, port.read_header_path(released, first_page()));
    assert!(matches!(read, Ok(ReadPathReply::Unavailable)));

    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let live = acquired(reply);
    let forged = RetainedHeaderPath::from_adapter(
        port.engine().adapter_key(),
        live.handle_id() + 1,
        peer(1),
        1,
        live.common_ancestor,
        live.target,
        live.scope,
        live.walked,
    );
    let (read, completion) = run(&port, port.read_header_path(forged, first_page()));
    assert!(matches!(read, Ok(ReadPathReply::Unavailable)));
    assert!(completion.lease_ends.is_empty());
    assert_eq!(port.engine().live_leases(), 1);
}

/// The idle sweep's lease ends belong to the operation that swept them,
/// whichever peer's it is.
#[tokio::test(start_paused = true)]
async fn an_idle_sweep_is_recorded_on_the_sweeping_acquire() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let idle = acquired(reply);
    tokio::time::advance(Duration::from_secs(30)).await;
    let (reply, completion) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(2), 1, chain[0])),
    );
    acquired(reply);
    assert_eq!(
        completion.lease_ends,
        [ended(peer(1), &idle, Release::LeaseIdleExpired)]
    );
}

/// Records name whose work an operation is. Request digests tell apart
/// reads of different leases, which `Debug` alone can't, and state digests
/// repeat on a fresh port with the same history.
#[test]
fn records_carry_attribution_and_digests() {
    let histories: Vec<_> = (0..2)
        .map(|_| {
            let (port, chain) = chain(1);
            let mut acquire_call = port.acquire_header_path(acquire(&port, peer(3), 9, chain[0]));
            submit(&mut acquire_call);
            port.complete(OpId(1), ENGINE)
                .expect("the acquire completes");
            let path = acquired(ready(acquire_call));
            let forged = RetainedHeaderPath::from_adapter(
                port.engine().adapter_key(),
                path.handle_id() + 1,
                peer(3),
                9,
                path.common_ancestor,
                path.target,
                path.scope,
                path.walked,
            );
            let mut reads = [
                port.read_header_path(path, first_page()),
                port.read_header_path(forged, first_page()),
            ];
            for read in &mut reads {
                submit(read);
            }
            let events = kinds(&port);
            let read_digests: Vec<_> = events
                .iter()
                .filter_map(|event| match event {
                    FactKind::Submitted {
                        request: RequestIdentity::ReadHeaderPath { lease, .. },
                        request_digest,
                        ..
                    } => {
                        let lease = lease.expect("both handles carry this port's seal");
                        assert_eq!((lease.peer, lease.session_id), (peer(3), 9));
                        Some(*request_digest)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(read_digests.len(), 2);
            assert_ne!(read_digests[0], read_digests[1]);
            let acquired = events
                .iter()
                .find_map(|event| match event {
                    FactKind::Completed(completion) => Some(completion),
                    _ => None,
                })
                .expect("the acquire completed");
            assert!(matches!(
                acquired.request,
                RequestIdentity::AcquireHeaderPath { peer: acquirer, session_id: 9, .. }
                    if acquirer == peer(3)
            ));
            (read_digests, acquired.state_digest)
        })
        .collect();
    assert_eq!(histories[0], histories[1]);
}

/// D10: shutdown drops pending work unrun, with its inputs, drops untaken
/// replies, and ends every lease. A call polled afterwards never reaches
/// storage. A repeat does nothing.
#[test]
fn shutdown_ends_everything_without_running_work() {
    let (port, chain) = chain(1);
    let snapshot = port.engine().snapshot();
    let semaphore = Arc::new(Semaphore::new(1));
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let mut apply = port.apply_header_target(prepared(&port, chain[0], &next, 2));
    let mut locator = port.continuation_locator(permit(&semaphore));
    let mut unread = port.acquire_header_path(acquire(&port, peer(1), 1, chain[0]));
    submit(&mut apply);
    drop(apply);
    submit(&mut locator);
    submit(&mut unread);
    port.complete(OpId(3), ENGINE)
        .expect("the acquire completes");
    assert_eq!(port.engine().live_leases(), 1);
    assert_eq!(semaphore.available_permits(), 0);
    port.take_facts();

    port.shut_down();
    assert_eq!(port.engine().snapshot(), snapshot, "the apply never ran");
    assert_eq!(semaphore.available_permits(), 1);
    assert_eq!(port.engine().live_leases(), 0);
    assert!(port.pending().is_empty());
    assert!(matches!(
        kinds(&port).as_slice(),
        [
            FactKind::PermitDropped { id: OpId(2) },
            FactKind::Lease(LeaseFact::CapabilityEnded {
                release: Release::Shutdown,
                ..
            }),
            FactKind::Lease(LeaseFact::RetentionEnded {
                why: RetentionEnd::WithCapability,
                ..
            }),
            FactKind::ShutDown { dropped, .. },
        ] if dropped == &[OpId(1), OpId(2), OpId(3)]
    ));

    assert!(poll(&mut locator, Waker::noop()).is_pending());
    assert!(poll(&mut unread, Waker::noop()).is_pending());
    let mut after = port.selected_chain_contains(chain[0].hash);
    assert!(poll(&mut after, Waker::noop()).is_pending());
    drop((locator, unread, after));
    port.shut_down();
    assert!(port.pending().is_empty());
    assert!(port.take_facts().is_empty());
}

/// Shutdown names the dropped operations whose call still exists. A call dropped
/// first has left its receipt, so only a live call can later find its operation
/// gone and leave none.
#[test]
fn shutdown_names_the_operations_whose_caller_is_alive() {
    let (port, chain) = chain(1);
    let mut gone = port.selected_chain_contains(chain[0].hash);
    let mut alive = port.selected_chain_contains(chain[0].hash);
    assert!(poll(&mut gone, Waker::noop()).is_pending());
    assert!(poll(&mut alive, Waker::noop()).is_pending());
    drop(gone);
    port.shut_down();
    let kinds = kinds(&port);
    assert!(kinds.contains(&FactKind::CallerDropped { id: OpId(1) }));
    assert_eq!(
        kinds.last(),
        Some(&FactKind::ShutDown {
            dropped: vec![OpId(1), OpId(2)],
            callers_alive: vec![OpId(2)],
        })
    );
    drop(alive);
    assert!(port.take_facts().is_empty(), "a late drop finds no slot");
}

/// Shutdown closes the selected-chain watch, so a receiver taken before it
/// sees the watch closed, and one taken after it starts closed.
#[test]
fn shutdown_closes_the_selected_chain_watch() {
    let (port, _) = chain(1);
    let before = port.selected_chain();
    assert!(
        before.has_changed().is_ok(),
        "the watch is open until shutdown"
    );

    port.shut_down();
    assert!(before.has_changed().is_err());
    assert!(port.selected_chain().has_changed().is_err());
}

/// #1721 review P2 (Astra): two applies with the same owner, prepared from
/// the same headers with different body sizes, carry different auxiliary
/// deliveries, so their request digests differ. Apply records also name
/// the supplier.
#[test]
fn apply_digests_cover_the_sealed_insertion() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let targets: Vec<_> = [0, 1_000]
        .into_iter()
        .map(|body_size| {
            let mut request = HeaderFixture::regtest().target_request(
                &port.engine().snapshot(),
                chain[0],
                &next,
                2,
            );
            let mut entries = request.entries.into_vec();
            entries[0].body_size = body_size;
            request.entries = entries.try_into().expect("one entry fits");
            ready(port.engine().prepare_header_target(request)).expect("fixture headers prepare")
        })
        .collect();
    assert_eq!(targets[0].owner(), targets[1].owner());
    let source = targets[0].source();
    let mut applies: Vec<_> = targets
        .into_iter()
        .map(|target| port.apply_header_target(target))
        .collect();
    for apply in &mut applies {
        submit(apply);
    }
    let submitted: Vec<_> = kinds(&port)
        .into_iter()
        .filter_map(|event| match event {
            FactKind::Submitted {
                request: RequestIdentity::ApplyHeaderTarget { source, .. },
                request_digest,
                ..
            } => Some((Some(source), request_digest)),
            _ => None,
        })
        .collect();
    assert_eq!(submitted.len(), 2);
    assert_eq!(submitted[0].0, Some(source));
    assert_eq!(submitted[1].0, Some(source));
    assert_ne!(submitted[0].1, submitted[1].1);
}

/// Two applies with the same owner, supplier and target, prepared on
/// different parents, cover different ranges, so their typed identities
/// differ by the parent their sealed insertions name.
#[test]
fn apply_identities_name_their_parent() {
    let (port, chain) = chain(1);
    let anchor = HeaderFixture::regtest().anchor();
    let headers = HeaderFixture::regtest().extend(anchor, 3, 0);
    assert_eq!(headers[0].hash(), chain[0].hash);
    let targets = [
        prepared(&port, anchor, &headers, 2),
        prepared(&port, chain[0], &headers[1..], 2),
    ];
    let named =
        |target: &PreparedHeaderTarget| (target.owner(), target.source(), target.target_tip_hash());
    assert_eq!(named(&targets[0]), named(&targets[1]));
    for target in targets {
        submit(&mut port.apply_header_target(target));
    }
    let identities: Vec<_> = kinds(&port)
        .into_iter()
        .filter_map(|kind| match kind {
            FactKind::Submitted { request, .. } => Some(request),
            _ => None,
        })
        .collect();
    let parents: Vec<_> = identities
        .iter()
        .map(|identity| match identity {
            RequestIdentity::ApplyHeaderTarget { parent_hash, .. } => *parent_hash,
            other => panic!("expected an apply, got {other:?}"),
        })
        .collect();
    assert_eq!(parents, [Some(anchor.hash), Some(chain[0].hash)]);
    assert_ne!(identities[0], identities[1]);
}

/// D12: a locator submitted after shutdown never reaches storage, and its
/// permit comes back as soon as the call is polled.
#[test]
fn a_locator_after_shutdown_returns_its_permit() {
    let (port, _) = chain(1);
    port.shut_down();
    let semaphore = Arc::new(Semaphore::new(1));
    let mut call = port.continuation_locator(permit(&semaphore));
    assert_eq!(semaphore.available_permits(), 0);
    assert!(poll(&mut call, Waker::noop()).is_pending());
    assert_eq!(semaphore.available_permits(), 1);
    assert!(port.pending().is_empty());
}

/// `count` headers on the anchor, admitted in batches no longer than the
/// transition cap through the engine port directly. Returns the port and
/// the headers' frontiers.
fn long_chain(count: u32) -> (Checked, Vec<Frontier>) {
    let fixture = HeaderFixture::regtest();
    let port = Checked::new(&fixture);
    let cap = u32::try_from(zakura_header_chain::MAX_HEADERS_PER_TRANSITION_V1)
        .expect("the cap fits u32");
    let (mut parent, mut frontiers, mut request_id) = (fixture.anchor(), Vec::new(), 1);
    while frontiers.len() < count as usize {
        // Widening a header count to usize is lossless on supported targets.
        let batch = fixture.extend(parent, (count - frontiers.len() as u32).min(cap), 0);
        let target = prepared(&port, parent, &batch, request_id);
        assert_eq!(
            ready(port.engine().apply_header_target(target)).expect("fixture headers apply"),
            ApplyHeaderTargetOutcome::Applied
        );
        for header in &batch {
            parent = Frontier::new(block::Height(parent.height.0 + 1), header.hash());
            frontiers.push(parent);
        }
        request_id += 1;
    }
    (port, frontiers)
}

/// A read of `count` headers after `after`.
fn page_after(after: Frontier, count: u32) -> ReadPath {
    ReadPath {
        after_hash: after.hash,
        max_header_count: count,
        want_tree_aux: false,
    }
}

/// B2: each operation's typed request and result identity, from the
/// locator's generation and anchor to a page's last header and a lease's
/// key, with the owner each request carries.
///
/// Its `PortError` read is input validation only: a page count of zero. A
/// read finding the engine incoherent needs a cursor that disagrees with
/// the graph, which no sequence of port calls produces, so nothing here
/// covers that branch.
#[test]
fn completions_carry_typed_identities() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();
    let snapshot = port.engine().snapshot();
    let semaphore = Arc::new(Semaphore::new(1));

    let (_, locator) = run(&port, port.continuation_locator(permit(&semaphore)));
    assert_eq!(locator.request, RequestIdentity::ContinuationLocator);
    assert_eq!(
        locator.result,
        ResultIdentity::Locator {
            tip: chain[2],
            hashes: chain[..=2]
                .iter()
                .rev()
                .chain([&anchor])
                .map(|entry| entry.hash)
                .collect(),
            header_generation: snapshot.header_generation,
            finalized: anchor,
        }
    );

    let (reply, acquire_completion) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 5, chain[2])),
    );
    let path = acquired(reply);
    let lease = LeaseKey {
        peer: peer(1),
        session_id: 5,
        lease_id: path.handle_id(),
    };
    assert_eq!(
        acquire_completion.request,
        RequestIdentity::AcquireHeaderPath {
            peer: peer(1),
            session_id: 5,
            scope: path.scope,
            target_tip_hash: chain[2].hash,
            locators: vec![anchor.hash],
        }
    );
    assert_eq!(
        acquire_completion.result,
        ResultIdentity::Acquired {
            lease,
            common_ancestor: anchor,
            target: chain[2],
        }
    );

    let (_, read) = run(
        &port,
        port.read_header_path(path.clone(), page_after(anchor, 2)),
    );
    assert_eq!(
        read.request,
        RequestIdentity::ReadHeaderPath {
            lease: Some(lease),
            scope: path.scope,
            after_hash: anchor.hash,
            max_header_count: 2,
        }
    );
    assert_eq!(
        read.result,
        ResultIdentity::Page {
            last: chain[1],
            count: 2,
            complete: false,
            links: vec![(chain[0].hash, anchor.hash), (chain[1].hash, chain[0].hash)],
        }
    );
    let mut continued = acquire(&port, peer(1), 5, chain[2]);
    continued.locator_hashes = vec![chain[1].hash];
    let (reply, _) = run(&port, port.acquire_header_path(continued));
    let rest = acquired(reply);
    let (_, read) = run(
        &port,
        port.read_header_path(rest.clone(), page_after(chain[1], 2)),
    );
    assert_eq!(
        read.result,
        ResultIdentity::Page {
            last: chain[2],
            count: 1,
            complete: true,
            links: vec![(chain[2].hash, chain[1].hash)],
        }
    );
    let (_, release) = run(&port, port.release_header_path(rest.clone()));
    assert_eq!(release.result, ResultIdentity::Released);
    let (_, stale) = run(
        &port,
        port.read_header_path(rest.clone(), page_after(chain[2], 1)),
    );
    assert_eq!(stale.result, ResultIdentity::PageUnavailable);
    // A zero page count fails input validation before the registry.
    let (_, bad) = run(&port, port.read_header_path(rest, page_after(chain[2], 0)));
    assert_eq!(bad.result, ResultIdentity::PortError);

    let (_, selected) = run(&port, port.selected_chain_contains(chain[1].hash));
    assert_eq!(selected.result, ResultIdentity::Selected(chain[1]));
    let (_, unknown) = run(&port, port.selected_chain_contains(block::Hash([0xee; 32])));
    assert_eq!(unknown.result, ResultIdentity::NotRetained);

    let next = HeaderFixture::regtest().extend(chain[2], 1, 0);
    let request =
        HeaderFixture::regtest().target_request(&port.engine().snapshot(), chain[2], &next, 9);
    let owner = request.owner;
    let (target, prepare) = run(&port, port.prepare_header_target(request));
    assert_eq!(
        prepare.request,
        RequestIdentity::PrepareHeaderTarget {
            owner,
            source: SourceId::from_digest([7; 32]),
            common_ancestor: chain[2],
            target: Frontier::new(block::Height(4), next[0].hash()),
            headers: 1,
            work: HeaderFixture::regtest()
                .genesis_header()
                .difficulty_threshold
                .to_work()
                .map(Into::into),
            first: Some(Frontier::new(block::Height(4), next[0].hash())),
            hashes: vec![next[0].hash()],
        }
    );
    assert_eq!(prepare.result, ResultIdentity::Prepared);
    let (_, apply) = run(
        &port,
        port.apply_header_target(target.expect("fixture headers prepare")),
    );
    assert_eq!(apply.result, ResultIdentity::Applied);

    let body_owner = zakura_header_chain::BodyWorkAuthority {
        header: path.scope,
        verified_generation: zakura_header_chain::VerifiedGeneration::new(3),
        body_work_epoch: zakura_header_chain::BodyWorkEpoch::default(),
    }
    .bind(8, std::num::NonZeroU64::new(9).expect("nine is nonzero"));
    let (_, vct) = run(&port, port.vct_repair_context(body_owner, block::Height(2)));
    assert_eq!(
        vct.request,
        RequestIdentity::VctRepairContext {
            owner: body_owner,
            height: block::Height(2),
        }
    );
    assert_eq!(vct.result, ResultIdentity::VctStale);

    let mut faulted = port.selected_chain_contains(chain[0].hash);
    submit(&mut faulted);
    let id = port.pending()[0].id;
    let fault = port
        .complete(id, UNAVAILABLE)
        .expect("unavailable is legal");
    assert_eq!(fault.result, ResultIdentity::Fault(Fault::Unavailable));
    let mut foreign = port.read_header_path(foreign_path(&port, chain[1]), first_page());
    submit(&mut foreign);
    let id = port.pending()[0].id;
    let rejected = port
        .complete(id, Outcome::Rejected)
        .expect("a foreign handle is rejected");
    assert_eq!(rejected.result, ResultIdentity::Rejected);
}

/// A prepare's identity sums each header's work from its own target: two
/// headers at weight 2 then one unweighted header, as a weighted fork that
/// grew, log both weights' work. A header whose target has no work leaves
/// the sum unknown.
#[test]
fn a_prepares_work_is_summed_from_its_targets() {
    let (port, chain) = chain(1);
    let fixture = HeaderFixture::regtest().with_weight(1, 2);
    let prepare = |headers: &[Arc<block::Header>], request_id| {
        let request =
            fixture.target_request(&port.engine().snapshot(), chain[0], headers, request_id);
        run(&port, port.prepare_header_target(request)).1.request
    };
    let mut headers = fixture.extend(chain[0], 2, 1);
    let fork_tip = Frontier::new(block::Height(3), headers[1].hash());
    headers.extend(fixture.extend(fork_tip, 1, 0));
    let RequestIdentity::PrepareHeaderTarget { work, first, .. } = prepare(&headers, 2) else {
        panic!("a prepare has a prepare identity");
    };
    let work_of = |branch| {
        fixture
            .target(branch)
            .to_work()
            .expect("fixture targets have work")
            .as_u256()
    };
    assert_ne!(work_of(1), work_of(0));
    assert_eq!(
        work.map(|work| work.as_u256()),
        Some(work_of(1) * 2 + work_of(0))
    );
    assert_eq!(
        first,
        Some(Frontier::new(block::Height(2), headers[0].hash()))
    );

    let mut workless = *fixture.extend(chain[0], 1, 2)[0];
    workless.difficulty_threshold = zakura_chain::work::difficulty::INVALID_COMPACT_DIFFICULTY;
    let RequestIdentity::PrepareHeaderTarget { work, .. } = prepare(&[Arc::new(workless)], 3)
    else {
        panic!("a prepare has a prepare identity");
    };
    assert_eq!(work, None);
}

/// B2: a `CapacityBusy` refusal names the signal it handed out, read from
/// the registry: the peer's own lease, the ordinary class for a path
/// beyond the reserve slot, and the reserve class when every slot is taken.
#[test]
fn refusals_name_the_signal_they_hand_out() {
    let (port, chain) = long_chain(4_001);
    let short = |n| {
        let mut request = acquire(&port, peer(n), 1, chain[1]);
        request.locator_hashes = vec![chain[0].hash];
        request
    };
    for n in 1..u8::try_from(MAX_RETAINED_PATH_LEASES).expect("16 fits u8") {
        acquired(run(&port, port.acquire_header_path(short(n))).0);
    }
    let (_, again) = run(&port, port.acquire_header_path(short(1)));
    assert_eq!(
        again.result,
        ResultIdentity::CapacityBusy(SignalClass::Peer)
    );
    let (_, beyond) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(100), 1, chain[4_000])),
    );
    assert_eq!(
        beyond.result,
        ResultIdentity::CapacityBusy(SignalClass::General)
    );
    acquired(
        run(
            &port,
            port.acquire_header_path(acquire(&port, peer(101), 1, chain[3_999])),
        )
        .0,
    );
    let (_, full) = run(&port, port.acquire_header_path(short(102)));
    assert_eq!(
        full.result,
        ResultIdentity::CapacityBusy(SignalClass::Fallback)
    );
}

/// Every fact published since the last drain, grouped by transaction.
/// Checks that sequence numbers are gapless, that each transaction's facts
/// are consecutive, and that each ends with exactly one head.
fn transactions(port: &Checked) -> Vec<Vec<FactKind>> {
    let mut groups: Vec<(u64, Vec<FactKind>)> = Vec::new();
    let mut last_seq = None;
    for fact in port.take_facts() {
        if let Some(last) = last_seq {
            assert_eq!(fact.seq, last + 1, "sequence numbers are gapless");
        }
        last_seq = Some(fact.seq);
        match groups.last_mut() {
            Some((txn, kinds)) if *txn == fact.txn => kinds.push(fact.kind),
            _ => {
                assert!(
                    groups.iter().all(|(txn, _)| *txn < fact.txn),
                    "a transaction's facts are consecutive"
                );
                groups.push((fact.txn, vec![fact.kind]));
            }
        }
    }
    groups
        .into_iter()
        .map(|(_, kinds)| {
            let (head, rest) = kinds.split_last().expect("a transaction has a head");
            assert!(head.is_head() && rest.iter().all(|kind| !kind.is_head()));
            kinds
        })
        .collect()
}

/// `txns` as slices, for slice patterns.
fn slices(txns: &[Vec<FactKind>]) -> Vec<&[FactKind]> {
    txns.iter().map(Vec::as_slice).collect()
}

/// The key of `path`'s lease, for `peer` in `session_id`.
fn key(peer: SourceId, session_id: u64, path: &RetainedHeaderPath) -> LeaseKey {
    LeaseKey {
        peer,
        session_id,
        lease_id: path.handle_id(),
    }
}

/// The lease fact `kind` records.
fn lease_fact(kind: &FactKind) -> &LeaseFact {
    match kind {
        FactKind::Lease(fact) => fact,
        other => panic!("expected a lease fact, got {other:?}"),
    }
}

/// D15: submissions, caller drops and reply takes are one-transaction
/// changes, and a locator's permit is taken at submission and dropped by
/// its completion's transaction.
#[test]
fn task_side_changes_are_single_transactions() {
    let (port, chain) = chain(1);
    let semaphore = Arc::new(Semaphore::new(1));
    let mut locator = port.continuation_locator(permit(&semaphore));
    submit(&mut locator);
    drop(locator);
    port.complete(OpId(1), ENGINE)
        .expect("the locator completes");
    assert!(matches!(
        slices(&transactions(&port)).as_slice(),
        [
            [
                FactKind::PermitTaken { id: OpId(1) },
                FactKind::Submitted { id: OpId(1), .. },
            ],
            [FactKind::CallerDropped { id: OpId(1) }],
            [
                FactKind::PermitDropped { id: OpId(1) },
                FactKind::Completed(_)
            ],
        ]
    ));

    let (_, _) = run(&port, port.selected_chain_contains(chain[0].hash));
    assert!(matches!(
        slices(&transactions(&port)).as_slice(),
        [
            [FactKind::Submitted { id: OpId(2), .. }],
            [FactKind::Completed(_)],
            [FactKind::ReplyTaken { id: OpId(2) }],
        ]
    ));
}

/// B5 and the plan's acquire, read and release tables: each path publishes
/// exactly its lease facts, in the registry's order, before its
/// completion.
#[test]
fn acquire_read_and_release_paths_publish_their_lease_facts() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();

    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    let first = acquired(reply);
    let l1 = key(peer(1), 1, &first);
    let txns = transactions(&port);
    assert_eq!(
        *lease_fact(&txns[1][0]),
        LeaseFact::Leased {
            lease: l1,
            scope: first.scope,
            target: chain[2],
            common_ancestor: anchor,
            position: PathPosition::Retained { next: 0 },
            capacity: CapacityClass::General,
            continued_from: None,
        }
    );
    assert!(matches!(txns[1][1], FactKind::Completed(_)));

    complete(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    complete(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    let txns = transactions(&port);
    assert_eq!(
        *lease_fact(&txns[1][0]),
        LeaseFact::WaiterSet(Waiter::Peer(l1))
    );
    assert_eq!(txns[1].len(), 2, "the first refusal sets the waiter");
    assert_eq!(txns[4].len(), 1, "a repeat refusal finds it set");

    complete(&port, port.release_header_path(first.clone()));
    complete(&port, port.release_header_path(first));
    let txns = transactions(&port);
    assert_eq!(
        txns[1][..3]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: l1,
                release: Release::LeaseReleased,
            },
            LeaseFact::WaiterFired(Waiter::Peer(l1)),
            LeaseFact::RetentionEnded {
                lease: l1,
                why: RetentionEnd::WithCapability,
            },
        ]
    );
    assert_eq!(txns[4].len(), 1, "a stale release ends nothing");

    // A partial page caches the path for continuation.
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(2), 1, chain[2])),
    );
    let second = acquired(reply);
    let l2 = key(peer(2), 1, &second);
    complete(&port, port.read_header_path(second, page_after(anchor, 1)));
    let txns = transactions(&port);
    assert_eq!(
        txns[4][..2]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: l2,
                release: Release::LeaseConsumedByRead,
            },
            LeaseFact::RetentionCached {
                lease: l2,
                last_frontier: chain[0],
                position: PathPosition::Retained { next: 1 },
            },
        ]
    );

    // A scope that names another target is refused before the cache.
    let mut wrong_scope = acquire(&port, peer(2), 1, chain[2]);
    wrong_scope.scope = acquire(&port, peer(2), 1, chain[1]).scope;
    let (_, busy) = run(&port, port.acquire_header_path(wrong_scope));
    assert_eq!(busy.result, ResultIdentity::Busy);
    assert_eq!(transactions(&port)[1].len(), 1);
    assert_eq!(port.engine().continued_peers(), [peer(2)]);

    // A matching acquire continues from the cached path.
    let mut continued = acquire(&port, peer(2), 1, chain[2]);
    continued.locator_hashes = vec![chain[0].hash];
    let (reply, _) = run(&port, port.acquire_header_path(continued));
    let third = acquired(reply);
    let l3 = key(peer(2), 1, &third);
    let txns = transactions(&port);
    assert_eq!(
        txns[1][..2]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::RetentionEnded {
                lease: l2,
                why: RetentionEnd::Continued { into: l3.lease_id },
            },
            LeaseFact::Leased {
                lease: l3,
                scope: third.scope,
                target: chain[2],
                common_ancestor: chain[0],
                position: PathPosition::Retained { next: 1 },
                capacity: CapacityClass::General,
                continued_from: Some(l2.lease_id),
            },
        ]
    );

    // A read with the wrong start leaves the live lease alone.
    let (_, unavailable) = run(
        &port,
        port.read_header_path(third.clone(), page_after(anchor, 1)),
    );
    assert_eq!(unavailable.result, ResultIdentity::PageUnavailable);
    assert_eq!(transactions(&port)[1].len(), 1);
    assert_eq!(port.engine().live_leases(), 1);

    // The final page ends retention with the capability.
    complete(&port, port.read_header_path(third, page_after(chain[0], 2)));
    let txns = transactions(&port);
    assert_eq!(
        *lease_fact(&txns[1][1]),
        LeaseFact::RetentionEnded {
            lease: l3,
            why: RetentionEnd::WithCapability,
        }
    );

    // An acquire that can't continue from a cached path walks and leaves
    // it, since the peer's other subscription may continue from it.
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(3), 1, chain[2])),
    );
    let fourth = acquired(reply);
    complete(&port, port.read_header_path(fourth, page_after(anchor, 1)));
    transactions(&port);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(3), 2, chain[2])),
    );
    let fifth = acquired(reply);
    let txns = transactions(&port);
    assert!(matches!(
        lease_fact(&txns[1][0]),
        LeaseFact::Leased { lease, continued_from: None, .. }
            if *lease == key(peer(3), 2, &fifth)
    ));
    assert_eq!(port.engine().continued_peers(), [peer(3)]);
}

/// A reserve-class acquire that matches a cached path longer than a page
/// discards it, and its own walk needs an ordinary slot.
#[test]
fn a_reserve_acquire_discards_a_cached_path_beyond_the_reserve() {
    let (port, chain) = long_chain(4_002);
    let anchor = HeaderFixture::regtest().anchor();
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(100), 1, chain[4_001])),
    );
    let first = acquired(reply);
    let cached = key(peer(100), 1, &first);
    complete(&port, port.read_header_path(first, page_after(anchor, 1)));
    let _ordinary: Vec<_> = (1..u8::try_from(MAX_RETAINED_PATH_LEASES).expect("16 fits u8"))
        .map(|n| {
            let mut request = acquire(&port, peer(n), 1, chain[1]);
            request.locator_hashes = vec![chain[0].hash];
            acquired(run(&port, port.acquire_header_path(request)).0)
        })
        .collect();
    transactions(&port);
    let mut continued = acquire(&port, peer(100), 1, chain[4_001]);
    continued.locator_hashes = vec![chain[0].hash];
    complete(&port, port.acquire_header_path(continued));
    let txns = transactions(&port);
    assert_eq!(
        txns[1][..2]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::RetentionEnded {
                lease: cached,
                why: RetentionEnd::Discarded,
            },
            LeaseFact::WaiterSet(Waiter::General),
        ]
    );
}

/// The idle sweep's facts come first in the sweeping acquire's
/// transaction, and an acquire whose caller is gone abandons its new lease
/// in its own completion's transaction.
#[tokio::test(start_paused = true)]
async fn sweeps_and_abandonment_belong_to_their_completion() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let l1 = key(peer(1), 1, &acquired(reply));
    tokio::time::advance(Duration::from_secs(30)).await;
    transactions(&port);
    complete(
        &port,
        port.acquire_header_path(acquire(&port, peer(2), 1, chain[0])),
    );
    let txns = transactions(&port);
    assert_eq!(
        txns[1][..2]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: l1,
                release: Release::LeaseIdleExpired,
            },
            LeaseFact::RetentionEnded {
                lease: l1,
                why: RetentionEnd::WithCapability,
            },
        ]
    );
    assert!(matches!(lease_fact(&txns[1][2]), LeaseFact::Leased { .. }));

    let mut gone = port.acquire_header_path(acquire(&port, peer(3), 1, chain[0]));
    submit(&mut gone);
    drop(gone);
    let id = port.pending()[0].id;
    port.complete(id, ENGINE).expect("the acquire completes");
    let txns = transactions(&port);
    let completion = txns.last().expect("the completion's transaction");
    assert!(matches!(
        completion.as_slice(),
        [
            FactKind::Lease(LeaseFact::Leased { .. }),
            FactKind::Lease(LeaseFact::CapabilityEnded {
                release: Release::LeaseAbandonedAcquire,
                ..
            }),
            FactKind::Lease(LeaseFact::RetentionEnded {
                why: RetentionEnd::WithCapability,
                ..
            }),
            FactKind::Completed(done),
        ] if !done.delivered
    ));
}

/// A peer's third partial page evicts its own lowest lease ID first, then
/// caches the new path.
#[test]
fn a_peer_keeps_two_continuations() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();
    let mut keys = Vec::new();
    for n in 1..=3 {
        let (reply, _) = run(
            &port,
            port.acquire_header_path(acquire(&port, peer(n), 1, chain[2])),
        );
        let path = acquired(reply);
        keys.push(key(peer(n), 1, &path));
        complete(&port, port.read_header_path(path, page_after(anchor, 1)));
    }
    for _ in 0..MAX_PEER_CONTINUATIONS {
        let (reply, _) = run(
            &port,
            port.acquire_header_path(acquire(&port, peer(2), 1, chain[2])),
        );
        let path = acquired(reply);
        keys.push(key(peer(2), 1, &path));
        complete(&port, port.read_header_path(path, page_after(anchor, 1)));
    }
    let txns = transactions(&port);
    let last_read = &txns[txns.len() - 2];
    let newest = *keys.last().expect("five leases");
    assert_eq!(
        last_read[..3]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: newest,
                release: Release::LeaseConsumedByRead,
            },
            LeaseFact::RetentionEnded {
                lease: keys[1],
                why: RetentionEnd::Evicted,
            },
            LeaseFact::RetentionCached {
                lease: newest,
                last_frontier: chain[0],
                position: PathPosition::Retained { next: 1 },
            },
        ]
    );
    assert_eq!(
        port.engine().continued_peers(),
        [peer(1), peer(2), peer(2), peer(3)]
    );
}

/// A partial page into a full continuation cache evicts the lowest lease
/// ID first, then caches the new path.
#[test]
fn a_full_continuation_cache_evicts_before_caching() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();
    let mut keys = Vec::new();
    for n in 1..=u8::try_from(MAX_RETAINED_PATH_LEASES + 1).expect("17 fits u8") {
        let (reply, _) = run(
            &port,
            port.acquire_header_path(acquire(&port, peer(n), 1, chain[2])),
        );
        let path = acquired(reply);
        keys.push(key(peer(n), 1, &path));
        complete(&port, port.read_header_path(path, page_after(anchor, 1)));
    }
    let txns = transactions(&port);
    let last_read = &txns[txns.len() - 2];
    let newest = *keys.last().expect("17 leases");
    assert_eq!(
        last_read[..3]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: newest,
                release: Release::LeaseConsumedByRead,
            },
            LeaseFact::RetentionEnded {
                lease: keys[0],
                why: RetentionEnd::Evicted,
            },
            LeaseFact::RetentionCached {
                lease: newest,
                last_frontier: chain[0],
                position: PathPosition::Retained { next: 1 },
            },
        ]
    );
}

/// The class waiters: a path beyond the reserve slot sets the ordinary
/// signal, a full registry sets the reserve one, and freeing a slot fires
/// the class that now has room.
#[test]
fn class_waiters_are_set_and_fired_as_facts() {
    let (port, chain) = long_chain(4_001);
    let short = |n| {
        let mut request = acquire(&port, peer(n), 1, chain[1]);
        request.locator_hashes = vec![chain[0].hash];
        request
    };
    let ordinary: Vec<_> = (1..u8::try_from(MAX_RETAINED_PATH_LEASES).expect("16 fits u8"))
        .map(|n| acquired(run(&port, port.acquire_header_path(short(n))).0))
        .collect();
    transactions(&port);
    complete(
        &port,
        port.acquire_header_path(acquire(&port, peer(100), 1, chain[4_000])),
    );
    let reserve = acquired(
        run(
            &port,
            port.acquire_header_path(acquire(&port, peer(101), 1, chain[3_999])),
        )
        .0,
    );
    complete(&port, port.acquire_header_path(short(102)));
    let txns = transactions(&port);
    assert_eq!(
        *lease_fact(&txns[1][0]),
        LeaseFact::WaiterSet(Waiter::General)
    );
    assert_eq!(
        *lease_fact(&txns[7][0]),
        LeaseFact::WaiterSet(Waiter::Fallback)
    );

    complete(&port, port.release_header_path(reserve));
    let txns = transactions(&port);
    assert!(matches!(
        txns[1].as_slice(),
        [
            FactKind::Lease(LeaseFact::CapabilityEnded { .. }),
            FactKind::Lease(LeaseFact::WaiterFired(Waiter::Fallback)),
            FactKind::Lease(LeaseFact::RetentionEnded { .. }),
            FactKind::Completed(_),
        ]
    ));
    complete(&port, port.release_header_path(ordinary[0].clone()));
    let txns = transactions(&port);
    assert!(matches!(
        txns[1].as_slice(),
        [
            FactKind::Lease(LeaseFact::CapabilityEnded { .. }),
            FactKind::Lease(LeaseFact::WaiterFired(Waiter::General)),
            FactKind::Lease(LeaseFact::RetentionEnded { .. }),
            FactKind::Completed(_),
        ]
    ));
}

/// Shutdown drops permits first, then ends each live lease with its
/// retention, then clears the continuation cache.
#[test]
fn shutdown_publishes_permits_leases_then_continuations() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();
    let semaphore = Arc::new(Semaphore::new(1));
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    let cached = acquired(reply);
    let cached_key = key(peer(1), 1, &cached);
    complete(&port, port.read_header_path(cached, page_after(anchor, 1)));
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(2), 1, chain[2])),
    );
    let live = key(peer(2), 1, &acquired(reply));
    let mut locator = port.continuation_locator(permit(&semaphore));
    submit(&mut locator);
    let locator_id = port.pending()[0].id;
    transactions(&port);

    port.shut_down();
    let txns = transactions(&port);
    assert_eq!(txns.len(), 1);
    assert_eq!(txns[0][0], FactKind::PermitDropped { id: locator_id });
    assert_eq!(
        txns[0][1..4]
            .iter()
            .map(lease_fact)
            .cloned()
            .collect::<Vec<_>>(),
        [
            LeaseFact::CapabilityEnded {
                lease: live,
                release: Release::Shutdown,
            },
            LeaseFact::RetentionEnded {
                lease: live,
                why: RetentionEnd::WithCapability,
            },
            LeaseFact::RetentionEnded {
                lease: cached_key,
                why: RetentionEnd::ShutdownCleared,
            },
        ]
    );
    assert!(matches!(txns[0][4], FactKind::ShutDown { .. }));
    drop(locator);
}

/// A dropped unread `Acquired` reply whose lease has a waiter records the
/// end, the fired waiter and the retention end before `ReplyDropped`.
#[test]
fn an_abandoned_reply_with_a_waiter_fires_it_in_its_transaction() {
    let (port, chain) = chain(1);
    let mut unread = port.acquire_header_path(acquire(&port, peer(1), 1, chain[0]));
    submit(&mut unread);
    port.complete(OpId(1), ENGINE)
        .expect("the acquire completes");
    let (_, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 2, chain[0])),
    );
    transactions(&port);
    drop(unread);
    assert!(matches!(
        slices(&transactions(&port)).as_slice(),
        [[
            FactKind::Lease(LeaseFact::CapabilityEnded {
                release: Release::LeaseAbandonedAcquire,
                ..
            }),
            FactKind::Lease(LeaseFact::WaiterFired(Waiter::Peer(_))),
            FactKind::Lease(LeaseFact::RetentionEnded {
                why: RetentionEnd::WithCapability,
                ..
            }),
            FactKind::ReplyDropped { id: OpId(1) },
        ]]
    ));
}

/// B3 and B6: the snapshot reads each container. Here that's a pending
/// locator holding its permit, an unread refusal, a pending read whose
/// caller left, a live lease with a waiter, a cached continuation, and the
/// counters. A stored reply keeps the identity captured when it was made,
/// even after the registry changes (C4).
#[test]
fn owner_state_reads_every_container() {
    let (port, chain) = chain(3);
    let anchor = HeaderFixture::regtest().anchor();
    let semaphore = Arc::new(Semaphore::new(1));
    let (reply, leased) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    let live = acquired(reply);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(2), 1, chain[2])),
    );
    let cached = acquired(reply);
    complete(
        &port,
        port.read_header_path(cached.clone(), page_after(anchor, 1)),
    );
    let mut refused = port.acquire_header_path(acquire(&port, peer(1), 1, chain[2]));
    submit(&mut refused);
    let refused_id = port.pending()[0].id;
    port.complete(refused_id, ENGINE)
        .expect("the refusal completes");
    let mut locator = port.continuation_locator(permit(&semaphore));
    submit(&mut locator);
    let mut left = port.selected_chain_contains(chain[0].hash);
    submit(&mut left);
    drop(left);
    let last_seq = port.take_facts().last().expect("facts were published").seq;

    let state = port.owner_state();
    assert_eq!(state.through_seq, last_seq);
    let (locator_id, left_id) = (OpId(refused_id.0 + 1), OpId(refused_id.0 + 2));
    assert_eq!(
        state
            .operations
            .iter()
            .map(|op| (op.id, op.stage.clone()))
            .collect::<Vec<_>>(),
        [
            (
                refused_id,
                OperationStage::Replied {
                    result: ResultIdentity::CapacityBusy(SignalClass::Peer),
                }
            ),
            (
                locator_id,
                OperationStage::Pending {
                    caller_waiting: true
                }
            ),
            (
                left_id,
                OperationStage::Pending {
                    caller_waiting: false
                }
            ),
        ]
    );
    assert_eq!(state.permits, [locator_id]);
    assert_eq!(
        state.leases,
        [LeaseState {
            lease: key(peer(1), 1, &live),
            scope: live.scope,
            target: chain[2],
            last_frontier: anchor,
            position: PathPosition::Retained { next: 0 },
            capacity: CapacityClass::General,
            waiter: true,
            leased_txn: Some(leased.txn),
        }]
    );
    assert_eq!(
        state.continuations,
        [ContinuationState {
            lease: key(peer(2), 1, &cached),
            scope: cached.scope,
            target: chain[2],
            last_frontier: chain[0],
            position: PathPosition::Retained { next: 1 },
            retained: 3,
        }]
    );
    assert_eq!(state.class_waiters, ClassWaiters::default());
    assert_eq!((state.last_lease_id, state.continuation_hits), (2, 0));

    complete(&port, port.release_header_path(live));
    let state = port.owner_state();
    assert!(state.leases.is_empty());
    assert_eq!(
        state.operations[0].stage,
        OperationStage::Replied {
            result: ResultIdentity::CapacityBusy(SignalClass::Peer),
        },
        "the stored refusal keeps the signal it handed out"
    );
    drop((refused, locator));
}

/// C4: an unread locator reply keeps the generation it was read at, after
/// an apply moves the engine on.
#[test]
fn a_stored_locator_reply_keeps_its_generation() {
    let (port, chain) = chain(1);
    let semaphore = Arc::new(Semaphore::new(1));
    let before = port.engine().snapshot().header_generation;
    let mut locator = port.continuation_locator(permit(&semaphore));
    submit(&mut locator);
    port.complete(OpId(1), ENGINE)
        .expect("the locator completes");
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    complete(
        &port,
        port.apply_header_target(prepared(&port, chain[0], &next, 2)),
    );
    assert_ne!(port.engine().snapshot().header_generation, before);
    let state = port.owner_state();
    assert!(matches!(
        &state.operations[0].stage,
        OperationStage::Replied {
            result: ResultIdentity::Locator { header_generation, .. },
        } if *header_generation == before
    ));
    drop(locator);
}

/// B-acc1: a replaced lease leaves exactly the replacement in the
/// snapshot, with its own session and lease ID.
#[test]
fn a_replacement_lease_keeps_its_exact_identity() {
    let (port, chain) = chain(1);
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[0])),
    );
    let old = acquired(reply);
    complete(&port, port.release_header_path(old.clone()));
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 2, chain[0])),
    );
    let new = acquired(reply);
    let leases: Vec<_> = port
        .owner_state()
        .leases
        .into_iter()
        .map(|lease| lease.lease)
        .collect();
    assert_eq!(leases, [key(peer(1), 2, &new)]);
    assert_ne!(old.handle_id(), new.handle_id());
}

/// B-acc2: an old session's unread `Acquired` reply, dropped after its
/// lease expired and the peer's new session took a lease, ends nothing:
/// its transaction is the bare `ReplyDropped`, and the snapshot keeps the
/// replacement lease.
#[tokio::test(start_paused = true)]
async fn a_stale_abandoned_acquire_leaves_the_replacement_lease() {
    let (port, chain) = chain(1);
    let mut old = port.acquire_header_path(acquire(&port, peer(1), 1, chain[0]));
    submit(&mut old);
    port.complete(OpId(1), ENGINE)
        .expect("the old acquire completes");
    tokio::time::advance(Duration::from_secs(30)).await;
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 2, chain[0])),
    );
    let replacement = key(peer(1), 2, &acquired(reply));
    transactions(&port);
    drop(old);
    assert!(matches!(
        slices(&transactions(&port)).as_slice(),
        [[FactKind::ReplyDropped { id: OpId(1) }]]
    ));
    let state = port.owner_state();
    assert!(state.operations.is_empty());
    assert_eq!(
        state
            .leases
            .iter()
            .map(|lease| lease.lease)
            .collect::<Vec<_>>(),
        [replacement]
    );
}

/// C2: a port binds to its run only while pristine. A committed setup
/// chain is fine, any operation or lease isn't, and a second bind is
/// refused. The simulator build has no run here, so it checks binding in
/// `tests/header_scheduled.rs`.
#[test]
fn only_a_pristine_port_binds() {
    let (port, headers) = chain(1);
    assert!(port.is_pristine(), "a committed chain isn't owner state");
    let (used, _) = chain(1);
    let mut call = used.selected_chain_contains(headers[0].hash);
    submit(&mut call);
    assert!(!used.is_pristine());
    let (leased, leased_headers) = chain(1);
    leased.uncheck();
    acquired(ready(leased.engine().acquire_header_path(acquire(
        &leased,
        peer(1),
        1,
        leased_headers[0],
    ))));
    assert!(!leased.is_pristine(), "a setup lease is owner state");

    #[cfg(not(zakura_sim))]
    {
        assert_eq!(port.bind_to_run(), Ok(()));
        assert_eq!(port.bind_to_run(), Err(BindError::AlreadyBound));
        assert_eq!(used.bind_to_run(), Err(BindError::NotPristine));
        assert_eq!(leased.bind_to_run(), Err(BindError::NotPristine));
    }
}

/// `last_seq` names the last fact published, whether or not it was taken,
/// and agrees with the owner state's watermark.
#[test]
fn last_seq_follows_publication() {
    let (port, chain) = chain(1);
    assert_eq!(port.last_seq(), 0);
    complete(&port, port.selected_chain_contains(chain[0].hash));
    let published = port.last_seq();
    assert_eq!(published, port.owner_state().through_seq);
    let facts = port.take_facts();
    assert_eq!(facts.last().map(|fact| fact.seq), Some(published));
    assert_eq!(port.last_seq(), published, "taking facts doesn't change it");
}

/// Submits `call`, drops it, and completes it with `outcome`, so the reply
/// goes to nobody. Returns the completion.
fn complete_abandoned<F: Future + Unpin>(
    port: &ControlledPort,
    mut call: F,
    outcome: Outcome,
) -> Completion {
    submit(&mut call);
    drop(call);
    let id = port.pending().last().expect("the call is pending").id;
    port.complete(id, outcome).expect("the outcome is legal")
}

/// Every completion whose caller is gone removes its slot, whatever the
/// operation returned, not only an abandoned `Acquired`: a membership, a
/// locator, a prepare, a refusal, a page and a release, and a fault and a
/// rejection.
#[test]
fn an_undelivered_completion_leaves_no_operation() {
    let (port, chain) = chain(3);
    let semaphore = Arc::new(Semaphore::new(1));
    let (reply, _) = run(
        &port,
        port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
    );
    let held = acquired(reply);
    let next = HeaderFixture::regtest().extend(chain[2], 1, 0);
    let request =
        HeaderFixture::regtest().target_request(&port.engine().snapshot(), chain[2], &next, 9);
    let anchor = HeaderFixture::regtest().anchor();

    let completions = [
        complete_abandoned(&port, port.selected_chain_contains(chain[0].hash), ENGINE),
        complete_abandoned(&port, port.continuation_locator(permit(&semaphore)), ENGINE),
        complete_abandoned(&port, port.prepare_header_target(request), ENGINE),
        complete_abandoned(
            &port,
            port.acquire_header_path(acquire(&port, peer(1), 1, chain[2])),
            ENGINE,
        ),
        complete_abandoned(
            &port,
            port.read_header_path(held.clone(), page_after(anchor, 1)),
            ENGINE,
        ),
        complete_abandoned(&port, port.release_header_path(held), ENGINE),
        complete_abandoned(
            &port,
            port.selected_chain_contains(chain[0].hash),
            UNAVAILABLE,
        ),
        complete_abandoned(
            &port,
            port.release_header_path(foreign_path(&port, chain[2])),
            Outcome::Rejected,
        ),
    ];
    for completion in &completions {
        assert!(!completion.delivered);
        assert!(
            !matches!(completion.result, ResultIdentity::Acquired { .. }),
            "{:?} isn't an abandoned lease",
            completion.op
        );
    }
    assert!(port.owner_state().operations.is_empty());
    assert!(port.pending().is_empty());
}

/// D14: the snapshot reads each caller's presence from a token its call
/// owns. A pending call is alive until dropped. A replied call is alive
/// while it waits, although the port gave up its waker at the completion.
#[test]
fn caller_presence_is_read_from_the_call() {
    let (port, chain) = chain(1);
    let presence = |port: &ControlledPort| {
        port.owner_state()
            .operations
            .into_iter()
            .map(|op| (op.id, op.caller))
            .collect::<Vec<_>>()
    };
    let mut pending = port.selected_chain_contains(chain[0].hash);
    let mut replied = port.selected_chain_contains(chain[0].hash);
    submit(&mut pending);
    submit(&mut replied);
    assert_eq!(
        presence(&port),
        [
            (OpId(1), CallerPresence::Alive),
            (OpId(2), CallerPresence::Alive)
        ]
    );
    port.complete(OpId(2), ENGINE)
        .expect("membership completes");
    drop(pending);
    assert_eq!(
        presence(&port),
        [
            (OpId(1), CallerPresence::Gone),
            (OpId(2), CallerPresence::Alive)
        ]
    );
    ready(replied).expect("membership reads");
    assert_eq!(presence(&port), [(OpId(1), CallerPresence::Gone)]);
}

/// Two applies of the same headers with the same owner, supplier and
/// auxiliary deliveries, sealed for different targets, have different
/// request digests: one may commit while the other is stale.
#[test]
fn apply_digests_cover_the_target() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let targets: Vec<_> = [None, Some(block::Hash([0xee; 32]))]
        .into_iter()
        .map(|target_hash| {
            let mut request = HeaderFixture::regtest().target_request(
                &port.engine().snapshot(),
                chain[0],
                &next,
                2,
            );
            if let Some(hash) = target_hash {
                request.target.hash = hash;
            }
            ready(port.engine().prepare_header_target(request)).expect("fixture headers prepare")
        })
        .collect();
    assert_eq!(targets[0].owner(), targets[1].owner());
    assert_ne!(targets[0].target_tip_hash(), targets[1].target_tip_hash());
    let mut applies: Vec<_> = targets
        .into_iter()
        .map(|target| port.apply_header_target(target))
        .collect();
    for apply in &mut applies {
        submit(apply);
    }
    let digests: Vec<_> = kinds(&port)
        .into_iter()
        .filter_map(|kind| match kind {
            FactKind::Submitted { request_digest, .. } => Some(request_digest),
            _ => None,
        })
        .collect();
    assert_eq!(digests.len(), 2);
    assert_ne!(digests[0], digests[1]);
}

/// A caller that polls again with a different waker, as a task does when a
/// `select!` moves the call, gets the completion's wake on the new waker.
/// The old one is never woken.
#[test]
fn a_completion_wakes_the_latest_waker() {
    let (port, chain) = chain(1);
    let mut call = port.selected_chain_contains(chain[0].hash);
    let (first, second) = (Arc::new(Wakes::default()), Arc::new(Wakes::default()));
    assert!(poll(&mut call, &Waker::from(first.clone())).is_pending());
    assert!(poll(&mut call, &Waker::from(second.clone())).is_pending());
    port.complete(OpId(1), ENGINE)
        .expect("membership completes");
    assert_eq!((first.count(), second.count()), (0, 1));
}

/// A completion with nobody waiting drops its reply rather than keeping
/// it in the port. A prepared target holds its headers, so once the
/// prepare completes for a caller that's gone, the test's copy is the only
/// one left.
#[test]
fn a_reply_nobody_waits_for_is_dropped() {
    let (port, chain) = chain(1);
    let next = HeaderFixture::regtest().extend(chain[0], 1, 0);
    let request =
        HeaderFixture::regtest().target_request(&port.engine().snapshot(), chain[0], &next, 2);
    let mut prepare = port.prepare_header_target(request);
    submit(&mut prepare);
    drop(prepare);
    assert!(
        Arc::strong_count(&next[0]) > 1,
        "the pending request holds it"
    );
    let completion = port.complete(OpId(1), ENGINE).expect("prepare completes");
    assert!(!completion.delivered);
    assert_eq!(Arc::strong_count(&next[0]), 1, "the reply was dropped");
}

//! Fixed test cases for batch worker tasks.

use std::{
    future::Ready,
    panic::AssertUnwindSafe,
    task::{Context, Poll},
    time::Duration,
};

use crate::primitives::{
    batch_control::{error, Batch, BatchControl, RequestWeight},
    retaining, spawn_fifo,
    tests::{wait_until_released, watched_hold},
};
use tokio::{sync::oneshot, time::timeout};
use tower::{Service, ServiceExt};

mod mock;

mod polling;

use polling::{ready, ready_err, Task};

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Sends on `tx` when it is dropped, including while a panic unwinds the worker task.
struct SendOnDrop(Option<oneshot::Sender<()>>);

impl Drop for SendOnDrop {
    fn drop(&mut self) {
        let _ = self
            .0
            .take()
            .expect("the sender is only taken by this drop impl")
            .send(());
    }
}

/// An inner service that panics when the batch worker checks its readiness.
struct PanicService;

impl Service<BatchControl<()>> for PanicService {
    type Response = ();
    type Error = BoxError;
    type Future = Ready<Result<(), BoxError>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        panic!("inner service panicked");
    }

    fn call(&mut self, _req: BatchControl<()>) -> Self::Future {
        unreachable!("the worker panics before it calls the inner service");
    }
}

#[tokio::test]
async fn wakes_pending_waiters_on_close() {
    let _init_guard = zakura_test::init();

    let (service, mut handle) = mock::pair::<_, ()>();

    let (mut service, worker) = Batch::pair(service, 1, 1, Duration::from_secs(1));
    let mut worker = Task::new(worker.run());

    // // keep the request in the worker
    handle.allow(0);
    let service1 = service.ready().await.unwrap();
    let poll = worker.poll();
    assert!(poll.is_pending());
    let mut response = Task::new(service1.call(()));

    let mut service1 = service.clone();
    let mut ready1 = Task::new(service1.ready());
    assert!(worker.poll().is_pending());
    assert!(ready1.poll().is_pending(), "no capacity");

    let mut service1 = service.clone();
    let mut ready2 = Task::new(service1.ready());
    assert!(worker.poll().is_pending());
    assert!(ready2.poll().is_pending(), "no capacity");

    // kill the worker task
    drop(worker);

    let err = ready_err(response.poll(), "worker close should fail the response");
    assert!(
        err.is::<error::Closed>(),
        "response should fail with a Closed, got: {err:?}",
    );

    assert!(
        ready1.is_woken(),
        "dropping worker should wake ready task 1",
    );
    let err = ready_err(ready1.poll(), "worker close should fail ready task 1");
    assert!(
        err.is::<error::ServiceError>(),
        "ready 1 should fail with a ServiceError {{ Closed }}, got: {err:?}",
    );

    assert!(
        ready2.is_woken(),
        "dropping worker should wake ready task 2",
    );
    let err = ready_err(ready2.poll(), "worker close should fail ready task 2");
    assert!(
        err.is::<error::ServiceError>(),
        "ready 2 should fail with a ServiceError {{ Closed }}, got: {err:?}",
    );
}

#[tokio::test]
async fn wakes_pending_waiters_on_failure() {
    let _init_guard = zakura_test::init();

    let (service, mut handle) = mock::pair::<_, ()>();

    let (mut service, worker) = Batch::pair(service, 1, 1, Duration::from_secs(1));
    let mut worker = Task::new(worker.run());

    // keep the request in the worker
    handle.allow(0);
    let service1 = service.ready().await.unwrap();
    assert!(worker.poll().is_pending());
    let mut response = Task::new(service1.call("hello"));

    let mut service1 = service.clone();
    let mut ready1 = Task::new(service1.ready());
    assert!(worker.poll().is_pending());
    assert!(ready1.poll().is_pending(), "no capacity");

    let mut service1 = service.clone();
    let mut ready2 = Task::new(service1.ready());
    assert!(worker.poll().is_pending());
    assert!(ready2.poll().is_pending(), "no capacity");

    // fail the inner service
    handle.send_error("foobar");
    // worker task terminates
    ready(worker.poll());

    let err = ready_err(response.poll(), "worker failure should fail the response");
    assert!(
        err.is::<error::ServiceError>(),
        "response should fail with a ServiceError, got: {err:?}"
    );

    assert!(
        ready1.is_woken(),
        "dropping worker should wake ready task 1"
    );
    let err = ready_err(ready1.poll(), "worker failure should fail ready task 1");
    assert!(
        err.is::<error::ServiceError>(),
        "ready 1 should fail with a ServiceError, got: {err:?}"
    );

    assert!(
        ready2.is_woken(),
        "dropping worker should wake ready task 2"
    );
    let err = ready_err(ready2.poll(), "worker failure should fail ready task 2");
    assert!(
        err.is::<error::ServiceError>(),
        "ready 2 should fail with a ServiceError, got: {err:?}"
    );
}

#[tokio::test]
async fn try_flush_skips_when_queue_saturated() {
    let _init_guard = zakura_test::init();

    let (service, mut handle) = mock::pair::<_, ()>();
    let (mut service, worker) = Batch::pair(service, 1, 1, Duration::from_secs(1000));
    let mut worker = Task::new(worker.run());

    handle.allow(2);
    service.ready().await.unwrap();
    let _response = service.call(());

    // The queued item holds the only permit, so a non-blocking flush is skipped.
    let mut flush_service = service.clone();
    assert!(matches!(flush_service.try_flush(), Ok(false)));

    // Once the worker drains the queue, the permit frees and try_flush queues.
    assert!(worker.poll().is_pending());
    assert!(matches!(flush_service.try_flush(), Ok(true)));
}

#[tokio::test]
async fn try_flush_completes_zero_weight_items() {
    use tokio::time::timeout;
    let _init_guard = zakura_test::init();

    #[derive(Debug)]
    struct ZeroWeight;
    impl RequestWeight for ZeroWeight {
        fn request_weight(&self) -> usize {
            0
        }
    }

    let (service, mut handle) = mock::pair::<BatchControl<ZeroWeight>, ()>();
    // High max weight and latency: only the explicit flush can flush this batch.
    let (mut service, worker) = Batch::pair(service, 100, 1, Duration::from_secs(1000));
    tokio::spawn(worker.run());

    handle.allow(2);
    service.ready().await.unwrap();
    let response = service.call(ZeroWeight);

    let mut flush_service = service.clone();
    assert!(
        flush_service.try_flush().expect("flush should not fail"),
        "flush should queue"
    );

    // The worker must forward the zero-weight item and then the flush command:
    // without the weight floor, the empty-batch guard skips this flush and the
    // item's response future never completes.
    let (request, send_item) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("item should reach the inner service")
        .expect("inner service should stay open");
    assert!(matches!(request, BatchControl::Item(ZeroWeight)));
    send_item.send_response(());

    let (request, send_flush) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("flush should reach the inner service")
        .expect("inner service should stay open");
    assert!(matches!(request, BatchControl::Flush));
    send_flush.send_response(());

    timeout(Duration::from_secs(5), response)
        .await
        .expect("item response should complete")
        .expect("zero-weight item should verify");
}

/// The batch worker exits when its inner service returns a recoverable error. Every later
/// readiness check must report that failure, rather than polling the completed
/// [`JoinHandle`](tokio::task::JoinHandle) again and panicking.
#[tokio::test]
async fn poll_ready_reports_worker_exit_every_time() {
    let _init_guard = zakura_test::init();

    let (inner_service, mut inner_handle) = mock::pair::<BatchControl<()>, ()>();
    let (mut service, worker) = Batch::pair(inner_service, 1, 1, Duration::from_secs(1));

    let (worker_exited_tx, worker_exited_rx) = oneshot::channel();
    let worker_handle = tokio::spawn(async move {
        let _signal_exit = SendOnDrop(Some(worker_exited_tx));
        worker.run().await;
    });
    service.register_worker(worker_handle);

    // Hold the item in the worker, so the worker is waiting on the inner service.
    inner_handle.allow(0);
    service.ready().await.expect("batch starts ready");
    let _response = service.call(());

    // A recoverable inner error permanently fails the worker, which then drains its queue
    // and returns. This is the `Poll::Ready(Ok(()))` case in `Batch::poll_ready()`.
    inner_handle.send_error("inner service error");
    worker_exited_rx.await.expect("worker task should exit");

    let Err(first_error) = service.ready().await else {
        panic!("readiness should fail once the worker has exited");
    };
    assert!(
        first_error.is::<error::ServiceError>(),
        "the first check should return the worker error, got: {first_error:?}",
    );

    // Before the fix, this check polled the completed `JoinHandle` again, and panicked.
    let Err(second_error) = service.ready().await else {
        panic!("readiness should keep failing once the worker has exited");
    };
    assert_eq!(
        first_error.to_string(),
        second_error.to_string(),
        "every check should return the same worker error",
    );

    // Clones share the worker handle, so they must not poll it again either.
    let mut cloned_service = service.clone();
    let Err(cloned_error) = cloned_service.ready().await else {
        panic!("clones should fail once the worker has exited");
    };
    assert_eq!(
        first_error.to_string(),
        cloned_error.to_string(),
        "clones should return the same worker error",
    );
}

/// A panicking worker propagates its panic to one readiness check. Every later check must
/// report the worker failure, rather than panicking on a poisoned worker handle mutex.
#[tokio::test]
async fn poll_ready_after_worker_panic_does_not_poison_the_handle_mutex() {
    let _init_guard = zakura_test::init();

    let (mut service, worker) = Batch::pair(PanicService, 1, 1, Duration::from_secs(1));

    let (worker_exited_tx, worker_exited_rx) = oneshot::channel();
    let worker_handle = tokio::spawn(async move {
        let _signal_exit = SendOnDrop(Some(worker_exited_tx));
        worker.run().await;
    });
    service.register_worker(worker_handle);

    service.ready().await.expect("batch starts ready");
    let _response = service.call(());
    worker_exited_rx.await.expect("worker task should panic");

    // The first check resumes the worker panic.
    let mut context_task = Task::new(());
    let panic_payload = std::panic::catch_unwind(AssertUnwindSafe(|| {
        context_task.enter(|cx, _| service.poll_ready(cx))
    }))
    .expect_err("the first check should resume the worker panic");
    assert_eq!(
        panic_payload.downcast_ref::<&str>().copied(),
        Some("inner service panicked"),
        "the first check should resume the inner service panic",
    );

    // Before the fix, the panic unwound through the locked worker handle mutex, so this
    // check panicked on the poisoned mutex instead of returning the worker error.
    let Err(error) = service.ready().await else {
        panic!("readiness should fail once the worker has panicked");
    };
    assert!(
        error.is::<error::ServiceError>(),
        "later checks should return the worker error, got: {error:?}",
    );

    let mut cloned_service = service.clone();
    let Err(cloned_error) = cloned_service.ready().await else {
        panic!("clones should fail once the worker has panicked");
    };
    assert!(
        cloned_error.is::<error::ServiceError>(),
        "clones should return the worker error, got: {cloned_error:?}",
    );
}

#[tokio::test]
async fn zero_max_batches_still_runs_batches() {
    use tokio::time::timeout;
    let _init_guard = zakura_test::init();

    let (service, mut handle) = mock::pair::<BatchControl<()>, ()>();
    // A limit of zero concurrent batches must be clamped to one: otherwise every branch of
    // the worker's `select!` is disabled, so the worker panics on its first poll and fails
    // every request with `Closed`.
    let (mut service, worker) = Batch::pair(service, 1, 0, Duration::from_secs(1000));
    tokio::spawn(worker.run());

    handle.allow(2);
    service.ready().await.unwrap();
    let response = service.call(());

    let (request, send_item) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("item should reach the inner service")
        .expect("inner service should stay open");
    assert!(matches!(request, BatchControl::Item(())));
    send_item.send_response(());

    let (request, send_flush) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("flush should reach the inner service")
        .expect("inner service should stay open");
    assert!(matches!(request, BatchControl::Flush));
    send_flush.send_response(());

    timeout(Duration::from_secs(5), response)
        .await
        .expect("item response should complete")
        .expect("item should verify");
}

#[tokio::test]
async fn overflowing_request_weight_still_flushes() {
    use tokio::time::timeout;
    let _init_guard = zakura_test::init();

    #[derive(Debug)]
    struct WeightedItem(usize);

    impl RequestWeight for WeightedItem {
        fn request_weight(&self) -> usize {
            self.0
        }
    }

    let (service, mut handle) = mock::pair::<BatchControl<WeightedItem>, ()>();
    // A long latency, so only the item weights can flush this batch.
    let (mut service, worker) = Batch::pair(service, 100, 1, Duration::from_secs(1000));
    tokio::spawn(worker.run());

    handle.allow(3);
    service.ready().await.unwrap();
    let light_response = service.call(WeightedItem(1));

    // The weight of these two items sums to zero if the counter wraps. A wrapped counter
    // means "no queued items", so the worker would skip the flush for items the inner
    // service has already been given, and neither response would ever complete.
    service.ready().await.unwrap();
    let heavy_response = service.call(WeightedItem(usize::MAX));

    for _ in 0..2 {
        let (request, send_item) = timeout(Duration::from_secs(5), handle.next_request())
            .await
            .expect("item should reach the inner service")
            .expect("inner service should stay open");
        assert!(matches!(request, BatchControl::Item(_)));
        send_item.send_response(());
    }

    let (request, send_flush) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("flush should reach the inner service")
        .expect("inner service should stay open");
    assert!(matches!(request, BatchControl::Flush));
    send_flush.send_response(());

    timeout(Duration::from_secs(5), light_response)
        .await
        .expect("light item response should complete")
        .expect("light item should verify");
    timeout(Duration::from_secs(5), heavy_response)
        .await
        .expect("heavy item response should complete")
        .expect("heavy item should verify");
}

/// F-1159: a batch keeps the hold of each caller whose item it holds until the batch ends, after
/// the caller stops waiting. The caller is cancelled while its item waits in the pending batch.
/// The hold lasts while that batch waits and while it runs, and ends when the batch ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_keeps_a_cancelled_callers_hold_until_it_ends() {
    let _init_guard = zakura_test::init();

    let (hold, watch) = watched_hold();
    let (service, mut handle) = mock::pair::<BatchControl<()>, ()>();
    // A long latency, so only the explicit flush below ends the pending batch.
    let (service, worker) = Batch::pair(service, 10, 1, Duration::from_secs(1000));
    tokio::spawn(worker.run());
    let mut flusher = service.clone();

    let caller = tokio::spawn(retaining(hold, service.oneshot(())));
    let (item, _item_response) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("the item reaches the inner service")
        .expect("the test keeps the inner service open");
    assert!(matches!(item, BatchControl::Item(())));

    caller.abort();
    let _ = caller.await;
    assert!(
        watch.upgrade().is_some(),
        "the pending batch keeps the hold"
    );

    assert!(
        flusher.try_flush().expect("the worker runs"),
        "the queue has room for the flush"
    );
    let (flush, send_flush) = timeout(Duration::from_secs(5), handle.next_request())
        .await
        .expect("the flush reaches the inner service")
        .expect("the test keeps the inner service open");
    assert!(matches!(flush, BatchControl::Flush));
    assert!(
        watch.upgrade().is_some(),
        "the running batch keeps the hold"
    );

    send_flush.send_response(());
    wait_until_released(&watch);
}

/// F-1159: a Rayon task that a batch starts keeps the batch's holds until the task ends, even
/// when the batch is dropped first, as it is when its worker is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_batch_leaves_its_holds_with_its_rayon_task() {
    let _init_guard = zakura_test::init();

    let (hold, watch) = watched_hold();
    let (started_tx, started) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let mut flush_work = Some((started_tx, released));
    // The flush verifies the batch on a Rayon task, which waits for the test.
    let inner = tower::service_fn(move |request: BatchControl<()>| {
        let work = match request {
            BatchControl::Item(()) => None,
            BatchControl::Flush => flush_work.take(),
        };
        async move {
            if let Some((started_tx, released)) = work {
                spawn_fifo(move || {
                    let _ = started_tx.send(());
                    let _ = released.recv();
                })
                .await?;
            }
            Ok::<(), BoxError>(())
        }
    });
    let (mut service, worker) = Batch::pair(inner, 10, 1, Duration::from_secs(1000));
    let worker = tokio::spawn(worker.run());

    retaining(hold, service.clone().oneshot(()))
        .await
        .expect("the inner service accepts every item");
    assert!(
        service.try_flush().expect("the worker runs"),
        "the queue has room for the flush"
    );
    started
        .recv_timeout(Duration::from_secs(5))
        .expect("the batch's Rayon task starts");

    worker.abort();
    let _ = worker.await;
    assert!(
        watch.upgrade().is_some(),
        "the running Rayon task keeps the hold"
    );
    release.send(()).expect("the task waits for the release");
    wait_until_released(&watch);
}

/// The inner service flushes pending items on drop. Model its detached task
/// by sending the closure to the test and running it after the worker exits.
#[tokio::test]
async fn a_workers_final_flush_keeps_pending_holds() {
    type Work = Box<dyn FnOnce() + Send>;
    struct FlushOnDrop(Option<oneshot::Sender<Work>>);
    impl Drop for FlushOnDrop {
        fn drop(&mut self) {
            let work = crate::primitives::retaining_work(|| ());
            let _ = self.0.take().unwrap().send(Box::new(work));
        }
    }

    let (send, receive) = oneshot::channel();
    let flush = FlushOnDrop(Some(send));
    let inner = tower::service_fn(move |request: BatchControl<()>| {
        let _keep = &flush;
        assert!(matches!(request, BatchControl::Item(())));
        futures::future::ready(Ok::<(), BoxError>(()))
    });
    let (service, worker) = Batch::pair(inner, 10, 1, Duration::from_secs(1000));
    let worker = tokio::spawn(worker.run());
    let (hold, watch) = watched_hold();
    retaining(hold, service.clone().oneshot(())).await.unwrap();
    worker.abort();
    let _ = worker.await;
    let work = receive.await.unwrap();
    assert!(watch.upgrade().is_some(), "the final flush owns the hold");
    work();
    assert!(watch.upgrade().is_none());
}

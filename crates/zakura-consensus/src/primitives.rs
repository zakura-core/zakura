//! Asynchronous verification of cryptographic primitives.

#[cfg(any(test, feature = "internal-bench"))]
use std::sync::LazyLock;
use std::{any::Any, future::Future, sync::Arc};

use tokio::sync::oneshot::error::RecvError;

use crate::BoxError;

pub(crate) mod batch_control;
mod cache;
#[cfg(feature = "sprout")]
pub mod ed25519;
pub(crate) mod fallback;
pub(crate) mod flush;
#[cfg(feature = "sprout")]
pub mod groth16;
pub mod halo2;
pub mod redjubjub;
pub mod redpallas;
pub mod sapling;
mod sighashes;

pub use sighashes::BundleSighashes;

/// The maximum batch size for any of the batch verifiers.
const MAX_BATCH_SIZE: usize = 64;

/// The maximum latency bound for any of the batch verifiers.
const MAX_BATCH_LATENCY: std::time::Duration = std::time::Duration::from_millis(100);

/// Forgets every shielded bundle verification this process has cached.
///
/// # Benchmarks only
///
/// The worst case Zakura is sized against is a block full of transactions the node has never
/// seen, so a benchmark that replays one workload must start each iteration with cold caches or
/// it measures cache hits instead of proof and signature verification. Nothing in the node calls
/// this.
///
/// It is always safe to call: forgetting a key costs a re-verification and can never accept a
/// bundle that was not verified.
#[doc(hidden)]
#[cfg(any(test, feature = "internal-bench"))]
pub fn clear_shielded_verification_caches() {
    if let Some(verifier) = LazyLock::get(&sapling::VERIFIER) {
        verifier.clear();
    }

    if let Some(verifier) = LazyLock::get(&halo2::VERIFIER_PRE_NU6_2) {
        verifier.clear();
    }

    if let Some(verifier) = LazyLock::get(&halo2::VERIFIER_NU6_2) {
        verifier.clear();
    }

    if let Some(verifier) = LazyLock::get(&halo2::VERIFIER_NU6_3_ONWARD) {
        verifier.clear();
    }
}

/// Fires off a task into the Rayon threadpool, awaits the result through a oneshot channel,
/// then converts the error to a [`BoxError`].
pub async fn spawn_fifo_and_convert<
    E: 'static + std::error::Error + Into<BoxError> + Sync + Send,
    F: 'static + FnOnce() -> Result<(), E> + Send,
>(
    f: F,
) -> Result<(), BoxError> {
    spawn_fifo(f)
        .await
        .map_err(|_| {
            "threadpool unexpectedly dropped response channel sender. Is Zakura shutting down?"
        })?
        .map_err(BoxError::from)
}

/// What a [`retaining`] future keeps alive for the work it starts.
pub(crate) type Hold = Arc<dyn Any + Send + Sync>;

tokio::task_local! {
    /// What the work a future starts keeps until it ends. See [`retaining`].
    static RETAINED: Hold;
}

/// Runs `future` so that the work it starts keeps `hold` until that work ends, even after
/// `future` is dropped:
///
/// - each Rayon task it starts through [`spawn_fifo`] keeps `hold` until the task ends;
/// - each batch verifier it sends an item keeps `hold` until the batch that verifies the item
///   ends.
///
/// A Rayon task runs to its end whether or not anyone still waits for it, and it holds what its
/// closure captured until then. A batch holds its items, and memory derived from them, until it
/// ends. A caller that funds the memory such work holds passes the funding as `hold`, so the
/// funding ends with the last work that holds the memory, not when the caller stops waiting.
pub async fn retaining<F: Future>(hold: Arc<dyn Any + Send + Sync>, future: F) -> F::Output {
    RETAINED.scope(hold, future).await
}

/// Returns the hold of the [`retaining`] future being polled, if any.
pub(crate) fn retained() -> Option<Hold> {
    RETAINED.try_with(Arc::clone).ok()
}

/// Keep the caller's hold with detached work even if the caller stops waiting.
fn retaining_work<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let hold = retained();
    move || {
        let result = work();
        drop(hold);
        result
    }
}

/// Fires off a task into the Rayon threadpool and awaits the result through a oneshot channel.
///
/// The task keeps the hold of the [`retaining`] future that started it until the task ends. It
/// skips `f` if the caller stopped waiting before the task started.
pub async fn spawn_fifo<T: 'static + Send, F: 'static + FnOnce() -> T + Send>(
    f: F,
) -> Result<T, RecvError> {
    // Rayon doesn't have a spawn function that returns a value,
    // so we use a oneshot channel instead.
    let (rsp_tx, rsp_rx) = tokio::sync::oneshot::channel();
    let retained = retained();

    rayon::spawn_fifo(move || {
        if rsp_tx.is_closed() {
            drop(f);
        } else {
            let _ = rsp_tx.send(f());
        }
        // The hold ends after `f`, what it captured and any result no one received.
        drop(retained);
    });

    rsp_rx.await
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        future::Future,
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc, Arc, Weak,
        },
        task::Context,
        time::{Duration, Instant},
    };

    use futures::FutureExt;

    use super::{retaining, spawn_fifo};

    /// A hold the test watches: dropping the last clone ends it.
    pub(super) fn watched_hold() -> (Arc<dyn Any + Send + Sync>, Weak<()>) {
        let hold = Arc::new(());
        let watch = Arc::downgrade(&hold);
        (hold, watch)
    }

    /// Waits until every clone of the hold `watch` names is gone.
    pub(super) fn wait_until_released(watch: &Weak<()>) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while watch.upgrade().is_some() {
            assert!(Instant::now() < deadline, "the hold ends in time");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// A one-thread pool. A task its thread spawns waits until the thread is free.
    fn one_thread_pool() -> rayon::ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .expect("a test can build a small pool")
    }

    /// F-1159: a Rayon task keeps its caller's hold until it ends, after the caller dropped its
    /// future. The hold stands for memory the task's closure holds, so it must not end while the
    /// closure runs.
    #[test]
    fn a_running_task_keeps_its_hold_after_the_caller_leaves() {
        let (hold, watch) = watched_hold();
        let (started_tx, started) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let mut caller = Box::pin(retaining(
            hold,
            spawn_fifo(move || {
                started_tx.send(()).expect("the test waits for the start");
                let _ = released.recv();
            }),
        ));
        let waker = futures::task::noop_waker();
        assert!(caller
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending());
        started
            .recv_timeout(Duration::from_secs(5))
            .expect("the task starts");

        drop(caller);
        assert!(watch.upgrade().is_some(), "the running task keeps the hold");
        release.send(()).expect("the task waits for the release");
        wait_until_released(&watch);
    }

    /// F-1159: the hold reaches Rayon work that a buffered, timed service starts, as it does
    /// when the pool core's verifier calls the transaction verifier through
    /// `Timeout<Buffer<..>>`. The buffer's worker task calls the service, but the caller's task
    /// polls the future the service returns, so the Rayon task takes the caller's hold. The
    /// caller is cancelled while the task runs, and the hold lasts until the task ends.
    #[tokio::test]
    async fn a_buffered_services_rayon_task_keeps_the_callers_hold() {
        use std::sync::Mutex;

        use tower::{buffer::Buffer, service_fn, timeout::Timeout, ServiceExt};

        let (hold, watch) = watched_hold();
        let (started_tx, started) = tokio::sync::oneshot::channel();
        let (release, released) = mpsc::channel::<()>();
        let once = Mutex::new(Some((started_tx, released)));
        let service = service_fn(move |()| {
            let (started_tx, released) = once
                .lock()
                .expect("no test panics holding it")
                .take()
                .expect("the test calls the service once");
            spawn_fifo(move || {
                let _ = started_tx.send(());
                let _ = released.recv();
            })
        });
        let service = Timeout::new(Buffer::new(service, 1), Duration::from_secs(3600));
        let caller = tokio::spawn(retaining(hold, service.oneshot(())));
        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .expect("the task starts")
            .expect("the task says it started");

        caller.abort();
        let _ = caller.await;
        assert!(watch.upgrade().is_some(), "the running task keeps the hold");
        release.send(()).expect("the task waits for the release");
        wait_until_released(&watch);
    }

    /// A Rayon task whose caller left before it started skips its work, and its hold ends.
    #[test]
    fn a_task_whose_caller_left_skips_its_work() {
        let (hold, watch) = watched_hold();
        let ran = Arc::new(AtomicBool::new(false));
        let pool = one_thread_pool();
        pool.install(|| {
            let task_ran = ran.clone();
            let caller = retaining(
                hold,
                spawn_fifo(move || task_ran.store(true, Ordering::SeqCst)),
            );
            // One poll spawns the task onto this pool, whose only thread is busy here, and
            // drops the caller.
            assert!(caller.now_or_never().is_none());
        });

        wait_until_released(&watch);
        assert!(!ran.load(Ordering::SeqCst), "the task skips its work");
    }

    /// A Rayon task started outside any [`retaining`] future holds nothing and still answers.
    #[test]
    fn a_task_with_no_hold_answers() {
        let answer = futures::executor::block_on(spawn_fifo(|| 7));
        assert_eq!(answer.ok(), Some(7));
    }
}

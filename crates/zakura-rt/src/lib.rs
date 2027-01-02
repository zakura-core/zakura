//! Runtime names for Zakura's native P2P stack.
//!
//! The v2 P2P code in `zakura-network` imports its tasks, timers, sync
//! primitives, hashed collections and thread RNG from this crate rather than
//! from `tokio`, `std` or `rand`. `cargo xtask check-rt-imports` enforces that.
//!
//! In a production build every name here is a re-export of the item the code
//! used before, so routing through this crate changes no behavior. The
//! deterministic simulator will give these names its own implementations, and
//! the list below is the surface it must cover.
//!
//! The simulator build is `RUSTFLAGS="--cfg zakura_sim"`. It swaps in the
//! modules under `src/sim/` and adds `sim`, the interface the simulator's
//! scheduler implements. Names it doesn't cover yet stay re-exports.
//!
//! [`windowed`] holds the time-windowed min and max filter that block sync
//! and the QUIC path-rate probe share, over this crate's clock.

pub mod windowed;

/// A dedicated I/O thread keeps polling sockets when application workers are busy.
/// The last endpoint task releases the sender on return, panic or abort.
/// The reactor thread then drops its runtime outside any async context.
pub struct DedicatedReactor {
    /// Enter this runtime when binding sockets or starting their receive loops.
    pub io: tokio::runtime::Handle,
    /// Enter the original runtime for application work.
    pub application: tokio::runtime::Handle,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl DedicatedReactor {
    /// Start a current-thread runtime on a named thread and wait until it is ready.
    pub fn start(name: &str) -> std::io::Result<std::sync::Arc<Self>> {
        let application = tokio::runtime::Handle::current();
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                if ready.send(Ok(runtime.handle().clone())).is_ok() {
                    let _ = runtime.block_on(stopped);
                }
            })?;
        let io = started
            .recv()
            .map_err(|_| std::io::Error::other("I/O reactor exited during startup"))??;
        Ok(std::sync::Arc::new(Self {
            io,
            application,
            _shutdown: shutdown,
        }))
    }
}

#[cfg(not(zakura_sim))]
pub use tokio::{pin, select};

#[cfg(zakura_sim)]
pub use tokio::pin;

#[cfg(zakura_sim)]
pub mod sim;

/// `tokio::select!`, simulator build.
///
/// It expands to tokio's own macro, so branches, `if` guards, `else` and
/// `biased;` behave exactly as in production. Each poll is a preemption
/// point, and an unbiased select takes its first branch from the run's
/// `Plan` instead of tokio's thread RNG.
#[cfg(zakura_sim)]
#[macro_export]
macro_rules! select {
    ($(biased;)? else => $else:expr $(,)? ) => {{
        $else
    }};
    (biased; $p:pat = $($t:tt)* ) => {
        // `BRANCHES` is the const tokio's expansion defines. Its rule for an
        // unbiased select names it the same way.
        $crate::sim::__tokio::select!(
            @{ start={ $crate::sim::select_start(BRANCHES, true) }; () } $p = $($t)*
        )
    };
    ( $p:pat = $($t:tt)* ) => {
        $crate::sim::__tokio::select!(
            @{ start={ $crate::sim::select_start(BRANCHES, false) }; () } $p = $($t)*
        )
    };
    () => {
        compile_error!("select! requires at least one branch.")
    };
}

#[cfg(zakura_sim)]
#[path = "sim/task.rs"]
pub mod task;

#[cfg(zakura_sim)]
#[path = "sim/time.rs"]
pub mod time;

#[cfg(zakura_sim)]
#[path = "sim/sync/mod.rs"]
pub mod sync;

#[cfg(zakura_sim)]
#[path = "sim/collections.rs"]
pub mod collections;

#[cfg(zakura_sim)]
#[path = "sim/rand.rs"]
pub mod rand;

#[cfg(zakura_sim)]
#[path = "sim/stream.rs"]
pub mod stream;

/// Tasks.
#[cfg(not(zakura_sim))]
pub mod task {
    use std::future::Future;

    pub use tokio::task::{
        coop, spawn, spawn_blocking, yield_now, AbortHandle, JoinError, JoinHandle, JoinSet,
    };
    pub use tokio_util::task::AbortOnDropHandle;

    /// Spawns `future` as [`spawn`] does. `label` names the task in the
    /// simulator build's task identities, and production ignores it.
    #[track_caller]
    pub fn spawn_named<F>(label: &'static str, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let _ = label;
        tokio::spawn(future)
    }

    /// Runs `f` as [`spawn_blocking`] does. `label` names the task in the
    /// simulator build's task identities, and production ignores it.
    #[track_caller]
    pub fn spawn_blocking_named<F, R>(label: &'static str, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let _ = label;
        tokio::task::spawn_blocking(f)
    }

    /// Adds a labeled spawn to [`JoinSet`].
    pub trait JoinSetExt<T> {
        /// Spawns `task` into the set as `JoinSet::spawn` does. `label` names
        /// the task as in [`spawn_named`], and production ignores it.
        #[track_caller]
        fn spawn_named<F>(&mut self, label: &'static str, task: F) -> AbortHandle
        where
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static;
    }

    impl<T: 'static> JoinSetExt<T> for JoinSet<T> {
        #[track_caller]
        fn spawn_named<F>(&mut self, label: &'static str, task: F) -> AbortHandle
        where
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            let _ = label;
            self.spawn(task)
        }
    }

    /// Spawns `future` as [`spawn`] does, or returns `None` outside a tokio
    /// runtime instead of panicking.
    ///
    /// For code that may run without a runtime, such as a `Drop` impl.
    #[track_caller]
    pub fn try_spawn<F>(future: F) -> Option<JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::runtime::Handle::try_current()
            .ok()
            .map(|runtime| runtime.spawn(future))
    }
}

/// Time.
///
/// `Instant` is tokio's. Code that uses `std::time::Instant` keeps it for now,
/// because tokio's `Instant` behaves differently under paused test time.
#[cfg(not(zakura_sim))]
pub mod time {
    pub use tokio::time::{
        error, interval, sleep, sleep_until, timeout, Instant, Interval, MissedTickBehavior, Sleep,
        Timeout,
    };

    /// The current UTC time: the host clock, `SystemTime::now()`. The
    /// simulator build reads the run's scenario clock instead.
    pub fn utc_now() -> std::time::SystemTime {
        std::time::SystemTime::now()
    }
}

/// Synchronization.
///
/// `Mutex` is the std mutex. Tokio's mutex is `AsyncMutex`. `Weak` is std's,
/// made with [`downgrade`](sync::downgrade) so the simulator build can give it
/// preemption points.
#[cfg(not(zakura_sim))]
pub mod sync {
    use std::sync::Arc;

    pub use std::sync::{atomic, Mutex, MutexGuard, PoisonError, Weak};
    pub use tokio::sync::{
        broadcast, futures, mpsc, oneshot, watch, Barrier, Mutex as AsyncMutex, Notify,
        OwnedSemaphorePermit, Semaphore,
    };
    pub use tokio_util::sync::CancellationToken;

    /// Metrics-only atomics: plain std atomics, with no preemption points, in
    /// both builds. Use [`atomic`] for anything another task reads to decide
    /// what to do.
    pub mod counter {
        pub use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    }

    /// A weak pointer to `this`: `Arc::downgrade`, returning this module's
    /// [`Weak`].
    pub fn downgrade<T: ?Sized>(this: &Arc<T>) -> Weak<T> {
        Arc::downgrade(this)
    }
}

/// Hashed collections, whose iteration order depends on a random seed.
#[cfg(not(zakura_sim))]
pub mod collections {
    pub use std::collections::{hash_map, HashMap, HashSet};
}

/// Streams.
#[cfg(not(zakura_sim))]
pub mod stream {
    pub use tokio_stream::StreamMap;
}

/// Randomness.
///
/// Only the thread RNG lives here. Code keeps importing the RNG traits from
/// `rand`.
#[cfg(not(zakura_sim))]
pub mod rand {
    pub use rand_10::rng;
}

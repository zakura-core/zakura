//! Coordinate CPU submissions from blocks that overlap on one node.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Debug, Default)]
pub(super) struct Schedule {
    active: AtomicUsize,
    admission: Arc<Mutex<()>>,
}

/// The coordinator owns this registration until it finishes or aborts.
pub(super) struct Session<'a>(&'a Schedule);

impl Drop for Session<'_> {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Schedule {
    pub(super) fn register(&self) -> Session<'_> {
        self.active.fetch_add(1, Ordering::AcqRel);
        Session(self)
    }

    /// Wait for earlier canonical CPU jobs before submitting speculative checks.
    pub(super) async fn stream_stage(&self) {
        drop(self.admission.lock().await);
    }

    /// Protect one canonical CPU job from new speculative submissions. Already
    /// running jobs continue, and the caller never waits for a parent read.
    pub(super) async fn canonical_stage(&self) -> Option<OwnedMutexGuard<()>> {
        if self.active.load(Ordering::Acquire) == 0 {
            return None;
        }
        Some(self.admission.clone().lock_owned().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn canonical_job_delays_submissions_until_release() {
        let schedule = Schedule::default();
        assert!(schedule.canonical_stage().await.is_none());
        let _session = schedule.register();
        let owner = schedule.canonical_stage().await.unwrap();
        let mut receiver = Box::pin(schedule.stream_stage());
        assert!(futures::poll!(&mut receiver).is_pending());
        drop(owner);
        receiver.await;
    }

    #[tokio::test]
    async fn cancellation_releases_the_registration_and_waiter() {
        let schedule = Arc::new(Schedule::default());
        let _first = schedule.register();
        let owner = schedule.canonical_stage().await.unwrap();
        let second = schedule.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _session = second.register();
            let _ = started.send(());
            second.stream_stage().await
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(owner);
        schedule.stream_stage().await;
    }
}

//! Coordinate CPU submissions from blocks that overlap on one node.

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use tokio::sync::{Mutex, OwnedMutexGuard};

#[derive(Debug, Default)]
pub(super) struct Schedule {
    priority: Option<tokio::sync::watch::Sender<Option<tokio::time::Instant>>>,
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
    pub(super) fn with_priority(priority: bool) -> Self {
        Self {
            priority: priority.then(|| tokio::sync::watch::channel(None).0),
            ..Self::default()
        }
    }

    /// Let new speculative work yield briefly to a block with all sources.
    /// An incoming finish wakes sleepers immediately, including its own jobs.
    pub(super) fn finishing(&self) {
        let Some(priority) = &self.priority else {
            return;
        };
        let deadline = (self.active.load(Ordering::Acquire) > 1)
            .then(|| tokio::time::Instant::now() + std::time::Duration::from_millis(100));
        priority.send_replace(deadline);
    }

    /// One finish can defer a submission for at most its remaining window.
    /// Another finish ends this wait and cannot extend the current deadline.
    pub(super) async fn yield_to_finish(&self, complete: &std::sync::atomic::AtomicBool) {
        let Some(priority) = &self.priority else {
            return;
        };
        if complete.load(Ordering::Acquire) || priority.borrow().is_none() {
            return;
        }
        let mut changes = priority.subscribe();
        let deadline = *changes.borrow_and_update();
        if let Some(until) = deadline {
            if until > tokio::time::Instant::now() && !complete.load(Ordering::Acquire) {
                let _ = tokio::time::timeout_at(until, changes.changed()).await;
            }
        }
    }

    pub(super) fn register(&self) -> Session<'_> {
        self.active.fetch_add(1, Ordering::AcqRel);
        Session(self)
    }

    /// Leave jobs on their admitted workers if another stream or a queued
    /// canonical job currently needs the CPU.
    pub(super) fn can_drain(&self) -> bool {
        self.active.load(Ordering::Acquire) == 1 && self.admission.try_lock().is_ok()
    }

    /// Tokio queues lock requests in arrival order. A receiver passes this
    /// point immediately when no earlier completion has reserved the CPU.
    /// Only a contended finish holds admission through one synchronous job.
    pub(super) async fn stream_stage(&self, finishing: bool) -> Option<OwnedMutexGuard<()>> {
        let admission = self.admission.clone().lock_owned().await;
        (finishing && self.active.load(Ordering::Acquire) > 1).then_some(admission)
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
    async fn priority_wait_ends_when_the_receiver_finishes() {
        let schedule = Schedule::with_priority(true);
        let complete = std::sync::atomic::AtomicBool::new(false);
        let first = schedule.register();
        schedule.finishing();
        schedule.yield_to_finish(&complete).await;
        let _second = schedule.register();
        schedule.finishing();
        let mut work = Box::pin(schedule.yield_to_finish(&complete));
        assert!(futures::poll!(&mut work).is_pending());
        drop(first);
        complete.store(true, Ordering::Release);
        schedule.finishing();
        assert!(futures::poll!(&mut work).is_ready());
        assert!(futures::poll!(Box::pin(schedule.yield_to_finish(&complete))).is_ready());
    }

    #[tokio::test]
    async fn speculative_wait_expires_even_if_both_sessions_stall() {
        let schedule = Schedule::with_priority(true);
        let complete = std::sync::atomic::AtomicBool::new(false);
        let (_a, _b) = (schedule.register(), schedule.register());
        schedule.finishing();
        let mut work = Box::pin(schedule.yield_to_finish(&complete));
        assert!(futures::poll!(&mut work).is_pending());
        tokio::time::timeout(std::time::Duration::from_secs(1), work)
            .await
            .unwrap();
        assert!(futures::poll!(Box::pin(schedule.yield_to_finish(&complete))).is_ready());
    }

    #[tokio::test]
    async fn overlapping_finishes_share_workers_and_yield_to_queued_stages() {
        let schedule = Schedule::default();
        assert!(schedule.canonical_stage().await.is_none());
        let first = schedule.register();
        assert!(schedule.stream_stage(true).await.is_none());
        let second = schedule.register();
        assert!(schedule.stream_stage(false).await.is_none());

        let owner = schedule.stream_stage(true).await.unwrap();
        let mut receive = Box::pin(schedule.stream_stage(false));
        let mut check = Box::pin(schedule.canonical_stage());
        let mut late = Box::pin(schedule.stream_stage(true));
        assert!(futures::poll!(&mut receive).is_pending());
        assert!(futures::poll!(&mut check).is_pending());
        assert!(futures::poll!(&mut late).is_pending());
        drop(owner);

        // The first receiver gets a turn before the next completion.
        assert!(receive.await.is_none());
        let check = check.await.unwrap();
        assert!(futures::poll!(&mut late).is_pending());
        drop(check);
        drop(late.await.unwrap());
        drop(second);
        assert!(schedule.stream_stage(true).await.is_none());
        drop(first);
        assert!(schedule.canonical_stage().await.is_none());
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
            second.stream_stage(true).await
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        drop(owner);
        assert!(schedule.stream_stage(true).await.is_none());
    }
}

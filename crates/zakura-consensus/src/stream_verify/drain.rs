//! Let a solo stream move unclaimed check groups onto the finish pool.

use super::fair::Schedule;
use rayon::ThreadPool;
use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

pub(super) async fn run<'a, F, T>(
    pool: &ThreadPool,
    finish: impl Fn() -> &'a ThreadPool,
    jobs: VecDeque<F>,
    mut ready: watch::Receiver<bool>,
    schedule: &Schedule,
    replies: impl Future<Output = T>,
) -> T
where
    F: FnOnce() + Send + 'static,
{
    if *ready.borrow_and_update() {
        let target = if schedule.can_drain() { finish() } else { pool };
        for job in jobs {
            target.spawn_fifo(job);
        }
        return replies.await;
    }

    let count = jobs.len();
    let waiting = Arc::new(Mutex::new(jobs));
    for _ in 0..count {
        let batch = Arc::clone(&waiting);
        pool.spawn_fifo(move || {
            let job = batch.lock().expect("stream check queue").pop_front();
            if let Some(job) = job {
                job();
            }
        });
    }

    // The sender only transitions from false to true. Keep collecting the
    // same ordered replies if it closes or the block loses solo admission.
    tokio::pin!(replies);
    tokio::select! {
        result = &mut replies => return result,
        changed = ready.changed() => {
            if changed.is_ok() && schedule.can_drain() {
                // A worker that already popped a job owns it. All remaining
                // workers observe an empty queue after this move.
                let pending = std::mem::take(&mut *waiting.lock().expect("stream check queue"));
                if !pending.is_empty() {
                    let target = finish();
                    for job in pending {
                        target.spawn_fifo(job);
                    }
                }
            }
        }
    }
    replies.await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::mpsc, time::Duration};
    use tokio::sync::oneshot;

    fn pool(name: &'static str) -> ThreadPool {
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .thread_name(move |_| name.to_owned())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn promotion_leaves_claimed_work_on_its_worker_and_keeps_reply_order() {
        let normal = pool("normal");
        let finish = pool("finish");
        let schedule = Schedule::default();
        let _session = schedule.register();
        let (signal, ready) = watch::channel(false);
        let (claimed, started) = oneshot::channel();
        let (release, resume) = mpsc::channel();
        let (done, rest) = oneshot::channel();
        let mut first = Some((claimed, resume));
        let mut last = Some(done);
        let data = Arc::new(());
        let mut jobs = VecDeque::new();
        let mut replies = Vec::new();
        for id in 0..64 {
            let (tx, rx) = oneshot::channel();
            let barrier = first.take();
            let notify = if id == 63 { last.take() } else { None };
            let hold = Arc::clone(&data);
            jobs.push_back(move || {
                if let Some((claimed, resume)) = barrier {
                    let _ = claimed.send(());
                    let _ = resume.recv_timeout(Duration::from_secs(5));
                }
                drop(hold);
                let _ = tx.send((id, std::thread::current().name().unwrap().to_owned()));
                if let Some(done) = notify {
                    let _ = done.send(());
                }
            });
            replies.push(rx);
        }
        let collect = async move {
            let mut results = Vec::new();
            for rx in replies {
                results.push(rx.await.unwrap());
            }
            Arc::try_unwrap(data).unwrap();
            results
        };
        let test = async {
            let run_checks = run(&normal, || &finish, jobs, ready, &schedule, collect);
            let advance = async {
                started.await.unwrap();
                signal.send_replace(true);
                rest.await.unwrap();
                release.send(()).unwrap();
            };
            let (results, _) = tokio::join!(run_checks, advance);
            for (index, (id, worker)) in results.into_iter().enumerate() {
                assert_eq!(index, id);
                assert_eq!(worker, if index == 0 { "normal" } else { "finish" });
            }
        };
        tokio::time::timeout(Duration::from_secs(4), test)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn competing_sessions_and_canonical_admission_keep_the_normal_pool() {
        let normal = pool("normal");
        let finish = pool("finish");
        let schedule = Schedule::default();
        let _first = schedule.register();
        let submit = || async {
            let (_tx, ready) = watch::channel(true);
            let (send, receive) = oneshot::channel();
            let jobs = VecDeque::from([move || {
                let _ = send.send(std::thread::current().name().unwrap().to_owned());
            }]);
            run(&normal, || &finish, jobs, ready, &schedule, receive)
                .await
                .unwrap()
        };
        let second = schedule.register();
        assert_eq!(submit().await, "normal");
        drop(second);
        let guard = schedule.canonical_stage().await.unwrap();
        assert_eq!(submit().await, "normal");
        drop(guard);
        assert_eq!(submit().await, "finish");
    }

    #[tokio::test]
    async fn cancellation_and_completion_races_drop_every_capture_once() {
        let normal = pool("normal");
        let finish = pool("finish");
        let schedule = Schedule::default();
        let _first = schedule.register();
        for mode in 0..64 {
            let (signal, ready) = watch::channel(false);
            let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
            let (done, rx) = oneshot::channel();
            let mut tail = Some(done);
            let token = Arc::new(());
            let jobs = (0..64)
                .map(|i| {
                    let tx = tx.clone();
                    let hold = Arc::clone(&token);
                    let notify = if i == 63 { tail.take() } else { None };
                    move || {
                        drop(hold);
                        let _ = tx.send(i);
                        if let Some(done) = notify {
                            let _ = done.send(());
                        }
                    }
                })
                .collect();
            drop(tx);
            let mut task = Box::pin(run(&normal, || &finish, jobs, ready, &schedule, rx));
            let first_poll = futures::poll!(&mut task);
            if first_poll.is_pending() {
                if mode % 4 == 0 {
                    drop(signal);
                } else {
                    signal.send_replace(true);
                }
                match mode % 4 {
                    0 | 1 => {
                        task.as_mut().await.unwrap();
                    }
                    2 => {
                        let _ = futures::poll!(&mut task);
                    }
                    _ => {}
                }
            }
            drop(task);
            let mut seen = Vec::new();
            while let Some(i) = events.recv().await {
                seen.push(i);
            }
            seen.sort_unstable();
            assert_eq!(seen, (0..64).collect::<Vec<_>>());
            Arc::try_unwrap(token).unwrap();
        }
    }
}

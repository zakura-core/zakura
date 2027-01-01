//! One bounded pause per admitted parity block on the private experiment node.

use std::{sync::Arc, time::Duration};
use zakura_chain::block;
use zakura_rt::{
    sync::{
        atomic::{AtomicU64, Ordering},
        downgrade, Mutex, Notify, Weak,
    },
    task,
    time::{self, Instant},
};

const LIMIT: Duration = Duration::from_secs(2);
// Leave the relay time to drain pending work even during a burst of solutions.
const RELAY_TURN: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Window {
    parents: std::collections::VecDeque<block::Hash>,
    initial: u64,
    started: Option<Instant>,
    resume: Option<Instant>,
    peers: Vec<Weak<Notify>>,
}

#[derive(Default)]
struct State {
    // Bit 0 closes admission. The higher bits count new Have/GetTxs permits.
    admissions: AtomicU64,
    window: Mutex<Window>,
}

#[derive(Clone, Default)]
pub(in crate::zakura) struct Pause(Option<Arc<State>>);

impl std::fmt::Debug for Pause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pause")
            .field("active", &self.active())
            .finish()
    }
}

impl Pause {
    pub(super) fn enabled() -> Self {
        Self(Some(Arc::default()))
    }

    pub(super) fn register(&self, wake: &Arc<Notify>) {
        if let Some(state) = &self.0 {
            let mut window = state.window.lock().expect("pause lock");
            window.peers.retain(|p| p.upgrade().is_some());
            window.peers.push(downgrade(wake));
        }
    }

    pub(super) fn active(&self) -> bool {
        self.0
            .as_ref()
            .is_some_and(|s| s.admissions.load(Ordering::Acquire) & 1 != 0)
    }

    /// Each grant commits one frame before the sender spends credit or
    /// starts a request timer. A concurrent pause observes the same order.
    pub(super) fn try_commit(&self) -> bool {
        self.0.as_ref().is_none_or(|s| {
            s.admissions
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n & 1 == 0).then_some(n.wrapping_add(2))
                })
                .is_ok()
        })
    }

    #[cfg(not(zakura_sim))]
    pub(in crate::zakura) fn begin(&self, parent: block::Hash, id: block::Hash) -> Option<Lease> {
        let state = self.0.as_ref()?;
        let mut window = state.window.lock().expect("pause lock");
        let now = Instant::now();
        if window.started.is_some()
            || window.parents.contains(&parent)
            || window
                .resume
                .is_some_and(|at| now.duration_since(at) < RELAY_TURN)
        {
            return None;
        }
        // A late competing header for a recent parent cannot re-arm a pause.
        if window.parents.len() == 8 {
            window.parents.pop_front();
        }
        window.parents.push_back(parent);
        window.started = Some(now);
        window.initial = state.admissions.fetch_or(1, Ordering::AcqRel) >> 1;
        drop(window);
        tracing::info!(block_id=%id, "parity_tx_pause");
        let lease = Lease {
            state: state.clone(),
            started: now,
            id,
        };
        let timer = Lease {
            state: state.clone(),
            started: now,
            id,
        };
        drop(task::spawn_named("parity-tx-resume", async move {
            time::sleep_until(now + LIMIT).await;
            timer.release("deadline");
        }));
        Some(lease)
    }
}

#[cfg(not(zakura_sim))]
pub(in crate::zakura) struct Lease {
    state: Arc<State>,
    started: Instant,
    id: block::Hash,
}

#[cfg(not(zakura_sim))]
impl Lease {
    pub(in crate::zakura) fn release(&self, reason: &'static str) {
        let mut window = self.state.window.lock().expect("pause lock");
        if window.started != Some(self.started) {
            return;
        }
        window.started = None;
        let now = Instant::now();
        window.resume = Some(now);
        let total = self.state.admissions.fetch_and(!1, Ordering::AcqRel) >> 1;
        let new_commitments = total.wrapping_sub(window.initial);
        let peers: Vec<_> = window.peers.iter().filter_map(Weak::upgrade).collect();
        drop(window);
        for peer in peers {
            peer.notify_one();
        }
        tracing::info!(block_id=%self.id, reason, new_commitments, elapsed_us=now.duration_since(self.started).as_micros() as u64, "parity_tx_resume");
    }
}

#[cfg(not(zakura_sim))]
impl Drop for Lease {
    fn drop(&mut self) {
        self.release("retired");
    }
}

#[cfg(all(test, not(zakura_sim)))]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn bounded_node_pause() {
        let pause = Pause::enabled();
        let peer = Arc::new(Notify::new());
        let first = block::Hash([1; 32]);
        let second = block::Hash([2; 32]);
        let third = block::Hash([3; 32]);
        assert!(pause.try_commit());
        let lease = pause.begin(first, second).unwrap();
        assert!(!pause.try_commit());
        pause.register(&peer);
        assert!(pause.active());
        assert!(pause.begin(first, third).is_none());
        assert!(pause.begin(second, third).is_none());
        lease.release("reconstructed");
        assert!(pause.try_commit());
        peer.notified().await;
        assert!(!pause.active());
        assert!(pause.begin(second, third).is_none());
        tokio::time::advance(RELAY_TURN).await;
        assert!(pause.begin(first, third).is_none());
        let next = pause.begin(second, third).unwrap();
        drop(lease);
        assert!(pause.active());
        peer.notified().await;
        assert_eq!(Instant::now().duration_since(next.started), LIMIT);
        assert!(!pause.active());
    }
}

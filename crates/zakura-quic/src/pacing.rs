//! Aggregate UDP pacing for the private 256 MB experiment.
//!
//! Each connection sends its own packets. A shared clock charges each
//! successful send. A connection that runs ahead waits before polling
//! quinn-proto for another packet, so the wait does not start its loss timer.

use std::{
    sync::mpsc::{sync_channel, SyncSender},
    time::{Duration, Instant},
};
use zakura_rt::sync::{
    atomic::{AtomicU64, Ordering},
    oneshot,
};

/// After an idle period the socket can spend 200 µs of credit immediately.
/// At 6,200 Mbps this allows 155 KB plus one transmit per active connection.
const CREDIT_NS: u64 = 200_000;

// A full seed burst takes about 315 ms at 7,800 Mbps. Leave room for
// the 350 ms cross-region schedule and scheduling jitter. Refuse to
// extend a burst or start a second one within one second of the first.
const SEED_NS: u64 = 380_000_000;
const COOLDOWN_NS: u64 = 1_000_000_000 - SEED_NS;
const BASE_MBPS: u64 = 6_600;
const SEED_MBPS: u64 = 7_800;

/// Control for one private socket. Retaining the control keeps neither
/// the socket nor its timer thread alive.
#[derive(Clone, Debug)]
pub struct PrivateSeedPacing {
    start: Instant,
    until_ns: std::sync::Arc<AtomicU64>,
}

impl PrivateSeedPacing {
    fn requested(base: u64, private: bool, switch: Option<&std::ffi::OsStr>) -> bool {
        private && base == BASE_MBPS && switch == Some(std::ffi::OsStr::new("1"))
    }

    fn new(start: Instant) -> Self {
        Self {
            start,
            until_ns: std::sync::Arc::new(AtomicU64::new(0)),
        }
    }

    /// Request a bounded window for a locally solved block.
    /// Return false if the preceding window or its cooldown still applies.
    pub fn begin(&self) -> bool {
        self.begin_at(Instant::now())
    }

    fn begin_at(&self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.start).as_nanos() as u64;
        self.until_ns
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                (old == 0 || elapsed >= old.saturating_add(COOLDOWN_NS))
                    .then(|| elapsed.saturating_add(SEED_NS))
            })
            .is_ok()
    }
}

type Alarm = (Instant, oneshot::Sender<()>);

/// One clock covers all connections that share a UDP socket.
#[derive(Debug)]
pub(crate) struct SocketPacer {
    start: Instant,
    next_ns: AtomicU64,
    mbps: u64,
    pub(crate) seeds: Option<PrivateSeedPacing>,
    alarms: SyncSender<Alarm>,
}

impl SocketPacer {
    pub(crate) fn configured() -> Option<Self> {
        if cfg!(zakura_sim) || option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256") {
            return None;
        }
        let mbps = std::env::var("WAVE_QUIC_PACE_MBPS").ok()?.parse().ok()?;
        if !(100..=100_000).contains(&mbps) {
            return None;
        }
        let mut pacer = Self::start(mbps)
            .map_err(|error| {
                tracing::warn!(target: "zakura_quic", %error, "socket pacing unavailable");
            })
            .ok()?;
        if PrivateSeedPacing::requested(
            mbps,
            crate::config::private_reordering(),
            std::env::var_os("WAVE_PROPOSER_PACE").as_deref(),
        ) {
            pacer.seeds = Some(PrivateSeedPacing::new(pacer.start));
        }
        tracing::info!(target: "zakura_quic", mbps, "private socket pacing");
        Some(pacer)
    }

    fn start(mbps: u64) -> std::io::Result<Self> {
        // A 10-datagram GSO send takes about 19 µs at 6,200 Mbps.
        // Tokio rounds sleeps to a millisecond. One timer thread wakes
        // connection tasks without parking async workers. Dropping the
        // socket disconnects the channel and releases the thread.
        let (alarms, requests) = sync_channel::<Alarm>(256);
        std::thread::Builder::new()
            .name("quic-pacer".into())
            .spawn(move || {
                while let Ok((at, wake)) = requests.recv() {
                    if let Some(delay) = at.checked_duration_since(Instant::now()) {
                        std::thread::sleep(delay);
                    }
                    let _ = wake.send(());
                }
            })?;
        Ok(Self {
            start: Instant::now(),
            next_ns: AtomicU64::new(0),
            mbps,
            seeds: None,
            alarms,
        })
    }

    /// Charge the UDP payload, including retransmissions and every GSO segment.
    fn charge(&self, now: Instant, bytes: usize) -> Option<Instant> {
        // A transmit fits in 64 KiB. Nanoseconds fit in u64 for 584 years.
        let elapsed = now.saturating_duration_since(self.start).as_nanos() as u64;
        let until = self
            .seeds
            .as_ref()
            .map_or(0, |s| s.until_ns.load(Ordering::Relaxed));
        let advance = |old: u64| {
            // Keep existing debt. Charge work beyond the window at the base
            // rate even when other connections queued it during the burst.
            let at = old.max(elapsed);
            let seed = at < until && elapsed >= until.saturating_sub(SEED_NS);
            let mbps = if seed { SEED_MBPS } else { self.mbps };
            at.saturating_add((bytes as u64 * 8_000).div_ceil(mbps))
        };
        let old = self
            .next_ns
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                Some(advance(old))
            })
            .expect("the clock always advances");
        let due = advance(old).saturating_sub(CREDIT_NS);
        (due > elapsed).then(|| self.start + Duration::from_nanos(due))
    }

    pub(crate) fn after_send(&self, now: Instant, bytes: usize) -> Option<SendWait> {
        let at = self.charge(now, bytes)?;
        // A short datagram such as an ACK still consumes credit.
        if bytes < 1_200 {
            return None;
        }
        let (wake, wait) = oneshot::channel();
        let alarm = self.alarms.try_send((at, wake)).is_ok().then_some(wait);
        Some(SendWait { at, alarm })
    }
}

/// A connection can have one outstanding send deadline.
pub(crate) struct SendWait {
    pub(crate) at: Instant,
    alarm: Option<oneshot::Receiver<()>>,
}

impl SendWait {
    pub(crate) async fn wait(&mut self) {
        if let Some(alarm) = &mut self.alarm {
            if alarm.await.is_ok() {
                return;
            }
            self.alarm = None;
        }
        // Fall back to the runtime timer if the bounded alarm queue fills.
        zakura_rt::time::sleep_until(zakura_rt::time::Instant::from_std(self.at)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credit_is_bounded_after_idle_and_shared_across_writes() {
        let socket = SocketPacer::start(8_000).unwrap();
        for t in [socket.start, socket.start + Duration::from_secs(2)] {
            assert!(socket.charge(t, 50_000).is_none());
            assert!(socket.charge(t, 60_000).is_none());
            assert!(socket.charge(t, 60_000).is_none());
            assert!(socket.charge(t, 30_000).is_none());
            assert_eq!(
                socket.charge(t, 15_000),
                Some(t + Duration::from_micros(15))
            );
            assert_eq!(
                socket.charge(t, 10_000),
                Some(t + Duration::from_micros(25))
            );
            assert!(socket
                .charge(t + Duration::from_micros(35), 10_000)
                .is_none());
        }
    }

    #[test]
    fn only_private_6600_explicitly_opts_in() {
        use std::ffi::OsStr;
        let one = Some(OsStr::new("1"));
        assert!(PrivateSeedPacing::requested(6_600, true, one));
        assert!(!PrivateSeedPacing::requested(6_600, false, one));
        assert!(!PrivateSeedPacing::requested(6_600, true, None));
        assert!(!PrivateSeedPacing::requested(
            6_600,
            true,
            Some(OsStr::new("0"))
        ));
        assert!(!PrivateSeedPacing::requested(6_200, true, one));
        assert!(!PrivateSeedPacing::requested(7_800, true, one));
    }

    #[test]
    fn seed_window_expires_without_resetting_credit_or_crossing_sockets() {
        let mut origin = SocketPacer::start(BASE_MBPS).unwrap();
        let mut other = SocketPacer::start(BASE_MBPS).unwrap();
        let seed = PrivateSeedPacing::new(origin.start);
        origin.seeds = Some(seed.clone());
        other.seeds = Some(PrivateSeedPacing::new(other.start));
        let t = origin.start;
        let t2 = other.start;
        let sent = 42_900; // exactly 52 µs at 6,600 Mbps and 44 µs at 7,800
        for _ in 0..4 {
            origin.charge(t, sent);
        }
        assert!(seed.begin_at(t));
        assert_eq!(origin.charge(t, sent), Some(t + Duration::from_micros(52)));
        other.charge(t2, sent);
        assert_eq!(other.next_ns.load(Ordering::Relaxed), 52_000);
        assert!(!seed.clone().begin_at(t + Duration::from_millis(379)));
        let before = t + Duration::from_nanos(SEED_NS - 1);
        origin.charge(before, sent);
        assert_eq!(origin.next_ns.load(Ordering::Relaxed), SEED_NS - 1 + 44_000);
        origin.charge(before, sent);
        assert_eq!(origin.next_ns.load(Ordering::Relaxed), SEED_NS - 1 + 96_000);
        origin.charge(t + Duration::from_millis(500), sent);
        assert_eq!(origin.next_ns.load(Ordering::Relaxed), 500_052_000);
        assert!(!seed.begin_at(t + Duration::from_millis(999)));
        assert!(seed.begin_at(t + Duration::from_secs(1)));
        origin.charge(t + Duration::from_secs(1), sent);
        assert_eq!(origin.next_ns.load(Ordering::Relaxed), 1_000_044_000);
    }

    #[test]
    fn concurrent_seed_requests_share_the_deadline_and_debt() {
        let mut pacer = SocketPacer::start(BASE_MBPS).unwrap();
        let seed = PrivateSeedPacing::new(pacer.start);
        pacer.seeds = Some(seed.clone());
        let origin = &pacer;
        let winners = std::thread::scope(|scope| {
            (0..16)
                .map(|_| {
                    scope.spawn(|| {
                        let won = seed.begin_at(origin.start);
                        for _ in 0..100 {
                            origin.charge(origin.start, 42_900);
                        }
                        usize::from(won)
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|job| job.join().unwrap())
                .sum::<usize>()
        });
        assert_eq!(winners, 1);
        assert_eq!(origin.next_ns.load(Ordering::Relaxed), 16 * 100 * 44_000);
    }

    #[tokio::test]
    async fn socket_alarm_resumes_the_sender() {
        let socket = SocketPacer::start(100).unwrap();
        let mut wait = socket.after_send(Instant::now(), 32_000).unwrap();
        let at = wait.at;
        assert!(wait.alarm.is_some());
        wait.wait().await;
        assert!(Instant::now() >= at);
        let mut fallback = SendWait {
            at: Instant::now() + Duration::from_millis(2),
            alarm: None,
        };
        fallback.wait().await;
        assert!(Instant::now() >= fallback.at);
    }
}

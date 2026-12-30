//! Private counters for the 256 MB transport experiment.
//! Controller callbacks report ACK batches after QUIC processes each ACK.
//! A batch can acknowledge older sends than a previous batch. This tells us
//! the order of ACK evidence, without exposing raw packet numbers.

use quinn_proto::ConnectionStats;
use std::{net::SocketAddr, time::Instant};
use zakura_rt::sync::counter::{AtomicU64, Ordering::Relaxed};

#[derive(Debug)]
pub(crate) struct GapProbe(Option<Box<AckCounters>>);

impl Default for GapProbe {
    fn default() -> Self {
        let enabled = crate::config::private_reordering()
            && std::env::var_os("WAVE_QUIC_GAPS").as_deref() == Some(std::ffi::OsStr::new("1"));
        Self(enabled.then(Box::default))
    }
}

#[derive(Debug, Default)]
struct AckCounters {
    batches: AtomicU64,
    packets: AtomicU64,
    late: AtomicU64,
    late_ms: AtomicU64,
    late_max: AtomicU64,
    wait_us: AtomicU64,
    wait_max: AtomicU64,
    wait_1ms: AtomicU64,
    wait_5ms: AtomicU64,
    wait_20ms: AtomicU64,
}

impl GapProbe {
    pub(crate) fn history(&self) -> Option<Box<AckHistory>> {
        self.0.as_ref().map(|_| Box::default())
    }

    pub(crate) fn driver(&self) -> Option<Box<DriverGaps>> {
        self.0.as_ref().map(|_| Box::default())
    }
}

#[derive(Default, Clone)]
pub(crate) struct AckHistory {
    through: Option<Instant>,
    newest: Option<Instant>,
    packets: u64,
    late: u64,
    late_ms: u64,
    late_max: u64,
}

impl AckHistory {
    /// Only compare against completed batches. One ACK can cover many ranges.
    pub(crate) fn ack(&mut self, sent: Instant) {
        self.packets += 1;
        self.newest = Some(self.newest.map_or(sent, |t| t.max(sent)));
        if let Some(high) = self.through.filter(|t| *t > sent) {
            let us = high.duration_since(sent).as_micros() as u64;
            self.late += 1;
            self.late_ms += u64::from(us >= 1_000);
            self.late_max = self.late_max.max(us);
        }
    }

    pub(crate) fn end(&mut self, probe: &GapProbe, arrival: Instant, processed: Instant) {
        let Some(c) = &probe.0 else { return };
        let wait = processed.saturating_duration_since(arrival).as_micros() as u64;
        c.batches.fetch_add(1, Relaxed);
        c.packets.fetch_add(self.packets, Relaxed);
        if self.late != 0 {
            c.late.fetch_add(self.late, Relaxed);
            c.late_ms.fetch_add(self.late_ms, Relaxed);
            c.late_max.fetch_max(self.late_max, Relaxed);
        }
        c.wait_us.fetch_add(wait, Relaxed);
        c.wait_max.fetch_max(wait, Relaxed);
        if wait >= 1_000 {
            c.wait_1ms.fetch_add(1, Relaxed);
        }
        if wait >= 5_000 {
            c.wait_5ms.fetch_add(1, Relaxed);
        }
        if wait >= 20_000 {
            c.wait_20ms.fetch_add(1, Relaxed);
        }
        *self = Self {
            through: self.through.max(self.newest),
            ..Self::default()
        };
    }
}

#[derive(Default)]
pub(crate) struct DriverGaps {
    pub(crate) queue_peak: usize,
    timers: u64,
    pending: u64,
    timer_lost: u64,
    timer_bytes: u64,
    timer_pending_lost: u64,
    timer_peak: usize,
}

impl DriverGaps {
    pub(crate) fn timer(&mut self, queued: usize, lost: u64, bytes: u64) {
        self.timers += 1;
        self.timer_lost += lost;
        self.timer_bytes += bytes;
        if queued != 0 {
            self.pending += 1;
            self.timer_pending_lost += lost;
            self.timer_peak = self.timer_peak.max(queued);
        }
    }

    pub(crate) fn log(
        &self,
        probe: &GapProbe,
        stats: &ConnectionStats,
        remote: SocketAddr,
        conn: usize,
        queued: usize,
        dropped: u64,
    ) {
        let Some(c) = &probe.0 else { return };
        tracing::debug!(target: "bpv1_stage", %remote, conn,
            tx_bytes = stats.udp_tx.bytes, rx_bytes = stats.udp_rx.bytes,
            queued, queue_peak = self.queue_peak, queue_drops = dropped,
            lost = stats.path.lost_packets, lost_bytes = stats.path.lost_bytes,
            timer_lost = self.timer_lost, timer_bytes = self.timer_bytes,
            timer_pending_lost = self.timer_pending_lost, timers = self.timers,
            pending = self.pending, timer_peak = self.timer_peak,
            rx_acks = stats.frame_rx.acks, tx_acks = stats.frame_tx.acks,
            ack_batches = c.batches.load(Relaxed), ack_packets = c.packets.load(Relaxed),
            late = c.late.load(Relaxed), late_ms = c.late_ms.load(Relaxed),
            late_max_us = c.late_max.load(Relaxed), wait_us = c.wait_us.load(Relaxed),
            wait_max_us = c.wait_max.load(Relaxed), wait_1ms = c.wait_1ms.load(Relaxed),
            wait_5ms = c.wait_5ms.load(Relaxed), wait_20ms = c.wait_20ms.load(Relaxed),
            "quic_gaps");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn ack_order_uses_previous_batches_and_ignores_equal_send_times() {
        let probe = GapProbe(Some(Box::default()));
        let t = Instant::now();
        let ms = |n| t + Duration::from_millis(n);
        let mut h = probe.history().unwrap();
        h.ack(ms(7));
        h.ack(ms(2));
        h.end(&probe, ms(8), ms(9));
        h.ack(ms(7));
        h.ack(ms(4));
        h.ack(ms(7) - Duration::from_micros(20));
        h.end(&probe, ms(10), ms(15));
        h.ack(ms(5));
        h.end(&probe, ms(20), ms(41));
        let c = probe.0.unwrap();
        assert_eq!(c.packets.load(Relaxed), 6);
        assert_eq!(c.batches.load(Relaxed), 3);
        assert_eq!(c.late.load(Relaxed), 3);
        assert_eq!(c.late_ms.load(Relaxed), 2);
        assert_eq!(c.late_max.load(Relaxed), 3_000);
        assert_eq!(c.wait_us.load(Relaxed), 27_000);
        assert_eq!(c.wait_max.load(Relaxed), 21_000);
        assert_eq!(c.wait_1ms.load(Relaxed), 3);
        assert_eq!(c.wait_5ms.load(Relaxed), 2);
        assert_eq!(c.wait_20ms.load(Relaxed), 1);
    }

    #[test]
    fn timer_counts_only_new_declarations_and_distinguishes_pending_input() {
        let mut g = DriverGaps::default();
        g.timer(0, 3, 3000);
        g.timer(1400, 0, 0);
        g.timer(2800, 2, 2300);
        assert_eq!((g.timers, g.pending, g.timer_peak), (3, 2, 2800));
        assert_eq!(
            (g.timer_lost, g.timer_bytes, g.timer_pending_lost),
            (5, 5300, 2)
        );
        let disabled = GapProbe(None);
        assert!(disabled.history().is_none() && disabled.driver().is_none());
    }
}

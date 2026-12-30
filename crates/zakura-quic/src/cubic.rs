//! CUBIC congestion control per RFC 9438 (CTRL-3).
//!
//! `quinn-proto` 0.11's `Cubic` measures the congestion-avoidance epoch from
//! the last congestion event in wall-clock time. Zakura's connections sit
//! idle for seconds between blocks, so by the next burst that epoch has run
//! far past `K` and every ACK adds a full datagram to the window: the window
//! doubles each round trip inside congestion avoidance until the burst loses
//! packets again. RFC 9438 §5.8 says the epoch must exclude time the sender
//! was application-limited, and §4.2 caps growth at half the window per
//! round trip. This controller does both. QP-4 forbids a fork, so it lives
//! here and plugs into `quinn-proto`'s `Controller` trait.
//!
//! Zakura's connections are also rate-limited almost all the time, so few
//! ACKs may grow the window while every loss cuts it. Rare losses then ratchet
//! the window down, and the pacer spreads each block's first message over
//! several round trips. RFC 9438 §4.6 points such senders to RFC 7661, which
//! says when a partly used window may grow (§4.3) and how to replace a window
//! that went unvalidated for too long (§4.4.3). This controller follows both
//! rules, and keeps RFC 9438 §4.6's reduction on loss.

use std::{
    any::Any,
    sync::Arc,
    time::{Duration, Instant},
};

use quinn_proto::{
    congestion::{Controller, ControllerFactory, ControllerMetrics},
    RttEstimator,
};

/// Multiplicative window decrease factor (RFC 9438 §4.6).
const BETA_CUBIC: f64 = 0.7;

/// Cubic scaling constant, in segments per second cubed (RFC 9438 §4.2).
const C_CUBIC: f64 = 0.4;

/// Reno-friendly additive increase while `W_est < W_max` (RFC 9438 §4.3).
const ALPHA_CUBIC: f64 = 3.0 * (1.0 - BETA_CUBIC) / (1.0 + BETA_CUBIC);

/// The most the target window may exceed the current one, as a fraction of
/// it, so the window grows at most 1.5× per round trip (RFC 9438 §4.2).
const MAX_TARGET_GROWTH: f64 = 1.5;

/// The least time RFC 7661 §4.2 keeps a `pipeACK` sample.
const PIPE_ACK_PERIOD: Duration = Duration::from_secs(1);

/// How long a window may go unvalidated before [`Cubic::reset_unvalidated`]
/// replaces it (RFC 7661 §4.4.3's NVP). RFC 7661 allows up to five minutes. On
/// an 80-node fleet a connection saw a loss every one to ten minutes, so a
/// five-minute period would rarely end before the next loss.
const NON_VALIDATED_PERIOD: Duration = Duration::from_secs(60);

/// Builds [`Cubic`] controllers.
#[derive(Clone, Debug)]
pub(crate) struct CubicConfig {
    /// Congestion window a new connection starts with (CTRL-4).
    pub(crate) initial_window: u64,
    /// Floor for loss reductions, if set (CTRL-41). Persistent
    /// congestion still drops to two datagrams (RFC 9002 §7.6.2).
    pub(crate) min_window: Option<u64>,
}

impl ControllerFactory for CubicConfig {
    fn build(self: Arc<Self>, _now: Instant, current_mtu: u16) -> Box<dyn Controller> {
        Box::new(Cubic::new(self, current_mtu))
    }
}

/// RFC 7661 §4.2's `pipeACK`: the most data the path recently acknowledged
/// within one round trip.
#[derive(Clone, Copy, Debug, Default)]
struct PipeAck {
    /// When the current round trip began, and the bytes ACKed since.
    round: Option<(Instant, u64)>,
    /// The largest sample, and when it was measured.
    largest: Option<(u64, Instant)>,
}

impl PipeAck {
    /// Counts `bytes` ACKed at `now` and returns `pipeACK`.
    ///
    /// A sample that expires gives way to the current round trip's, so
    /// `pipeACK` never exceeds the largest sample of the period.
    fn on_ack(&mut self, now: Instant, bytes: u64, rtt: Duration) -> u64 {
        let sample = match self.round {
            Some((start, acked)) if now.saturating_duration_since(start) < rtt => {
                self.round = Some((start, acked.saturating_add(bytes)));
                acked.saturating_add(bytes)
            }
            _ => {
                self.round = Some((now, bytes));
                bytes
            }
        };
        let period = PIPE_ACK_PERIOD.max(3 * rtt);
        match self.largest {
            Some((largest, at))
                if largest > sample && now.saturating_duration_since(at) <= period =>
            {
                largest
            }
            _ => {
                self.largest = Some((sample, now));
                sample
            }
        }
    }
}

/// An RFC 9438 CUBIC controller whose epoch excludes idle time.
#[derive(Clone, Debug)]
pub(crate) struct Cubic {
    config: Arc<CubicConfig>,
    /// Bytes that may be in flight.
    window: u64,
    /// Slow start runs while the window is below this.
    ssthresh: u64,
    /// When the current recovery period began. ACKs and losses of packets sent
    /// before it don't change the window.
    recovery_start: Option<Instant>,
    /// Start of the congestion-avoidance epoch, moved forward by each idle
    /// period so the epoch counts only time spent sending.
    epoch_start: Option<Instant>,
    /// Time of the last congestion-controlled ACK.
    last_ack: Option<Instant>,
    /// Time when ACK processing first found the path drained.
    idle_since: Option<Instant>,
    /// Window before the last reduction, in bytes.
    w_max: f64,
    /// Seconds the cubic function takes to grow back to `w_max`.
    k: f64,
    /// The Reno-friendly window estimate, in bytes (RFC 9438 §4.3).
    w_est: f64,
    /// Window growth owed but not yet applied, in bytes.
    pending_increase: f64,
    /// How much of the window the path recently carried.
    pipe_ack: PipeAck,
    /// Since when ACKs have validated less than half the window.
    unvalidated_since: Option<Instant>,
    current_mtu: u64,
    /// The private two-tier experiment sizes a floor for long paths.
    wan_floor: Option<u64>,
    regional_floor: bool,
}

impl Cubic {
    fn new(config: Arc<CubicConfig>, current_mtu: u16) -> Self {
        // Preserve the normal small-window handshake when the operator
        // has not requested a minimum congestion window.
        let regional_floor = config.min_window.is_some() && crate::config::private_reordering();
        Self {
            window: config.initial_window,
            ssthresh: u64::MAX,
            recovery_start: None,
            epoch_start: None,
            last_ack: None,
            idle_since: None,
            w_max: 0.0,
            k: 0.0,
            w_est: 0.0,
            pending_increase: 0.0,
            pipe_ack: PipeAck::default(),
            unvalidated_since: None,
            current_mtu: u64::from(current_mtu),
            regional_floor,
            wan_floor: (!cfg!(zakura_sim)
                && option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
                && (regional_floor
                    || std::env::var_os("WAVE_QUIC_WAN").as_deref()
                        == Some(std::ffi::OsStr::new("1"))))
            .then_some(0),
            config,
        }
    }

    /// The smallest window RFC 9002 allows.
    fn minimum_window(&self) -> u64 {
        2 * self.current_mtu
    }

    /// Floor for a non-persistent loss reduction.
    fn loss_floor(&self) -> u64 {
        self.config
            .min_window
            .unwrap_or(0)
            .max(self.minimum_window())
            .max(self.wan_floor.unwrap_or(0))
    }

    /// On the private mesh a 1 MiB floor sustains only 34 Mbps at 250 ms RTT.
    /// Budget 105 Mbps for one long link and 6 ms for ACK and scheduling delay.
    /// The minimum RTT keeps temporary queueing from raising this floor.
    fn update_wan_floor(&mut self, min_rtt: Duration) {
        if self.wan_floor.is_none() {
            return;
        }
        let mbps = if min_rtt >= Duration::from_millis(80) {
            105
        } else if self.regional_floor {
            // A 15-holder proposer needs 340 Mbps per path at 5.1 Gbps.
            // Leave room for retransmissions on 38–60 ms regional links.
            420
        } else {
            0
        };
        // Cap this experiment at 3.5 MiB per path.
        let target = ((min_rtt.as_micros() + 6_000) * mbps / 8).min(3_670_016) as u64;
        self.wan_floor = Some(target);
        // Persistent congestion still requires a fresh slow start.
        if self.window >= self.config.min_window.unwrap_or(self.config.initial_window) {
            self.window = self.window.max(target);
        }
    }

    fn in_recovery(&self, sent: Instant) -> bool {
        self.recovery_start.is_some_and(|start| sent <= start)
    }

    /// `W_cubic(t)` in bytes for `t` seconds into the epoch (RFC 9438 §4.2).
    fn w_cubic(&self, t: f64) -> f64 {
        C_CUBIC * (t - self.k).powi(3) * self.mss() + self.w_max
    }

    fn mss(&self) -> f64 {
        // Datagram sizes fit in 16 bits, well inside f64's exact range.
        self.current_mtu as f64
    }

    /// Starts a congestion-avoidance epoch at `now` (RFC 9438 §4.2, §4.8).
    fn start_epoch(&mut self, now: Instant) {
        // Windows stay far below 2^53 bytes, where f64 holds every integer.
        let window = self.window as f64;
        self.epoch_start = Some(now);
        self.w_est = window;
        self.pending_increase = 0.0;
        if window < self.w_max {
            self.k = ((self.w_max - window) / self.mss() / C_CUBIC).cbrt();
        } else {
            self.w_max = window;
            self.k = 0.0;
        }
    }

    /// Handles `bytes` ACKed at `now` from packets sent at `sent`, with `rtt`
    /// the smoothed round-trip time.
    ///
    /// `quinn-proto` judges `app_limited` when the ACK arrives. A burst that
    /// fits the window has left by then, so its ACKs all count as limited.
    /// RFC 7661 §4.3 judges the window by what the path carried instead: a
    /// round trip that delivered at least half the window validates it, and
    /// the standard rules then apply.
    fn ack(&mut self, now: Instant, sent: Instant, bytes: u64, app_limited: bool, rtt: Duration) {
        let recovering = self.in_recovery(sent);
        // RFC 7661 §4.2: ACKs during recovery are no sample.
        let validated =
            !recovering && self.pipe_ack.on_ack(now, bytes, rtt) >= self.window.div_ceil(2);
        let app_limited = app_limited && !validated;
        let last_ack = self.last_ack.replace(now);
        let drained = self.idle_since.take();
        // An application-limited ACK earns no epoch time. For a busy sender,
        // exclude only the interval between draining the path and sending again.
        let pause = if app_limited {
            last_ack.map(|last| now.saturating_duration_since(last))
        } else {
            drained.map(|idle| sent.saturating_duration_since(idle))
        };
        if let (Some(start), Some(pause)) = (&mut self.epoch_start, pause) {
            *start += pause.min(now.saturating_duration_since(*start));
        }
        if recovering {
            return;
        }
        if validated {
            self.unvalidated_since = None;
        } else {
            self.reset_unvalidated(now);
        }
        if app_limited {
            return;
        }
        if self.window < self.ssthresh {
            self.window = self.window.saturating_add(bytes);
        } else {
            self.congestion_avoidance(now, bytes, rtt);
        }
    }

    /// Replaces a window that no round trip validated for a whole
    /// [`NON_VALIDATED_PERIOD`], as RFC 7661 §4.4.3 requires.
    ///
    /// Old measurements say little about the path now, so the sender halves a
    /// large window, and may start again from the initial window as a new
    /// connection would.
    fn reset_unvalidated(&mut self, now: Instant) {
        let since = *self.unvalidated_since.get_or_insert(now);
        if now.saturating_duration_since(since) < NON_VALIDATED_PERIOD {
            return;
        }
        self.unvalidated_since = Some(now);
        self.ssthresh = self.ssthresh.max(self.window / 4 * 3);
        self.window = (self.window / 2).max(self.config.initial_window);
        self.epoch_start = None;
    }

    fn congestion_avoidance(&mut self, now: Instant, bytes: u64, rtt: Duration) {
        let epoch_start = match self.epoch_start {
            Some(start) => start,
            None => {
                self.start_epoch(now);
                now
            }
        };
        // Windows and ACKed byte counts stay far below 2^53.
        let window = self.window as f64;
        let acked = bytes as f64;
        let t = now.saturating_duration_since(epoch_start).as_secs_f64();

        let alpha = if self.w_est < self.w_max {
            ALPHA_CUBIC
        } else {
            1.0
        };
        self.w_est += alpha * acked / window * self.mss();

        if self.w_cubic(t) < self.w_est {
            // Reno-friendly region: follow W_est, which grows by at most one
            // datagram per window ACKed. W_est is positive and below 2^53.
            self.window = self.window.max(self.w_est as u64);
            return;
        }
        let target = self
            .w_cubic(t + rtt.as_secs_f64())
            .clamp(window, MAX_TARGET_GROWTH * window);
        self.pending_increase += (target - window) / window * acked;
        // Grow by whole datagrams, as RFC 9002 §7.3.3 counts the window.
        while self.pending_increase >= self.mss() {
            self.window += self.current_mtu;
            self.pending_increase -= self.mss();
        }
    }
}

impl Controller for Cubic {
    fn on_ack(
        &mut self,
        now: Instant,
        sent: Instant,
        bytes: u64,
        app_limited: bool,
        rtt: &RttEstimator,
    ) {
        if self.wan_floor.is_some() {
            // Quinn reports the first ACK before it replaces the 333 ms
            // initial estimate. Its observed delay bounds that estimate.
            self.update_wan_floor(rtt.min().min(now.saturating_duration_since(sent)));
        }
        self.ack(now, sent, bytes, app_limited, rtt.get());
    }

    fn on_end_acks(
        &mut self,
        now: Instant,
        in_flight: u64,
        _app_limited: bool,
        _largest_packet_num_acked: Option<u64>,
    ) {
        if in_flight == 0 {
            self.idle_since.get_or_insert(now);
        }
    }

    fn on_congestion_event(
        &mut self,
        now: Instant,
        sent: Instant,
        is_persistent_congestion: bool,
        _lost_bytes: u64,
    ) {
        if self.in_recovery(sent) {
            return;
        }
        self.recovery_start = Some(now);
        self.epoch_start = None;
        self.pending_increase = 0.0;
        // RFC 7661 §4.4.1: samples from before the loss validate nothing.
        self.pipe_ack = PipeAck::default();
        self.unvalidated_since = None;

        // Windows stay far below 2^53 bytes, where f64 holds every integer.
        let window = self.window as f64;
        // Fast convergence (RFC 9438 §4.7).
        self.w_max = if window < self.w_max {
            window * (1.0 + BETA_CUBIC) / 2.0
        } else {
            window
        };
        // The product is below `window`, a u64, so the cast doesn't overflow.
        self.ssthresh = ((window * BETA_CUBIC) as u64).max(self.loss_floor().min(self.window));
        self.window = self.ssthresh;

        if is_persistent_congestion {
            // RFC 9002 §7.6.2: collapse to the minimum window and restart slow
            // start, ignoring the configured floor.
            self.recovery_start = None;
            self.window = self.minimum_window();
        }
    }

    fn on_mtu_update(&mut self, new_mtu: u16) {
        self.current_mtu = u64::from(new_mtu);
        self.window = self.window.max(self.minimum_window());
    }

    fn window(&self) -> u64 {
        self.window
    }

    fn metrics(&self) -> ControllerMetrics {
        let mut metrics = ControllerMetrics::default();
        metrics.congestion_window = self.window;
        metrics.ssthresh = Some(self.ssthresh);
        metrics
    }

    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(self.clone())
    }

    fn initial_window(&self) -> u64 {
        self.config.initial_window
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MTU: u16 = 1452;
    const KIB: u64 = 1024;
    const RTT: Duration = Duration::from_millis(100);

    fn cubic(min_window: Option<u64>) -> Cubic {
        Cubic::new(
            Arc::new(CubicConfig {
                initial_window: 200 * KIB,
                min_window,
            }),
            MTU,
        )
    }

    #[test]
    fn private_wan_floor_bounds_long_paths_and_respects_persistent_loss() {
        let mut cc = cubic(Some(1024 * KIB));
        cc.wan_floor = Some(0);
        cc.window = 2048 * KIB;
        cc.update_wan_floor(Duration::from_millis(5));
        assert_eq!(cc.loss_floor(), 1024 * KIB);
        cc.update_wan_floor(Duration::from_millis(250));
        assert_eq!(cc.window(), 3_360_000);
        let now = Instant::now();
        lose(&mut cc, now);
        assert_eq!(cc.window(), 3_360_000);
        cc.update_wan_floor(Duration::from_secs(5));
        assert_eq!(cc.loss_floor(), 3584 * KIB);
        cc.on_congestion_event(now + RTT, now + RTT, true, 1_452);
        cc.update_wan_floor(Duration::from_millis(230));
        assert_eq!(cc.window(), cc.minimum_window());
        cc.wan_floor = None;
        cc.update_wan_floor(Duration::from_millis(250));
        assert_eq!(cc.loss_floor(), 1024 * KIB);
    }

    #[test]
    fn regional_floor_covers_a_fifteen_holder_fanout() {
        let mut cc = cubic(Some(1024 * KIB));
        cc.wan_floor = Some(0);
        cc.regional_floor = true;
        cc.window = 2048 * KIB;
        cc.update_wan_floor(Duration::from_millis(38));
        assert_eq!(cc.loss_floor(), 2_310_000);
        lose(&mut cc, Instant::now());
        assert_eq!(cc.window(), 2_310_000);
        cc.update_wan_floor(Duration::from_millis(60));
        assert_eq!(cc.loss_floor(), 3_465_000);
        cc.update_wan_floor(Duration::from_millis(120));
        assert_eq!(cc.loss_floor(), 1_653_750);
        cc.update_wan_floor(Duration::from_millis(1));
        assert_eq!(cc.loss_floor(), 1024 * KIB);
        cc.regional_floor = false;
        cc.update_wan_floor(Duration::from_millis(38));
        assert_eq!(cc.loss_floor(), 1024 * KIB);
    }

    /// Sends and ACKs one window's worth of datagrams over one round trip,
    /// with the sender window-limited throughout. Returns the time it ends.
    fn round_trip(cc: &mut Cubic, start: Instant) -> Instant {
        let packets = cc.window() / u64::from(MTU);
        for i in 0..packets {
            cc.on_sent(start, u64::from(MTU), i);
        }
        let now = start + RTT;
        for _ in 0..packets {
            cc.ack(now, start, u64::from(MTU), false, RTT);
        }
        cc.on_end_acks(now, 0, false, None);
        now
    }

    /// Puts `cc` into congestion avoidance after a loss at `now`.
    fn lose(cc: &mut Cubic, now: Instant) {
        cc.on_congestion_event(now, now, false, u64::from(MTU));
    }

    /// RFC 9438 §5.8: idle time between bursts doesn't count toward the
    /// epoch. `quinn-proto` 0.11's `Cubic` counts it and roughly doubles
    /// this window in the one round trip after the gap.
    #[test]
    fn idle_gap_does_not_advance_the_epoch() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        lose(&mut cc, t0);
        assert_eq!(cc.window(), 140 * KIB);
        let t1 = round_trip(&mut cc, t0 + Duration::from_millis(1));
        let before = cc.window();

        // 25 seconds idle, then one window-limited round trip.
        round_trip(&mut cc, t1 + Duration::from_secs(25));
        assert!(
            cc.window() < 155 * KIB,
            "window grew from {before} to {} after an idle gap",
            cc.window()
        );
    }

    /// Packets that are never ACKed, such as ACK-only packets, don't hide an
    /// idle period from the controller.
    #[test]
    fn unacked_sends_during_idle_do_not_hide_it() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        lose(&mut cc, t0);
        let t1 = round_trip(&mut cc, t0 + Duration::from_millis(1));
        for i in 1..=25 {
            cc.on_sent(t1 + Duration::from_secs(i), 50, 0);
        }
        round_trip(&mut cc, t1 + Duration::from_secs(25));
        assert!(cc.window() < 155 * KIB, "window {}", cc.window());
    }

    /// Sends one datagram per round trip for `rounds` round trips, each
    /// drained before the next. Returns the time the last one ends.
    fn trickle(cc: &mut Cubic, start: Instant, rounds: u32) -> Instant {
        for round in 0..rounds {
            let sent = start + round * RTT;
            cc.on_sent(sent, u64::from(MTU), 0);
            cc.ack(sent + RTT, sent, u64::from(MTU), true, RTT);
            cc.on_end_acks(sent + RTT, 0, true, None);
        }
        start + rounds * RTT
    }

    /// Sends `bytes` at once and ACKs them one round trip later, when the
    /// sender has nothing left to send. Returns the time the ACKs arrive.
    fn burst(cc: &mut Cubic, start: Instant, bytes: u64) -> Instant {
        for _ in 0..bytes.div_ceil(u64::from(MTU)) {
            cc.ack(start + RTT, start, u64::from(MTU), true, RTT);
        }
        start + RTT
    }

    /// Small sends that each drain before the next one add at most RFC 7661's
    /// sampling period to the epoch, however long they go on.
    #[test]
    fn sparse_sends_do_not_advance_the_epoch() {
        let window_after = |rounds| {
            let t0 = Instant::now();
            let mut cc = cubic(None);
            lose(&mut cc, t0);
            let busy = round_trip(&mut cc, t0 + Duration::from_millis(1));
            let quiet = trickle(&mut cc, busy, rounds);
            round_trip(&mut cc, quiet);
            cc.window()
        };
        assert_eq!(window_after(400), window_after(11));
        assert!(window_after(400) < 175 * KIB, "{}", window_after(400));
    }

    /// RFC 7661 §4.3: a burst that uses at least half the window grows it,
    /// although the sender has nothing left to send when the ACKs arrive. A
    /// smaller burst doesn't.
    #[test]
    fn a_burst_of_half_the_window_grows_it() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        let now = burst(&mut cc, t0, 90 * KIB);
        assert_eq!(cc.window(), 200 * KIB);
        burst(&mut cc, now + Duration::from_secs(5), 110 * KIB);
        assert!(cc.window() > 200 * KIB);
        // Growth ends once the burst is less than half the window.
        let mut now = now;
        for _ in 0..20 {
            now = burst(&mut cc, now + Duration::from_secs(5), 110 * KIB);
        }
        assert!(cc.window() <= 2 * 110 * KIB + 110 * KIB);
    }

    /// RFC 7661 §4.4.3: a loss cuts a rate-limited sender's window, and the
    /// window returns to the initial one after a whole period without another
    /// loss. ACKs that arrive while the pacer holds a small burst back, which
    /// aren't application-limited, don't restart the period.
    #[test]
    fn an_unvalidated_window_returns_to_the_initial_window() {
        let rounds = 600; // One NON_VALIDATED_PERIOD at RTT per round trip.
        let t0 = Instant::now();
        let mut cc = cubic(None);
        lose(&mut cc, t0);
        let now = trickle(&mut cc, t0 + RTT, rounds / 2);
        cc.ack(now, now - RTT, u64::from(MTU), false, RTT);
        let now = trickle(&mut cc, now, rounds / 2);
        assert_eq!(cc.window() / KIB, 140);
        let now = trickle(&mut cc, now, 1);
        assert_eq!(cc.window(), 200 * KIB);

        // Another loss restarts the period.
        lose(&mut cc, now);
        let now = trickle(&mut cc, now + RTT, rounds - 1);
        lose(&mut cc, now);
        trickle(&mut cc, now + RTT, rounds);
        assert_eq!(cc.window() / KIB, 98);
    }

    /// RFC 7661 §4.4.3: a window above the initial one that goes unvalidated
    /// halves each period, down to the initial window.
    #[test]
    fn a_large_unvalidated_window_halves() {
        let mut cc = cubic(None);
        cc.window = 1000 * KIB;
        cc.ssthresh = 600 * KIB;
        let now = trickle(&mut cc, Instant::now(), 601);
        assert_eq!(cc.window(), 500 * KIB);
        assert_eq!(cc.ssthresh, 750 * KIB);
        let now = trickle(&mut cc, now, 600);
        assert_eq!(cc.window(), 250 * KIB);
        trickle(&mut cc, now, 1200);
        assert_eq!(cc.window(), 200 * KIB);
    }

    /// RFC 9438 §4.2: even long after the last loss, one round trip grows
    /// the window by at most half and one ACK by at most one datagram.
    #[test]
    fn growth_is_capped_per_ack_and_per_round_trip() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        lose(&mut cc, t0);
        let mut now = t0 + Duration::from_millis(1);
        // A minute of continuous window-limited sending.
        while now < t0 + Duration::from_secs(60) {
            now = round_trip(&mut cc, now);
        }
        let start = cc.window();
        let packets = start / u64::from(MTU);
        for _ in 0..packets {
            let before = cc.window();
            cc.ack(now + RTT, now, u64::from(MTU), false, RTT);
            assert!(cc.window() - before <= u64::from(MTU));
        }
        assert!(cc.window() <= start + start / 2);
    }

    /// Without loss, the window still converges back to `W_max` and beyond.
    #[test]
    fn window_regrows_past_the_last_maximum() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        lose(&mut cc, t0);
        let mut now = t0 + Duration::from_millis(1);
        while now < t0 + Duration::from_secs(30) {
            now = round_trip(&mut cc, now);
        }
        assert!(cc.window() > 200 * KIB, "window {}", cc.window());
    }

    /// CTRL-41: losses never take the window below the floor, but persistent
    /// congestion still collapses it to two datagrams.
    #[test]
    fn floor_holds_except_under_persistent_congestion() {
        let t0 = Instant::now();
        let mut cc = cubic(Some(160 * KIB));
        let mut now = t0;
        for _ in 0..10 {
            now += RTT;
            lose(&mut cc, now);
            assert_eq!(cc.window(), 160 * KIB);
        }
        now += RTT;
        cc.on_congestion_event(now, now, true, u64::from(MTU));
        assert_eq!(cc.window(), 2 * u64::from(MTU));
    }

    #[test]
    fn loss_below_the_floor_keeps_the_current_window() {
        let mut cc = cubic(Some(256 * KIB));
        lose(&mut cc, Instant::now());
        assert_eq!(cc.window(), 200 * KIB);
    }

    #[test]
    fn consecutive_busy_round_trips_keep_the_epoch_start() {
        let mut cc = cubic(None);
        let now = Instant::now();
        lose(&mut cc, now);
        let drained = round_trip(&mut cc, now + RTT);
        let epoch = cc.epoch_start.unwrap();
        round_trip(&mut cc, drained);
        assert_eq!(cc.epoch_start, Some(epoch));
    }

    /// Slow start grows by the bytes ACKed, and losses of packets sent
    /// before recovery began don't cut the window again.
    #[test]
    fn slow_start_and_recovery_match_rfc_9002() {
        let t0 = Instant::now();
        let mut cc = cubic(None);
        cc.ack(t0 + RTT, t0, 10_000, false, RTT);
        assert_eq!(cc.window(), 200 * KIB + 10_000);
        cc.ack(t0 + RTT, t0, 10_000, true, RTT);
        assert_eq!(cc.window(), 200 * KIB + 10_000);

        let loss = t0 + 2 * RTT;
        lose(&mut cc, loss);
        let after = cc.window();
        cc.on_congestion_event(loss + RTT, loss, false, u64::from(MTU));
        assert_eq!(cc.window(), after);
        cc.ack(loss + RTT, loss, 10_000, false, RTT);
        assert_eq!(cc.window(), after);
    }
}

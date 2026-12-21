//! Pure byte-bounded write budgeting and connection-level output-stall policy.
//!
//! Three orthogonal layers protect a node from peers that stop reading
//! responses or trickle-read across multi-frame responses:
//!
//! 1. **Byte-bounded write lifetime ([`WriteBudget`], [`response_write_budget`])**:
//!    A leaky-bucket time credit shared across consecutive writes on a stream
//!    (and across all frames plus `flush()` of a one-shot response). Each frame
//!    earns transfer time proportional to its wire bytes at
//!    [`RESPONSE_MIN_READ_RATE_BYTES_PER_SEC`] (`100 KB/s`) with nanosecond
//!    precision, never banking above the stream's base timeout, so a trickle
//!    reader cannot stretch an `N`-frame response to `N × base_timeout` while
//!    a conformant reader at or above `100 KB/s` (including full 2 MiB
//!    `block_sync` frames) never runs out of budget.
//! 2. **Connection-level repeat output-stall escalation ([`OutputStallMachine::on_write_timeout`])**:
//!    A single write timeout stays neutral and tolerates an ordinary regulation
//!    pause; concurrent timeouts from the same pause coalesce into one episode
//!    (without advancing the episode timestamp, preventing unbounded chaining);
//!    local `send_window` priority starvation (per-stream
//!    [`SendStream::is_send_window_starved`], no `DATA_BLOCKED`, and both
//!    connection-wide `accepted_send_bytes` and `acked_bytes` at or above
//!    `100 KB/s`) is filtered out without being poisoned by an unrelated
//!    stream's `MAX_STREAM_DATA`; a second distinct stall episode within the
//!    local `quic_idle_timeout` window closes the connection neutrally with
//!    [`CloseOutcome::OUTPUT_STALL`].
//! 3. **Connection-wide zero-progress send-stall watchdog ([`OutputStallMachine::observe_load`])**:
//!    Anchors a `3 × OUTBOUND_STREAM_WRITE_TIMEOUT` (capped at the local
//!    `quic_idle_timeout`) observation window while outbound streams remain
//!    blocked connection-wide, without resetting on 1-byte `MAX_DATA` or
//!    1-packet ACK trickles. Closes neutrally on (a) `DATA_BLOCKED` stall or
//!    sub-floor `MAX_DATA` trickle, (b) blackhole with zero ACKs and live
//!    `bytes_in_flight > 0`, or (c) congested connection-wide `cwnd`/`send_window`
//!    ACK trickle (`bytes_in_flight >= min(cwnd, send_window) / 2` and
//!    `delta_acked < min_rate_bytes(elapsed)`). Uncongested app-limited
//!    siblings beside an opted-out `tx-relay` stream blocked on `MAX_STREAM_DATA`
//!    stay open, and idle connections never arm the timer.
//!
//! [`CloseOutcome::OUTPUT_STALL`]: crate::zakura::CloseOutcome::OUTPUT_STALL
//! [`SendStream::is_send_window_starved`]: zakura_quic::SendStream::is_send_window_starved

use std::time::Duration;

use zakura_quic::ConnLoad;
use zakura_rt::{
    sync::{mpsc, watch},
    time::Instant,
};

use super::OUTBOUND_STREAM_WRITE_TIMEOUT;

/// Minimum outbound read rate (`100 KB/s`) expected of a conformant peer when
/// sizing byte-bounded response write lifetimes and filtering local priority
/// starvation.
///
/// Matches BPv1's `REQUEST_MIN_RATE_BPS` and `tx-relay`'s `MIN_RATE`.
pub(crate) const RESPONSE_MIN_READ_RATE_BYTES_PER_SEC: u64 = 100_000;

const _: () = assert!(
    RESPONSE_MIN_READ_RATE_BYTES_PER_SEC == crate::zakura::bpv1::peer::REQUEST_MIN_RATE_BPS
);
const _: () =
    assert!(RESPONSE_MIN_READ_RATE_BYTES_PER_SEC == crate::zakura::tx_relay::machine::MIN_RATE);

/// Distinct output-stall episodes within one local `quic_idle_timeout` window
/// that escalate to closing the connection neutrally.
pub(crate) const REPEAT_STALL_EPISODES: u32 = 2;

/// Multiple of [`OUTBOUND_STREAM_WRITE_TIMEOUT`] (`3 × 10 s = 30 s` at default)
/// for the connection-wide zero-progress send-stall watchdog, capped at the
/// local `quic_idle_timeout`.
pub(crate) const CONNECTION_SEND_STALL_MULTIPLIER: u32 = 3;

/// Transfer time required to deliver `bytes` at `min_rate_bps`, rounded up to
/// whole nanoseconds and saturating to [`Duration::MAX`] on overflow or a zero
/// rate.
///
/// Nanosecond precision prevents small frames (e.g. 10 bytes) from rounding up
/// to whole milliseconds and inflating a small-frame trickle reader's lifetime.
pub(crate) fn transfer_time(bytes: u64, min_rate_bps: u64) -> Duration {
    if bytes == 0 {
        return Duration::ZERO;
    }
    if min_rate_bps == 0 {
        return Duration::MAX;
    }
    let nanos = u128::from(bytes)
        .saturating_mul(1_000_000_000)
        .div_ceil(u128::from(min_rate_bps));
    let secs = nanos / 1_000_000_000;
    // Remainder modulo 1_000_000_000 is strictly below 10^9, which fits in u32.
    let subsec_nanos = (nanos % 1_000_000_000) as u32;
    match u64::try_from(secs) {
        Ok(secs) => Duration::new(secs, subsec_nanos),
        Err(_) => Duration::MAX,
    }
}

/// Minimum bytes expected over `elapsed` at `min_rate_bps`, saturating to
/// `u64::MAX` on overflow.
pub(crate) fn min_rate_bytes(elapsed: Duration, min_rate_bps: u64) -> u64 {
    let bytes = elapsed.as_nanos().saturating_mul(u128::from(min_rate_bps)) / 1_000_000_000;
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

/// Aggregate write lifetime for a complete request/response reply of
/// `wire_bytes` bytes: `base_timeout + transfer_time(wire_bytes, 100_000)`.
pub(crate) fn response_write_budget(base_timeout: Duration, wire_bytes: u64) -> Duration {
    base_timeout.saturating_add(transfer_time(
        wire_bytes,
        RESPONSE_MIN_READ_RATE_BYTES_PER_SEC,
    ))
}

/// Allowance and stall-episode metadata returned by [`WriteBudget`] before a
/// single write or flush.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WriteAllowance {
    /// Maximum time the upcoming write or flush may block before timing out.
    pub(crate) allowance: Duration,
    /// Start instant of the current uninterrupted budget-depleting episode.
    pub(crate) episode_started: Instant,
    /// `true` when this call opened a fresh episode (the caller should capture
    /// a fresh [`OutputLoadSnapshot`] for priority-starvation attribution).
    pub(crate) started_new_episode: bool,
    /// Transfer-time credit earned by this frame's wire bytes, to pass back to
    /// [`WriteBudget::finish_write`].
    pub(crate) earned: Duration,
}

/// Leaky-bucket write-time budget shared across writes on one stream.
///
/// The bucket starts full at `base_timeout`, refills 1:1 while idle between
/// writes (capped at `base_timeout`), earns `transfer_time(wire_bytes,
/// min_rate_bps)` per frame (so large legal frames such as 2 MiB `block_sync`
/// blocks receive `remaining + earned` rather than being clamped below the
/// `100 KB/s` floor), and spends actual write wall time without ever banking
/// credit above `base_timeout`.
///
/// Tracking `busy_since` and `last_depletion_at` anchors stall-episode
/// attribution across consecutive writes:
/// - Microsecond inter-frame gaps and zero-elapsed write-ahead completions
///   while `remaining < base_timeout` preserve `busy_since` so one pause
///   coalesces cleanly and cannot wipe its start snapshot.
/// - `busy_since` clears only once the bucket refills fully to `base_timeout`
///   OR the stream has gone a full `base_timeout` window without depleting
///   below its prior level (preventing a peer from hovering at partial budget
///   indefinitely to keep a stale `busy_since`).
#[derive(Clone, Debug)]
pub(crate) struct WriteBudget {
    base_timeout: Duration,
    min_rate_bps: u64,
    remaining: Duration,
    idle_since: Option<Instant>,
    busy_since: Option<Instant>,
    last_depletion_at: Option<Instant>,
}

impl WriteBudget {
    /// Budget for a one-shot request/response stream: each frame may use
    /// `remaining + earned` (clamped by the aggregate response deadline), while
    /// a stream of many small frames shares one `base_timeout` plus their
    /// aggregate transfer time.
    pub(crate) fn for_response(base_timeout: Duration) -> Self {
        Self::new(base_timeout, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC)
    }

    /// Budget for a persistent ordered stream: each frame may use
    /// `remaining + earned` (supporting full 2 MiB `block_sync` blocks at
    /// `>= 100 KB/s`), while consecutive slow frames deplete the shared bucket
    /// without ever banking above `base_timeout`.
    pub(crate) fn for_persistent(base_timeout: Duration) -> Self {
        Self::new(base_timeout, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC)
    }

    /// Construct a budget with an explicit floor rate.
    pub(crate) fn new(base_timeout: Duration, min_rate_bps: u64) -> Self {
        Self {
            base_timeout,
            min_rate_bps,
            remaining: base_timeout,
            idle_since: None,
            busy_since: None,
            last_depletion_at: None,
        }
    }

    /// Remaining burst credit currently held by the bucket.
    #[cfg(test)]
    pub(crate) fn remaining(&self) -> Duration {
        self.remaining
    }

    /// Current busy-episode anchor, if the bucket is inside an active episode.
    #[cfg(test)]
    pub(crate) fn busy_since(&self) -> Option<Instant> {
        self.busy_since
    }

    /// Refill idle time elapsed since the last completed write and clear
    /// `busy_since` only on full recovery or after a full `base_timeout`
    /// without further depletion.
    fn apply_idle_refill(&mut self, now: Instant) {
        if let Some(idle_since) = self.idle_since.take() {
            let idle = now.saturating_duration_since(idle_since);
            let new_remaining = self.remaining.saturating_add(idle).min(self.base_timeout);
            self.remaining = new_remaining;
            if new_remaining == self.base_timeout {
                self.busy_since = None;
                self.last_depletion_at = None;
            }
        }
        if let Some(last_depletion) = self.last_depletion_at {
            if now.saturating_duration_since(last_depletion) >= self.base_timeout {
                self.busy_since = None;
                self.last_depletion_at = None;
            }
        }
    }

    /// Open (or continue) the current busy episode at `now`.
    fn open_or_continue_episode(&mut self, now: Instant) -> (Instant, bool) {
        match self.busy_since {
            Some(since) => (since, false),
            None => {
                self.busy_since = Some(now);
                (now, true)
            }
        }
    }

    /// Compute the write allowance for an outbound frame of `wire_bytes`
    /// starting at `now`.
    pub(crate) fn start_write(&mut self, now: Instant, wire_bytes: u64) -> WriteAllowance {
        self.apply_idle_refill(now);
        let earned = transfer_time(wire_bytes, self.min_rate_bps);
        let allowance = self.remaining.saturating_add(earned);
        let (episode_started, started_new_episode) = self.open_or_continue_episode(now);
        WriteAllowance {
            allowance,
            episode_started,
            started_new_episode,
            earned,
        }
    }

    /// Record completion of a frame write that started at `started_at`,
    /// completed at `completed_at`, and earned `earned` transfer time.
    pub(crate) fn finish_write(
        &mut self,
        started_at: Instant,
        completed_at: Instant,
        earned: Duration,
    ) {
        let elapsed = completed_at.saturating_duration_since(started_at);
        let old_remaining = self.remaining;
        let new_remaining = self
            .remaining
            .saturating_add(earned)
            .saturating_sub(elapsed)
            .min(self.base_timeout);
        self.remaining = new_remaining;
        self.idle_since = Some(completed_at);
        if new_remaining == self.base_timeout {
            self.busy_since = None;
            self.last_depletion_at = None;
        } else if new_remaining < old_remaining {
            self.last_depletion_at = Some(completed_at);
        } else if let Some(last_depletion) = self.last_depletion_at {
            if completed_at.saturating_duration_since(last_depletion) >= self.base_timeout {
                self.busy_since = None;
                self.last_depletion_at = None;
            }
        }
    }

    /// Compute the allowance for flushing a response's tail at `now` under
    /// `response_deadline` (`None` when the deadline saturated past `Instant`
    /// range). A flush carries no new wire bytes (`earned == 0`).
    pub(crate) fn flush_allowance(
        &mut self,
        now: Instant,
        response_deadline: Option<Instant>,
    ) -> WriteAllowance {
        self.apply_idle_refill(now);
        let deadline_remaining = response_deadline.map_or(Duration::MAX, |deadline| {
            deadline.saturating_duration_since(now)
        });
        let allowance = self.remaining.min(deadline_remaining);
        let (episode_started, started_new_episode) = self.open_or_continue_episode(now);
        WriteAllowance {
            allowance,
            episode_started,
            started_new_episode,
            earned: Duration::ZERO,
        }
    }
}

/// Subset of [`ConnLoad`] used by [`OutputStallMachine`] to classify write
/// timeouts and run the connection-wide send-stall watchdog.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct OutputLoadSnapshot {
    /// Stream bytes accepted into `quinn-proto`'s send buffer.
    pub(crate) accepted_send_bytes: u64,
    /// Stream bytes queued at `zakura-quic`'s connection task awaiting acceptance.
    pub(crate) queued_send_bytes: u64,
    /// Streams currently blocked on flow control or the local send window.
    pub(crate) send_blocked_streams: u64,
    /// Outbound `DATA_BLOCKED` frames sent by `quinn-proto`.
    pub(crate) data_blocked_tx: u64,
    /// Total bytes acknowledged on the connection.
    pub(crate) acked_bytes: u64,
    /// Live unacknowledged bytes in flight (updated on sends, ACKs, and losses).
    pub(crate) bytes_in_flight: u64,
    /// Current congestion window in bytes (`ConnLoad::cwnd`).
    pub(crate) cwnd: u64,
    /// Current connection-level send window in bytes (`ConnLoad::send_window`).
    pub(crate) send_window: u64,
}

impl From<ConnLoad> for OutputLoadSnapshot {
    fn from(load: ConnLoad) -> Self {
        Self {
            accepted_send_bytes: load.accepted_send_bytes,
            queued_send_bytes: load.queued_send_bytes,
            send_blocked_streams: load.send_blocked_streams,
            data_blocked_tx: load.frame_tx.data_blocked,
            acked_bytes: load.acked_bytes,
            bytes_in_flight: load.bytes_in_flight,
            cwnd: load.cwnd,
            send_window: load.send_window,
        }
    }
}

/// Whether the connection's live in-flight bytes are saturating the effective
/// transport window (`min(cwnd, send_window)`), distinguishing connection-wide
/// `cwnd`/`send_window` ACK trickles from an uncongested app-limited sibling
/// beside a single-stream `MAX_STREAM_DATA` block.
fn is_congested(load: OutputLoadSnapshot) -> bool {
    let floor = load.cwnd.min(load.send_window) / 2;
    floor > 0 && load.bytes_in_flight >= floor
}

/// Evidence reported by a stream worker when a write or flush exceeds its
/// [`WriteBudget`] allowance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct WriteTimeoutReport {
    /// Stream kind that timed out (for bounded metric labels).
    pub(crate) stream_kind: u16,
    /// Start instant of the budget-depleting episode (`WriteAllowance::episode_started`).
    pub(crate) stalled_since: Instant,
    /// Instant the write or flush timed out.
    pub(crate) timed_out_at: Instant,
    /// Connection load captured when `stalled_since` opened.
    pub(crate) load_at_start: OutputLoadSnapshot,
    /// Connection load captured when the timeout occurred.
    pub(crate) load_at_timeout: OutputLoadSnapshot,
    /// Whether `zakura-quic` observed a higher-priority/earlier sibling stream
    /// consume the freed `send_window` ahead of this stream on its most recent
    /// `Writable` wake ([`SendStream::is_send_window_starved`]).
    ///
    /// [`SendStream::is_send_window_starved`]: zakura_quic::SendStream::is_send_window_starved
    pub(crate) send_window_starved: bool,
}

/// Classification of one [`WriteTimeoutReport`] by [`OutputStallMachine`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WriteTimeoutVerdict {
    /// This stream was starved on local `send_window` by higher-priority
    /// sibling streams while `DATA_BLOCKED` did not fire and both accepted and
    /// acknowledged connection bytes stayed at or above the floor rate.
    LocalPriorityStarvation,
    /// The episode started at or before the previous recorded episode's
    /// timeout, so it belongs to the same pause and does not add a second strike.
    Coalesced,
    /// A distinct stall episode was recorded, still below the close threshold.
    EpisodeRecorded {
        /// Total distinct stall episodes currently in the window.
        episodes: u32,
    },
    /// Distinct stall episodes reached [`REPEAT_STALL_EPISODES`]; close the
    /// connection neutrally with [`CloseOutcome::OUTPUT_STALL`].
    ///
    /// [`CloseOutcome::OUTPUT_STALL`]: crate::zakura::CloseOutcome::OUTPUT_STALL
    CloseConnection,
}

impl WriteTimeoutVerdict {
    /// Bounded static label for the `zakura.p2p.output_stall.write_timeout`
    /// metric's `"classified"` dimension.
    pub(crate) const fn metric_label(self) -> &'static str {
        match self {
            Self::LocalPriorityStarvation => "priority_starvation",
            Self::Coalesced => "coalesced",
            Self::EpisodeRecorded { .. } => "episode",
            Self::CloseConnection => "close",
        }
    }
}

/// Decision returned by the connection-wide zero-progress send-stall watchdog.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OutputStallAction {
    /// Keep the connection open.
    Continue,
    /// Close the connection neutrally with [`CloseOutcome::OUTPUT_STALL`].
    ///
    /// [`CloseOutcome::OUTPUT_STALL`]: crate::zakura::CloseOutcome::OUTPUT_STALL
    CloseConnection,
}

/// Snapshot predicate telling `serve_connection` when a new `ConnLoad` update
/// can change [`OutputStallMachine`] state before
/// [`OutputStallMachine::send_stall_deadline`].
///
/// Used with [`watch::Receiver::wait_for`] so healthy and idle connections
/// never wake `serve_connection` on periodic `ConnLoad` publishes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OutputStallWake {
    last_data_blocked_tx: u64,
    data_blocked_active_at: Option<u64>,
    send_stall_armed: bool,
}

impl OutputStallWake {
    /// Whether `load` can change [`OutputStallMachine`] state and therefore
    /// warrants waking `serve_connection` for an
    /// [`OutputStallMachine::observe_load`] step.
    pub(crate) fn wakes_on(&self, load: OutputLoadSnapshot) -> bool {
        if load.data_blocked_tx > self.last_data_blocked_tx {
            return true;
        }
        if load.send_blocked_streams == 0
            && self
                .data_blocked_active_at
                .is_some_and(|at| load.accepted_send_bytes > at)
        {
            return true;
        }
        let data_blocked = self.data_blocked_active_at.is_some();
        let has_stalled_outbound =
            load.send_blocked_streams > 0 || (data_blocked && load.queued_send_bytes > 0);
        let stalled_now = has_stalled_outbound && (data_blocked || load.bytes_in_flight > 0);
        if self.send_stall_armed {
            !stalled_now
        } else {
            stalled_now
        }
    }
}

/// Active connection-wide send-stall observation window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SendStallState {
    started_at: Instant,
    accepted_at_start: u64,
    acked_at_start: u64,
}

/// Pure connection-level state machine combining repeat write-timeout
/// escalation (Pillar 2) and the connection-wide zero-progress send-stall
/// watchdog (Pillar 3).
#[derive(Clone, Debug)]
pub(crate) struct OutputStallMachine {
    stall_window: Duration,
    connection_send_stall_timeout: Duration,
    min_rate_bps: u64,
    episodes: u32,
    last_episode_at: Option<Instant>,
    last_data_blocked_tx: u64,
    /// `Some(accepted_send_bytes)` once `DATA_BLOCKED` has fired, remaining
    /// latched while outbound streams stay blocked so 1-byte `MAX_DATA`
    /// trickles cannot clear it prematurely.
    data_blocked_active_at: Option<u64>,
    send_stall: Option<SendStallState>,
}

impl OutputStallMachine {
    /// Construct a machine whose parameters derive from the node's local
    /// `quic_idle_timeout` (never the peer-negotiated `idle_timeout`, which a
    /// hostile peer could shrink to `9 s` to make episodes decay immediately)
    /// and [`OUTBOUND_STREAM_WRITE_TIMEOUT`].
    pub(crate) fn new(local_idle_timeout: Duration) -> Self {
        let connection_send_stall_timeout = OUTBOUND_STREAM_WRITE_TIMEOUT
            .saturating_mul(CONNECTION_SEND_STALL_MULTIPLIER)
            .min(local_idle_timeout);
        Self::with_params(
            local_idle_timeout,
            connection_send_stall_timeout,
            RESPONSE_MIN_READ_RATE_BYTES_PER_SEC,
        )
    }

    /// Construct a machine with explicit window, watchdog timeout, and minimum
    /// progress rate.
    pub(crate) fn with_params(
        stall_window: Duration,
        connection_send_stall_timeout: Duration,
        min_rate_bps: u64,
    ) -> Self {
        Self {
            stall_window,
            connection_send_stall_timeout,
            min_rate_bps,
            episodes: 0,
            last_episode_at: None,
            last_data_blocked_tx: 0,
            data_blocked_active_at: None,
            send_stall: None,
        }
    }

    /// Classify one stream write timeout and decide whether to close the
    /// connection.
    pub(crate) fn on_write_timeout(&mut self, report: WriteTimeoutReport) -> WriteTimeoutVerdict {
        // 1. Decay expired episode memory once `stall_window` has elapsed
        // before the next stall *began* (`stalled_since`), so Episode 2's own
        // timeout duration cannot decay Episode 1.
        if let Some(last) = self.last_episode_at {
            if report.stalled_since.saturating_duration_since(last) >= self.stall_window {
                self.episodes = 0;
                self.last_episode_at = None;
            }
        }

        // 2. Priority-starvation filter: if `zakura-quic` confirmed this stream
        // lost its `Writable` wake to a sibling consuming `send_window`,
        // connection-level `DATA_BLOCKED` did not fire, AND both accepted
        // outbound bytes and peer ACKs progressed at or above `min_rate_bps`,
        // this stream was starved locally rather than by a stalled peer.
        // Using the per-stream `send_window_starved` signal avoids being
        // poisoned by an unrelated stream's `MAX_STREAM_DATA` while still
        // defeating decoy-stream `MAX_STREAM_DATA` spoofing (where the victim
        // stream never sets `send_window_starved`).
        let duration = report
            .timed_out_at
            .saturating_duration_since(report.stalled_since);
        let data_blocked_during_episode = report.load_at_timeout.data_blocked_tx
            > report.load_at_start.data_blocked_tx
            || self.data_blocked_active_at.is_some();
        let delta_acked = report
            .load_at_timeout
            .acked_bytes
            .saturating_sub(report.load_at_start.acked_bytes);
        let delta_accepted = report
            .load_at_timeout
            .accepted_send_bytes
            .saturating_sub(report.load_at_start.accepted_send_bytes);
        let min_progress = min_rate_bytes(duration, self.min_rate_bps);
        if report.send_window_starved
            && !data_blocked_during_episode
            && min_progress > 0
            && delta_acked >= min_progress
            && delta_accepted >= min_progress
        {
            return WriteTimeoutVerdict::LocalPriorityStarvation;
        }

        // 3. Causal coalescing (anti-chaining invariant): timeouts whose
        // episode started at or before the last recorded episode belong to the
        // same pause. Crucially, `last_episode_at` is NOT advanced on coalesce,
        // so staggered timeouts cannot chain indefinitely into one episode.
        if let Some(last) = self.last_episode_at {
            if report.stalled_since <= last {
                return WriteTimeoutVerdict::Coalesced;
            }
        }

        // 4. Record a new distinct stall episode and escalate on repeat.
        self.episodes = self.episodes.saturating_add(1);
        self.last_episode_at = Some(report.timed_out_at);
        if self.episodes >= REPEAT_STALL_EPISODES {
            WriteTimeoutVerdict::CloseConnection
        } else {
            WriteTimeoutVerdict::EpisodeRecorded {
                episodes: self.episodes,
            }
        }
    }

    /// Feed a fresh [`OutputLoadSnapshot`] into the connection-wide send-stall
    /// watchdog.
    pub(crate) fn observe_load(
        &mut self,
        now: Instant,
        load: OutputLoadSnapshot,
    ) -> OutputStallAction {
        self.evaluate_send_stall(now, load)
    }

    /// Evaluate the watchdog when [`Self::send_stall_deadline`] fires against
    /// the latest [`OutputLoadSnapshot`].
    pub(crate) fn on_send_stall_deadline(
        &mut self,
        now: Instant,
        load: OutputLoadSnapshot,
    ) -> OutputStallAction {
        self.evaluate_send_stall(now, load)
    }

    /// Next deadline for the connection-wide send-stall watchdog, or `None`
    /// while idle or when adding `connection_send_stall_timeout` saturates
    /// past `Instant` range (ensuring zero idle timer wakeups and no panic on
    /// `Duration::MAX`).
    pub(crate) fn send_stall_deadline(&self) -> Option<Instant> {
        self.send_stall.and_then(|stall| {
            stall
                .started_at
                .checked_add(self.connection_send_stall_timeout)
        })
    }

    /// Snapshot predicate for `watch::Receiver::wait_for` that stays quiet on
    /// healthy and idle `ConnLoad` updates and matches the exact transitions
    /// [`Self::observe_load`] acts on before [`Self::send_stall_deadline`].
    pub(crate) fn load_wake(&self) -> OutputStallWake {
        OutputStallWake {
            last_data_blocked_tx: self.last_data_blocked_tx,
            data_blocked_active_at: self.data_blocked_active_at,
            send_stall_armed: self.send_stall.is_some(),
        }
    }

    /// Current count of distinct recorded stall episodes in the active window.
    #[cfg(test)]
    pub(crate) fn episodes(&self) -> u32 {
        self.episodes
    }

    /// Update latched `DATA_BLOCKED` state. Returns `true` when `DATA_BLOCKED`
    /// transitioned from inactive (`None`) to active (`Some`).
    fn update_data_blocked(&mut self, load: OutputLoadSnapshot) -> bool {
        let was_active = self.data_blocked_active_at.is_some();
        if load.data_blocked_tx > self.last_data_blocked_tx {
            self.last_data_blocked_tx = load.data_blocked_tx;
            self.data_blocked_active_at = Some(load.accepted_send_bytes);
        }
        // Only clear immediately when blocked streams have actually drained
        // (`send_blocked_streams == 0`) AND QUIC accepted bytes beyond the
        // latched level. While `send_blocked_streams > 0`, a 1-byte `MAX_DATA`
        // trickle cannot clear `data_blocked_active_at`; it only clears at the
        // watchdog deadline if sustained `delta_accepted >= min_rate_bytes`.
        if load.send_blocked_streams == 0
            && self
                .data_blocked_active_at
                .is_some_and(|at| load.accepted_send_bytes > at)
        {
            self.data_blocked_active_at = None;
        }
        !was_active && self.data_blocked_active_at.is_some()
    }

    fn evaluate_send_stall(&mut self, now: Instant, load: OutputLoadSnapshot) -> OutputStallAction {
        let became_data_blocked = self.update_data_blocked(load);

        // `quinn-proto` refuses writes beyond `min(max_data - data_sent,
        // send_window - buffered_data)`, so any outbound bytes stalled on
        // `MAX_DATA` or `send_window` stay in `ConnTask::sends`
        // (`send_blocked_streams > 0` and `queued_send_bytes > 0`). An idle
        // connection has neither and disarms immediately.
        let data_blocked = self.data_blocked_active_at.is_some();
        let has_stalled_outbound =
            load.send_blocked_streams > 0 || (data_blocked && load.queued_send_bytes > 0);
        if !has_stalled_outbound {
            self.send_stall = None;
            return OutputStallAction::Continue;
        }

        // Single-stream `MAX_STREAM_DATA` blocks set neither `DATA_BLOCKED` nor
        // leave unacknowledged bytes stuck in flight, so they do not arm the
        // connection-wide watchdog.
        let connection_wide = data_blocked || load.bytes_in_flight > 0;
        if !connection_wide {
            self.send_stall = None;
            return OutputStallAction::Continue;
        }

        let fresh = SendStallState {
            started_at: now,
            accepted_at_start: load.accepted_send_bytes,
            acked_at_start: load.acked_bytes,
        };

        // Arm on first stall observation, or re-anchor when transitioning from
        // a non-`DATA_BLOCKED` window into a brand-new `DATA_BLOCKED` stall so
        // pre-stall accepted bytes cannot forgive a fresh `MAX_DATA = 0` trap.
        let Some(stall) = self.send_stall else {
            self.send_stall = Some(fresh);
            return OutputStallAction::Continue;
        };
        if became_data_blocked {
            self.send_stall = Some(fresh);
            return OutputStallAction::Continue;
        }

        // Keep `stall` anchored at `started_at` across the entire observation
        // window — a 1-byte `MAX_DATA` grant or 1-packet ACK trickle must
        // NEVER reset the watchdog timer before `connection_send_stall_timeout`.
        let elapsed = now.saturating_duration_since(stall.started_at);
        if elapsed < self.connection_send_stall_timeout {
            return OutputStallAction::Continue;
        }

        let min_progress = min_rate_bytes(elapsed, self.min_rate_bps);

        // Condition 1: `DATA_BLOCKED` stall or sub-floor `MAX_DATA` trickle.
        if data_blocked {
            let delta_accepted = load
                .accepted_send_bytes
                .saturating_sub(stall.accepted_at_start);
            if min_progress > 0 && delta_accepted >= min_progress {
                if self
                    .data_blocked_active_at
                    .is_some_and(|at| load.accepted_send_bytes > at)
                {
                    self.data_blocked_active_at = None;
                }
                let still_stalled = self.data_blocked_active_at.is_some()
                    || (load.send_blocked_streams > 0 && load.bytes_in_flight > 0);
                self.send_stall = still_stalled.then_some(fresh);
                return OutputStallAction::Continue;
            }
            return OutputStallAction::CloseConnection;
        }

        // Conditions 2 & 3 (`!data_blocked`, `send_blocked_streams > 0`,
        // `bytes_in_flight > 0`):
        let delta_acked = load.acked_bytes.saturating_sub(stall.acked_at_start);

        // Condition 2: Blackhole — zero ACKs across the entire connection for
        // `connection_send_stall_timeout` while unacknowledged bytes remain in
        // flight and outbound streams stay blocked.
        if delta_acked == 0 {
            return OutputStallAction::CloseConnection;
        }

        // Condition 3: Congested connection-wide `cwnd`/`send_window` ACK
        // trickle below floor rate (`bytes_in_flight >= min(cwnd, send_window) / 2`).
        // Using transport saturation rather than `stream_data_blocked_tx` both
        // prevents decoy `STREAM_DATA_BLOCKED` bypasses AND avoids closing a
        // connection whose only blocked stream is an opted-out `tx-relay`
        // stream beside healthy uncongested siblings.
        if is_congested(load) && min_progress > 0 && delta_acked < min_progress {
            return OutputStallAction::CloseConnection;
        }

        // Sustained healthy progress or uncongested app-limited sibling beside
        // a single-stream block: slide the observation window cleanly.
        self.send_stall = Some(fresh);
        OutputStallAction::Continue
    }
}

/// Stream-worker handle for snapshotting connection load and reporting write
/// timeouts back to `serve_connection`'s [`OutputStallMachine`].
///
/// Only installed on streams whose owning service returns `true` from
/// [`Service::close_connection_on_output_stall`]; non-escalating services such
/// as `tx-relay` receive `None` and pay zero snapshot overhead.
///
/// [`Service::close_connection_on_output_stall`]: crate::zakura::Service::close_connection_on_output_stall
#[derive(Clone, Debug)]
pub(crate) struct OutputStallReporter {
    tx: mpsc::UnboundedSender<WriteTimeoutReport>,
    load: watch::Receiver<ConnLoad>,
}

impl OutputStallReporter {
    /// Reporter wired to a connection's stall-report channel and `ConnLoad`
    /// watch receiver.
    pub(crate) fn new(
        tx: mpsc::UnboundedSender<WriteTimeoutReport>,
        load: watch::Receiver<ConnLoad>,
    ) -> Self {
        Self { tx, load }
    }

    /// Derive a per-stream reporter when the stream's owning service allows
    /// connection-level output-stall escalation.
    pub(crate) fn for_stream(&self, service_escalates: bool) -> Option<Self> {
        service_escalates.then(|| self.clone())
    }

    /// Read the latest [`OutputLoadSnapshot`] without blocking on the QUIC
    /// connection task.
    pub(crate) fn snapshot(&self) -> OutputLoadSnapshot {
        OutputLoadSnapshot::from(*self.load.borrow())
    }

    /// Report a write or flush timeout to the connection loop.
    pub(crate) fn report_write_timeout(
        &self,
        stream_kind: u16,
        stalled_since: Instant,
        timed_out_at: Instant,
        load_at_start: OutputLoadSnapshot,
        send_window_starved: bool,
    ) {
        let load_at_timeout = self.snapshot();
        let _ = self.tx.send(WriteTimeoutReport {
            stream_kind,
            stalled_since,
            timed_out_at,
            load_at_start,
            load_at_timeout,
            send_window_starved,
        });
    }
}

#[cfg(all(test, not(zakura_sim)))]
mod tests;

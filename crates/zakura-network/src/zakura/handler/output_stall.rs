//! Stream write budgets limit memory retention. Only a lack of ACK progress
//! while data waits in the send queue can trigger a connection-wide output stall.

use std::{future, time::Duration};

use zakura_quic::ConnLoad;
use zakura_rt::{
    sync::watch,
    time::{timeout, Instant},
};

/// Allow several ordinary 10 s write pauses before closing a connection.
const OUTPUT_STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Keep this future alive across connection events so they cannot restart the timer.
pub(super) async fn wait_for_output_stall(mut load: watch::Receiver<ConnLoad>) {
    loop {
        let acked = match load.wait_for(|l| l.queued_send_bytes > 0).await {
            Ok(snapshot) => snapshot.acked_bytes,
            Err(_) => break,
        };
        let progress = load.wait_for(move |l| l.queued_send_bytes == 0 || l.acked_bytes != acked);
        match timeout(OUTPUT_STALL_TIMEOUT, progress).await {
            Ok(Ok(_)) => continue,
            Ok(Err(_)) => break,
            Err(_) => return,
        }
    }
    // The transport handles shutdown. A closed load channel cannot prove a stall.
    future::pending().await
}

/// Use the same rate as BPv1 and transaction relay to size stream write budgets.
pub(crate) const RESPONSE_MIN_READ_RATE_BYTES_PER_SEC: u64 = 100_000;

const _: () = assert!(
    RESPONSE_MIN_READ_RATE_BYTES_PER_SEC == crate::zakura::bpv1::peer::REQUEST_MIN_RATE_BPS
);
const _: () =
    assert!(RESPONSE_MIN_READ_RATE_BYTES_PER_SEC == crate::zakura::tx_relay::machine::MIN_RATE);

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

/// Aggregate write lifetime for a complete request/response reply of
/// `wire_bytes` bytes: `base_timeout + transfer_time(wire_bytes, 100_000)`.
pub(crate) fn response_write_budget(base_timeout: Duration, wire_bytes: u64) -> Duration {
    base_timeout.saturating_add(transfer_time(
        wire_bytes,
        RESPONSE_MIN_READ_RATE_BYTES_PER_SEC,
    ))
}

/// Consecutive writes share one burst allowance. Idle time restores credit
/// up to the base timeout. Each frame also earns time for its wire bytes.
pub(super) struct WriteBudget {
    base_timeout: Duration,
    remaining: Duration,
    idle_since: Option<Instant>,
}

impl WriteBudget {
    pub(super) fn new(base_timeout: Duration) -> Self {
        Self {
            base_timeout,
            remaining: base_timeout,
            idle_since: None,
        }
    }

    /// A flush uses the remaining credit without earning more transfer time.
    pub(super) fn start_write(&mut self, now: Instant, wire_bytes: u64) -> Duration {
        if let Some(idle_since) = self.idle_since.take() {
            let idle = now.saturating_duration_since(idle_since);
            self.remaining = self.remaining.saturating_add(idle).min(self.base_timeout);
        }
        response_write_budget(self.remaining, wire_bytes)
    }

    pub(super) fn finish_write(&mut self, start: Instant, end: Instant, allowance: Duration) {
        self.remaining = allowance
            .saturating_sub(end.saturating_duration_since(start))
            .min(self.base_timeout);
        self.idle_since = Some(end);
    }
}

#[cfg(test)]
mod tests;

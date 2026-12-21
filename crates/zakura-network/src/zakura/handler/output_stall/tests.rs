//! Pure unit and property tests for byte-bounded write budgeting and
//! connection-level output-stall escalation.

use std::time::Duration;

use proptest::prelude::*;
use zakura_rt::time::Instant;

use super::{
    min_rate_bytes, response_write_budget, transfer_time, OutputLoadSnapshot, OutputStallAction,
    OutputStallMachine, WriteBudget, WriteTimeoutReport, WriteTimeoutVerdict,
    CONNECTION_SEND_STALL_MULTIPLIER, REPEAT_STALL_EPISODES, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC,
};
use crate::zakura::handler::OUTBOUND_STREAM_WRITE_TIMEOUT;

const BASE: Duration = Duration::from_secs(10);
const IDLE: Duration = Duration::from_secs(150);

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn us(micros: u64) -> Duration {
    Duration::from_micros(micros)
}

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

fn report(
    stream_kind: u16,
    stalled_since: Instant,
    timed_out_at: Instant,
    load_at_start: OutputLoadSnapshot,
    load_at_timeout: OutputLoadSnapshot,
    send_window_starved: bool,
) -> WriteTimeoutReport {
    WriteTimeoutReport {
        stream_kind,
        stalled_since,
        timed_out_at,
        load_at_start,
        load_at_timeout,
        send_window_starved,
    }
}

#[test]
fn transfer_time_and_min_rate_bytes_handle_bounds_nanos_and_saturation() {
    assert_eq!(
        transfer_time(0, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        Duration::ZERO
    );
    // Nanosecond precision eliminates 10x millisecond rounding inflation on tiny frames (M4).
    assert_eq!(
        transfer_time(1, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        us(10)
    );
    assert_eq!(
        transfer_time(10, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        us(100)
    );
    assert_eq!(
        transfer_time(100_000, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        secs(1)
    );
    assert_eq!(
        transfer_time(2_000_000, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        secs(20)
    );
    assert_eq!(transfer_time(1, 0), Duration::MAX);
    assert_eq!(transfer_time(u64::MAX, 1), Duration::new(u64::MAX, 0));

    assert_eq!(
        min_rate_bytes(Duration::ZERO, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        0
    );
    assert_eq!(
        min_rate_bytes(secs(10), RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        1_000_000
    );
    assert_eq!(
        min_rate_bytes(secs(30), RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        3_000_000
    );
    assert_eq!(min_rate_bytes(Duration::MAX, u64::MAX), u64::MAX);

    assert_eq!(response_write_budget(BASE, 0), BASE);
    assert_eq!(response_write_budget(BASE, 1_000_000), secs(20));
    assert_eq!(
        response_write_budget(Duration::MAX, u64::MAX),
        Duration::MAX
    );
}

/// M3 regression: `Duration::MAX` deadlines never panic in `WriteBudget` or
/// `OutputStallMachine`.
#[test]
fn duration_max_deadlines_never_panic() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::with_params(
        Duration::MAX,
        Duration::MAX,
        RESPONSE_MIN_READ_RATE_BYTES_PER_SEC,
    );
    let blocked = OutputLoadSnapshot {
        accepted_send_bytes: 1_000,
        queued_send_bytes: 1_000,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        ..Default::default()
    };
    assert_eq!(m.observe_load(t0, blocked), OutputStallAction::Continue);
    assert_eq!(m.send_stall_deadline(), None);

    let mut budget = WriteBudget::for_response(Duration::MAX);
    let a = budget.start_write(t0, u64::MAX);
    assert_eq!(a.allowance, Duration::MAX);
    let f = budget.flush_allowance(t0, None);
    assert_eq!(f.allowance, Duration::MAX);
}

/// V12 F-501 regression: a trickle reader receiving 1,000 × 1 KB response
/// frames cannot stretch the response to `1,000 × 10 s = 10,000 s`; the shared
/// `WriteBudget` exhausts in ~`10 s + 10 s = 20 s`.
#[test]
fn write_budget_bounds_multi_frame_trickle_reader() {
    let t0 = Instant::now();
    let mut now = t0;
    let mut budget = WriteBudget::for_response(BASE);
    let total_bytes = 1_000 * 1_000_u64;
    let response_deadline = t0 + response_write_budget(BASE, total_bytes);
    let mut frames_written = 0_u64;

    // Peer reads 1 KB every 500 ms (2 KB/s — 50× slower than the 100 KB/s floor).
    for _ in 0..1_000 {
        let a = budget.start_write(now, 1_000);
        let step = a
            .allowance
            .min(response_deadline.saturating_duration_since(now));
        if step < ms(500) {
            now += step;
            break;
        }
        let completed = now + ms(500);
        budget.finish_write(now, completed, a.earned);
        now = completed;
        frames_written += 1;
    }

    assert!(
        frames_written < 25,
        "trickle reader wrote {frames_written} frames"
    );
    assert!(
        now.saturating_duration_since(t0) <= secs(11),
        "trickle reader held response for {:?}",
        now.saturating_duration_since(t0)
    );
}

/// H1 regression: conformant peers reading at `100 KB/s` or `150 KB/s` —
/// including full `2 MiB` `block_sync` frames on a persistent stream — never
/// exhaust `WriteBudget`, while `remaining` still never banks above `base_timeout`.
#[test]
fn write_budget_permits_sustained_100kbps_and_2mb_persistent_frames() {
    // 10 KB frames at exact 100 KB/s across both stream kinds.
    for persistent in [false, true] {
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = if persistent {
            WriteBudget::for_persistent(BASE)
        } else {
            WriteBudget::for_response(BASE)
        };
        for _ in 0..500 {
            let a = budget.start_write(now, 10_000);
            assert!(a.allowance >= ms(100));
            let completed = now + ms(100);
            budget.finish_write(now, completed, a.earned);
            now = completed;
        }
        assert_eq!(budget.remaining(), BASE);
    }

    // Full 2 MiB `block_sync` frames on a persistent stream at 100 KB/s (20.97 s/frame)
    // and 150 KB/s (13.98 s/frame) both complete comfortably without timing out!
    const TWO_MIB: u64 = 2 * 1024 * 1024;
    for rate_bps in [100_000_u64, 150_000_u64] {
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = WriteBudget::for_persistent(BASE);
        let frame_time = transfer_time(TWO_MIB, rate_bps);
        for _ in 0..20 {
            let a = budget.start_write(now, TWO_MIB);
            assert!(
                a.allowance >= frame_time,
                "rate={rate_bps}: allowance {:?} < frame_time {:?}",
                a.allowance,
                frame_time
            );
            let completed = now + frame_time;
            budget.finish_write(now, completed, a.earned);
            now = completed;
            assert_eq!(budget.remaining(), BASE);
        }
    }
}

/// Fast writes never bank credit above `base_timeout`.
#[test]
fn write_budget_never_banks_above_base_timeout() {
    let t0 = Instant::now();
    let mut now = t0;
    let mut budget = WriteBudget::for_response(BASE);
    for _ in 0..20 {
        let a = budget.start_write(now, 1_000_000);
        let completed = now + ms(10);
        budget.finish_write(now, completed, a.earned);
        now = completed;
        assert_eq!(budget.remaining(), BASE);
    }
    // Next write stalls on a small frame: allowance is BASE + 10 ms, not banked.
    let a = budget.start_write(now, 1_000);
    assert_eq!(a.allowance, BASE + ms(10));
}

/// H2 regression: microsecond inter-frame gaps and zero-elapsed write-ahead
/// completions during depletion preserve `busy_since`, while full recovery OR a
/// full `base_timeout` without further depletion re-anchors `busy_since`.
#[test]
fn write_budget_busy_since_preserves_across_depletion_and_resets_after_recovery() {
    let t0 = Instant::now();
    let mut budget = WriteBudget::for_persistent(BASE);

    // 1. Frame 1 depletes budget from 10 s down to 3.1 s (`busy_since = t0`).
    let a1 = budget.start_write(t0, 10_000);
    assert!(a1.started_new_episode);
    assert_eq!(a1.episode_started, t0);
    budget.finish_write(t0, t0 + secs(7), a1.earned);
    assert_eq!(budget.remaining(), ms(3_100));
    assert_eq!(budget.busy_since(), Some(t0));

    // 2. Microsecond inter-frame gap (100 µs) during depletion MUST preserve `busy_since`!
    let t2 = t0 + secs(7) + us(100);
    let a2 = budget.start_write(t2, 10_000);
    assert!(
        !a2.started_new_episode,
        "100 µs inter-frame gap must NOT wipe busy_since during depletion"
    );
    assert_eq!(a2.episode_started, t0);

    // 3. Zero-elapsed write-ahead fast frame (`3.1 s -> 3.2 s < 10 s`) MUST also preserve
    // `busy_since`, so a subsequent timeout still coalesces with Episode 1!
    budget.finish_write(t2, t2, a2.earned);
    assert_eq!(budget.busy_since(), Some(t0));
    let a3 = budget.start_write(t2 + us(50), 10_000);
    assert!(!a3.started_new_episode);
    assert_eq!(a3.episode_started, t0);
    budget.finish_write(t2 + us(50), t2 + ms(100) + us(50), a3.earned);
    assert_eq!(budget.busy_since(), Some(t0));

    // 4. Sustained 100 KB/s hovering at partial remaining (< BASE) for a full
    // `BASE` window without depleting DOES re-anchor `busy_since` cleanly
    // (preventing a peer from hovering at `remaining = 5 s` for 60 s to keep a
    // stale `busy_since`).
    let mut cursor = t2 + ms(100) + us(50);
    let hover_end = t0 + secs(7) + BASE + secs(1);
    let mut saw_reset = false;
    while cursor < hover_end {
        let a = budget.start_write(cursor, 100_000);
        if a.started_new_episode {
            saw_reset = true;
            assert_eq!(a.episode_started, cursor);
            break;
        }
        let completed = cursor + secs(1);
        budget.finish_write(cursor, completed, a.earned);
        cursor = completed;
    }
    assert!(
        saw_reset,
        "hovering without depletion for >= base_timeout must re-anchor busy_since"
    );

    // 5. Full idle refill back to `BASE` clears `busy_since` immediately.
    let mut b2 = WriteBudget::for_persistent(BASE);
    let x1 = b2.start_write(t0, 1_000);
    b2.finish_write(t0, t0 + secs(6), x1.earned);
    assert_eq!(b2.busy_since(), Some(t0));
    // Partial idle (1 s) keeps remaining < BASE and preserves busy_since.
    let x2 = b2.start_write(t0 + secs(7), 1_000);
    assert!(!x2.started_new_episode);
    assert_eq!(x2.episode_started, t0);
    b2.finish_write(t0 + secs(7), t0 + secs(7), x2.earned);
    // Full idle (>= 6 s) refills remaining to BASE and clears busy_since.
    let x3 = b2.start_write(t0 + secs(14), 1_000);
    assert!(x3.started_new_episode);
    assert_eq!(x3.episode_started, t0 + secs(14));
    assert_eq!(b2.remaining(), BASE);
}

/// `flush_allowance` earns zero bytes, clamps to `response_deadline`, and
/// preserves `busy_since` across back-to-back writes.
#[test]
fn write_budget_flush_allowance_clamps_to_response_deadline() {
    let t0 = Instant::now();
    let deadline = Some(t0 + secs(12));
    let mut budget = WriteBudget::for_response(BASE);

    // Frame 1 (100 KB, earned 1 s) takes 8 s -> remaining = 3 s, busy_since = t0.
    let a1 = budget.start_write(t0, 100_000);
    budget.finish_write(t0, t0 + secs(8), a1.earned);
    assert_eq!(budget.remaining(), secs(3));

    // Flush immediately at t0 + 8 s: deadline is 4 s away, remaining is 3 s -> 3 s.
    let f1 = budget.flush_allowance(t0 + secs(8), deadline);
    assert_eq!(f1.allowance, secs(3));
    assert_eq!(f1.earned, Duration::ZERO);
    assert!(!f1.started_new_episode);
    assert_eq!(f1.episode_started, t0);

    // Tighter deadline (1 s away) clamps allowance to 1 s.
    let f2 = budget.flush_allowance(t0 + secs(8), Some(t0 + secs(9)));
    assert_eq!(f2.allowance, secs(1));

    // Already past deadline clamps to 0.
    let f3 = budget.flush_allowance(t0 + secs(13), deadline);
    assert_eq!(f3.allowance, Duration::ZERO);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Conservation law: across any sequence of back-to-back writes with no
    /// idle gaps, total elapsed write time never exceeds
    /// `base_timeout + sum(transfer_time(wire_bytes))` (both for responses and
    /// persistent streams).
    #[test]
    fn write_budget_conservation_law(
        persistent in any::<bool>(),
        base_ms in 100_u64..=30_000,
        steps in proptest::collection::vec((1_u64..=500_000, 0_u64..=100), 1..60),
    ) {
        let base = ms(base_ms);
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = if persistent {
            WriteBudget::for_persistent(base)
        } else {
            WriteBudget::for_response(base)
        };
        let mut total_earned = Duration::ZERO;

        for (wire_bytes, pct_of_allowance) in steps {
            let a = budget.start_write(now, wire_bytes);
            prop_assert!(budget.remaining() <= base);
            total_earned = total_earned.saturating_add(a.earned);

            // Spend between 0% and 100% of this frame's allowance.
            let allow_ns = a.allowance.as_nanos();
            let spent_ns = allow_ns.saturating_mul(u128::from(pct_of_allowance)) / 100;
            let spent = Duration::new(
                u64::try_from(spent_ns / 1_000_000_000).unwrap_or(u64::MAX),
                u32::try_from(spent_ns % 1_000_000_000)
                    .expect("remainder mod 1_000_000_000 fits in u32"),
            );
            let completed = now + spent;
            budget.finish_write(now, completed, a.earned);
            now = completed;

            prop_assert!(budget.remaining() <= base);
            prop_assert!(
                now.saturating_duration_since(t0) <= base.saturating_add(total_earned),
                "elapsed {:?} exceeded base {:?} + earned {:?}",
                now.saturating_duration_since(t0),
                base,
                total_earned
            );
        }
    }
}

#[test]
fn output_stall_machine_single_stall_stays_open_and_second_closes() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let stalled = OutputLoadSnapshot {
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        ..Default::default()
    };

    assert_eq!(
        m.on_write_timeout(report(
            6,
            t0,
            t0 + secs(10),
            Default::default(),
            stalled,
            false,
        )),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m.episodes(), 1);

    // Distinct episode starting strictly after Episode 1's timeout closes.
    assert_eq!(
        m.on_write_timeout(report(
            6,
            t0 + secs(11),
            t0 + secs(21),
            stalled,
            stalled,
            false,
        )),
        WriteTimeoutVerdict::CloseConnection
    );
    assert_eq!(m.episodes(), REPEAT_STALL_EPISODES);
}

#[test]
fn output_stall_machine_coalesces_concurrent_timeouts_without_chaining() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let snap = OutputLoadSnapshot::default();

    // Episode 1: stream A stalls [0s, 10s].
    assert_eq!(
        m.on_write_timeout(report(5, t0, t0 + secs(10), snap, snap, false)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    // Stream B started stalling at 5s (<= 10s) and timed out at 15s:
    // coalesces into Episode 1 and MUST NOT advance `last_episode_at` to 15s!
    assert_eq!(
        m.on_write_timeout(report(6, t0 + secs(5), t0 + secs(15), snap, snap, false,)),
        WriteTimeoutVerdict::Coalesced
    );
    assert_eq!(m.episodes(), 1);

    // Stream C started stalling at 12s (> 10s, even though <= 15s):
    // anti-chaining invariant guarantees this counts as Episode 2 and closes!
    assert_eq!(
        m.on_write_timeout(report(12, t0 + secs(12), t0 + secs(22), snap, snap, false,)),
        WriteTimeoutVerdict::CloseConnection
    );
}

/// C1 regression: window decay is checked against `stalled_since` (not
/// `timed_out_at`), so Episode 2's own timeout duration never decays Episode 1.
#[test]
fn output_stall_machine_decays_on_stalled_since_not_timed_out_at() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let snap = OutputLoadSnapshot::default();

    // Episode 1 times out at t0 + 10 s.
    assert_eq!(
        m.on_write_timeout(report(6, t0, t0 + secs(10), snap, snap, false)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    // Episode 2 starts BEFORE `IDLE` elapses (at t0 + 10 s + IDLE - 2 s), even
    // though it times out AFTER `IDLE` (at t0 + 10 s + IDLE + 8 s): MUST escalate!
    let ep2_start = t0 + secs(10) + IDLE - secs(2);
    assert_eq!(
        m.on_write_timeout(report(
            6,
            ep2_start,
            ep2_start + secs(10),
            snap,
            snap,
            false,
        )),
        WriteTimeoutVerdict::CloseConnection
    );

    // Fresh machine: Episode 2 starting AT OR AFTER `IDLE` after Episode 1's
    // timeout decays cleanly and counts as Episode 1 again.
    let mut m2 = OutputStallMachine::new(IDLE);
    assert_eq!(
        m2.on_write_timeout(report(6, t0, t0 + secs(10), snap, snap, false)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    let decayed_start = t0 + secs(10) + IDLE;
    assert_eq!(
        m2.on_write_timeout(report(
            6,
            decayed_start,
            decayed_start + secs(10),
            snap,
            snap,
            false,
        )),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m2.episodes(), 1);
}

/// H3 regression: a `send_window`-starved stream keeps `LocalPriorityStarvation`
/// immunity even when an unrelated `tx-relay` stream simultaneously increments
/// `stream_data_blocked_tx`; conversely, a non-starved stream (or pre-stall
/// burst ACK with `delta_accepted == 0`) is NEVER misclassified.
#[test]
fn output_stall_machine_priority_starvation_uses_per_stream_signal() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let start = OutputLoadSnapshot {
        accepted_send_bytes: 1_000_000,
        acked_bytes: 1_000_000,
        stream_data_blocked_tx: 0,
        ..Default::default()
    };
    let active_with_unrelated_tx_relay_block = OutputLoadSnapshot {
        // 2 MB accepted and ACKed over 10 s (200 KB/s >= 100 KB/s), no DATA_BLOCKED,
        // even though an unrelated `tx-relay` stream incremented `stream_data_blocked_tx`!
        accepted_send_bytes: 3_000_000,
        acked_bytes: 3_000_000,
        stream_data_blocked_tx: 5,
        ..Default::default()
    };

    for i in 0..5_u64 {
        let s = t0 + secs(i * 15);
        assert_eq!(
            m.on_write_timeout(report(
                6,
                s,
                s + secs(10),
                start,
                active_with_unrelated_tx_relay_block,
                true,
            )),
            WriteTimeoutVerdict::LocalPriorityStarvation
        );
    }
    assert_eq!(m.episodes(), 0);

    // Pre-stall initial receive-window burst ACKs (`delta_accepted == 0`) are
    // NEVER classified as local priority starvation, even if `send_window_starved`.
    let pre_stall_blocked = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        acked_bytes: 100_000,
        ..Default::default()
    };
    let acks_settled_no_new_accept = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        acked_bytes: 2_000_000,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(
            6,
            t0 + secs(90),
            t0 + secs(100),
            pre_stall_blocked,
            acks_settled_no_new_accept,
            true,
        )),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m.episodes(), 1);
}

#[test]
fn output_stall_machine_defeats_stream_data_blocked_and_data_blocked_spoofing() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);

    // Attacker reads a decoy stream at 500 KB/s (`accepted` & `acked` += 5 MB),
    // while holding the victim stream blocked on its own `MAX_STREAM_DATA`.
    // `quinn-proto` never marks the victim `send_window_starved`, so both
    // episodes escalate and close!
    let start = OutputLoadSnapshot {
        accepted_send_bytes: 0,
        acked_bytes: 0,
        stream_data_blocked_tx: 0,
        ..Default::default()
    };
    let spoofed = OutputLoadSnapshot {
        accepted_send_bytes: 5_000_000,
        acked_bytes: 5_000_000,
        stream_data_blocked_tx: 1,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(6, t0, t0 + secs(10), start, spoofed, false)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    let spoofed2 = OutputLoadSnapshot {
        accepted_send_bytes: 10_000_000,
        acked_bytes: 10_000_000,
        stream_data_blocked_tx: 2,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(
            6,
            t0 + secs(11),
            t0 + secs(21),
            spoofed,
            spoofed2,
            false,
        )),
        WriteTimeoutVerdict::CloseConnection
    );

    // Latched `data_blocked_active_at` also defeats spoofing even if
    // `send_window_starved` were true.
    let mut m2 = OutputStallMachine::new(IDLE);
    let blocked = OutputLoadSnapshot {
        accepted_send_bytes: 500_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        acked_bytes: 500_000,
        ..Default::default()
    };
    assert_eq!(m2.observe_load(t0, blocked), OutputStallAction::Continue);
    let later_trickle = OutputLoadSnapshot {
        accepted_send_bytes: 500_001,
        acked_bytes: 5_000_000,
        ..blocked
    };
    assert_eq!(
        m2.on_write_timeout(report(
            6,
            t0 + secs(1),
            t0 + secs(11),
            blocked,
            later_trickle,
            true,
        )),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
}

#[test]
fn watchdog_closes_on_data_blocked_at_30s_and_disarms_when_idle() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let watchdog_timeout = OUTBOUND_STREAM_WRITE_TIMEOUT * CONNECTION_SEND_STALL_MULTIPLIER;
    assert_eq!(watchdog_timeout, secs(30));

    // Idle connection has no timer armed.
    assert_eq!(
        m.observe_load(t0, OutputLoadSnapshot::default()),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);

    // Peer hits MAX_DATA = 0 with a blocked stream.
    let blocked = OutputLoadSnapshot {
        accepted_send_bytes: 10_000,
        queued_send_bytes: 65_536,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        ..Default::default()
    };
    assert_eq!(m.observe_load(t0, blocked), OutputStallAction::Continue);
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    // Just before 30 s: still open.
    assert_eq!(
        m.observe_load(t0 + ms(29_999), blocked),
        OutputStallAction::Continue
    );

    // At 30 s: closes neutrally.
    assert_eq!(
        m.on_send_stall_deadline(t0 + secs(30), blocked),
        OutputStallAction::CloseConnection
    );

    // Going idle (no blocked streams, no queued bytes) disarms completely.
    let idle_after = OutputLoadSnapshot {
        send_blocked_streams: 0,
        queued_send_bytes: 0,
        ..blocked
    };
    assert_eq!(
        m.observe_load(t0 + secs(1), idle_after),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);
}

/// C3 regression: 1-byte `MAX_DATA` trickle every 25 s MUST NOT reset the
/// watchdog deadline or clear `data_blocked_active_at`, closing at 30 s.
#[test]
fn watchdog_closes_one_byte_max_data_trickle_at_30s() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let initial = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        acked_bytes: 100_000,
        bytes_in_flight: 0,
        ..Default::default()
    };
    assert_eq!(m.observe_load(t0, initial), OutputStallAction::Continue);
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    // At 25 s, attacker grants MAX_DATA += 1 byte (re-emitting DATA_BLOCKED).
    let trickle_25s = OutputLoadSnapshot {
        accepted_send_bytes: 100_001,
        data_blocked_tx: 2,
        acked_bytes: 100_001,
        ..initial
    };
    assert_eq!(
        m.observe_load(t0 + secs(25), trickle_25s),
        OutputStallAction::Continue
    );
    // Deadline stays anchored at t0 + 30 s!
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    // At 30 s, delta_accepted (1 B) < 3_000_000 B -> closes!
    assert_eq!(
        m.on_send_stall_deadline(t0 + secs(30), trickle_25s),
        OutputStallAction::CloseConnection
    );
}

/// C3 regression: 1-packet (1,200 B) ACK trickle every 25 s with `send_window`
/// full (`bytes_in_flight > 0`, `stream_data_blocked_tx` unchanged) closes at 30 s.
#[test]
fn watchdog_closes_one_packet_ack_trickle_and_zero_ack_blackhole_at_30s() {
    let t0 = Instant::now();

    // 1. 1,200-byte ACK trickle every 25 s on `send_window` / `cwnd`.
    let mut m_trickle = OutputStallMachine::new(IDLE);
    let start = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        queued_send_bytes: 500_000,
        send_blocked_streams: 1,
        data_blocked_tx: 0,
        stream_data_blocked_tx: 0,
        acked_bytes: 1_500_000,
        bytes_in_flight: 500_000,
    };
    assert_eq!(
        m_trickle.observe_load(t0, start),
        OutputStallAction::Continue
    );
    assert_eq!(m_trickle.send_stall_deadline(), Some(t0 + secs(30)));

    let trickle_25s = OutputLoadSnapshot {
        accepted_send_bytes: 2_001_200,
        acked_bytes: 1_501_200,
        ..start
    };
    assert_eq!(
        m_trickle.observe_load(t0 + secs(25), trickle_25s),
        OutputStallAction::Continue
    );
    assert_eq!(m_trickle.send_stall_deadline(), Some(t0 + secs(30)));
    assert_eq!(
        m_trickle.on_send_stall_deadline(t0 + secs(30), trickle_25s),
        OutputStallAction::CloseConnection
    );

    // 2. Idle-to-blackhole with zero ACKs (`delta_acked == 0`) closes at 30 s
    // even if `stream_data_blocked_tx` incremented.
    let mut m_blackhole = OutputStallMachine::new(IDLE);
    assert_eq!(
        m_blackhole.observe_load(t0, start),
        OutputStallAction::Continue
    );
    let blackhole_30s = OutputLoadSnapshot {
        stream_data_blocked_tx: 2,
        ..start
    };
    assert_eq!(
        m_blackhole.on_send_stall_deadline(t0 + secs(30), blackhole_30s),
        OutputStallAction::CloseConnection
    );
}

/// M1 + PR #2887 isolation regression: a single opted-out `tx-relay` stream
/// trickling at 95 KB/s on its own `MAX_STREAM_DATA` (incrementing
/// `stream_data_blocked_tx`, `data_blocked_tx == 0`, `delta_acked > 0`) MUST
/// NOT be closed by Pillar 3's connection-wide watchdog.
#[test]
fn watchdog_preserves_tx_relay_single_stream_max_stream_data_trickle() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);

    // Pure single-stream MAX_STREAM_DATA with `bytes_in_flight == 0` never even arms.
    let stream_blocked_idle_wire = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 128_000,
        send_blocked_streams: 1,
        data_blocked_tx: 0,
        stream_data_blocked_tx: 3,
        acked_bytes: 100_000,
        bytes_in_flight: 0,
    };
    assert_eq!(
        m.observe_load(t0, stream_blocked_idle_wire),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);

    // Even while `bytes_in_flight > 0` during a 95 KB/s single-stream
    // `MAX_STREAM_DATA` trickle (below 100 KB/s, `stream_data_blocked_tx`
    // incrementing, `data_blocked_tx == 0`, `delta_acked > 0`), Pillar 3 slides
    // the window instead of tearing down the shared QUIC connection!
    let trickle_start = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 128_000,
        send_blocked_streams: 1,
        data_blocked_tx: 0,
        stream_data_blocked_tx: 3,
        acked_bytes: 80_000,
        bytes_in_flight: 20_000,
    };
    assert_eq!(
        m.observe_load(t0, trickle_start),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    let trickle_30s = OutputLoadSnapshot {
        // 95 KB/s * 30 s = 2_850_000 B (< 3_000_000 B floor), with
        // `stream_data_blocked_tx` rising on each small `MAX_STREAM_DATA` grant.
        accepted_send_bytes: 2_950_000,
        acked_bytes: 2_930_000,
        stream_data_blocked_tx: 25,
        ..trickle_start
    };
    assert_eq!(
        m.on_send_stall_deadline(t0 + secs(30), trickle_30s),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(60)));
}

#[test]
fn watchdog_slides_under_healthy_sustained_progress_and_clears_data_blocked_when_drained() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let blocked = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        acked_bytes: 100_000,
        bytes_in_flight: 0,
        ..Default::default()
    };

    assert_eq!(m.observe_load(t0, blocked), OutputStallAction::Continue);
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    // Blocked stream drains (`send_blocked_streams == 0`) AND peer accepted
    // more bytes -> clears `data_blocked_active_at` and disarms cleanly.
    let drained = OutputLoadSnapshot {
        accepted_send_bytes: 164_000,
        queued_send_bytes: 0,
        send_blocked_streams: 0,
        ..blocked
    };
    assert_eq!(
        m.observe_load(t0 + secs(5), drained),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);

    // Sustained healthy progress (`>= 100 KB/s`) under continuous send-window
    // saturation (`bytes_in_flight > 0`, `send_blocked_streams > 0`) slides
    // the deadline every 30 s without ever closing.
    let mut m_prio = OutputStallMachine::new(IDLE);
    let mut snap = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        acked_bytes: 100_000,
        bytes_in_flight: 200_000,
        ..Default::default()
    };
    assert_eq!(m_prio.observe_load(t0, snap), OutputStallAction::Continue);
    for step in 1..=5_u64 {
        snap.accepted_send_bytes += 4_000_000;
        snap.acked_bytes += 4_000_000;
        let at = t0 + secs(step * 30);
        assert_eq!(
            m_prio.on_send_stall_deadline(at, snap),
            OutputStallAction::Continue
        );
        assert_eq!(m_prio.send_stall_deadline(), Some(at + secs(30)));
    }
}

#[test]
fn load_wake_stays_quiet_when_healthy_and_wakes_on_state_transitions() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);

    // Idle and healthy unblocked traffic never wake `serve_connection`.
    let idle = OutputLoadSnapshot::default();
    assert!(!m.load_wake().wakes_on(idle));
    let healthy = OutputLoadSnapshot {
        accepted_send_bytes: 5_000_000,
        acked_bytes: 4_500_000,
        bytes_in_flight: 500_000,
        ..Default::default()
    };
    assert!(!m.load_wake().wakes_on(healthy));

    // Single-stream `MAX_STREAM_DATA` without `DATA_BLOCKED` or in-flight bytes
    // does not wake either.
    let single_stream = OutputLoadSnapshot {
        accepted_send_bytes: 5_000_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        stream_data_blocked_tx: 4,
        acked_bytes: 5_000_000,
        bytes_in_flight: 0,
        data_blocked_tx: 0,
    };
    assert!(!m.load_wake().wakes_on(single_stream));

    // `DATA_BLOCKED` wakes immediately, arms watchdog, and satisfies fixed point.
    let blocked = OutputLoadSnapshot {
        accepted_send_bytes: 5_000_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        data_blocked_tx: 1,
        acked_bytes: 5_000_000,
        bytes_in_flight: 0,
        stream_data_blocked_tx: 4,
    };
    assert!(m.load_wake().wakes_on(blocked));
    assert_eq!(m.observe_load(t0, blocked), OutputStallAction::Continue);
    assert!(!m.load_wake().wakes_on(blocked));

    // While `send_blocked_streams > 0`, a 1-byte `MAX_DATA` advance without a
    // new `DATA_BLOCKED` does NOT wake or clear `data_blocked_active_at`.
    assert!(!m.load_wake().wakes_on(OutputLoadSnapshot {
        accepted_send_bytes: 5_000_001,
        ..blocked
    }));

    // Once `send_blocked_streams == 0` AND `accepted_send_bytes > at`, it wakes
    // immediately so `data_blocked_active_at` clears and the watchdog disarms.
    let drained = OutputLoadSnapshot {
        accepted_send_bytes: 5_064_000,
        queued_send_bytes: 0,
        send_blocked_streams: 0,
        ..blocked
    };
    assert!(m.load_wake().wakes_on(drained));
    assert_eq!(
        m.observe_load(t0 + secs(1), drained),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);
    assert!(!m.load_wake().wakes_on(drained));

    // Arming on blackhole (`bytes_in_flight > 0`, `send_blocked_streams > 0`)
    // wakes once to arm, stays quiet while still blocked, and wakes once to disarm.
    let blackhole = OutputLoadSnapshot {
        accepted_send_bytes: 5_064_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        bytes_in_flight: 200_000,
        ..drained
    };
    assert!(m.load_wake().wakes_on(blackhole));
    assert_eq!(
        m.observe_load(t0 + secs(2), blackhole),
        OutputStallAction::Continue
    );
    assert!(!m.load_wake().wakes_on(blackhole));
    assert!(m.load_wake().wakes_on(healthy));
    assert_eq!(
        m.observe_load(t0 + secs(3), healthy),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);
    assert!(!m.load_wake().wakes_on(healthy));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Fixed-point proptest for `OutputStallWake`: after any `Continue` step of
    /// `observe_load` or `on_send_stall_deadline`, `load_wake().wakes_on(snap)`
    /// MUST be `false` so `watch::Receiver::wait_for` can never busy-spin.
    #[test]
    fn load_wake_never_matches_last_observed_snapshot(
        steps in proptest::collection::vec(
            (
                0_u64..=35_000,
                0_u64..=5_000_000,
                0_u64..=512_000,
                0_u64..=4,
                0_u64..=3,
                0_u64..=3,
                0_u64..=5_000_000,
                0_u64..=512_000,
            ),
            1..80,
        ),
    ) {
        let mut now = Instant::now();
        let mut m = OutputStallMachine::new(IDLE);
        let mut accepted = 0_u64;
        let mut acked = 0_u64;
        let mut data_blocked_tx = 0_u64;
        let mut stream_data_blocked_tx = 0_u64;

        for (dt_ms, d_accepted, queued, blocked_streams, d_db, d_sdb, d_acked, in_flight) in steps {
            now += ms(dt_ms);
            accepted = accepted.saturating_add(d_accepted);
            acked = acked.saturating_add(d_acked);
            data_blocked_tx = data_blocked_tx.saturating_add(d_db);
            stream_data_blocked_tx = stream_data_blocked_tx.saturating_add(d_sdb);
            let snap = OutputLoadSnapshot {
                accepted_send_bytes: accepted,
                queued_send_bytes: queued,
                send_blocked_streams: blocked_streams,
                data_blocked_tx,
                stream_data_blocked_tx,
                acked_bytes: acked,
                bytes_in_flight: in_flight,
            };
            if m.observe_load(now, snap) == OutputStallAction::Continue {
                prop_assert!(
                    !m.load_wake().wakes_on(snap),
                    "load_wake matched the exact snapshot observe_load just processed: {snap:?}"
                );
            }
            if let Some(deadline) = m.send_stall_deadline() {
                if deadline <= now
                    && m.on_send_stall_deadline(now, snap) == OutputStallAction::Continue
                {
                    prop_assert!(
                        !m.load_wake().wakes_on(snap),
                        "load_wake matched snapshot after on_send_stall_deadline: {snap:?}"
                    );
                }
            }
        }
    }

    /// Invariant proptest for `OutputStallMachine`:
    /// - Idle snapshots always leave `send_stall_deadline() == None`.
    /// - Single-stream `MAX_STREAM_DATA` without `DATA_BLOCKED` or in-flight
    ///   bytes never arms `send_stall_deadline()`.
    /// - Pure local priority starvation (`send_window_starved == true`) never
    ///   increments `episodes()`.
    #[test]
    fn output_stall_machine_invariants(
        steps in proptest::collection::vec((0_u8..4, 1_u64..=40_000, 1_u64..=200_000), 1..60),
    ) {
        let t0 = Instant::now();
        let mut now = t0;
        let mut m = OutputStallMachine::new(IDLE);
        let mut accepted = 0_u64;
        let mut acked = 0_u64;
        let mut stream_blocked_tx = 0_u64;

        for (kind, dt_ms, delta_bytes) in steps {
            now += ms(dt_ms);
            match kind {
                0 => {
                    // Idle connection snapshot.
                    let snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        queued_send_bytes: 0,
                        send_blocked_streams: 0,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        acked_bytes: acked,
                        bytes_in_flight: 0,
                    };
                    prop_assert_eq!(m.observe_load(now, snap), OutputStallAction::Continue);
                    prop_assert_eq!(m.send_stall_deadline(), None);
                }
                1 => {
                    // Single-stream MAX_STREAM_DATA only.
                    stream_blocked_tx += 1;
                    let snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        queued_send_bytes: delta_bytes,
                        send_blocked_streams: 1,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        acked_bytes: acked,
                        bytes_in_flight: 0,
                    };
                    prop_assert_eq!(m.observe_load(now, snap), OutputStallAction::Continue);
                    prop_assert_eq!(m.send_stall_deadline(), None);
                }
                2 => {
                    // Pure local priority starvation timeout report. Also advance
                    // `accepted`/`acked` across the `dt_ms` elapsed before the
                    // timeout started so the connection maintains `>= 100 KB/s`
                    // continuously across any active watchdog window.
                    let pre_needed =
                        min_rate_bytes(ms(dt_ms), RESPONSE_MIN_READ_RATE_BYTES_PER_SEC)
                            .saturating_add(1);
                    acked = acked.saturating_add(pre_needed);
                    accepted = accepted.saturating_add(pre_needed);
                    let before_episodes = m.episodes();
                    let dur = secs(10);
                    let start_snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        acked_bytes: acked,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        ..Default::default()
                    };
                    let needed = min_rate_bytes(dur, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC);
                    acked = acked.saturating_add(needed).saturating_add(delta_bytes);
                    accepted = accepted.saturating_add(needed).saturating_add(delta_bytes);
                    let end_snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        acked_bytes: acked,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        ..Default::default()
                    };
                    let verdict = m.on_write_timeout(report(
                        6,
                        now,
                        now + dur,
                        start_snap,
                        end_snap,
                        true,
                    ));
                    prop_assert_eq!(verdict, WriteTimeoutVerdict::LocalPriorityStarvation);
                    prop_assert_eq!(m.episodes(), before_episodes);
                    now += dur;
                }
                _ => {
                    // Connection-wide progress at >= floor rate with bytes in flight.
                    let needed = min_rate_bytes(ms(dt_ms), RESPONSE_MIN_READ_RATE_BYTES_PER_SEC)
                        .saturating_add(delta_bytes);
                    accepted = accepted.saturating_add(needed);
                    acked = acked.saturating_add(needed);
                    let snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        queued_send_bytes: delta_bytes,
                        send_blocked_streams: 1,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        acked_bytes: acked,
                        bytes_in_flight: delta_bytes,
                    };
                    prop_assert_eq!(m.observe_load(now, snap), OutputStallAction::Continue);
                    prop_assert!(m.send_stall_deadline().is_some());
                }
            }
        }
    }
}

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

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

fn report(
    stream_kind: u16,
    stalled_since: Instant,
    timed_out_at: Instant,
    load_at_start: OutputLoadSnapshot,
    load_at_timeout: OutputLoadSnapshot,
) -> WriteTimeoutReport {
    WriteTimeoutReport {
        stream_kind,
        stalled_since,
        timed_out_at,
        load_at_start,
        load_at_timeout,
    }
}

#[test]
fn transfer_time_and_min_rate_bytes_handle_bounds_and_saturation() {
    assert_eq!(
        transfer_time(0, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        Duration::ZERO
    );
    assert_eq!(
        transfer_time(1, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        ms(1)
    );
    assert_eq!(
        transfer_time(100_000, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        secs(1)
    );
    assert_eq!(
        transfer_time(2_000_000, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC),
        secs(20)
    );
    assert_eq!(transfer_time(1, 0), Duration::from_millis(u64::MAX));
    assert_eq!(transfer_time(u64::MAX, 1), Duration::from_millis(u64::MAX));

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

/// A conformant peer reading at exactly `100 KB/s` never exhausts `WriteBudget`
/// across arbitrarily many frames, on either a response or persistent stream.
#[test]
fn write_budget_permits_sustained_100kbps_reader() {
    for persistent in [false, true] {
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = if persistent {
            WriteBudget::for_persistent(BASE)
        } else {
            WriteBudget::for_response(BASE)
        };
        for _ in 0..500 {
            // 10 KB in 100 ms == 100 KB/s exactly.
            let a = budget.start_write(now, 10_000);
            assert!(a.allowance >= ms(100));
            let completed = now + ms(100);
            budget.finish_write(now, completed, a.earned);
            now = completed;
        }
        assert_eq!(budget.remaining(), BASE);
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

/// A single regulation pause depletes the bucket partially, and subsequent
/// idle time or fast reads restore it cleanly.
#[test]
fn write_budget_recovers_after_regulation_pause() {
    let t0 = Instant::now();
    let mut budget = WriteBudget::for_persistent(BASE);

    // 7-second pause on a 10 KB frame (earns 100 ms): leaves 3.1 s.
    let a1 = budget.start_write(t0, 10_000);
    assert!(a1.started_new_episode);
    assert_eq!(a1.episode_started, t0);
    budget.finish_write(t0, t0 + secs(7), a1.earned);
    assert_eq!(budget.remaining(), ms(3_100));

    // Back-to-back write at the exact completion instant continues the episode.
    let a2 = budget.start_write(t0 + secs(7), 10_000);
    assert!(!a2.started_new_episode);
    assert_eq!(a2.episode_started, t0);
    // Peer recovered and reads 10 KB in 10 ms (faster than 100 KB/s):
    // `new_remaining (3.19s) >= old_remaining (3.1s)` clears `busy_since`!
    budget.finish_write(t0 + secs(7), t0 + ms(7_010), a2.earned);
    assert_eq!(budget.remaining(), ms(3_190));

    // Next write opens a fresh episode (no stale `t0` coalescing or stale `acked_bytes`).
    let a3 = budget.start_write(t0 + ms(7_010), 10_000);
    assert!(a3.started_new_episode);
    assert_eq!(a3.episode_started, t0 + ms(7_010));
    budget.finish_write(t0 + ms(7_010), t0 + ms(7_020), a3.earned);

    // 10 seconds idle refills the bucket to full `BASE`.
    let a4 = budget.start_write(t0 + secs(17), 1_000);
    assert!(a4.started_new_episode);
    assert_eq!(a4.episode_started, t0 + secs(17));
    assert_eq!(budget.remaining(), BASE);
}

/// Idle refill restoring any budget clears `busy_since` so the next write
/// starts a fresh episode with a fresh load snapshot.
#[test]
fn write_budget_idle_refill_resets_busy_since() {
    let t0 = Instant::now();
    let mut budget = WriteBudget::for_persistent(BASE);

    // Frame 1 takes 6 s, depleting remaining to 4.01 s while keeping busy_since = t0.
    let a1 = budget.start_write(t0, 1_000);
    budget.finish_write(t0, t0 + secs(6), a1.earned);
    assert_eq!(budget.remaining(), ms(4_010));

    // 1 second of idle restores remaining to 5.01 s (> 4.01 s), which clears busy_since.
    let t2 = t0 + secs(7);
    let a2 = budget.start_write(t2, 1_000);
    assert!(a2.started_new_episode);
    assert_eq!(a2.episode_started, t2);
    assert_eq!(a2.allowance, ms(5_020));
}

/// `flush_allowance` earns zero bytes, clamps to `response_deadline`, refills
/// idle time, and tracks `busy_since` identically to `start_write`.
#[test]
fn write_budget_flush_allowance_clamps_to_response_deadline() {
    let t0 = Instant::now();
    let deadline = t0 + secs(12);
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
    let f2 = budget.flush_allowance(t0 + secs(8), t0 + secs(9));
    assert_eq!(f2.allowance, secs(1));

    // Already past deadline clamps to 0.
    let f3 = budget.flush_allowance(t0 + secs(13), deadline);
    assert_eq!(f3.allowance, Duration::ZERO);
}

#[test]
fn persistent_budget_caps_each_frame_to_base_timeout() {
    let t0 = Instant::now();
    let mut persistent = WriteBudget::for_persistent(BASE);
    let a = persistent.start_write(t0, 2_000_000);
    assert_eq!(a.allowance, BASE);
    assert_eq!(a.earned, secs(20));

    let mut response = WriteBudget::for_response(BASE);
    let r = response.start_write(t0, 2_000_000);
    assert_eq!(r.allowance, secs(30));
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
            if persistent {
                prop_assert!(a.allowance <= base);
            }
            total_earned = total_earned.saturating_add(a.earned);

            // Spend between 0% and 100% of this frame's allowance.
            let allow_ms = u64::try_from(a.allowance.as_millis()).unwrap_or(u64::MAX);
            let spent = ms(allow_ms.saturating_mul(pct_of_allowance) / 100);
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
        m.on_write_timeout(report(6, t0, t0 + secs(10), Default::default(), stalled)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m.episodes(), 1);

    // Distinct episode starting strictly after Episode 1's timeout closes.
    assert_eq!(
        m.on_write_timeout(report(6, t0 + secs(11), t0 + secs(21), stalled, stalled,)),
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
        m.on_write_timeout(report(5, t0, t0 + secs(10), snap, snap)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    // Stream B started stalling at 5s (<= 10s) and timed out at 15s:
    // coalesces into Episode 1 and MUST NOT advance `last_episode_at` to 15s!
    assert_eq!(
        m.on_write_timeout(report(6, t0 + secs(5), t0 + secs(15), snap, snap)),
        WriteTimeoutVerdict::Coalesced
    );
    assert_eq!(m.episodes(), 1);

    // Stream C started stalling at 12s (> 10s, even though <= 15s):
    // anti-chaining invariant guarantees this counts as Episode 2 and closes!
    assert_eq!(
        m.on_write_timeout(report(12, t0 + secs(12), t0 + secs(22), snap, snap)),
        WriteTimeoutVerdict::CloseConnection
    );
}

#[test]
fn output_stall_machine_decays_after_idle_timeout() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let snap = OutputLoadSnapshot::default();

    assert_eq!(
        m.on_write_timeout(report(6, t0, t0 + secs(10), snap, snap)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    // Exactly `IDLE` later, the old episode decays and this becomes Episode 1 again.
    let later = t0 + secs(10) + IDLE;
    assert_eq!(
        m.on_write_timeout(report(6, later - secs(10), later, snap, snap)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m.episodes(), 1);
}

#[test]
fn output_stall_machine_ignores_local_priority_starvation() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let start = OutputLoadSnapshot {
        accepted_send_bytes: 1_000_000,
        acked_bytes: 1_000_000,
        ..Default::default()
    };
    let active_peer = OutputLoadSnapshot {
        // 2 MB accepted and ACKed over 10 s (200 KB/s >= 100 KB/s) with no
        // DATA_BLOCKED or STREAM_DATA_BLOCKED: genuine local send_window
        // priority starvation.
        accepted_send_bytes: 3_000_000,
        acked_bytes: 3_000_000,
        ..Default::default()
    };

    for i in 0..5_u64 {
        let s = t0 + secs(i * 15);
        assert_eq!(
            m.on_write_timeout(report(6, s, s + secs(10), start, active_peer)),
            WriteTimeoutVerdict::LocalPriorityStarvation
        );
    }
    assert_eq!(m.episodes(), 0);

    // Conversely, if a silent non-reader's pre-stall initial receive-window
    // burst finishes being ACKed after `STREAM_DATA_BLOCKED` was already
    // published (`delta_acked >= min_progress`, `stream_data_blocked_tx`
    // unchanged, `delta_accepted == 0`), it is a genuine stall episode, NOT
    // local priority starvation.
    let pre_stall_blocked = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        acked_bytes: 100_000,
        stream_data_blocked_tx: 1,
        ..Default::default()
    };
    let acks_settled_no_new_accept = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        acked_bytes: 2_000_000,
        stream_data_blocked_tx: 1,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(
            6,
            t0 + secs(90),
            t0 + secs(100),
            pre_stall_blocked,
            acks_settled_no_new_accept,
        )),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );
    assert_eq!(m.episodes(), 1);
}

#[test]
fn output_stall_machine_defeats_stream_data_blocked_and_data_blocked_spoofing() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);

    // Attacker reads a decoy stream at 500 KB/s (`acked_bytes += 5 MB`),
    // while holding the victim stream blocked on `MAX_STREAM_DATA`.
    let start = OutputLoadSnapshot {
        acked_bytes: 0,
        stream_data_blocked_tx: 0,
        ..Default::default()
    };
    let spoofed = OutputLoadSnapshot {
        acked_bytes: 5_000_000,
        stream_data_blocked_tx: 1,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(6, t0, t0 + secs(10), start, spoofed)),
        WriteTimeoutVerdict::EpisodeRecorded { episodes: 1 }
    );

    // Second spoofed episode on a new stream closes the connection.
    let spoofed2 = OutputLoadSnapshot {
        acked_bytes: 10_000_000,
        stream_data_blocked_tx: 2,
        ..Default::default()
    };
    assert_eq!(
        m.on_write_timeout(report(6, t0 + secs(11), t0 + secs(21), spoofed, spoofed2,)),
        WriteTimeoutVerdict::CloseConnection
    );

    // Also verify remembered `data_blocked_active_at` prevents spoofing even
    // when `quinn-proto` already emitted `DATA_BLOCKED` before `load_at_start`.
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
    let later_same_accepted = OutputLoadSnapshot {
        acked_bytes: 5_000_000,
        ..blocked
    };
    assert_eq!(
        m2.on_write_timeout(report(
            6,
            t0 + secs(1),
            t0 + secs(11),
            blocked,
            later_same_accepted,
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

#[test]
fn watchdog_does_not_arm_on_single_stream_max_stream_data() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let stream_blocked = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 128_000,
        send_blocked_streams: 1,
        data_blocked_tx: 0,
        stream_data_blocked_tx: 3,
        acked_bytes: 100_000,
        bytes_in_flight: 0,
    };

    assert_eq!(
        m.observe_load(t0, stream_blocked),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);

    // Even after 60 s, single-stream MAX_STREAM_DATA alone does not trigger
    // the connection-wide watchdog.
    assert_eq!(
        m.observe_load(t0 + secs(60), stream_blocked),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);
}

#[test]
fn watchdog_closes_blackhole_with_bytes_in_flight_and_respects_progress() {
    let t0 = Instant::now();
    let mut m = OutputStallMachine::new(IDLE);
    let blackhole = OutputLoadSnapshot {
        accepted_send_bytes: 2_000_000,
        queued_send_bytes: 500_000,
        send_blocked_streams: 1,
        data_blocked_tx: 0,
        stream_data_blocked_tx: 0,
        acked_bytes: 1_500_000,
        bytes_in_flight: 500_000,
    };

    assert_eq!(m.observe_load(t0, blackhole), OutputStallAction::Continue);
    assert_eq!(m.send_stall_deadline(), Some(t0 + secs(30)));

    // Trickle ACKs far below 100 KB/s (only 10 KB in 30 s) still close at 30 s.
    let trickle = OutputLoadSnapshot {
        acked_bytes: 1_510_000,
        ..blackhole
    };
    assert_eq!(
        m.on_send_stall_deadline(t0 + secs(30), trickle),
        OutputStallAction::CloseConnection
    );

    // Conversely, active ACKs >= 100 KB/s (3 MB in 30 s) slide the window instead of closing.
    let mut m_healthy = OutputStallMachine::new(IDLE);
    assert_eq!(
        m_healthy.observe_load(t0, blackhole),
        OutputStallAction::Continue
    );
    let draining = OutputLoadSnapshot {
        acked_bytes: 4_500_000,
        ..blackhole
    };
    assert_eq!(
        m_healthy.on_send_stall_deadline(t0 + secs(30), draining),
        OutputStallAction::Continue
    );
    assert_eq!(m_healthy.send_stall_deadline(), Some(t0 + secs(60)));
}

#[test]
fn watchdog_accepted_send_bytes_progress_resets_window_and_clears_data_blocked() {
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

    // At 20 s, peer grants MAX_DATA and QUIC accepts more bytes -> clears
    // `data_blocked_active_at`; with `bytes_in_flight == 0`, watchdog disarms!
    let progressed = OutputLoadSnapshot {
        accepted_send_bytes: 150_000,
        ..blocked
    };
    assert_eq!(
        m.observe_load(t0 + secs(20), progressed),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);

    // Under local priority starvation (`bytes_in_flight > 0` and
    // `send_blocked_streams > 0`), steady `accepted_send_bytes` progress keeps
    // sliding the deadline so the connection never closes.
    let mut m_prio = OutputStallMachine::new(IDLE);
    let mut snap = OutputLoadSnapshot {
        accepted_send_bytes: 100_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        bytes_in_flight: 200_000,
        ..Default::default()
    };
    for step in 0..10_u64 {
        snap.accepted_send_bytes += 50_000;
        let at = t0 + secs(step * 10);
        assert_eq!(m_prio.observe_load(at, snap), OutputStallAction::Continue);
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

    // While stalled with no state transition, periodic publishes stay quiet
    // until either the stall clears or `send_stall_deadline` fires.
    assert!(!m.load_wake().wakes_on(OutputLoadSnapshot {
        queued_send_bytes: 128_000,
        ..blocked
    }));

    // Advancing `accepted_send_bytes` while `data_blocked_active_at` is set
    // wakes immediately so the stale `DATA_BLOCKED` flag clears right away.
    let unblocked = OutputLoadSnapshot {
        accepted_send_bytes: 5_064_000,
        ..blocked
    };
    assert!(m.load_wake().wakes_on(unblocked));
    assert_eq!(
        m.observe_load(t0 + secs(1), unblocked),
        OutputStallAction::Continue
    );
    assert_eq!(m.send_stall_deadline(), None);
    assert!(!m.load_wake().wakes_on(unblocked));

    // Arming on blackhole (`bytes_in_flight > 0`, `send_blocked_streams > 0`)
    // wakes once to arm, stays quiet while still blocked, and wakes once to disarm.
    let blackhole = OutputLoadSnapshot {
        accepted_send_bytes: 5_064_000,
        queued_send_bytes: 64_000,
        send_blocked_streams: 1,
        bytes_in_flight: 200_000,
        ..unblocked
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
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// Fixed-point proptest for `OutputStallWake`: after any `Continue` step of
    /// `observe_load` or `on_send_stall_deadline`, `load_wake().wakes_on(snap)`
    /// MUST be `false` so `watch::Receiver::wait_for` can never busy-spin.
    #[test]
    fn load_wake_never_matches_last_observed_snapshot(
        steps in proptest::collection::vec(
            (
                0_u64..=10_000,
                0_u64..=1_000_000,
                0_u64..=512_000,
                0_u64..=4,
                0_u64..=3,
                0_u64..=1_000_000,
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

        for (dt_ms, d_accepted, queued, blocked_streams, d_db, d_acked, in_flight) in steps {
            now += ms(dt_ms);
            accepted = accepted.saturating_add(d_accepted);
            acked = acked.saturating_add(d_acked);
            data_blocked_tx = data_blocked_tx.saturating_add(d_db);
            let snap = OutputLoadSnapshot {
                accepted_send_bytes: accepted,
                queued_send_bytes: queued,
                send_blocked_streams: blocked_streams,
                data_blocked_tx,
                stream_data_blocked_tx: 0,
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
    /// - Pure local priority starvation never increments `episodes()`.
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
                    // Pure local priority starvation timeout report.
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
                    accepted = accepted.saturating_add(needed);
                    let end_snap = OutputLoadSnapshot {
                        accepted_send_bytes: accepted,
                        acked_bytes: acked,
                        data_blocked_tx: 0,
                        stream_data_blocked_tx: stream_blocked_tx,
                        ..Default::default()
                    };
                    let verdict = m.on_write_timeout(report(6, now, now + dur, start_snap, end_snap));
                    prop_assert_eq!(verdict, WriteTimeoutVerdict::LocalPriorityStarvation);
                    prop_assert_eq!(m.episodes(), before_episodes);
                    now += dur;
                }
                _ => {
                    // Connection-wide progress with bytes in flight.
                    accepted = accepted.saturating_add(delta_bytes);
                    acked = acked.saturating_add(delta_bytes);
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
                    prop_assert_eq!(m.send_stall_deadline(), Some(now + secs(30)));
                }
            }
        }
    }
}

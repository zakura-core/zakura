//! Stream budget and connection progress tests.

use proptest::prelude::*;

use super::*;

const BASE: Duration = Duration::from_secs(10);

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn us(micros: u64) -> Duration {
    Duration::from_micros(micros)
}

fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}

#[test]
fn transfer_time_handles_bounds_nanos_and_saturation() {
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

    assert_eq!(response_write_budget(BASE, 0), BASE);
    assert_eq!(response_write_budget(BASE, 1_000_000), secs(20));
    assert_eq!(
        response_write_budget(Duration::MAX, u64::MAX),
        Duration::MAX
    );
}

#[test]
fn duration_max_deadlines_never_panic() {
    let mut budget = WriteBudget::new(Duration::MAX);
    assert_eq!(budget.start_write(Instant::now(), u64::MAX), Duration::MAX);
}

/// A slow reader cannot claim a fresh 10 s timeout for every frame (V12 F-501).
#[test]
fn write_budget_bounds_multi_frame_trickle_reader() {
    let t0 = Instant::now();
    let mut now = t0;
    let mut budget = WriteBudget::new(BASE);
    let total_bytes = 1_000 * 1_000_u64;
    let response_deadline = t0 + response_write_budget(BASE, total_bytes);
    let mut frames_written = 0_u64;

    // Peer reads 1 KB every 500 ms (2 KB/s — 50× slower than the 100 KB/s floor).
    for _ in 0..1_000 {
        let a = budget.start_write(now, 1_000);
        let step = a.min(response_deadline.saturating_duration_since(now));
        if step < ms(500) {
            now += step;
            break;
        }
        let completed = now + ms(500);
        budget.finish_write(now, completed, a);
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
    // Send 10 KB frames at exactly 100 KB/s.
    {
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = WriteBudget::new(BASE);
        for _ in 0..500 {
            let a = budget.start_write(now, 10_000);
            assert!(a >= ms(100));
            let completed = now + ms(100);
            budget.finish_write(now, completed, a);
            now = completed;
        }
        assert_eq!(budget.remaining, BASE);
    }

    // Full 2 MiB `block_sync` frames on a persistent stream at 100 KB/s (20.97 s/frame)
    // and 150 KB/s (13.98 s/frame) both complete comfortably without timing out!
    const TWO_MIB: u64 = 2 * 1024 * 1024;
    for rate_bps in [100_000_u64, 150_000_u64] {
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = WriteBudget::new(BASE);
        let frame_time = transfer_time(TWO_MIB, rate_bps);
        for _ in 0..20 {
            let a = budget.start_write(now, TWO_MIB);
            assert!(
                a >= frame_time,
                "rate={rate_bps}: allowance {:?} < frame_time {:?}",
                a,
                frame_time
            );
            let completed = now + frame_time;
            budget.finish_write(now, completed, a);
            now = completed;
            assert_eq!(budget.remaining, BASE);
        }
    }
}

/// Fast writes never bank credit above `base_timeout`.
#[test]
fn write_budget_never_banks_above_base_timeout() {
    let t0 = Instant::now();
    let mut now = t0;
    let mut budget = WriteBudget::new(BASE);
    for _ in 0..20 {
        let a = budget.start_write(now, 1_000_000);
        let completed = now + ms(10);
        budget.finish_write(now, completed, a);
        now = completed;
        assert_eq!(budget.remaining, BASE);
    }
    // Next write stalls on a small frame: allowance is BASE + 10 ms, not banked.
    let a = budget.start_write(now, 1_000);
    assert_eq!(a, BASE + ms(10));
}

#[test]
fn idle_time_restores_credit_and_flush_earns_none() {
    let t0 = Instant::now();
    let mut budget = WriteBudget::new(BASE);
    let allowance = budget.start_write(t0, 100_000);
    budget.finish_write(t0, t0 + secs(8), allowance);
    assert_eq!(budget.start_write(t0 + secs(8), 0), secs(3));
    budget.finish_write(t0 + secs(8), t0 + secs(8), secs(3));
    assert_eq!(budget.start_write(t0 + secs(10), 0), secs(5));
}

#[tokio::test(start_paused = true)]
async fn slow_upload_keeps_connection_open_until_acks_stop() {
    let mut load = ConnLoad::with_path(ms(10), 0, 0);
    load.queued_send_bytes = 64_000;
    load.send_blocked_streams = 1;
    let (tx, rx) = watch::channel(load);
    let stall = wait_for_output_stall(rx);
    zakura_rt::pin!(stall);

    // Thirteen syncing peers share a 10 Mbit/s uplink.
    let bytes_per_second = 10_000_000 / 8 / 13;
    assert!(bytes_per_second < RESPONSE_MIN_READ_RATE_BYTES_PER_SEC);
    for _ in 0..120 {
        assert!(timeout(secs(1), &mut stall).await.is_err());
        load.acked_bytes += bytes_per_second;
        tx.send_replace(load);
    }
    // Even one acknowledged byte starts a fresh interval.
    assert!(timeout(secs(59), &mut stall).await.is_err());
    load.acked_bytes += 1;
    tx.send_replace(load);
    assert!(timeout(secs(59), &mut stall).await.is_err());
    load.delivered_bytes += 1;
    tx.send_replace(load);
    timeout(secs(2), &mut stall)
        .await
        .expect("inbound activity cannot defer the stall");
}

#[tokio::test(start_paused = true)]
async fn draining_the_queue_disarms_the_timer() {
    let mut load = ConnLoad::with_path(ms(10), 0, 0);
    let (tx, rx) = watch::channel(load);
    let stall = wait_for_output_stall(rx);
    zakura_rt::pin!(stall);
    assert!(timeout(secs(120), &mut stall).await.is_err());
    load.queued_send_bytes = 1;
    tx.send_replace(load);
    assert!(timeout(secs(59), &mut stall).await.is_err());
    load.queued_send_bytes = 0;
    tx.send_replace(load);
    assert!(timeout(secs(120), &mut stall).await.is_err());
    load.queued_send_bytes = 1;
    tx.send_replace(load);
    assert!(timeout(secs(59), &mut stall).await.is_err());
    drop(tx);
    assert!(timeout(secs(120), &mut stall).await.is_err());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Conservation law: across any sequence of back-to-back writes with no
    /// idle gaps, total elapsed write time never exceeds
    /// `base_timeout + sum(transfer_time(wire_bytes))` (both for responses and
    /// persistent streams).
    #[test]
    fn write_budget_conservation_law(
        base_ms in 100_u64..=30_000,
        steps in proptest::collection::vec((1_u64..=500_000, 0_u64..=100), 1..60),
    ) {
        let base = ms(base_ms);
        let t0 = Instant::now();
        let mut now = t0;
        let mut budget = WriteBudget::new(base);
        let mut total_earned = Duration::ZERO;

        for (wire_bytes, pct_of_allowance) in steps {
            let a = budget.start_write(now, wire_bytes);
            prop_assert!(budget.remaining <= base);
            total_earned = total_earned.saturating_add(transfer_time(wire_bytes, RESPONSE_MIN_READ_RATE_BYTES_PER_SEC));

            // Spend between 0% and 100% of this frame's allowance.
            let allow_ns = a.as_nanos();
            let spent_ns = allow_ns.saturating_mul(u128::from(pct_of_allowance)) / 100;
            let spent = Duration::new(
                u64::try_from(spent_ns / 1_000_000_000).unwrap_or(u64::MAX),
                u32::try_from(spent_ns % 1_000_000_000)
                    .expect("remainder mod 1_000_000_000 fits in u32"),
            );
            let completed = now + spent;
            budget.finish_write(now, completed, a);
            now = completed;

            prop_assert!(budget.remaining <= base);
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

use proptest::prelude::*;

use super::{
    super::test_support::node_id, Duration, Instant, PathEstimate, PeerPaths, RateSample,
    DEFAULT_UNMEASURED_RATE_BPS,
};

const NANOS_PER_SECOND: u128 = 1_000_000_000;

fn transfer_time(bytes: u64, rate: u64) -> Duration {
    let numerator = u128::from(bytes) * NANOS_PER_SECOND;
    let rate = u128::from(rate);
    let nanoseconds = numerator / rate + u128::from(!numerator.is_multiple_of(rate));
    Duration::from_nanos(u64::try_from(nanoseconds).unwrap())
}

proptest! {
    #[test]
    fn arrival_estimates_use_directional_rates(
        rtt_ms in 0..=1_000u64,
        rate_in in 1..=1_000_000_000u64,
        rate_out in 1..=1_000_000_000u64,
        ahead_bytes in 0..=u32::MAX,
        part_bytes in 0..=u32::MAX,
    ) {
        let peer = node_id(1);
        let mut paths = PeerPaths::new();
        let rtt = Duration::from_millis(rtt_ms);
        paths.observe(peer, PathEstimate {
            min_rtt: Some(rtt),
            rate_in: Some(rate_in),
            rate_out: Some(rate_out),
            loss_ppm: None,
        });
        let now = Instant::now();
        let ahead = u64::from(ahead_bytes);
        let part = u64::from(part_bytes);
        let pull = paths.pull_arrival(&peer, ahead, part, now);
        prop_assert_eq!(pull.rtt, rtt);
        prop_assert_eq!(pull.rate_bps, rate_in);
        prop_assert_eq!(pull.at - now, rtt + transfer_time(ahead + part, rate_in));
        prop_assert_eq!(paths.seed_time(&peer, part), rtt + transfer_time(part, rate_out));
        prop_assert_eq!(
            paths.push_arrival(&peer, part, ahead),
            rtt * 2 + transfer_time(part, rate_out) + transfer_time(ahead, rate_in),
        );
    }

    #[test]
    fn pull_cap_allows_exactly_two_parts_or_two_bandwidth_delay_products(
        rtt_ms in 0..=1_000u64,
        rate_in in 1..=1_000_000_000u64,
        part in 1..=65_536u64,
    ) {
        let peer = node_id(1);
        let mut paths = PeerPaths::new();
        paths.observe(peer, PathEstimate {
            min_rtt: Some(Duration::from_millis(rtt_ms)),
            rate_in: Some(rate_in),
            rate_out: None,
            loss_ppm: None,
        });
        let cap = 2 * part.max(rate_in * rtt_ms / 1_000);
        let now = Instant::now();
        let ahead = cap - part;
        prop_assert_eq!(
            paths.arrival_with_room(&peer, ahead, part, now),
            Some(paths.pull_arrival(&peer, ahead, part, now)),
        );
        prop_assert!(paths.arrival_with_room(&peer, ahead + 1, part, now).is_none());
    }

    #[test]
    fn disconnect_removes_a_peer_with_only_a_delivery_sample_from_the_median(
        bytes in 2_048..=65_536u64,
    ) {
        let sampled = node_id(1);
        let unknown = node_id(2);
        let mut paths = PeerPaths::new();
        let now = Instant::now();
        let rate = paths.record_sample(sampled, RateSample {
            bytes,
            sent_at: now,
            first_at: now,
            last_at: now + Duration::from_millis(1),
        });
        prop_assert_eq!(paths.pull_arrival(&unknown, 0, bytes, now).rate_bps, rate);
        paths.remove(&sampled);
        prop_assert_eq!(
            paths.pull_arrival(&unknown, 0, bytes, now).rate_bps,
            DEFAULT_UNMEASURED_RATE_BPS,
        );
    }
}

/// One path poll's estimate of a peer: optional RTT, rates and loss.
type PolledEstimate = (Option<u64>, Option<u64>, Option<u64>, Option<u32>);

fn polled_estimate() -> impl Strategy<Value = PolledEstimate> {
    (
        proptest::option::of(0..=500u64),
        proptest::option::of(0..=1_000_000_000u64),
        proptest::option::of(0..=1_000_000_000u64),
        proptest::option::of(0..=2_000_000u32),
    )
}

proptest! {
    /// Plan 15 Fix 4.1: observing a path poll's estimates in one batch
    /// leaves the same entries and medians as observing them one peer at a
    /// time, including peers known only by delivery samples.
    #[test]
    fn batched_observation_matches_per_peer_observation(
        polled in proptest::collection::vec(polled_estimate(), 0..=79),
        sampled in proptest::collection::vec((0..100u8, 2_048..=65_536u64), 0..=8),
    ) {
        let now = Instant::now();
        let mut base = PeerPaths::new();
        for &(peer, bytes) in &sampled {
            base.record_sample(node_id(peer), RateSample {
                bytes,
                sent_at: now,
                first_at: now,
                last_at: now + Duration::from_millis(2),
            });
        }
        let estimates: Vec<_> = polled
            .iter()
            .zip(0u8..)
            .map(|(&(rtt, rate_in, rate_out, loss_ppm), peer)| {
                (node_id(peer), PathEstimate {
                    min_rtt: rtt.map(Duration::from_millis),
                    rate_in,
                    rate_out,
                    loss_ppm,
                })
            })
            .collect();

        let mut one_by_one = base.clone();
        for &(peer, estimate) in &estimates {
            one_by_one.observe(peer, estimate);
        }
        let mut batched = base;
        batched.observe_batch(estimates.iter().copied());

        prop_assert_eq!(batched.medians, one_by_one.medians);
        prop_assert_eq!(batched.len(), one_by_one.len());
        for peer in (0..100u8).map(node_id) {
            prop_assert_eq!(batched.get(&peer), one_by_one.get(&peer));
            prop_assert_eq!(batched.pull_bdp(&peer), one_by_one.pull_bdp(&peer));
        }
    }
}

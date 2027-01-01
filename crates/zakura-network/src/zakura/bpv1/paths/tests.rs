use proptest::prelude::*;

use super::{
    super::test_support::node_id, Duration, Instant, PathEstimate, PeerPaths, RateSample,
    DEFAULT_UNMEASURED_RATE_BPS, HOLDER_EGRESS_BYTES_PER_SEC,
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
    /// time, including peers known only by delivery samples or misses.
    #[test]
    fn batched_observation_matches_per_peer_observation(
        polled in proptest::collection::vec(polled_estimate(), 0..=79),
        sampled in proptest::collection::vec((0..100u8, 2_048..=65_536u64), 0..=8),
        missed in proptest::collection::vec(0..100u8, 0..=4),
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
        for &peer in &missed {
            base.record_miss(node_id(peer), now);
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

#[test]
fn spread_top_up_prefers_healthy_distant_peers_over_lossy_near_peers() {
    let nodes = [node_id(2), node_id(3), node_id(4), node_id(5)];
    let mut paths = PeerPaths::new();
    for (peer, rtt_ms, loss_ppm) in [
        (nodes[0], 8, 0),
        (nodes[1], 9, 10_000),
        (nodes[2], 5, 200_000),
        (nodes[3], 90, 0),
    ] {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(rtt_ms)),
                rate_out: Some(1_000_000),
                loss_ppm: Some(loss_ppm),
                ..PathEstimate::default()
            },
        );
    }
    assert_eq!(paths.spread_seed_peers(&nodes, 64_000, 1), nodes[..2]);
    assert_eq!(
        paths.spread_seed_peers(&nodes, 64_000, 3),
        [nodes[0], nodes[1], nodes[3]]
    );
    assert_eq!(
        paths.spread_seed_peers(&nodes, 64_000, 4),
        [nodes[0], nodes[1], nodes[3], nodes[2]]
    );
}

proptest! {
    #[test]
    fn measured_loss_cannot_make_holder_egress_faster(
        rtt_ms in 0..=1_000u64,
        rate in 1_000..=1_000_000_000u64,
        loss in 0..=1_000_000u32,
        seeded in 0..=1_000_000u64,
        pushed in 1..=1_000_000u64,
        recipients in 1..=100u64,
    ) {
        let holder = node_id(1);
        let mut paths = PeerPaths::new();
        paths.observe(holder, PathEstimate {
            min_rtt: Some(Duration::from_millis(rtt_ms)),
            rate_in: Some(rate),
            rate_out: Some(rate),
            loss_ppm: Some(loss),
        });
        let penalized = paths.push_arrival_with_loss(&holder, seeded, pushed, recipients, None);
        let unpenalized = paths.push_arrival(&holder, seeded, pushed * recipients);
        prop_assert!(penalized >= unpenalized);
        if loss == 0 {
            prop_assert_eq!(penalized, unpenalized);
        }
        // An egress cap only ever slows the holder's estimated push.
        let capped = paths.push_arrival_with_loss(
            &holder, seeded, pushed, recipients, Some(HOLDER_EGRESS_BYTES_PER_SEC),
        );
        prop_assert!(capped >= penalized);
        if rate <= HOLDER_EGRESS_BYTES_PER_SEC {
            prop_assert_eq!(capped, penalized);
        }
    }
}

#[test]
fn homogeneous_holder_egress_ignores_noisy_rate_in_and_uses_excess_loss() {
    let now = Instant::now();
    let fast_in = node_id(1);
    let slow_in = node_id(2);
    let lossy = node_id(3);
    let missed = node_id(4);
    let mut paths = PeerPaths::new();
    // Uniform 3% proposer-side loss on healthy peers -> median ~30_000 ppm, excess == 0.
    paths.observe_batch([
        (
            fast_in,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(40)),
                rate_in: Some(60_000_000),
                rate_out: Some(80_000_000),
                loss_ppm: Some(30_000),
            },
        ),
        (
            slow_in,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(40)),
                rate_in: Some(3_000_000),
                rate_out: Some(80_000_000),
                loss_ppm: Some(30_000),
            },
        ),
        (
            lossy,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(40)),
                rate_in: Some(60_000_000),
                rate_out: Some(80_000_000),
                loss_ppm: Some(150_000),
            },
        ),
        (
            missed,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(40)),
                rate_in: Some(60_000_000),
                rate_out: Some(80_000_000),
                loss_ppm: Some(30_000),
            },
        ),
    ]);
    paths.record_miss(missed, now);

    assert_eq!(
        paths.holder_egress_rate(&fast_in, HOLDER_EGRESS_BYTES_PER_SEC),
        HOLDER_EGRESS_BYTES_PER_SEC
    );
    assert_eq!(
        paths.holder_egress_rate(&slow_in, HOLDER_EGRESS_BYTES_PER_SEC),
        HOLDER_EGRESS_BYTES_PER_SEC
    );
    assert_eq!(
        paths.push_arrival_homogeneous(&fast_in, 65_536, 65_536, 78, HOLDER_EGRESS_BYTES_PER_SEC),
        paths.push_arrival_homogeneous(&slow_in, 65_536, 65_536, 78, HOLDER_EGRESS_BYTES_PER_SEC),
    );
    assert!(
        paths.holder_egress_rate(&lossy, HOLDER_EGRESS_BYTES_PER_SEC) < HOLDER_EGRESS_BYTES_PER_SEC
    );
    assert!(
        paths.holder_egress_rate(&missed, HOLDER_EGRESS_BYTES_PER_SEC)
            < HOLDER_EGRESS_BYTES_PER_SEC
    );
    assert!(
        paths.push_arrival_homogeneous(&lossy, 65_536, 65_536, 78, HOLDER_EGRESS_BYTES_PER_SEC)
            > paths.push_arrival_homogeneous(
                &fast_in,
                65_536,
                65_536,
                78,
                HOLDER_EGRESS_BYTES_PER_SEC
            )
    );
}

#[cfg(not(zakura_sim))]
#[test]
fn cached_relay_path_matches_live_scoring_after_refresh() {
    let mut paths = PeerPaths::new();
    let peer = node_id(1);
    for i in 0..4 {
        if i > 0 {
            paths.observe(
                node_id(i),
                PathEstimate {
                    min_rtt: Some(Duration::from_millis(17 * u64::from(i))),
                    rate_out: Some(8_000_000 * u64::from(i)),
                    loss_ppm: Some(60_000 / u32::from(i)),
                    ..Default::default()
                },
            );
            paths.record_miss(peer, Instant::now());
        }
        for id in [peer, node_id(5)] {
            let cached = paths.relay_path(&id);
            for ahead in [0, 8387, 4_000_000, 256_000_000] {
                assert_eq!(
                    cached.eta(ahead, 8387),
                    paths.ranked_seed_time(&id, ahead, 8387)
                );
            }
        }
    }
}

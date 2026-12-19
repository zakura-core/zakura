//! Machine tests for the pure fill planners.
//!
//! The proptest runs one attempt's selection, retry filter, and funding through
//! production's [`take_lanes`] against a real work queue. Another routine can
//! take the probed floor height between the probe and the take. As in
//! production, the retry filter tests a take's first height before the take,
//! so a refused height is never taken. The checks
//! bound each plan by the limits the test chose, and
//! [`expected_retry_run`](super::model::expected_retry_run) recomputes the
//! retry filter's run the slow, obvious way.
//!
//! Production requests one block at a time (`BS_BLOCKS_PER_RESPONSE`), so a
//! production take holds one item. The tests prefixed `multi_item_` exercise
//! planner behavior for longer takes, which the wire protocol permits but no
//! current production path reaches. They do not claim production reachability.

use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

use proptest::prelude::*;

use super::model::{expected_retry_run, fund_through_queue};
use super::*;
use crate::zakura::{
    block_sync::{
        admission::{request_priority, FLOOR_CONSENSUS_HEADROOM_BYTES, LOOKAHEAD_BLOCK_HARD_CAP},
        config::{BS_BLOCKS_PER_RESPONSE, MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES},
        request::BlockSizeEstimate,
        test_work_scope,
        work_queue::WorkQueue,
    },
    memory::Consumer,
    transport::ByteBudget,
};

#[test]
fn retry_filter_retains_each_small_allowed_run() {
    for len in 0..=6 {
        for mask in 0..(1usize << len) {
            let allowed: Vec<_> = (0..len)
                .map(|index| mask & (1usize << index) != 0)
                .collect();
            let facts: Vec<_> = allowed
                .iter()
                .map(|allowed| {
                    if *allowed {
                        RetryFact::Allowed
                    } else {
                        RetryFact::ProtocolBlocked
                    }
                })
                .collect();
            let expected = expected_retry_run(&facts);
            let items: Vec<_> = (0..len).collect();
            let mut calls = vec![0usize; len];

            let actual = first_allowed_run(&items, |item| {
                calls[*item] += 1;
                allowed[*item]
            });

            assert_eq!(actual, expected.keep, "len={len}, mask={mask:#08b}");

            for (index, calls) in calls.into_iter().enumerate() {
                assert_eq!(
                    calls,
                    usize::from(index < expected.visited),
                    "len={len}, mask={mask:#08b}, index={index}"
                );
            }
        }
    }
}

/// Highest raw height any generated input touches.
const MAX_RAW: u32 = 12;

/// The first height above the commit window when the verified tip is zero.
fn above_commit_window() -> u32 {
    u32::try_from(MIN_BS_CHECKPOINT_SUBMITTED_BLOCK_APPLIES).unwrap() + 1
}

/// One attempt's inputs. Raw heights are offsets from `base`, which is above
/// genesis, since the work queue owns no genesis height.
#[derive(Clone, Debug)]
struct Scenario {
    /// Whether every height sits above the commit window, so the resident
    /// look-ahead gate applies.
    above_window: bool,
    floor: u32,
    servable_low: u32,
    servable_high: u32,
    /// Pending heights and their size estimates.
    pending: BTreeMap<u32, u64>,
    floor_bypass_only: bool,
    max_count: usize,
    response_byte_cap: u64,
    floor_cwnd_bytes: Option<u64>,
    above_floor_cwnd_bytes: Option<u64>,
    budget_available: u64,
    lookahead_full: bool,
    /// Whether a preferred carrier should serve the probed floor height.
    floor_deferred: bool,
    /// Whether another routine takes the probed floor height before the take.
    floor_raced: bool,
    /// Retry facts by raw height.
    facts: BTreeMap<u32, RetryFact>,
}

impl Scenario {
    fn base(&self) -> u32 {
        if self.above_window {
            above_commit_window()
        } else {
            1
        }
    }

    fn height(&self, raw: u32) -> block::Height {
        block::Height(self.base() + raw)
    }

    fn raw(&self, height: block::Height) -> u32 {
        height.0 - self.base()
    }

    fn limits(&self) -> FillLimits {
        FillLimits {
            servable_low: self.height(self.servable_low),
            servable_high: self.height(self.servable_high),
            floor_bypass_only: self.floor_bypass_only,
            max_count: self.max_count,
            response_byte_cap: self.response_byte_cap,
            floor_cwnd_bytes: self.floor_cwnd_bytes,
            above_floor_cwnd_bytes: self.above_floor_cwnd_bytes,
        }
    }

    fn snapshot(&self) -> AdmissionSnapshot {
        AdmissionSnapshot {
            download_floor: self.height(self.floor),
            commit_window_top: crate::zakura::CommitWindow::default().top(block::Height(0)),
            reorder_buffered_bytes: 0,
            reorder_buffered_blocks: 0,
            applying_buffered_bytes: 0,
            applying_buffered_blocks: 0,
            sequencer_input_queued_bytes: 0,
            in_flight_submission_bytes: 0,
            decoded_resident_bytes: 0,
            reserved_above_floor_bytes: 0,
            reserved_above_floor_blocks: if self.lookahead_full {
                LOOKAHEAD_BLOCK_HARD_CAP
            } else {
                0
            },
            budget_available: self.budget_available,
            // An above-floor commit-window take leaves the floor's headroom,
            // so it can spend `budget_available`, as an above-window take can.
            consensus_available: self
                .budget_available
                .saturating_add(FLOOR_CONSENSUS_HEADROOM_BYTES),
        }
    }
}

fn retry_fact() -> impl Strategy<Value = RetryFact> {
    prop_oneof![
        3 => Just(RetryFact::Allowed),
        1 => Just(RetryFact::ProtocolBlocked),
        1 => Just(RetryFact::Avoided),
    ]
}

fn scenario() -> impl Strategy<Value = Scenario> {
    let shape = (
        any::<bool>(),
        0..=MAX_RAW,
        0..=MAX_RAW,
        0..=MAX_RAW,
        prop::collection::btree_map(0..=MAX_RAW, 1u64..=4_000, 0..=8),
        any::<bool>(),
        1usize..=6,
        1u64..=8_000,
    );
    let capacity = (
        prop::option::of(0u64..=8_000),
        prop::option::of(0u64..=8_000),
        prop_oneof![1 => Just(0u64), 4 => 1u64..=8_000],
        any::<bool>(),
        any::<bool>(),
        any::<bool>(),
        prop::collection::btree_map(0..=MAX_RAW, retry_fact(), 0..=MAX_RAW as usize),
    );
    (shape, capacity).prop_map(
        |(
            (above_window, floor, low, high, pending, floor_bypass_only, max_count, cap),
            (floor_cwnd, above_cwnd, budget, lookahead_full, deferred, raced, facts),
        )| Scenario {
            above_window,
            floor,
            servable_low: low.min(high),
            servable_high: low.max(high),
            pending,
            floor_bypass_only,
            max_count,
            response_byte_cap: cap,
            floor_cwnd_bytes: floor_cwnd,
            above_floor_cwnd_bytes: above_cwnd,
            budget_available: budget,
            lookahead_full,
            floor_deferred: deferred,
            floor_raced: raced,
            facts,
        },
    )
}

/// One attempt through selection, retry filtering, and funding.
#[derive(Clone, Debug)]
struct Attempt {
    /// The probed floor height, unless a preferred carrier serves it.
    floor_start: Option<u32>,
    floor_plan: Result<Option<TakePlan>, FillStop>,
    above_floor_plan: Option<Result<TakePlan, FillStop>>,
    above_floor_start: Option<u32>,
    selected: Result<(Lane, Vec<(u32, u64)>), FillStop>,
    /// The first height of a run the retry filter refused before the take.
    refused_before_take: Option<u32>,
    retry: Option<RetryRun>,
    visits: Vec<u32>,
    funding: Option<Funded>,
}

/// What the real queue charged a retained run.
#[derive(Copy, Clone, Debug)]
struct Funded {
    priority: RequestPriority,
    reserved_bytes: u64,
}

/// Take `kept` from a real queue and admit it against `budget_bytes`.
fn admit_kept(
    download_floor: block::Height,
    kept: &[(block::Height, u64)],
    budget_bytes: u64,
) -> Option<Funded> {
    let queue = Arc::new(WorkQueue::with_test_pool(
        block::Height(0),
        ByteBudget::new(budget_bytes),
    ));
    queue.set_estimate_floor_for_tests(1);
    let wanted: Vec<_> = kept
        .iter()
        .map(|(height, estimate)| {
            (
                *height,
                BlockSizeEstimate::Confirmed(u32::try_from(*estimate).unwrap()),
            )
        })
        .collect();
    let (_, funding) = fund_through_queue(&queue, download_floor, &[], &wanted, 0..wanted.len())?;
    Some(Funded {
        priority: funding.priority,
        reserved_bytes: funding.reserved_bytes,
    })
}

/// Fund a retained run the way `PeerIO::fund` does.
fn fund_retained(download_floor: block::Height, kept: &[(block::Height, u64)]) -> Funded {
    admit_kept(download_floor, kept, u64::MAX / 2).expect("a run with an ample budget always funds")
}

fn request_id(id: u64) -> NonZeroU64 {
    NonZeroU64::new(id).expect("request IDs start at one")
}

/// Run one attempt the way `PeerRoutine::select_work`, `filter_retry`, and
/// `try_issue_one` do, against a real work queue.
fn attempt(scenario: &Scenario) -> Attempt {
    let limits = scenario.limits();
    let snapshot = scenario.snapshot();
    let work = Arc::new(WorkQueue::with_test_pool(
        block::Height(0),
        ByteBudget::new(u64::MAX / 2),
    ));
    work.set_estimate_floor_for_tests(1);
    let _ = work.extend(
        test_work_scope(),
        scenario.pending.iter().map(|(raw, estimate)| {
            (
                scenario.height(*raw),
                block::Hash([7; 32]),
                BlockSizeEstimate::Confirmed(u32::try_from(*estimate).unwrap()),
            )
        }),
    );
    // `PeerRoutine::probe_floor`, with the preferred-carrier answer the
    // scenario chose.
    let probe = work.first_pending_in_range(
        limits.servable_low,
        limits
            .servable_high
            .min(floor_rescue_high(snapshot.download_floor)),
    );
    let floor_start = probe.filter(|_| !scenario.floor_deferred);
    // Another routine takes the probed height before this attempt's take.
    let rival = probe
        .filter(|_| scenario.floor_raced)
        .map(|height| work.take_request(height, height, 1, u64::MAX, 1, request_id(1)));

    let fact = |raw: u32| {
        scenario
            .facts
            .get(&raw)
            .copied()
            .unwrap_or(RetryFact::Allowed)
    };
    let mut taken = None;
    let mut above_floor_start = None;
    let mut refused_before_take = None;
    let lane = take_lanes(
        &limits,
        snapshot,
        floor_start,
        |_, plan| {
            // `PeerRoutine::take_selected` tests the first height before the take.
            if let Some((height, _)) = work.first_pending_item_in_range(plan.low, plan.high) {
                if fact(scenario.raw(height)) != RetryFact::Allowed {
                    refused_before_take = Some(scenario.raw(height));
                    return Err(FillStop::RetryAvoid);
                }
            }
            let request = work.take_request(
                plan.low,
                plan.high,
                plan.max_count,
                plan.max_bytes,
                2,
                request_id(2),
            );
            let first = request.items().first().map(|(height, _)| *height);
            taken = Some(request);
            Ok(first)
        },
        || {
            above_floor_start =
                Some(work.first_pending_in_range(limits.servable_low, limits.servable_high));
            above_floor_start.flatten()
        },
    );
    let mut attempt = Attempt {
        floor_start: floor_start.map(|height| scenario.raw(height)),
        floor_plan: plan_floor(&limits, snapshot, floor_start),
        above_floor_plan: above_floor_start.map(|start| plan_above_floor(&limits, snapshot, start)),
        above_floor_start: above_floor_start
            .flatten()
            .map(|height| scenario.raw(height)),
        selected: lane.map(|lane| {
            let items = taken
                .as_ref()
                .expect("`take_lanes` succeeds only after a take returned work")
                .items()
                .iter()
                .map(|(height, item)| (scenario.raw(*height), item.estimated_bytes))
                .collect();
            (lane, items)
        }),
        refused_before_take,
        retry: None,
        visits: Vec::new(),
        funding: None,
    };
    drop((taken, rival));

    let Ok((_, items)) = &attempt.selected else {
        return attempt;
    };
    let run = select_retry_run(items, |(raw, _)| {
        attempt.visits.push(*raw);
        fact(*raw)
    });
    if let Some(keep) = run.keep.clone() {
        let kept = &items[keep];
        let kept: Vec<_> = kept
            .iter()
            .map(|(raw, estimate)| (scenario.height(*raw), *estimate))
            .collect();
        attempt.funding = Some(fund_retained(scenario.height(scenario.floor), &kept));
    }
    attempt.retry = Some(run);
    attempt
}

/// Check one attempt's plans against the limits the scenario chose.
fn check(scenario: &Scenario, attempt: &Attempt) {
    let floor_rescue_high = scenario.raw(floor_rescue_high(scenario.height(scenario.floor)));
    // Lookahead refusal needs a start above the commit window and a full gate.
    let gated = scenario.above_window && scenario.lookahead_full;
    let min_cap = |budget: u64, cwnd: Option<u64>| {
        scenario
            .response_byte_cap
            .min(budget)
            .min(cwnd.unwrap_or(u64::MAX))
    };
    // A floor take in the commit window may also spend the floor's headroom.
    let floor_budget = if scenario.above_window {
        scenario.budget_available
    } else {
        scenario.snapshot().consensus_available
    };

    // The floor lane plans exactly when the probe found an undeferred floor
    // height.
    match (&attempt.floor_plan, attempt.floor_start) {
        (Ok(None), None) => {}
        (Ok(None), Some(_)) => panic!("an undeferred floor height must be planned"),
        (Ok(Some(_)) | Err(_), None) => panic!("no floor height may be planned"),
        (Ok(Some(plan)), Some(start)) => {
            assert_eq!(plan.low, scenario.height(scenario.servable_low));
            assert!(scenario.height(start) <= plan.high);
            assert!(plan.high <= scenario.height(scenario.servable_high));
            assert_eq!(plan.max_count, scenario.max_count);
            assert!(plan.max_bytes >= 1, "a floor take always funds one body");
            assert!(plan.max_bytes <= min_cap(floor_budget, scenario.floor_cwnd_bytes).max(1));
        }
        (Err(stop), Some(_)) => {
            assert_eq!(*stop, FillStop::LookaheadCap);
            assert!(gated, "the commit window always admits floor work");
        }
    }

    // The above-floor lane never runs on a floor-bypass slot, and never takes
    // a floor-priority start.
    if let Some(plan) = attempt.above_floor_plan {
        assert!(
            !scenario.floor_bypass_only,
            "the floor bypass took above-floor work"
        );
        let start = attempt.above_floor_start;
        match plan {
            Ok(plan) => {
                let start = start.expect("a plan has a start");
                assert!(start > floor_rescue_high);
                assert!(!gated);
                assert_eq!(plan.low, scenario.height(scenario.servable_low));
                assert!(scenario.height(start) <= plan.high);
                assert!(plan.high <= scenario.height(scenario.servable_high));
                assert!(
                    plan.max_bytes
                        <= min_cap(scenario.budget_available, scenario.above_floor_cwnd_bytes)
                );
            }
            Err(FillStop::NoWork) => {
                assert!(start.is_none_or(|start| start <= floor_rescue_high));
            }
            Err(FillStop::LookaheadCap) => assert!(gated),
            Err(FillStop::InflightBudget(shortfall)) => {
                assert!(start.is_some_and(|start| start > floor_rescue_high));
                assert_eq!(scenario.budget_available, 0);
                // The take needs one byte past what it must leave free.
                let kept = match shortfall.consumer {
                    Consumer::Consensus => FLOOR_CONSENSUS_HEADROOM_BYTES,
                    _ => 0,
                };
                assert_eq!(shortfall.bytes, kept + 1);
            }
            Err(stop) => panic!("unexpected above-floor refusal {stop:?}"),
        }
    }
    // A floor-bypass slot takes only floor work, whichever lane took it.
    match &attempt.selected {
        Ok((_, items)) if scenario.floor_bypass_only => {
            assert!(
                items[0].0 <= floor_rescue_high,
                "the floor bypass took above-floor work"
            );
        }
        Err(FillStop::CwndSaturated) => assert!(scenario.floor_bypass_only),
        _ => {}
    }

    let fact = |raw: &u32| {
        scenario
            .facts
            .get(raw)
            .copied()
            .unwrap_or(RetryFact::Allowed)
    };
    // The attempt stops before the take exactly when the filter refused the
    // run's first height.
    assert_eq!(
        attempt.selected == Err(FillStop::RetryAvoid),
        attempt.refused_before_take.is_some()
    );
    if let Some(raw) = &attempt.refused_before_take {
        assert_ne!(fact(raw), RetryFact::Allowed);
    }
    let Ok((_, items)) = &attempt.selected else {
        assert!(attempt.retry.is_none() && attempt.funding.is_none());
        return;
    };
    assert!(!items.is_empty());
    assert_eq!(
        fact(&items[0].0),
        RetryFact::Allowed,
        "a take never starts with a height the filter refuses"
    );
    assert!(
        items.windows(2).all(|pair| pair[1].0 == pair[0].0 + 1),
        "a take is one contiguous run"
    );

    // The retry filter keeps the first allowed contiguous run and reads each
    // visited item once, stopping after that run.
    let facts: Vec<_> = items.iter().map(|(raw, _)| fact(raw)).collect();
    let expected = expected_retry_run(&facts);
    let expected_keep = expected.keep;
    let expected_visits: Vec<_> = items[..expected.visited]
        .iter()
        .map(|(raw, _)| *raw)
        .collect();
    let retry = attempt.retry.as_ref().expect("a selected take is filtered");
    assert_eq!(retry.keep, expected_keep);
    assert_eq!(attempt.visits, expected_visits);
    assert_eq!(retry.timed_rejection, expected.timed_rejection);

    // Funding follows the retained run's first height, never the lane or the
    // probe.
    match (&expected_keep, attempt.funding) {
        (None, None) => {}
        (Some(keep), Some(funding)) => {
            let kept = &items[keep.clone()];
            assert_eq!(
                funding.priority,
                request_priority(scenario.height(scenario.floor), scenario.height(kept[0].0))
            );
            assert_eq!(
                funding.reserved_bytes,
                kept.iter().map(|(_, estimate)| estimate).sum::<u64>()
            );
        }
        (keep, funding) => panic!("kept {keep:?} but funded {funding:?}"),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2048))]

    /// Every production take: one block, because the production request cap
    /// is `BS_BLOCKS_PER_RESPONSE`.
    #[test]
    fn one_block_fill_attempts_keep_their_limits(
        mut scenario in scenario(),
    ) {
        scenario.max_count = usize::try_from(BS_BLOCKS_PER_RESPONSE).unwrap();
        let attempt = attempt(&scenario);
        check(&scenario, &attempt);
        if let Ok((_, items)) = &attempt.selected {
            prop_assert_eq!(items.len(), 1);
        }
    }

    /// Lane selection, retry filtering, and funding keep their limits,
    /// including when another routine takes the probed floor height first.
    #[test]
    fn multi_item_fill_attempts_keep_their_limits(scenario in scenario()) {
        check(&scenario, &attempt(&scenario));
    }

    /// The retry wake is the earliest timed avoidance, or now when a timed
    /// rejection left no deadline, bounded by the requester's retirement.
    #[test]
    fn retry_wake_is_the_earliest_exclusion_deadline(
        timed_rejection in any::<bool>(),
        offsets in prop::array::uniform4(prop::option::of(0u64..100)),
    ) {
        let now = Instant::now();
        let at = |offset: Option<u64>| offset.map(|ms| now + std::time::Duration::from_millis(ms));
        let deadlines = RetryDeadlines {
            local: at(offsets[0]),
            floor_watchdog: at(offsets[1]),
            body_retry: at(offsets[2]),
            retirement: at(offsets[3]),
        };
        let timed = offsets[..3].iter().flatten().min().copied();
        let timed = timed.or(timed_rejection.then_some(0));
        let expected = [timed, offsets[3]].into_iter().flatten().min();
        prop_assert_eq!(
            retry_wake_deadline(now, timed_rejection, deadlines),
            at(expected)
        );
    }
}

/// A scenario with floor 0, a servable range of 1..=10, and room everywhere.
fn worked_scenario(pending: &[u32]) -> Scenario {
    Scenario {
        above_window: false,
        floor: 0,
        servable_low: 1,
        servable_high: 10,
        pending: pending.iter().map(|raw| (*raw, 1_000)).collect(),
        floor_bypass_only: false,
        max_count: 4,
        response_byte_cap: 8_000,
        floor_cwnd_bytes: None,
        above_floor_cwnd_bytes: None,
        budget_available: 8_000,
        lookahead_full: false,
        floor_deferred: false,
        floor_raced: false,
        facts: BTreeMap::new(),
    }
}

/// The floor lane probes height 1, and another routine takes it before the
/// take. The floor lane's take gets 3..=5, which funds as above-floor work.
#[test]
fn multi_item_a_raced_floor_probe_funds_the_run_it_actually_took() {
    let mut scenario = worked_scenario(&[1, 3, 4, 5]);
    scenario.floor_raced = true;
    let attempt = attempt(&scenario);
    check(&scenario, &attempt);
    let Ok((lane, items)) = &attempt.selected else {
        panic!("the floor lane takes the remaining run");
    };
    assert_eq!(*lane, Lane::Floor);
    assert_eq!(items.first().map(|(raw, _)| *raw), Some(3));
    let funding = attempt.funding.unwrap();
    assert_eq!(funding.priority, RequestPriority::AboveFloor);
}

/// The retry filter refuses the floor item before the take, so the attempt
/// takes nothing and the run stays visible to other routines.
#[test]
fn multi_item_a_refused_floor_item_stops_the_attempt_before_the_take() {
    let mut scenario = worked_scenario(&[1, 2, 3, 4]);
    scenario.facts = [(1, RetryFact::Avoided), (2, RetryFact::ProtocolBlocked)].into();
    let attempt = attempt(&scenario);
    check(&scenario, &attempt);
    assert_eq!(attempt.selected, Err(FillStop::RetryAvoid));
    assert_eq!(attempt.refused_before_take, Some(1));
    assert!(attempt.funding.is_none());
}

/// The retry filter removes the run's refused tail and keeps its allowed
/// floor prefix.
#[test]
fn multi_item_a_retry_filter_keeps_the_allowed_prefix() {
    let mut scenario = worked_scenario(&[1, 2, 3, 4]);
    scenario.facts = [(3, RetryFact::Avoided)].into();
    let attempt = attempt(&scenario);
    check(&scenario, &attempt);
    let retry = attempt.retry.as_ref().unwrap();
    assert_eq!(retry.keep, Some(0..2));
    assert!(retry.timed_rejection);
    let funding = attempt.funding.unwrap();
    assert_eq!(funding.priority, RequestPriority::Floor);
    assert_eq!(funding.reserved_bytes, 2_000);
}

/// A floor take with no congestion headroom still asks for one byte, so it
/// takes the floor body and waits for the pool.
#[test]
fn a_floor_take_without_headroom_still_takes_one_body() {
    let mut scenario = worked_scenario(&[1, 2, 3]);
    scenario.floor_cwnd_bytes = Some(0);
    let attempt = attempt(&scenario);
    check(&scenario, &attempt);
    assert_eq!(
        attempt
            .floor_plan
            .map(|plan| plan.map(|plan| plan.max_bytes)),
        Ok(Some(1))
    );
    let Ok((lane, items)) = &attempt.selected else {
        panic!("the floor lane takes the floor body");
    };
    assert_eq!(*lane, Lane::Floor);
    assert_eq!(items, &[(1, 1_000)]);
    assert_eq!(attempt.funding.unwrap().priority, RequestPriority::Floor);
}

/// A peer that serves nothing in the floor-rescue window plans no floor take,
/// even from a start the caller probed outside that window.
#[test]
fn a_peer_above_the_rescue_window_plans_no_floor_take() {
    let mut scenario = worked_scenario(&[3]);
    scenario.servable_low = 2;
    assert_eq!(
        plan_floor(
            &scenario.limits(),
            scenario.snapshot(),
            Some(scenario.height(3))
        ),
        Ok(None)
    );
}

/// A floor-bypass slot cannot fall back to above-floor work when the floor
/// lane defers to a preferred carrier.
#[test]
fn a_floor_bypass_slot_never_takes_above_floor_work() {
    let mut scenario = worked_scenario(&[1, 2, 3, 4]);
    scenario.floor_bypass_only = true;
    scenario.floor_deferred = true;
    let attempt = attempt(&scenario);
    check(&scenario, &attempt);
    assert_eq!(attempt.selected, Err(FillStop::CwndSaturated));
    assert!(attempt.above_floor_plan.is_none());
}

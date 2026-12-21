//! Simulator witnesses for tip priority, pressure and benefit caps (`mem-5`,
//! `mem-9`, `mem-10`):
//!
//! - `mem-5` (`memory/tip-never-waits`): a direct pool run leases every bulk
//!   consumer (`Sessions`, `Serving`, `BlockSync` and `Tx`) until `S` is
//!   full, and propagation, consensus and control still reach their full
//!   reserves without waiting. A `block-sync/storage` run at `S = 0` checks
//!   that one stalled serving peer holds at most one largest response. A
//!   simulated run can't violate the property: the pool reports a wait only
//!   on contention, and it refuses a reserved consumer only at that
//!   consumer's own limit. BPv1's `zakura-network` integration test
//!   witnesses `Propagation` with real BPv1 leases.
//! - `mem-9` (`pressure-never-faults`): at the smallest accepted budget `B`,
//!   with more peers than the plan funds, no local memory limit causes a
//!   fault close or a penalty. The test checks the node's close decisions
//!   directly, because the wire tier records no close causes for
//!   `session/honest-never-punished` to read.
//! - `mem-10` (`use-tracks-demand`): at `B = 64 GiB`, each consumer's peak
//!   stays within the cap the pool reports, and raising `B` to `256 GiB`
//!   changes no consumer's peak or cap.
#![cfg(zakura_sim)]

mod support;

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use support::memory::{
    assert_held, assert_memory_limit_reached, crowded_wire_scenario, mirror, run,
    smallest_accepted_budget_b, wire_scenario,
};
use zakura_chain::parameters::Network;
use zakura_network::{
    zakura::{
        memory::{Consumer, LeaseDenied, MemoryPlan, PoolEvent, PoolObserver},
        ZakuraPeerId,
    },
    Config,
};
use zakura_sim::{
    domain::{
        block_sync::{BUDGET_LEDGERS_AGREE, RETAINED_BYTE_BOUND},
        memory_pool::{PoolGaugeModel, POOL_BOUNDED, SESSIONS_WITHIN_SHARE},
    },
    harness::{
        block_node::policy::{BlockAllow, BlockKind, Hold, Select, Trigger},
        block_sync::{BlockScenario, Storage},
        header_sync::Dialer,
        sync::MirrorServices,
        sync_wire::SyncWire,
        Subsystem,
    },
    observe::TransportFact,
    peer::peer_of,
    Observation,
};

const GIB: u64 = 1024 * 1024 * 1024;
const MIB: u64 = 1024 * 1024;

#[derive(Debug, Default)]
struct RecordingPoolObserver {
    events: Mutex<Vec<PoolEvent>>,
}

impl PoolObserver for RecordingPoolObserver {
    fn observe(&self, event: PoolEvent) {
        self.events.lock().expect("observer lock").push(event);
    }
}

/// Passing witness for `memory/tip-never-waits` (`mem-5`):
///
/// 1. Runs a real `block-sync/storage` simulation at the smallest accepted
///    budget, where the shared space `S` is zero. A probe requests two
///    1.5 MB blocks, the run holds one of their reads until 5 s of virtual
///    time, and a mirror withholds height 3, so the node fills commit-window
///    leases. The plan caps one serving peer at one largest response, and
///    serving's floor holds two (F-102). So the probe, the run's only
///    serving peer, can't make serving wait at the node level. The run
///    checks that serving's peak stays within that per-peer cap and that
///    the pool stays bounded. It doesn't judge `memory/tip-never-waits`,
///    because no run can violate it (see the module docs).
/// 2. Drives a real `MemoryPool` with `PoolObserver` at the smallest
///    accepted budget plus 256 MiB of `S`. `Sessions` peer bases fill their
///    protected share, `BlockSync` withheld responses and `Tx` pending
///    fetches fill their floors, and `Serving` stalled readers fill
///    serving's protected share, each peer up to the per-peer cap.
///    `BlockSync` and `Tx` then take the rest of `S`. Once
///    `shared_used == S`, the pool refuses another `BlockSync` lease and a
///    new serving peer's lease. `Propagation`, `Consensus`, and `Control`
///    then all reach 100% of their reserves without a single reserved
///    `PoolFact::Waited`.
#[test]
fn tip_never_waits_under_full_bulk_saturation() {
    // Part 1: a real `block-sync/storage` run with a held serving read and a
    // withheld height at the smallest accepted budget, where `S` is zero.
    let network = Network::new_regtest(Default::default());
    let config = Config {
        network: network.clone(),
        ..Config::default()
    };
    let min_b = smallest_accepted_budget_b(&network);
    let min_plan = MemoryPlan::size_for_node(min_b, &config, &network, None, &[])
        .expect("the smallest accepted budget fits");
    let mut scenario = BlockScenario::peers_leave_served();
    scenario.memory_budget_bytes = Some(min_b);
    scenario.body_bytes = 1_500_000;
    scenario.mirrors[0].withheld = vec![3];
    scenario.policy.holds.push(Hold {
        select: Select::nth(BlockKind::Read, 1),
        until: Trigger::VirtualTime(5_000),
        then: vec![BlockAllow::Serve],
        deadline_ms: None,
    });
    let ports = Storage::prepare(&scenario);
    let report = run::<Storage>(&scenario, ports.clone());
    assert_held(&report, &[POOL_BOUNDED]);
    // The probe is the run's only serving peer, so serving's peak is the
    // probe's.
    let serving_peak = ports.view.borrow().pool.borrow().granted_peaks()[Consumer::Serving.index()];
    let per_peer_cap = min_plan.serving_per_peer_cap;
    assert!(serving_peak > 0, "the probe's requests lease serving bytes");
    assert!(
        serving_peak <= per_peer_cap,
        "the stalled probe holds at most one largest response, {per_peer_cap} B, but serving \
         peaked at {serving_peak} B"
    );

    // Part 2: Full saturation of every bulk consumer (`Sessions`, `Serving`,
    // `BlockSync`, `Tx`) to 100% of `S` while proving `Propagation`,
    // `Consensus`, and `Control` reach their full reserves with zero waits.
    // `Serving` leases name a serving peer, so the test takes them through
    // `try_acquire_serving`, which makes the serve path's two-level decision
    // without waiting.
    let budget_b = min_b.saturating_add(256 * MIB);
    let plan = MemoryPlan::size_for_node(budget_b, &config, &network, None, &[])
        .expect("plan fits with 256 MiB shared space");
    let observer = Arc::new(RecordingPoolObserver::default());
    let pool = plan.build_pool().with_observer(Some(observer.clone()));

    let mut held_bulk = Vec::new();
    // 1. Fill `Sessions` up to its protected share (non-borrowing).
    let sessions_share = pool.protected_share(Consumer::Sessions);
    if sessions_share > 0 {
        held_bulk.push(
            pool.try_acquire(Consumer::Sessions, Some(1), sessions_share)
                .expect("sessions fits up to share"),
        );
    }
    // 2. Fill `BlockSync` (withheld responses) and `Tx` (pending fetches)
    //    to their floors.
    for consumer in [Consumer::BlockSync, Consumer::Tx] {
        let floor = plan.pool_config.consumers[consumer.index()].floor;
        if floor > 0 {
            held_bulk.push(
                pool.try_acquire(consumer, Some(2), floor)
                    .expect("bulk consumer reaches its floor"),
            );
        }
    }
    // 3. Fill `Serving` (stalled readers) to its protected share. Each
    //    stalled peer leases up to the per-peer cap, with one largest
    //    response as its floor, as the serve path does. At `S = 0` the
    //    per-peer cap is one largest response (Part 1).
    let largest_response = min_plan.serving_per_peer_cap;
    let serving_peer = |n: u8| ZakuraPeerId::new(vec![n; 32]).expect("32 bytes is a valid peer id");
    let serving_share = pool.protected_share(Consumer::Serving);
    let mut serving_peers = 0;
    let mut serving_leased = 0;
    while serving_leased < serving_share {
        serving_peers += 1;
        let bytes = plan
            .serving_per_peer_cap
            .min(serving_share - serving_leased);
        held_bulk.push(
            pool.try_acquire_serving(&serving_peer(serving_peers), None, largest_response, bytes)
                .expect("a stalled peer leases up to its cap within serving's protected share"),
        );
        serving_leased += bytes;
    }
    // Drain the remaining shared space `S` across bulk consumers in chunks of
    // at most 4 MiB, plus whatever remainder fits, until `BlockSync` and `Tx`
    // actually hit pool saturation (`PoolFull` / `CapExceeded`).
    for consumer in [Consumer::BlockSync, Consumer::Tx] {
        loop {
            let avail = pool.available_for(consumer);
            if avail == 0 {
                break;
            }
            let chunk = avail.min(4 * MIB);
            match pool.try_acquire(consumer, Some(3), chunk) {
                Ok(lease) => held_bulk.push(lease),
                Err(_) => break,
            }
        }
    }
    let snap = pool.snapshot();
    assert_eq!(
        snap.shared_used, snap.shared_capacity,
        "bulk consumers must completely saturate shared space S: {snap:?}"
    );
    // Confirm bulk consumers are now actively blocked on saturation.
    let bulk_denied = pool
        .try_acquire(Consumer::BlockSync, Some(4), 4096)
        .expect_err("saturated pool refuses extra bulk BlockSync lease");
    assert!(matches!(
        bulk_denied,
        LeaseDenied::PoolFull | LeaseDenied::CapExceeded | LeaseDenied::BelowShareWaiting
    ));
    let serving_denied = pool
        .try_acquire_serving(
            &serving_peer(serving_peers + 1),
            None,
            largest_response,
            4096,
        )
        .expect_err("saturated pool refuses an extra serving lease from a new peer");
    assert_eq!(serving_denied, LeaseDenied::PoolFull);

    // Now drive every reserved consumer (`Propagation`, `Consensus`, `Control`)
    // all the way to its exact full reserve bound while bulk remains 100% full!
    let mut held_reserved = Vec::new();
    for consumer in [
        Consumer::Propagation,
        Consumer::Consensus,
        Consumer::Control,
    ] {
        let reserve = plan.pool_config.consumers[consumer.index()].floor;
        assert!(reserve > 0, "{consumer:?} reserve must be positive");
        let lease = pool
            .try_acquire(consumer, Some(10), reserve)
            .unwrap_or_else(|err| {
                panic!("reserved consumer {consumer:?} waited under bulk saturation: {err:?}")
            });
        assert_eq!(lease.bytes(), reserve);
        held_reserved.push(lease);
    }

    // Release everything cleanly and fold all observer events into PoolGaugeModel.
    drop(held_reserved);
    drop(held_bulk);

    let events = observer.events.lock().expect("observer lock");
    let mut gauge = PoolGaugeModel::new(
        plan.pool_config.consumers[Consumer::Sessions.index()].floor,
        true,
    );
    for event in events.iter() {
        gauge.observe(event);
    }
    assert_eq!(gauge.total_leased(), 0);
    assert_eq!(gauge.live_lease_count(), 0);
    assert!(
        gauge.waited_reserved().is_empty(),
        "expected zero reserved waits, got {:?}",
        gauge.waited_reserved()
    );
    assert!(
        gauge.reserved_grants_observed() >= 3,
        "expected Control, Propagation, and Consensus grants"
    );
    assert!(
        gauge.bound_violations().is_empty(),
        "{POOL_BOUNDED}: {:?}",
        gauge.bound_violations()
    );
}

/// Witness for `mem-9` (`pressure-never-faults`): at the exact smallest
/// fitting budget `B` (where `B - 1` falls short in `MemoryPlan::size_for_node`),
/// honest peers syncing headers, blocks, and discovery suffer zero fault
/// closes, zero `Misbehavior` penalties and zero handshake validation faults.
/// More mirrors dial than `Consumer::Sessions` funds
/// ([`crowded_wire_scenario`]), and the test first checks that a memory limit
/// refused a peer or made a lease wait. With `S` at zero, every lease above a
/// floor waits or is refused.
#[test]
fn smallest_accepted_budget_never_faults_honest_peers() {
    let network = Network::new_regtest(Default::default());
    let config = Config {
        network: network.clone(),
        ..Config::default()
    };
    let min_b = smallest_accepted_budget_b(&network);
    assert!(
        MemoryPlan::size_for_node(min_b - 1, &config, &network, None, &[])
            .expect("a default config sizes")
            .shortfall
            .is_some(),
        "min_b - 1 must fall short"
    );
    let min_plan = MemoryPlan::size_for_node(min_b, &config, &network, None, &[])
        .expect("a default config sizes");
    assert!(min_plan.shortfall.is_none(), "min_b must fit");
    assert_eq!(
        min_plan.build_pool().snapshot().shared_capacity,
        0,
        "at the exact smallest accepted B, shared space S should be 0 (maximum pressure)"
    );

    let scenario = crowded_wire_scenario();
    let mirror_count = scenario.sync.mirrors.len();
    let ports = SyncWire::prepare(&scenario);
    let report = run::<SyncWire>(&scenario, ports.clone());
    assert_memory_limit_reached(&report);

    // Verify directly that zero fault closes, zero Misbehavior, and zero
    // handshake validation faults occurred even under maximum memory pressure.
    // The wire tier records no `ConnectionClosed`: the node's transport tap
    // reports each close it decides, so the scan reads that. It also collects
    // the mirrors the tap registered or refused, to show that it saw every
    // mirror's connection.
    let mut seen = BTreeSet::new();
    for entry in report.log.entries() {
        match &entry.obs {
            Observation::ConnectionClosed { connection, cause } if cause.is_fault() => {
                panic!("fault close on honest peer connection {connection} at min_b: {cause}");
            }
            Observation::Transport {
                remote,
                event: TransportFact::CloseDecided { cause: Some(cause) },
                ..
            } if cause.is_fault() => {
                panic!("the node closed honest {remote} with a fault at min_b: {cause}");
            }
            Observation::Transport {
                remote,
                event: TransportFact::Registered | TransportFact::HandshakeRefused { .. },
                ..
            } => {
                seen.extend(remote.parse().ok().and_then(peer_of));
            }
            Observation::Misbehavior { connection } => {
                panic!("Misbehavior recorded on honest peer connection {connection} at min_b");
            }
            Observation::Transport {
                remote,
                event:
                    TransportFact::Handshake {
                        validation: Some(reason),
                        ..
                    },
                ..
            } => {
                panic!("handshake validation fault against honest {remote} at min_b: {reason}");
            }
            _ => {}
        }
    }
    assert_eq!(
        seen,
        (0..mirror_count).collect(),
        "the transport tap registered or refused every mirror's connection"
    );

    assert_held(
        &report,
        &[
            POOL_BOUNDED,
            SESSIONS_WITHIN_SHARE,
            RETAINED_BYTE_BOUND,
            BUDGET_LEDGERS_AGREE,
        ],
    );

    // Confirm the node still synced to the mirrors' tip at `min_b`.
    let tip = ports.mirror_tip();
    assert_eq!(
        ports.tips(),
        (tip, tip),
        "node must still sync headers and blocks to tip at smallest accepted B"
    );
}

/// Each consumer's peak leased bytes at a grant or growing resize and the
/// cap the pool reported at that peak, by [`Consumer::index`], and the peak
/// retained wire bytes. Drains a move adds ignore the target's cap by design.
type Demand = ([u64; Consumer::COUNT], [Option<u64>; Consumer::COUNT], u64);

/// Read a run's [`Demand`] from its pool gauge and owner model.
fn demand(pool: &PoolGaugeModel, retained_peak: u64) -> Demand {
    (pool.granted_peaks(), pool.caps_at_peak(), retained_peak)
}

/// Each consumer in `driven` leased bytes, each consumer's peak stays within
/// the cap the pool reported at that peak, and raising `B` from 64 GiB to
/// 256 GiB changes no peak, cap or retained byte count.
fn assert_use_tracks_demand(workload: &str, driven: &[Consumer], at_64: &Demand, at_256: &Demand) {
    let (peaks, caps, _) = at_64;
    for consumer in driven {
        assert!(
            peaks[consumer.index()] > 0,
            "{workload}: the pool granted `{consumer:?}` no lease: {peaks:?}"
        );
    }
    for consumer in Consumer::ALL {
        let peak = &peaks[consumer.index()];
        if *peak == 0 {
            continue;
        }
        let cap = caps[consumer.index()]
            .as_ref()
            .unwrap_or_else(|| panic!("{workload}: `{consumer:?}` peaked without a reported cap"));
        assert!(
            peak <= cap,
            "{workload}: `{consumer:?}` peaked at {peak} B above its cap {cap} B at B = 64 GiB"
        );
    }
    assert_eq!(
        at_64, at_256,
        "{workload}: raising B from 64 GiB to 256 GiB changes no consumer's peak, cap or \
         retained bytes"
    );
}

/// Witness for `mem-10` (`use-tracks-demand`): at `B = 64 GiB`, each
/// consumer's peak leased bytes stay within the cap the pool reports, and
/// raising `B` to `256 GiB` changes no consumer's peak, its cap, or the peak
/// retained bytes. The workloads drive `Consensus`, `BlockSync`, `Serving`
/// and `Sessions`, and each asserts that the consumers it drives leased
/// bytes. No workload runs tx relay or BPv1, so `Tx` and `Propagation` stay
/// unchecked here.
#[test]
fn use_tracks_demand_between_64_and_256_gib() {
    // A `sync/wire` workload: header sync, block sync and discovery. Every
    // height lies inside the 53-height commit window.
    let run_wire = |budget_b: u64| {
        let mirrors = vec![
            mirror(Dialer::Mirror, MirrorServices::All),
            mirror(Dialer::Node, MirrorServices::All),
        ];
        let scenario = wire_scenario(8, 8_000, mirrors, 60_000, budget_b);
        let ports = SyncWire::prepare(&scenario);
        run::<SyncWire>(&scenario, ports.clone());
        let tip = ports.mirror_tip();
        assert_eq!(ports.tips(), (tip, tip), "wire sync reached tip");
        let view = ports.view.borrow();
        let pool = view.pool.borrow();
        demand(&pool, view.owners.peaks().retained)
    };
    assert_use_tracks_demand(
        "sync/wire",
        &[Consumer::Consensus, Consumer::Sessions],
        &run_wire(64 * GIB),
        &run_wire(256 * GIB),
    );

    // A `block-sync/storage` workload with a serving probe, on 70 heights
    // that both mirrors serve except height 3. Nothing commits past height
    // 2, so no submit closes the links. The commit window holds heights 3 to
    // 55, so the node's requests for heights 56 to 70 lease from
    // `BlockSync`.
    let run_storage = |budget_b: u64| {
        let mut scenario = BlockScenario::peers_leave_served();
        scenario.blocks = 70;
        for mirror in &mut scenario.mirrors {
            mirror.withheld = vec![3];
        }
        scenario.memory_budget_bytes = Some(budget_b);
        let ports = Storage::prepare(&scenario);
        run::<Storage>(&scenario, ports.clone());
        let view = ports.view.borrow();
        let pool = view.pool.borrow();
        demand(&pool, view.owners.peaks().retained)
    };
    assert_use_tracks_demand(
        "block-sync/storage",
        &[Consumer::Consensus, Consumer::BlockSync, Consumer::Serving],
        &run_storage(64 * GIB),
        &run_storage(256 * GIB),
    );
}

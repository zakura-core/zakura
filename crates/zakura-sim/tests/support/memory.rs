//! Memory-plan, run and report helpers for the memory-budget witnesses.

use zakura_chain::parameters::Network;
use zakura_network::{zakura::memory::MemoryPlan, Config};
use zakura_sim::{
    harness::{
        header_sync::Dialer,
        run_prepared,
        sync::{MirrorServices, SyncMirror, SyncScenario},
        sync_wire::SyncWireScenario,
        HarnessError, NetScenario, Subsystem,
    },
    observe::{PoolFact, TransportFact},
    witness::{judge_report, Expect},
    MemorySink, Observation, Plan, PropertyOutcome, RunReport,
};

/// The smallest P2P budget `B` whose plan fits on `network` with the default
/// config: the required bytes the shortfall of `B = 0` reports.
pub fn smallest_accepted_budget_b(network: &Network) -> u64 {
    let config = Config {
        network: network.clone(),
        ..Config::default()
    };
    MemoryPlan::size_for_node(0, &config, network, None, &[])
        .expect("a default config sizes")
        .shortfall
        .unwrap_or_else(|| panic!("a zero budget falls short on {network:?}"))
        .required_bytes
}

/// `id`'s outcome in `report`.
pub fn outcome<'a>(report: &'a RunReport, id: &str) -> &'a PropertyOutcome {
    &report
        .properties
        .iter()
        .find(|p| p.property == id)
        .unwrap_or_else(|| panic!("report is missing property `{id}`"))
        .outcome
}

/// Whether `id` held in `report` and applied at least once.
pub fn held(report: &RunReport, id: &str) -> bool {
    matches!(outcome(report, id), PropertyOutcome::Held { applicable } if *applicable > 0)
}

/// Assert that each of `ids` held in `report` and applied at least once.
pub fn assert_held(report: &RunReport, ids: &[&str]) {
    for id in ids {
        assert!(held(report, id), "{id}: {:?}", outcome(report, id));
    }
}

/// Run `scenario` of `S` once from `prepared` with an empty input, and
/// assert that no property was violated. A harness failure panics.
pub fn run<S: Subsystem>(scenario: &S::Scenario, prepared: S::Prepared) -> RunReport {
    let report = match run_prepared::<S>(
        scenario,
        prepared,
        Plan::from_fuzz(&[]),
        &mut MemorySink::default(),
        None,
    ) {
        Ok(report) => report,
        Err(HarnessError::Run { failure, report }) => panic!("{failure}: {:?}", report.end),
        Err(error) => panic!("{error}"),
    };
    assert_eq!(report.end.violation, None, "{:?}", report.end);
    report
}

/// Judge `id` on `report`, a run of `S`, as a passing witness: it held, and
/// its trigger history fired.
pub fn assert_witness_holds<S: Subsystem>(report: &RunReport, id: &str) {
    if let Err(error) = judge_report::<S>(report, id, Expect::Holds) {
        panic!("{}: {id}: {error}", S::NAME);
    }
}

/// A mirror that `dialer` connects and that runs `services`.
pub fn mirror(dialer: Dialer, services: MirrorServices) -> SyncMirror {
    SyncMirror {
        dialer,
        services: Some(services),
    }
}

/// A `sync/wire` scenario syncing `blocks` blocks of `body_bytes` from
/// `mirrors` for at most `steps` steps at the P2P budget `budget_b`.
pub fn wire_scenario(
    blocks: u32,
    body_bytes: u32,
    mirrors: Vec<SyncMirror>,
    steps: u64,
    budget_b: u64,
) -> SyncWireScenario {
    SyncWireScenario {
        net: NetScenario::default(),
        sync: SyncScenario {
            blocks,
            body_bytes,
            mirrors,
            steps: Some(steps),
            ..SyncScenario::default()
        },
        windows: None,
        superseded_hold: None,
        memory_budget_bytes: Some(budget_b),
    }
}

/// The mirrors that dial the node and run every reactor in
/// [`crowded_wire_scenario`]. At the smallest accepted Regtest budget, the
/// node has this many inbound connection slots, and `Consumer::Sessions`'
/// inbound share funds one connection fewer.
pub const CROWDED_FULL_MIRRORS: usize = 30;

/// A `sync/wire` scenario at the smallest accepted budget `B` on Regtest,
/// with more peers than the plan funds. [`CROWDED_FULL_MIRRORS`] mirrors
/// dial the node and run every reactor, so `Consumer::Sessions` refuses at
/// least one. The node dials one header-sync mirror and one discovery-only
/// mirror, which its outbound quarter funds, so the admitted connections
/// lease different session bases. Mirror `i` runs every reactor exactly
/// when `i < CROWDED_FULL_MIRRORS`.
pub fn crowded_wire_scenario() -> SyncWireScenario {
    let mut mirrors: Vec<SyncMirror> = (0..CROWDED_FULL_MIRRORS)
        .map(|_| mirror(Dialer::Mirror, MirrorServices::All))
        .collect();
    mirrors.push(mirror(Dialer::Node, MirrorServices::HeaderSync));
    mirrors.push(mirror(Dialer::Node, MirrorServices::DiscoveryOnly));
    let min_b = smallest_accepted_budget_b(&Network::new_regtest(Default::default()));
    wire_scenario(6, 2_000, mirrors, CROWDED_STEPS, min_b)
}

/// The live step budget of [`crowded_wire_scenario`]. The drain, which
/// `sync/wire` sizes by mirror count, takes most of the run's steps.
const CROWDED_STEPS: u64 = 80_000;

/// Assert that a memory limit bound in `report`: the node refused a peer
/// because `Consumer::Sessions` couldn't fund its session bases, or a lease
/// waited on pool contention. A witness under memory pressure checks this
/// first, so its property can't hold only because no limit was reached.
pub fn assert_memory_limit_reached(report: &RunReport) {
    let (mut refused, mut waited) = (0, 0);
    for entry in report.log.entries() {
        match &entry.obs {
            Observation::Transport {
                event: TransportFact::HandshakeRefused { reason },
                ..
            } if reason == "session_memory" => refused += 1,
            Observation::Pool {
                event: PoolFact::Waited { .. },
                ..
            } => waited += 1,
            _ => {}
        }
    }
    assert!(
        refused + waited > 0,
        "no memory limit refused a peer or made a lease wait"
    );
}

//! Passing witnesses for the generic memory-pool gauge and the block-sync
//! lease checks (`mem-2`, `mem-3`, `mem-11`, `mem-13`).
#![cfg(zakura_sim)]

mod support;

use std::collections::{BTreeSet, HashMap};

use support::memory::{
    assert_held, assert_memory_limit_reached, assert_witness_holds, crowded_wire_scenario, run,
    CROWDED_FULL_MIRRORS,
};
use zakura_network::zakura::memory::Consumer;
use zakura_sim::{
    domain::{
        block_sync::{BUDGET_LEDGERS_AGREE, RETAINED_BYTE_BOUND},
        memory_pool::{POOL_BOUNDED, SESSIONS_WITHIN_SHARE, TEARDOWN_RETURNS_ZERO},
    },
    harness::{
        block_sync::{BlockScenario, Storage, PEERS_LEAVE_SERVED_TAG},
        sync_wire::SyncWire,
        Subsystem,
    },
    observe::{PoolFact, TransportFact},
    peer::peer_of,
    Observation,
};

/// Passing witness for `memory/pool-bounded` (`mem-3`, G1): an honest
/// `block-sync/storage` run emits `Observation::Pool` events and stays within
/// `S + floors` and each consumer's cap at every step.
#[test]
fn pool_gauge_bounds_and_teardown_hold_on_sync() {
    let scenario = BlockScenario::default();
    let report = run::<Storage>(&scenario, Storage::prepare(&scenario));
    assert_held(
        &report,
        &[POOL_BOUNDED, RETAINED_BYTE_BOUND, BUDGET_LEDGERS_AGREE],
    );
    assert_witness_holds::<Storage>(&report, POOL_BOUNDED);
}

/// Passing witness for `memory/teardown-returns-zero` (`mem-11`, G4): after
/// peers leave and serving reads finish, every live pool lease and consumer
/// total returns to zero.
#[test]
fn pool_teardown_returns_zero_after_peers_leave() {
    let scenario = Storage::draw(&PEERS_LEAVE_SERVED_TAG);
    let ports = Storage::prepare(&scenario);
    let report = run::<Storage>(&scenario, ports.clone());
    assert_held(&report, &[TEARDOWN_RETURNS_ZERO]);
    assert_eq!(ports.view.borrow().pool.borrow().total_leased(), 0);
    assert_eq!(ports.view.borrow().pool.borrow().live_lease_count(), 0);
    assert_witness_holds::<Storage>(&report, TEARDOWN_RETURNS_ZERO);
}

/// Passing witness for `memory/sessions-within-share` (`mem-13`): run
/// `sync/wire` at the smallest accepted budget `B` with more peers than
/// `Consumer::Sessions` funds ([`crowded_wire_scenario`]). The test first
/// checks that a memory limit refused a peer or made a lease wait. Then it
/// checks that `Sessions` leases stay within their protected share, that
/// peers with fewer reactors lease smaller session bases, and that every
/// admitted mirror that runs every reactor leases the same base: admission
/// never funds part of a reactor set.
#[test]
fn sessions_stay_within_share_at_small_budget_with_mixed_reactors() {
    let scenario = crowded_wire_scenario();
    let report = run::<SyncWire>(&scenario, SyncWire::prepare(&scenario));
    assert_memory_limit_reached(&report);
    assert_held(&report, &[SESSIONS_WITHIN_SHARE, POOL_BOUNDED]);

    // Each connection's mirror, from the registration that names it.
    let mut mirror_of = HashMap::new();
    let mut session_grants = Vec::new();
    for entry in report.log.entries() {
        match &entry.obs {
            Observation::Transport {
                connection: Some(connection),
                remote,
                event: TransportFact::Registered,
                ..
            } => {
                if let Some(mirror) = remote.parse().ok().and_then(peer_of) {
                    mirror_of.insert(*connection, mirror);
                }
            }
            Observation::Pool {
                event:
                    PoolFact::Granted {
                        consumer: Consumer::Sessions,
                        peer,
                        bytes,
                        ..
                    },
                ..
            } => session_grants.push((*peer, *bytes)),
            _ => {}
        }
    }
    let full_grants: BTreeSet<u64> = session_grants
        .iter()
        .filter(|(peer, _)| {
            peer.and_then(|peer| mirror_of.get(&peer))
                .is_some_and(|mirror| *mirror < CROWDED_FULL_MIRRORS)
        })
        .map(|(_, bytes)| *bytes)
        .collect();
    assert_eq!(
        full_grants.len(),
        1,
        "every admitted mirror that runs every reactor leases one base: {full_grants:?}"
    );
    let full_grant = full_grants
        .first()
        .expect("the length check found one base");
    assert!(
        session_grants.iter().any(|(_, bytes)| bytes < full_grant),
        "peers with fewer reactors must lease smaller session bases: {session_grants:?}"
    );
}

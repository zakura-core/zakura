//! Pull planning while the tree pushes parts.
use super::super::{
    codec::{encode_body, EncodedBody},
    relay::Route,
    test_support::{admit_meta, make_envelope, node_id},
};
use super::*;

const ID: block::Hash = block::Hash([20; 32]);

fn setup(now: Instant) -> (BlockTable, EncodedBody, PullPeerState, Instant) {
    let mut config = BlockConfig::for_profile(Profile::TINY);
    config.nearby_backup_pull_rtt = Duration::from_millis(25);
    let mut table = BlockTable::new(config);
    let body = encode_body(&Profile::TINY, &[0x5e; 128], 2).unwrap();
    let env = make_envelope(ID, body.coding, body.part_root, node_id(0));
    admit_meta(&mut table, now, env, 1, &[]);
    let route = Route::fixture(now);
    let release = route.release_at();
    table.blocks.get_mut(&ID).unwrap().route = Some(route);
    let supplier = PullPeerState {
        peer: node_id(2),
        session_gen: 1,
        ahead_bytes: 0,
        can_pull: true,
        split: true,
        window_remaining: 1,
    };
    let path = PathEstimate {
        min_rtt: Some(Duration::from_millis(1)),
        rate_in: Some(100_000_000),
        rate_out: None,
        loss_ppm: None,
    };
    table
        .paths
        .observe_batch(vec![(supplier.peer, path), (node_id(3), path)]);
    (table, body, supplier, release)
}

fn grants(step: &BlockStep) -> Vec<block::Hash> {
    step.outputs
        .iter()
        .filter_map(|out| match out {
            BlockOutput::GrantPull { block_id, .. } => Some(*block_id),
            _ => None,
        })
        .collect()
}

fn insert(
    table: &mut BlockTable,
    now: Instant,
    part: &VerifiedPart,
    sender: NodeId,
) -> InsertPlans {
    table
        .charge_part(
            now,
            &ID,
            part.index(),
            sender,
            1,
            part.payload().len() as u64,
        )
        .unwrap();
    let mut plans = InsertPlans::default();
    table.defer_insert(
        now,
        BlockInput::InsertPart {
            block_id: ID,
            part: part.clone(),
            from_peer: sender,
            session_gen: 1,
            auth: PartAuth::Push,
            peer_states: Vec::new(),
        },
        &mut plans,
    );
    assert!(table.get_part(&ID, part.index()).is_some());
    table.assert_invariants();
    plans
}

#[test]
fn release_replays_early_have_and_block_done_after_a_late_push() {
    for done in [false, true] {
        let now = Instant::now();
        let (mut table, body, supplier, release) = setup(now);
        let sender = node_id(3);
        table.step(
            now,
            BlockInput::PushFlagged {
                peer: sender,
                session_gen: 1,
                block_id: ID,
                indices: vec![0],
                relay: false,
                live: true,
            },
        );
        let offer = if done {
            BlockInput::PeerBlockDone {
                peer: supplier.peer,
                block_id: ID,
                peer_states: vec![supplier],
            }
        } else {
            BlockInput::PeerAnnounced {
                peer: supplier.peer,
                block_id: ID,
                indices: vec![0],
                peer_states: vec![supplier],
            }
        };
        assert!(grants(&table.step(now, offer)).is_empty());
        assert_eq!(insert(&mut table, now, &body.parts[1], sender).count, 0);
        let tick = || BlockInput::Tick {
            peer_states: vec![supplier],
        };
        let before = table.step(release - Duration::from_micros(1), tick());
        assert!(before
            .events
            .iter()
            .any(|ev| matches!(ev, BlockEvent::PushLate { .. })));
        assert!(grants(&before).is_empty());
        assert_eq!(table.next_deadline(), Some(release));
        assert_eq!(grants(&table.step(release, tick())), [ID]);
        assert_eq!(table.blocks[&ID].repair_round, 0);
        let repair = release + stall_base(table.paths(), &body.coding);
        assert_eq!(table.next_deadline(), Some(repair));
        table.step(repair, tick());
        assert_eq!(table.blocks[&ID].repair_round, 1);
        table.step(now + RECONSTRUCTION_DEADLINE, tick());
        assert_eq!(table.block_phase(&ID), Some(BlockPhase::Fallback));
        table.assert_invariants();
    }
}

#[test]
fn a_tree_insert_wakes_a_waiting_fork_at_the_same_height() {
    let now = Instant::now();
    let (mut table, body, supplier, _) = setup(now);
    let other = block::Hash([21; 32]);
    let env = make_envelope(other, body.coding, body.part_root, node_id(1));
    admit_meta(&mut table, now, env, 1, &[]);
    let busy = PullPeerState {
        window_remaining: 0,
        ..supplier
    };
    let offer = table.step_offers(now, other, &[(supplier.peer, &[1])], &[busy]);
    assert!(grants(&offer).is_empty());
    let mut plans = insert(&mut table, now, &body.parts[0], supplier.peer);
    let rescheduled = table.flush_inserts(now, &mut plans, &[supplier]);
    assert_eq!(grants(&rescheduled), [other]);
    table.assert_invariants();
}

#[test]
fn nearby_snapshot_precedes_global_fallback_once_unless_tick_is_late() {
    for late in [false, true] {
        let now = Instant::now();
        let (mut table, body, supplier, release) = setup(now);
        let route = table.blocks.get_mut(&ID).unwrap().route.as_mut().unwrap();
        route.near_first = true;
        let global = route.broadcast_at();
        assert_eq!(route.next_release(), Some(release));
        assert_eq!(global - release, Duration::from_millis(200));
        let _ = insert(&mut table, now, &body.parts[1], node_id(3));
        let unknown = PullPeerState {
            peer: node_id(4),
            ..supplier
        };
        let tick = || BlockInput::Tick {
            peer_states: vec![supplier, unknown],
        };
        if !late {
            let near = table.step(release, tick());
            assert_eq!(
                near.outputs
                    .iter()
                    .filter_map(|o| match o {
                        BlockOutput::OfferParts { peer, indices, .. } => {
                            assert_eq!(indices, &[1]);
                            Some(*peer)
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                [supplier.peer]
            );
            assert!(!near
                .outputs
                .iter()
                .any(|o| matches!(o, BlockOutput::PartReady { .. })));
            assert_eq!(
                table.blocks[&ID].route.as_ref().unwrap().next_release(),
                Some(global)
            );
            assert!(
                !table.step(release, tick()).outputs.iter().any(|o| matches!(
                    o,
                    BlockOutput::PartReady { .. } | BlockOutput::OfferParts { .. }
                ))
            );
        }
        let all = table.step(global, tick());
        assert!(all.outputs.iter().any(
            |o| matches!(o, BlockOutput::PartReady { indices, push: false, .. } if indices == &[1])
        ));
        assert!(!all
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::OfferParts { .. })));
        assert_eq!(
            table.blocks[&ID].route.as_ref().unwrap().next_release(),
            None
        );
        table.assert_invariants();
    }
}

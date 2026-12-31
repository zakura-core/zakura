use std::{sync::Arc, time::Duration};

use zakura_chain::block;
use zakura_quic::NodeId;
use zakura_rt::time::Instant;

use super::{
    blocks::{BlockConfig, BlockInput, BlockOutput, BlockTable, PullPeerState},
    codec::EncodedBody,
    compact::PieceHits,
    interest::{Interest, InterestOp, Subscribers, DEMAND_COPIES},
    peer::{self, PartAuth},
    profile::Profile,
    split::{HintMode, Manifest},
    test_support::{make_envelope, node_id},
    tree::VerifiedPart,
    wire::WantBitmap,
};

const PROPOSER: u8 = 1;

fn id() -> block::Hash {
    super::split_tests::id()
}

fn slots(slots: &[u32]) -> WantBitmap {
    let mut set = WantBitmap::EMPTY;
    for &slot in slots {
        assert!(set.set(slot));
    }
    set
}

fn peers(ids: &[u8]) -> Vec<PullPeerState> {
    let state = |&id| PullPeerState {
        peer: node_id(id),
        session_gen: 1,
        ahead_bytes: 0,
        can_pull: true,
        split: true,
        window_remaining: peer::PULL_WINDOW,
    };
    ids.iter().map(state).collect()
}

struct Node {
    case: super::split_tests::Table,
    encoded: EncodedBody,
    /// The source slots of stripe 0 that carry the missing transaction.
    gap: Vec<u32>,
}

impl Node {
    /// A receiver whose pool lacks one transaction of the first piece, with
    /// what it then sends to `ids`.
    fn with_gap(ids: &[u8]) -> (Self, Vec<BlockOutput>) {
        let (encoded, compact) = super::split_tests::body();
        let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
        let config = BlockConfig {
            hint_mode: HintMode::Lookup,
            late_suppliers: true,
            ..BlockConfig::for_profile(Profile::W2)
        };
        let mut case = super::split_tests::Table::with_config(config, manifest, &encoded, &compact);
        let hits: PieceHits = super::split_tests::look_up(&case.store(0), |at| at != 5);
        let gap = hits.missing_parts.iter().map(|&part| {
            let (stripe, slot) = encoded.coding.source_slot(part);
            assert_eq!(stripe, 0);
            slot as u32
        });
        let gap = gap.collect();
        let mut node = Self { case, encoded, gap };
        let outputs = node.step(BlockInput::HintsLookedUp {
            block_id: id(),
            hits: Arc::new(hits),
            peer_states: peers(ids),
        });
        (node, outputs)
    }

    /// The proposer of the same block.
    fn proposer() -> Self {
        let (mut node, _) = Self::with_gap(&[]);
        node.case.table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
        let (coding, root) = (node.encoded.coding, node.encoded.part_root);
        node.step(BlockInput::BlockAdmittedLocal {
            height: 1,
            envelope: make_envelope(id(), coding, root, node_id(PROPOSER)),
            parts: node.encoded.parts.clone(),
        });
        node
    }

    fn step(&mut self, input: BlockInput) -> Vec<BlockOutput> {
        let step = self.case.table.step(self.case.now, input);
        self.case.table.assert_invariants();
        step.outputs
    }

    fn hear(&mut self, from: u8, op: InterestOp, ids: &[u8]) -> Vec<BlockOutput> {
        self.step(BlockInput::Interest {
            session: (node_id(from), 1),
            interest: Interest {
                block_id: id(),
                stripe: 0,
                op,
            },
            peer_states: peers(ids),
        })
    }

    fn part(&self, slot: u32) -> VerifiedPart {
        self.encoded.parts[slot as usize].clone()
    }

    fn insert(&mut self, slot: u32, from: u8) -> Vec<BlockOutput> {
        let part = self.part(slot);
        let bytes = part.payload().len() as u64;
        let index = part.index();
        self.case
            .table
            .charge_part(self.case.now, &id(), index, node_id(from), 1, bytes)
            .unwrap();
        self.step(BlockInput::InsertPart {
            block_id: id(),
            part,
            from_peer: node_id(from),
            session_gen: 1,
            auth: PartAuth::Push,
            peer_states: vec![],
        })
    }
}

fn said(outputs: &[BlockOutput]) -> Vec<(NodeId, InterestOp)> {
    let said = outputs.iter().filter_map(|output| match output {
        BlockOutput::Interest { session, interest } => Some((session.0, interest.op)),
        _ => None,
    });
    said.collect()
}

fn pushed(outputs: &[BlockOutput]) -> Vec<(NodeId, u32)> {
    let pushed = outputs.iter().filter_map(|output| match output {
        BlockOutput::ForwardPart { peer, index, .. } => Some((*peer, *index)),
        _ => None,
    });
    pushed.collect()
}

fn pulled(outputs: &[BlockOutput]) -> Vec<NodeId> {
    let pulled = outputs.iter().filter_map(|output| match output {
        BlockOutput::GrantPull { peer, .. } => Some(*peer),
        _ => None,
    });
    pulled.collect()
}

fn pending(set: WantBitmap) -> InterestOp {
    InterestOp::Reply {
        held: WantBitmap::EMPTY,
        pending: set,
        declined: WantBitmap::EMPTY,
    }
}

#[test]
fn only_the_proposer_can_fill_an_early_gap() {
    let (node, outputs) = Node::with_gap(&[PROPOSER]);
    assert!(said(&outputs).contains(&(node_id(PROPOSER), InterestOp::Ask(slots(&node.gap)))));
}

#[test]
fn a_gap_without_a_supplier_asks_a_peer_and_then_the_proposer() {
    let ids = [PROPOSER, 3];
    let (mut node, outputs) = Node::with_gap(&ids);
    let gap = slots(&node.gap);
    let asked = said(&outputs);
    assert!(
        asked.contains(&(node_id(3), InterestOp::Ask(gap))),
        "{asked:?}"
    );
    assert!(asked.iter().all(|(peer, _)| *peer == node_id(3)));

    // The peer lacks the part too. Only the proposer can end that wait.
    let demanded = said(&node.hear(3, pending(gap), &ids));
    assert_eq!(demanded, [(node_id(PROPOSER), InterestOp::Ask(gap))]);
    assert!(said(&node.hear(PROPOSER, pending(gap), &ids)).is_empty());

    // The first verified copy ends the other subscription.
    for slot in node.gap.clone() {
        let outputs = node.insert(slot, PROPOSER);
        let cancel = InterestOp::Cancel(slots(&[slot]));
        assert_eq!(said(&outputs), [(node_id(3), cancel)]);
    }
    assert!(said(&node.hear(3, pending(gap), &ids)).is_empty());
}

#[test]
fn peers_that_wait_for_each_other_ask_the_proposer_after_the_rebuild() {
    let ids = [PROPOSER, 3];
    let (mut node, _) = Node::with_gap(&ids);
    let outputs: Vec<_> = (1..5).flat_map(|at| node.case.store(at)).collect();
    let work_id = outputs.iter().find_map(|output| match output {
        BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
        _ => None,
    });
    let gap = slots(&node.gap);
    let rebuilt = node
        .encoded
        .parts
        .iter()
        .take(node.encoded.coding.k as usize);
    let parts = rebuilt
        .filter(|part| !node.gap.contains(&part.index()))
        .cloned()
        .collect();
    node.step(BlockInput::CompactDone {
        work_id: work_id.unwrap(),
        parts,
        peer_states: peers(&ids),
    });

    let demanded = said(&node.hear(3, pending(gap), &ids));
    assert_eq!(demanded, [(node_id(PROPOSER), InterestOp::Ask(gap))]);
}

#[test]
fn a_subscription_never_holds_back_a_real_supplier() {
    let ids = [PROPOSER, 3, 4];
    let (mut node, outputs) = Node::with_gap(&ids);
    let gap = slots(&node.gap);
    let asked = said(&outputs)[0].0;
    let other = node_id(if asked == node_id(3) { 4 } else { 3 });
    let from = if asked == node_id(3) { 3 } else { 4 };
    node.hear(from, pending(gap), &ids);
    let outputs = node.step(BlockInput::PeerAnnounced {
        peer: other,
        block_id: id(),
        indices: node.gap.clone(),
        peer_states: peers(&ids),
    });
    assert_eq!(pulled(&outputs), [other]);
}

#[test]
fn a_held_part_is_pulled_and_a_silent_peer_counts_as_a_refusal() {
    let ids = [PROPOSER, 3];
    let (mut node, _) = Node::with_gap(&ids);
    let gap = slots(&node.gap);
    let held = InterestOp::Reply {
        held: gap,
        pending: WantBitmap::EMPTY,
        declined: WantBitmap::EMPTY,
    };
    assert_eq!(pulled(&node.hear(3, held, &ids)), [node_id(3)]);

    let (mut node, _) = Node::with_gap(&ids);
    let gap = slots(&node.gap);
    node.case.now = node.case.table.next_deadline().unwrap();
    let outputs = node.step(BlockInput::Tick {
        peer_states: peers(&ids),
    });
    let demanded = said(&outputs);
    assert!(
        demanded.iter().any(|(peer, op)| *peer == node_id(PROPOSER)
            && matches!(op, InterestOp::Ask(set) if *set == gap)),
        "{demanded:?}"
    );
}

#[test]
fn a_subscriber_gets_a_part_once_when_it_is_verified() {
    let (mut node, _) = Node::with_gap(&[]);
    let slot = node.gap[0];
    // One peer cancels. Another loses its cancel and gets a copy.
    for from in [3, 4] {
        let answer = said(&node.hear(from, InterestOp::Ask(slots(&[slot])), &[]));
        assert_eq!(answer, [(node_id(from), pending(slots(&[slot])))]);
    }
    node.hear(3, InterestOp::Cancel(slots(&[slot])), &[]);
    let outputs = node.insert(slot, 5);
    assert_eq!(pushed(&outputs), [(node_id(4), slot)]);
    // An `Ask` after the insert finds the part.
    let answer = said(&node.hear(6, InterestOp::Ask(slots(&[slot])), &[]));
    assert!(matches!(answer[..], [(_, InterestOp::Reply { held, .. })] if held.contains(slot)));
}

/// Parity can complete a stripe whose gaps still wait for a peer.
#[test]
fn a_complete_stripe_ends_its_standing_requests() {
    let ids = [PROPOSER, 3];
    let (mut node, _) = Node::with_gap(&ids);
    let gap = slots(&node.gap);
    node.hear(3, pending(gap), &ids);
    let coding = node.encoded.coding;
    let others: Vec<_> = (0..coding.n)
        .filter(|slot| !gap.contains(*slot))
        .filter(|slot| node.encoded.parts.iter().any(|part| part.index() == *slot))
        .collect();
    let mut ended = Vec::new();
    for slot in others {
        let outputs = node.insert(slot, PROPOSER);
        ended.extend(said(&outputs));
        let done = |output: &BlockOutput| matches!(output, BlockOutput::NotifyStripeDone { .. });
        if outputs.iter().any(done) {
            break;
        }
        assert!(ended.is_empty(), "the stripe still needs its gaps");
    }
    let cancel = InterestOp::Cancel(gap);
    assert_eq!(ended, [(node_id(3), cancel)], "one message ends them all");
}

#[test]
fn the_proposer_sends_each_demanded_part_to_two_nodes() {
    let mut node = Node::proposer();
    let coding = node.encoded.coding;
    let cap = coding.n - coding.k;
    let all: Vec<u32> = (0..2 * cap).collect();
    let mut copies = vec![0; all.len()];
    for from in 3..9 {
        let outputs = node.hear(from, InterestOp::Ask(slots(&all)), &[]);
        let sent = pushed(&outputs);
        assert!(sent.len() <= cap as usize);
        for (peer, index) in sent {
            assert_eq!(peer, node_id(from));
            copies[index as usize] += 1;
        }
        if from == 4 {
            assert!(copies.iter().all(|&count| count == 1), "{copies:?}");
        }
    }
    assert!(copies.iter().all(|&count| count == DEMAND_COPIES));
}

#[test]
fn subscriptions_are_bounded_and_expire() {
    let now = Instant::now();
    let later = now + Duration::from_secs(3);
    let mut table = Subscribers::default();
    let session = |id| (node_id(id), 1);
    let taken = |table: &mut Subscribers, now, id: u8| {
        (0..1_000)
            .filter(|&index| {
                table.make_room(now, &session(id), 1);
                table.add(now, session(id), &super::split_tests::id(), index)
            })
            .count()
    };
    let per_session = taken(&mut table, now, 1);
    assert!(per_session < 1_000);
    let total: usize = (2..40).map(|id| taken(&mut table, now, id)).sum();
    assert_eq!(total + per_session, 8 * per_session);
    // Expired entries make room, and nobody gets a part for one.
    assert!(table.take(later, &id(), 0).is_empty());
    assert_eq!(taken(&mut table, later, 50), per_session);
    table.end_session(session(50));
    assert!(table.take(later, &id(), 5).is_empty());
    assert_eq!(taken(&mut table, later, 50), per_session);
    table.retire(&id());
    assert_eq!(taken(&mut table, later, 50), per_session);
}

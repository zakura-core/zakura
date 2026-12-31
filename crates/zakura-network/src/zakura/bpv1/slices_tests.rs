//! Slices of source parts: the masks, the joins, and both state machines.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use zakura_chain::{
    block::{self, Height},
    transaction::UnminedTx,
};
use zakura_rt::time::Instant;

use super::{
    blocks::{PullPeerState, PART_SHARES, RECONSTRUCTION_DEADLINE},
    close::Bpv1CloseRow,
    codec::EncodedBody,
    compact::{Compact, PoolBody, ENTRY, MAX_BYTES},
    compact_tests::prepare,
    paths::{PathEstimate, PeerPaths},
    peer::{
        PartCheck, PartResult, PeerConfig, PeerInput, PeerOutput, PeerState, PeerStep,
        RecvPartPrefix, RecvWant, ServeDone, ServePartQueued,
    },
    peer_tests::{admitted, pull},
    slices::{Joined, Layout, LocalBody, SliceAsk, SliceReply, SliceSource, SliceUse},
    split::Manifest,
    split_tests::{id, Table},
    test_support::{build_large_v6_tx, node_id},
    tree::{PartTree, TreeUse},
    tx_holders::TxHolders,
    wire::{Bpv1Message, PartForm, WantBitmap, WantEndReason, BPV1_DATA_KIND},
    *,
};

/// A body whose transactions share parts and also cross parts and stripes.
struct Case {
    txs: Vec<UnminedTx>,
    encoded: EncodedBody,
    compact: Compact,
    tree: Arc<PartTree>,
}

impl Case {
    fn new() -> Self {
        // Some transactions are shorter than a part and some span several.
        let txs: Vec<_> = (0..40)
            .map(|seed: u32| {
                let bytes = [300, 20_000, 1_100, 90_000][seed as usize % 4];
                UnminedTx::from(build_large_v6_tx(Height(seed + 1), 1, bytes))
            })
            .collect();
        Self::of(txs)
    }

    fn of(txs: Vec<UnminedTx>) -> Self {
        let (encoded, compact) = prepare(Profile::W2, &txs);
        let tree = compact.checked_tree(&encoded.coding, &encoded.part_root);
        let tree = Arc::new(tree.expect("the hints commit to the parts"));
        Self {
            txs,
            encoded,
            compact,
            tree,
        }
    }

    /// The local body of a node that holds what `find` returns.
    fn local(&self, find: impl Fn(usize) -> Option<UnminedTx>) -> Arc<LocalBody> {
        let coding = &self.encoded.coding;
        // A part without a gap has an empty mask and drops out.
        let count = coding.body_bytes.div_ceil(u64::from(coding.part_bytes));
        let parts: Vec<_> = (0..count as usize).collect();
        let found = (0..self.txs.len()).map(find).collect();
        Arc::new(LocalBody::new(coding, &self.compact, found, &parts, None).unwrap())
    }

    fn layout(&self) -> Layout {
        Layout::new(&self.encoded.coding, &self.compact).unwrap()
    }

    /// What a holder of the part sends for `masks` of the slots in `asked`, for
    /// the transactions that `has` allows.
    fn serve(
        &self,
        stripe: u32,
        asked: &WantBitmap,
        masks: &[u8],
        has: impl Fn(usize) -> bool,
    ) -> BTreeMap<u32, Vec<u8>> {
        let layout = self.layout();
        let masks = layout.masks(stripe, asked, masks).expect("honest masks");
        let reply = |(slot, mask): (u32, &[u8])| {
            let index = self.encoded.coding.wire_index(stripe, slot)?;
            let part = self
                .encoded
                .parts
                .iter()
                .find(|part| part.index() == index)?;
            let reply = layout.reply(index, mask, |tx, cut, out| {
                has(tx) && {
                    out.extend_from_slice(&part.wire_payload()[cut]);
                    true
                }
            })?;
            Some((index, reply))
        };
        masks.into_iter().filter_map(reply).collect()
    }

    /// The source slots of `stripe` that `local` has gaps in.
    fn gaps(&self, local: &LocalBody, stripe: u32) -> WantBitmap {
        let mut slots = WantBitmap::EMPTY;
        for slot in 0..self.encoded.coding.k {
            let index = self.encoded.coding.wire_index(stripe, slot);
            if index.is_some_and(|index| local.gap(index).is_some()) {
                slots.set(slot);
            }
        }
        slots
    }
}

/// Every set of misses joins back to the same parts, however the transactions
/// lie across parts and stripes.
#[test]
fn slices_and_the_pool_make_the_same_parts() {
    let case = Case::new();
    let misses: [&dyn Fn(usize) -> bool; 4] = [
        &|at| at % 10 == 3,
        &|at| (8..14).contains(&at),
        &|at| at % 2 == 0,
        &|_| true,
    ];
    for missing in misses {
        let local = case.local(|at| (!missing(at)).then(|| case.txs[at].clone()));
        let ask = SliceAsk::new(local.clone(), case.tree.clone(), BTreeMap::new());
        let mut joined = 0;
        for stripe in 0..case.encoded.coding.stripes {
            let slots = case.gaps(&local, stripe);
            let masks = ask.masks(stripe, &slots).unwrap();
            let replies = case.serve(stripe, &slots, &masks, |_| true);
            assert_eq!(replies.len(), usize::from(slots.count()));
            for (index, reply) in replies {
                assert!(ask.accepts(index, &reply));
                let Joined::Part(part) = ask.join(index, &reply) else {
                    panic!("part {index} did not join");
                };
                assert!(case.encoded.parts.contains(&part));
                joined += 1;
            }
        }
        assert!(joined > 0);
    }
}

/// A supplier that lacks some of the transactions fills a part of the gap, and
/// the next request names only the rest.
#[test]
fn two_partial_replies_fill_one_gap() {
    let case = Case::new();
    let local = case.local(|at| (at % 2 == 0).then(|| case.txs[at].clone()));
    let ask = SliceAsk::new(local.clone(), case.tree.clone(), BTreeMap::new());
    let slots = case.gaps(&local, 0);
    let masks = ask.masks(0, &slots).unwrap();
    let mut held = BTreeMap::new();
    for (index, reply) in case.serve(0, &slots, &masks, |at| at % 4 == 1) {
        assert!(ask.accepts(index, &reply));
        if let Joined::Gaps(fragment) = ask.join(index, &reply) {
            held.insert(index, vec![Arc::new(fragment)]);
        }
    }
    assert!(!held.is_empty());
    let next = SliceAsk::new(local, case.tree.clone(), held.clone());
    let mut rest = WantBitmap::EMPTY;
    for index in held.keys() {
        rest.set(case.encoded.coding.split_index(*index).unwrap().1);
        assert!(next.bytes(*index) < ask.bytes(*index));
    }
    let masks = next.masks(0, &rest).unwrap();
    for (index, reply) in case.serve(0, &rest, &masks, |_| true) {
        assert!(matches!(next.join(index, &reply), Joined::Part(_)));
    }
}

/// A transaction of the pool that matches a hint but not the block spoils the
/// join, and the result blames nobody.
#[test]
fn a_wrong_local_transaction_or_slice_is_unfit() {
    let case = Case::new();
    let wrong = UnminedTx::from(build_large_v6_tx(Height(900), 1, 300));
    assert_eq!(wrong.size(), case.txs[0].size());
    let local = case.local(|at| match at {
        0 => Some(wrong.clone()),
        1 => None,
        _ => Some(case.txs[at].clone()),
    });
    let ask = SliceAsk::new(local, case.tree.clone(), BTreeMap::new());
    let mut slots = WantBitmap::EMPTY;
    slots.set(0);
    let masks = ask.masks(0, &slots).unwrap();
    let reply = case.serve(0, &slots, &masks, |_| true).remove(&0).unwrap();
    assert!(ask.accepts(0, &reply));
    assert_eq!(ask.join(0, &reply), Joined::Unfit);
    assert_eq!(
        PartResult::from(ask.join(0, &reply)),
        PartResult::Unjoined(None)
    );

    let local = case.local(|at| (at != 1).then(|| case.txs[at].clone()));
    let ask = SliceAsk::new(local, case.tree.clone(), BTreeMap::new());
    assert!(matches!(ask.join(0, &reply), Joined::Part(_)));
    let mut changed = reply.clone();
    *changed.last_mut().unwrap() ^= 1;
    assert_eq!(ask.join(0, &changed), Joined::Unfit);
}

#[test]
fn malformed_masks_and_replies_are_refused() {
    let case = Case::new();
    let layout = case.layout();
    let local = case.local(|at| (at % 2 == 0).then(|| case.txs[at].clone()));
    let ask = SliceAsk::new(local.clone(), case.tree.clone(), BTreeMap::new());
    let slots = case.gaps(&local, 0);
    let masks = ask.masks(0, &slots).unwrap();
    assert!(layout.masks(0, &slots, &masks).is_some());
    assert!(layout.masks(0, &slots, &masks[1..]).is_none());
    assert!(layout
        .masks(0, &slots, &[masks.clone(), vec![1]].concat())
        .is_none());
    assert!(layout.masks(0, &slots, &vec![0; masks.len()]).is_none());
    assert!(layout.masks(0, &slots, &vec![0xff; masks.len()]).is_none());
    let mut parity = WantBitmap::EMPTY;
    parity.set(case.encoded.coding.k);
    assert!(layout.masks(0, &parity, &[1]).is_none());

    let (index, reply) = case.serve(0, &slots, &masks, |_| true).pop_first().unwrap();
    assert!(ask.accepts(index, &reply));
    assert!(!ask.accepts(index, &reply[..reply.len() - 1]));
    assert!(!ask.accepts(index, &[reply.clone(), vec![0]].concat()));
    assert!(!ask.accepts(index, &[]));
    let mut unasked = reply;
    unasked[0] = !unasked[0];
    assert!(!ask.accepts(index, &unasked));
}

fn peer(split: bool, case: &Case, now: Instant) -> PeerState {
    let config = PeerConfig {
        split,
        ..PeerConfig::for_profile(Profile::W2)
    };
    let mut state = PeerState::new(config, node_id(2), 1);
    state.step(now, admitted(id(), case.encoded.coding, node_id(3)));
    state
}

/// Grants slices of the gaps in stripe 0 and returns the request.
fn grant(state: &mut PeerState, ask: &Arc<SliceAsk>, slot: u32, now: Instant) -> Bpv1Message {
    let PeerInput::PullGranted(mut grant) = pull(id(), 0, &[slot], now) else {
        unreachable!("pull builds a grant");
    };
    grant.check = PartCheck::Slices(ask.clone());
    let step = state.step(now, PeerInput::PullGranted(grant));
    let sent = step.outputs.into_iter().find_map(|output| match output {
        PeerOutput::SendControl(message) => Some(*message),
        _ => None,
    });
    sent.expect("a grant sends a request")
}

fn receive(state: &mut PeerState, want: u32, index: u32, reply: &[u8], now: Instant) -> PeerStep {
    let message = Bpv1Message::PartSlices {
        want_id: want,
        block_id: id(),
        index,
        reply: reply.to_vec(),
    };
    let payload = crate::zakura::wire_codec::encode_frame(&message)
        .unwrap()
        .payload;
    let prefix = RecvPartPrefix {
        block_id: id(),
        index,
        payload,
        form: PartForm::Slices,
    };
    state.step(now, PeerInput::RecvPartPrefix(prefix))
}

fn closed(step: &PeerStep) -> bool {
    step.outputs.iter().any(|output| {
        matches!(
            output,
            PeerOutput::CloseProtocol(close) if close.stream_kind == BPV1_DATA_KIND
                && matches!(
                    close.row,
                    Bpv1CloseRow::Row13BadPartIndexOrProof
                        | Bpv1CloseRow::Row14UnwantedOrDuplicatePart
                )
        )
    })
}

/// One failed join costs the peer nothing, and the next pull of that part from
/// it asks for the whole part. An older session never asks for slices.
#[test]
fn a_session_asks_for_slices_once_and_then_for_the_part() {
    let case = Case::new();
    let now = Instant::now();
    let local = case.local(|at| (at != 1).then(|| case.txs[at].clone()));
    let ask = Arc::new(SliceAsk::new(local, case.tree.clone(), BTreeMap::new()));
    let mut slots = WantBitmap::EMPTY;
    slots.set(0);
    let masks = ask.masks(0, &slots).unwrap();
    let reply = case.serve(0, &slots, &masks, |_| true).remove(&0).unwrap();

    let mut state = peer(true, &case, now);
    let Bpv1Message::WantSlices {
        want_id,
        masks: sent,
        ..
    } = grant(&mut state, &ask, 0, now)
    else {
        panic!("a split session asks for slices");
    };
    assert_eq!(sent, masks);
    let step = receive(&mut state, want_id, 0, &reply, now);
    let token = step.outputs.iter().find_map(|output| match output {
        PeerOutput::VerifyPart { token, check, .. } => {
            assert!(matches!(check, PartCheck::Slices(_)));
            Some(*token)
        }
        _ => None,
    });
    let step = state.step(
        now,
        PeerInput::PartUnjoined {
            token: token.expect("the reply starts a join"),
            fragment: None,
        },
    );
    assert!(!closed(&step));
    assert!(step
        .outputs
        .iter()
        .any(|output| matches!(output, PeerOutput::PartUnjoined { index: 0, .. })));
    let again = grant(&mut state, &ask, 0, now);
    assert!(
        matches!(
            again,
            Bpv1Message::Want {
                form: PartForm::Proven,
                ..
            }
        ),
        "{again:?}"
    );

    // A slot that was not answered yet still comes as slices, beside a slot
    // that was.
    let local = case.local(|_| None);
    let ask = SliceAsk::new(local.clone(), case.tree.clone(), BTreeMap::new());
    let ask = Arc::new(ask);
    let other = case.gaps(&local, 0).iter().find(|slot| *slot != 0).unwrap();
    let mut state = peer(true, &case, now);
    let Bpv1Message::WantSlices { want_id, .. } = grant(&mut state, &ask, 0, now) else {
        panic!("a split session asks for slices");
    };
    let mut slots = WantBitmap::EMPTY;
    slots.set(0);
    let masks = ask.masks(0, &slots).unwrap();
    let reply = case.serve(0, &slots, &masks, |_| true).remove(&0).unwrap();
    receive(&mut state, want_id, 0, &reply, now);
    let PeerInput::PullGranted(mut both) = pull(id(), 0, &[0, other], now) else {
        unreachable!("pull builds a grant");
    };
    both.check = PartCheck::Slices(ask.clone());
    let step = state.step(now, PeerInput::PullGranted(both));
    let mut asked = Vec::new();
    for output in &step.outputs {
        let PeerOutput::SendControl(message) = output else {
            continue;
        };
        match &**message {
            Bpv1Message::Want { requested, .. } => asked.push((false, *requested)),
            Bpv1Message::WantSlices { requested, .. } => asked.push((true, *requested)),
            _ => {}
        }
    }
    let mut fresh = WantBitmap::EMPTY;
    fresh.set(other);
    assert_eq!(asked, [(false, slots), (true, fresh)]);

    let mut older = peer(false, &case, now);
    let asked = grant(&mut older, &ask, 0, now);
    assert!(matches!(
        asked,
        Bpv1Message::Want {
            form: PartForm::Proven,
            ..
        }
    ));
}

#[test]
fn slices_that_no_request_names_close_the_session() {
    let case = Case::new();
    let now = Instant::now();
    let local = case.local(|at| (at != 1).then(|| case.txs[at].clone()));
    let ask = Arc::new(SliceAsk::new(local, case.tree.clone(), BTreeMap::new()));
    let mut slots = WantBitmap::EMPTY;
    slots.set(0);
    let masks = ask.masks(0, &slots).unwrap();
    let reply = case.serve(0, &slots, &masks, |_| true).remove(&0).unwrap();
    for (add, cut, twice, closes) in [
        (0, 0, false, false),
        (1, 0, false, true),
        (0, 1, false, true),
        (0, 0, true, true),
    ] {
        let mut state = peer(true, &case, now);
        let Bpv1Message::WantSlices { want_id, .. } = grant(&mut state, &ask, 0, now) else {
            panic!("a split session asks for slices");
        };
        let sent = &reply[..reply.len() - cut];
        let mut step = receive(&mut state, want_id + add, 0, sent, now);
        if twice {
            assert!(!closed(&step));
            step = receive(&mut state, want_id, 0, sent, now);
        }
        assert_eq!(closed(&step), closes, "{add} {cut} {twice}");
    }
}

/// A server answers slices of a part and the whole part once each.
#[test]
fn a_server_sends_slices_and_the_part_once_each() {
    let case = Case::new();
    let now = Instant::now();
    let mut state = peer(true, &case, now);
    state.step(
        now,
        PeerInput::Ready {
            block_id: id(),
            indices: vec![0],
            push: false,
        },
    );
    let mut served = Vec::new();
    for (want_id, form) in [
        (1, PartForm::Slices),
        (2, PartForm::Payload),
        (3, PartForm::Slices),
        (4, PartForm::Payload),
    ] {
        let mut requested = WantBitmap::EMPTY;
        requested.set(0);
        let step = state.step(
            now,
            PeerInput::RecvWant(RecvWant {
                want_id,
                block_id: id(),
                stripe: 0,
                requested,
                form,
                masks: if form == PartForm::Slices {
                    vec![1]
                } else {
                    vec![]
                },
            }),
        );
        let slots = step.outputs.iter().find_map(|output| match output {
            PeerOutput::ServeWant { eligible_slots, .. } => Some(eligible_slots.len()),
            _ => None,
        });
        let slots = slots.unwrap_or(0);
        served.push(slots);
        let queued = ServePartQueued {
            want_id,
            block_id: id(),
            index: 0,
        };
        if slots > 0 {
            state.step(now, PeerInput::ServePartQueued(queued));
        }
        // The second request comes while the first is still live.
        for want_id in if want_id == 1 { 0..0 } else { 1..want_id + 1 } {
            let done = ServeDone {
                want_id,
                sent: 1,
                reason: WantEndReason::Served,
            };
            state.step(now, PeerInput::ServeDone(done));
            state.step(now, PeerInput::WantEndWritten);
        }
    }
    assert_eq!(served, [1, 1, 0, 0]);
}

/// The peer, the stripe, the slots and the check of a planned pull.
type Pull = (NodeId, u32, WantBitmap, PartCheck);

fn peers() -> Vec<PullPeerState> {
    vec![PullPeerState {
        peer: node_id(3),
        session_gen: 1,
        ahead_bytes: 0,
        can_pull: true,
        split: true,
        window_remaining: peer::PULL_WINDOW,
    }]
}

/// The pulls that `node` plans on `input`.
fn pulls(node: &mut Table, input: BlockInput) -> Vec<Pull> {
    let step = node.table.step(node.now, input);
    node.table.assert_invariants();
    let pulls = step.outputs.into_iter().filter_map(|output| match output {
        BlockOutput::GrantPull {
            peer,
            stripe,
            requested,
            check,
            ..
        } => Some((peer, stripe, requested, check)),
        _ => None,
    });
    pulls.collect()
}

/// A node that lacks transactions 4 and 5 and rebuilt every other source part,
/// the parts that it lacks, and what it pulls before a peer announces any.
fn node_with_gaps(
    case: &Case,
    pool_slices: bool,
    holders: &TxHolders,
    peers: &[PullPeerState],
) -> (Table, Vec<(usize, u32)>, Vec<Pull>) {
    node_that_lacks(case, |at| (4..6).contains(&at), pool_slices, holders, peers)
}

/// [`node_with_gaps`] for the transactions that `missing` names.
fn node_that_lacks(
    case: &Case,
    missing: impl Fn(usize) -> bool,
    pool_slices: bool,
    holders: &TxHolders,
    peers: &[PullPeerState],
) -> (Table, Vec<(usize, u32)>, Vec<Pull>) {
    let coding = case.encoded.coding;
    let manifest = Manifest::prepare(&coding, &case.compact, 1_024).unwrap();
    let config = BlockConfig {
        slices: SliceUse::Always,
        tree_use: TreeUse::Keep,
        pool_slices,
        ..BlockConfig::for_profile(Profile::W2)
    };
    let local = case.local(|at| (!missing(at)).then(|| case.txs[at].clone()));
    let source = (0..coding.total_parts().unwrap()).filter_map(|index| {
        let (stripe, slot) = coding.split_index(index)?;
        (slot < coding.k).then(|| (coding.body_part(stripe as usize, slot as usize), index))
    });
    let (gaps, rest): (Vec<_>, Vec<_>) = source.partition(|(_, index)| local.gap(*index).is_some());
    let mut node = Table::with_config(config, manifest, &case.encoded, &case.compact);
    let outputs: Vec<_> = (0..node.pieces()).flat_map(|at| node.store(at)).collect();
    let work_id = outputs.iter().find_map(|output| match output {
        BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
        _ => None,
    });
    let work_id = work_id.expect("whole hints start the lookup");
    let mut local = Arc::into_inner(local).expect("nothing shares the body yet");
    local.name_likely(&case.compact, holders);
    let local = Arc::new(local);
    let body = PoolBody {
        transactions: Vec::new(),
        missing_parts: gaps.iter().map(|(part, _)| *part).collect(),
        _lease: None,
        in_use: None,
        slices: Some(local),
    };
    let found = BlockInput::PoolBodyFound {
        work_id,
        body,
        peer_states: vec![],
    };
    pulls(&mut node, found);
    let kept = |index: &u32| rest.iter().any(|(_, other)| other == index);
    let parts = case.encoded.parts.iter();
    let parts = parts.filter(|part| kept(&part.index())).cloned().collect();
    let done = BlockInput::CompactDone {
        work_id,
        parts,
        peer_states: peers.to_vec(),
    };
    let first = pulls(&mut node, done);
    (node, gaps, first)
}

/// Slices that do not make their part bring the whole part from the same peer
/// at once. Slices that only leave a gap bring a request for the rest.
#[test]
fn a_failed_join_is_pulled_whole_and_a_gap_is_asked_again() {
    let case = Case::new();
    let coding = case.encoded.coding;
    let (mut node, gaps, first) = node_with_gaps(&case, false, &TxHolders::default(), &peers());
    assert!(first.is_empty(), "no peer has announced a part");
    let grants = pulls(
        &mut node,
        BlockInput::PeerAnnounced {
            peer: node_id(3),
            block_id: id(),
            indices: gaps.iter().map(|(_, index)| *index).collect(),
            peer_states: peers(),
        },
    );
    let asks: Vec<_> = grants
        .iter()
        .filter_map(|(_, stripe, requested, check)| match check {
            PartCheck::Slices(ask) => Some((*stripe, *requested, ask.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(asks.len(), grants.len(), "every gap comes as slices");
    let (stripe, requested, ask) = asks[0].clone();
    let slot = requested.iter().next().unwrap();
    let index = coding.wire_index(stripe, slot).unwrap();
    let mut one = WantBitmap::EMPTY;
    one.set(slot);

    // The part with both missing transactions, from a peer that has only one.
    let both = gaps.iter().find_map(|&(_, index)| {
        let (stripe, slot) = coding.split_index(index)?;
        let (.., ask) = asks
            .iter()
            .find(|ask| ask.0 == stripe && ask.1.contains(slot))?;
        let mut one = WantBitmap::EMPTY;
        one.set(slot);
        let masks = ask.masks(stripe, &one)?;
        let reply = case
            .serve(stripe, &one, &masks, |tx| tx == 4)
            .remove(&index)?;
        match ask.join(index, &reply) {
            Joined::Gaps(fragment) => Some((index, one, fragment)),
            _ => None,
        }
    });
    let (gap, slots, fragment) = both.expect("one part holds both transactions");
    let mut unjoined = |index, fragment| {
        pulls(
            &mut node,
            BlockInput::PartUnjoined {
                peer: node_id(3),
                session_gen: 1,
                block_id: id(),
                index,
                fragment,
                peer_states: peers(),
            },
        )
    };
    let again = unjoined(gap, Some(fragment));
    let [(peer, _, requested, PartCheck::Slices(next))] = again.as_slice() else {
        panic!("{again:?}");
    };
    assert_eq!((*peer, *requested), (node_id(3), slots));
    assert!(next.bytes(gap) < ask.bytes(gap));

    // Another peer answered the first request too, with the other half. The two
    // were never checked together, so the part comes whole.
    let reply = case.serve(0, &slots, &ask.masks(0, &slots).unwrap(), |tx| tx == 5);
    let Joined::Gaps(rest) = ask.join(gap, &reply[&gap]) else {
        panic!("the reply lacks a transaction");
    };
    let whole = unjoined(gap, Some(rest));
    assert_eq!(whole, [(node_id(3), 0, slots, PartCheck::Proof)]);

    let again = unjoined(index, None);
    assert_eq!(again, [(node_id(3), stripe, one, PartCheck::Proof)]);
}

/// A peer that has no part is asked once for what its pool holds. An empty
/// answer leaves it a supplier of the part, and a failure as one is final.
#[test]
fn an_empty_pool_is_asked_once_and_can_still_supply_the_part() {
    let case = Case::new();
    let (mut node, gaps, first) = node_with_gaps(&case, true, &TxHolders::default(), &peers());
    let asked = |pulls: &[Pull]| -> u16 {
        let slices = |(.., check): &&Pull| matches!(check, PartCheck::Slices(_));
        assert!(pulls.iter().all(|pull| slices(&pull)));
        pulls.iter().map(|(.., slots, _)| slots.count()).sum()
    };
    // Other gaps wait for the peer's room, or are not needed to reach `k`.
    let from_pool = asked(&first);
    assert!(from_pool > 0);

    let fail = |node: &mut Table, claims: &[Pull]| -> Vec<Pull> {
        let release = |(peer, stripe, slots, _): &Pull| BlockInput::ReleaseClaims {
            peer: *peer,
            session_gen: 1,
            block_id: id(),
            stripe: *stripe,
            slots: slots.iter().collect(),
            reason: ReleaseReason::Failed,
            peer_states: peers(),
        };
        claims
            .iter()
            .flat_map(|claim| pulls(node, release(claim)))
            .collect()
    };
    assert!(fail(&mut node, &first).is_empty());

    let announced = BlockInput::PeerAnnounced {
        peer: node_id(3),
        block_id: id(),
        indices: gaps.iter().map(|(_, index)| *index).collect(),
        peer_states: peers(),
    };
    let second = pulls(&mut node, announced);
    assert_eq!(asked(&second), from_pool);
    assert!(fail(&mut node, &second).is_empty());
}

/// A holder that was late is not asked again from its pool. That request would
/// overlap the first, and the session would refuse it without end.
#[test]
fn a_late_holder_is_not_asked_from_its_pool() {
    let case = Case::new();
    let (mut node, gaps, first) = node_with_gaps(&case, true, &TxHolders::default(), &[]);
    assert!(first.is_empty());
    let announced = BlockInput::PeerAnnounced {
        peer: node_id(3),
        block_id: id(),
        indices: gaps.iter().map(|(_, index)| *index).collect(),
        peer_states: peers(),
    };
    let asked = pulls(&mut node, announced);
    assert!(!asked.is_empty());
    for (peer, stripe, slots, _) in asked {
        let late = BlockInput::ReleaseClaims {
            peer,
            session_gen: 1,
            block_id: id(),
            stripe,
            slots: slots.iter().collect(),
            reason: ReleaseReason::Late,
            peer_states: peers(),
        };
        let again = pulls(&mut node, late);
        let overlaps = |pull: &Pull| pull.1 == stripe && pull.2.intersects(&slots);
        assert!(!again.iter().any(overlaps), "{again:?}");
    }
}

/// A block that falls back gives up its part tree and what its pool held.
#[test]
fn a_block_that_stops_collecting_drops_the_tree_and_the_pool_body() {
    let case = Case::new();
    let coding = case.encoded.coding;
    let manifest = Manifest::prepare(&coding, &case.compact, 1_024).unwrap();
    let config = BlockConfig {
        slices: SliceUse::Always,
        tree_use: TreeUse::Keep,
        ..BlockConfig::for_profile(Profile::W2)
    };
    let mut node = Table::with_config(config, manifest, &case.encoded, &case.compact);
    let outputs: Vec<_> = (0..node.pieces()).flat_map(|at| node.store(at)).collect();
    let work_id = outputs.iter().find_map(|output| match output {
        BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
        _ => None,
    });
    let local = case.local(|at| (at != 5).then(|| case.txs[at].clone()));
    let body = PoolBody {
        transactions: Vec::new(),
        missing_parts: vec![0],
        _lease: None,
        in_use: None,
        slices: Some(local.clone()),
    };
    node.table.step(
        node.now,
        BlockInput::PoolBodyFound {
            work_id: work_id.unwrap(),
            body,
            peer_states: vec![],
        },
    );
    assert!(Arc::strong_count(&local) > 1);
    let before = node.table.retained_bytes();
    let late = node.now + RECONSTRUCTION_DEADLINE;
    let peer_states = vec![];
    node.table.step(late, BlockInput::Tick { peer_states });
    assert_eq!(node.table.block_phase(&id()), Some(BlockPhase::Fallback));
    assert_eq!(Arc::strong_count(&local), 1);
    let after = node.table.retained_bytes();
    assert!(after + PartTree::max_bytes(&coding) <= before);
}

/// A node asks the peer that announced the transactions, and any other peer
/// only when relay names none.
#[test]
fn the_peer_that_announced_the_transactions_is_asked() {
    let case = Case::new();
    let mut both = peers();
    both.push(PullPeerState {
        peer: node_id(4),
        ..both[0]
    });
    for likely in [3, 4] {
        let holders = TxHolders::default();
        let ids = case.txs[4..6].iter().map(|tx| tx.id());
        holders.heard(node_id(likely), ids);
        let (_, _, first) = node_with_gaps(&case, true, &holders, &both);
        assert!(!first.is_empty());
        assert!(first.iter().all(|(peer, ..)| *peer == node_id(likely)));
    }
}

/// Slices take the window that their bytes fill, however many parts they name,
/// and give it back as they arrive.
#[test]
fn slices_of_many_parts_fit_a_nearly_full_window() {
    let case = Case::new();
    let now = Instant::now();
    let mut state = peer(true, &case, now);
    let large = block::Hash([8; 32]);
    let coding = Profile::W2.derive_coding(20_000_000, 100).unwrap();
    state.step(now, admitted(large, coding, node_id(3)));
    let mut whole = 0..peer::PULL_WINDOW - 1;
    for stripe in 0.. {
        let slots: Vec<_> = whole.by_ref().take(coding.k as usize).zip(0..).collect();
        if slots.is_empty() {
            break;
        }
        let slots: Vec<_> = slots.into_iter().map(|(_, slot)| slot).collect();
        state.step(now, pull(large, stripe, &slots, now));
    }
    assert_eq!(state.window_remaining(), 1);

    let local = case.local(|at| (at % 4 != 0).then(|| case.txs[at].clone()));
    let slots = case.gaps(&local, 0);
    assert!(slots.count() > 1);
    let ask = Arc::new(SliceAsk::new(local, case.tree.clone(), BTreeMap::new()));
    let masks = ask.masks(0, &slots).unwrap();
    let PeerInput::PullGranted(mut grant) = pull(id(), 0, &slots.iter().collect::<Vec<_>>(), now)
    else {
        unreachable!("pull builds a grant");
    };
    grant.check = PartCheck::Slices(ask);
    let step = state.step(now, PeerInput::PullGranted(grant));
    let want_id = step.outputs.iter().find_map(|output| match output {
        PeerOutput::SendControl(message) => match **message {
            Bpv1Message::WantSlices { want_id, .. } => Some(want_id),
            _ => None,
        },
        _ => None,
    });
    let want_id = want_id.expect("the slices fit the window");
    assert_eq!(state.window_remaining(), 0);
    for (index, reply) in case.serve(0, &slots, &masks, |_| true) {
        assert!(!closed(&receive(&mut state, want_id, index, &reply, now)));
    }
    assert_eq!(state.window_remaining(), 1);
}

/// The bytes that each planned part takes, by slot, and whether they are slices.
fn planned(case: &Case, pulls: &[Pull]) -> BTreeMap<u32, (u64, bool)> {
    let coding = case.encoded.coding;
    let mut parts = BTreeMap::new();
    for (_, stripe, requested, check) in pulls {
        for slot in requested.iter() {
            let part = match check {
                PartCheck::Slices(ask) => {
                    (ask.bytes(coding.wire_index(*stripe, slot).unwrap()), true)
                }
                _ => (u64::from(coding.part_bytes), false),
            };
            assert!(parts.insert(slot, part).is_none());
        }
    }
    parts
}

/// What the node that lacks `missing` pulls once `peer` announces every gap.
fn announced(
    case: &Case,
    missing: impl Fn(usize) -> bool,
    path: PathEstimate,
    peer: PullPeerState,
) -> Vec<Pull> {
    let peers = vec![peer];
    let (mut node, gaps, _) = node_that_lacks(case, missing, false, &TxHolders::default(), &peers);
    let measured = BlockInput::PathsObservedBatch {
        estimates: vec![(node_id(3), path)],
    };
    pulls(&mut node, measured);
    let announced = BlockInput::PeerAnnounced {
        peer: node_id(3),
        block_id: id(),
        indices: gaps.iter().map(|(_, index)| *index).collect(),
        peer_states: peers,
    };
    pulls(&mut node, announced)
}

/// The window and the path each bound the bytes of the gap itself. The mean gap
/// of the stripe neither refuses a small gap nor admits a large one.
#[test]
fn each_gap_fits_the_window_and_the_path_by_its_own_bytes() {
    let case = Case::new();
    let part = u64::from(case.encoded.coding.part_bytes);
    // Short transactions leave small gaps beside whole missing parts.
    let missing = |at: usize| at.is_multiple_of(4) || at % 16 == 3;
    let path = PathEstimate::default();
    let all = planned(&case, &announced(&case, missing, path, peers()[0]));
    let smallest = all.values().map(|(bytes, _)| *bytes).min().unwrap();
    assert!(all.values().any(|(bytes, _)| *bytes > 4 * smallest));

    let share = part / u64::from(PART_SHARES);
    let taken = |parts: &BTreeMap<u32, (u64, bool)>| -> u64 {
        parts
            .values()
            .map(|(bytes, _)| bytes.div_ceil(share) * share)
            .sum()
    };
    let one = PullPeerState {
        window_remaining: 1,
        ..peers()[0]
    };
    let some = planned(&case, &announced(&case, missing, path, one));
    let left = part - taken(&some);
    assert!(!some.is_empty() && some.len() < all.len());
    for (slot, (bytes, _)) in &all {
        assert!(some.contains_key(slot) || *bytes > left, "slot {slot} fits");
    }

    // The path has room for the smallest gap alone.
    let arrival = PeerPaths::new().pull_arrival(&node_id(3), 0, part, Instant::now());
    let fits = |ahead: &u64| arrival.has_room(*ahead, smallest, part);
    let (mut low, mut high) = (0, 1u64 << 40);
    while high - low > 1 {
        let ahead = (low + high) / 2;
        if fits(&ahead) {
            low = ahead;
        } else {
            high = ahead;
        }
    }
    let full = PullPeerState {
        ahead_bytes: low,
        ..peers()[0]
    };
    let last = planned(&case, &announced(&case, missing, path, full));
    let sizes: Vec<_> = last.values().collect();
    assert_eq!(sizes, [&(smallest, true)]);
}

/// A request holds 2 KiB of masks. The parts past that come whole, and the plan
/// counts them as whole.
#[test]
fn parts_past_the_mask_limit_count_as_whole_ones() {
    let count = 18_000;
    // Compact blocks of the smaller sizes never name that many transactions.
    if MAX_BYTES < 2 * count as usize * ENTRY {
        return;
    }
    let txs = (0..count).map(|seed| UnminedTx::from(build_large_v6_tx(Height(seed + 1), 1, 1)));
    let case = Case::of(txs.collect());
    let part = u64::from(case.encoded.coding.part_bytes);
    // The window is the only limit that this path leaves.
    let path = PathEstimate {
        min_rtt: Some(Duration::from_millis(100)),
        rate_in: Some(250_000_000),
        ..PathEstimate::default()
    };
    let window = 40;
    let peer = PullPeerState {
        window_remaining: window,
        ..peers()[0]
    };
    let asked = announced(&case, |at| at % 2 == 0, path, peer);
    let first: Vec<_> = asked.into_iter().filter(|pull| pull.1 == 0).collect();
    let parts = planned(&case, &first);
    let slices = parts.values().filter(|(_, slices)| *slices).count();
    assert!(
        slices > 0 && slices < parts.len(),
        "{slices} of {}",
        parts.len()
    );
    let share = part / u64::from(PART_SHARES);
    let taken: u64 = parts.values().map(|(bytes, _)| bytes.div_ceil(share)).sum();
    assert!(taken <= u64::from(window * PART_SHARES), "{taken}");
}

/// A part that comes whole ends the partial replies for it, and one that comes
/// later is dropped.
#[test]
fn a_whole_part_releases_its_fragments() {
    let case = Case::new();
    let (mut node, gaps, _) = node_with_gaps(&case, false, &TxHolders::default(), &peers());
    let asked = pulls(
        &mut node,
        BlockInput::PeerAnnounced {
            peer: node_id(3),
            block_id: id(),
            indices: gaps.iter().map(|(_, index)| *index).collect(),
            peer_states: peers(),
        },
    );
    let coding = case.encoded.coding;
    let found = asked.iter().find_map(|(_, stripe, requested, check)| {
        let PartCheck::Slices(ask) = check else {
            return None;
        };
        requested.iter().find_map(|slot| {
            let mut one = WantBitmap::EMPTY;
            one.set(slot);
            let index = coding.wire_index(*stripe, slot)?;
            let masks = ask.masks(*stripe, &one)?;
            let reply = case
                .serve(*stripe, &one, &masks, |tx| tx == 4)
                .remove(&index)?;
            match ask.join(index, &reply) {
                Joined::Gaps(fragment) if fragment.len() > 0 => Some((index, fragment)),
                _ => None,
            }
        })
    });
    let (index, fragment) = found.expect("one part holds both transactions");
    let unjoined = || BlockInput::PartUnjoined {
        peer: node_id(3),
        session_gen: 1,
        block_id: id(),
        index,
        fragment: Some(fragment.clone()),
        peer_states: peers(),
    };
    let before = node.table.retained_bytes();
    pulls(&mut node, unjoined());
    // Widening usize to u64 is lossless on supported targets.
    assert_eq!(node.table.retained_bytes(), before + fragment.len() as u64);

    let part = case.encoded.parts.iter().find(|part| part.index() == index);
    node.insert(part.unwrap());
    let held = node.table.retained_bytes();
    assert_eq!(held, before + part.unwrap().payload().len() as u64);
    pulls(&mut node, unjoined());
    assert_eq!(node.table.retained_bytes(), held, "a late reply is dropped");
}

/// A session of an older stream version is asked for whole parts, and never for
/// what its pool holds.
#[test]
fn an_older_session_is_asked_for_whole_parts_only() {
    let case = Case::new();
    let older = vec![PullPeerState {
        split: false,
        ..peers()[0]
    }];
    let (mut node, gaps, first) = node_with_gaps(&case, true, &TxHolders::default(), &older);
    assert!(first.is_empty());
    let announced = BlockInput::PeerAnnounced {
        peer: node_id(3),
        block_id: id(),
        indices: gaps.iter().map(|(_, index)| *index).collect(),
        peer_states: older,
    };
    let asked = pulls(&mut node, announced);
    assert!(!asked.is_empty());
    assert!(asked
        .iter()
        .all(|(.., check)| matches!(check, PartCheck::Proof)));
}

/// What waits to be sent shares the part or the pool's body, and the writer
/// makes the reply that the request asked for.
#[test]
fn a_queued_reply_copies_nothing_until_it_is_written() {
    let case = Case::new();
    let layout = Arc::new(case.layout());
    let local = case.local(|at| (at % 2 == 0).then(|| case.txs[at].clone()));
    let asked = case.gaps(&case.local(|_| None), 0);
    let none = case.local(|_| None);
    let ask = SliceAsk::new(none, case.tree.clone(), BTreeMap::new());
    let masks = ask.masks(0, &asked).unwrap();
    let from_part = case.serve(0, &asked, &masks, |_| true);
    let from_pool = case.serve(0, &asked, &masks, |at| at % 2 == 0);
    for (slot, mask) in layout.masks(0, &asked, &masks).unwrap() {
        let index = layout.coding().wire_index(0, slot).unwrap();
        let mut parts = case.encoded.parts.iter();
        let part = parts.find(|part| part.index() == index).unwrap();
        let part = SliceSource::Part(part.clone());
        let pool = SliceSource::Pool(Arc::downgrade(&local));
        for (source, expected) in [(part, &from_part), (pool, &from_pool)] {
            let reply = SliceReply::new(&layout, index, mask, source);
            let bytes = reply.as_ref().and_then(SliceReply::build);
            assert_eq!(bytes.as_ref(), expected.get(&index));
            assert_eq!(
                reply.map(|reply| reply.len()),
                expected.get(&index).map(Vec::len)
            );
        }
    }
}

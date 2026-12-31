//! Stack-3 (`bpv1-blocks`) tests: level-4 proptest sequences & replay,
//! level-5 named scenarios, tool-4 deterministic
//! `MachineMesh` (up to 16 nodes), tool-6 adversaries, and tool-9 scripted paths.

use super::close::Bpv1CloseRow;
use std::time::Duration;

use proptest::prelude::*;
use zakura_chain::{
    block::{
        self, genesis::regtest_genesis_block, merkle::AuthDataRoot,
        ChainHistoryBlockTxAuthCommitmentHash, ChainHistoryMmrRootHash, Height,
    },
    parameters::NetworkUpgrade,
    serialization::ZcashSerialize,
    transaction::Transaction,
};
use zakura_node_services::body_claims::SharedBodyClaims;
use zakura_quic::NodeId;
use zakura_rt::{
    collections::{HashMap, HashSet},
    time::Instant,
};

use super::{
    blocks::*,
    codec::{encode_body, EncodedBody},
    commitment::commitment_script,
    config::ZakuraBpv1Config,
    paths::{PathDirection, PathEstimate, PeerPaths, DEFAULT_UNMEASURED_RATE_BPS},
    peer::{PartAuth, PeerConfig},
    ports::BlockFallbackPort,
    profile::{
        Coding, Profile, W2_MAX_COINBASE_BYTES, W2_MAX_COMMITMENT_PATH_DEPTH, W2_MAX_HEADER_BYTES,
    },
    proposer::*,
    test_support::{
        admit_meta, admit_meta_seeded, admit_work, assert_claim_precedes_admission,
        build_v6_coinbase, commit_work, make_envelope, node_id, Adversary, LinkProfile,
        MachineMesh, TEST_TIP_HASH,
    },
    tree::VerifiedPart,
    unknown_parent::UnknownParentVerdict,
    wire::PROPAGATION_DEPTH,
};

/// Charges the part buffer for `part`, as the IO shell does before proof,
/// then inserts it with no peer snapshot.
fn insert(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    part: &VerifiedPart,
    from_peer: NodeId,
    auth: PartAuth,
) -> BlockStep {
    // An unadmitted block refuses the charge; the uncharged insert is then a no-op.
    let _ = table.charge_part(
        now,
        &block_id,
        part.index(),
        from_peer,
        1,
        part.payload().len() as u64,
    );
    table.step(
        now,
        BlockInput::InsertPart {
            block_id,
            part: part.clone(),
            from_peer,
            session_gen: 1,
            auth,
            peer_states: Vec::new(),
        },
    )
}

/// Admits a block at `height` proposed by `node_id(1)`.
fn admit_block(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    height: u32,
    coding: Coding,
    part_root: [u8; 32],
) -> BlockStep {
    let envelope = make_envelope(block_id, coding, part_root, node_id(1));
    admit_meta(table, now, envelope, height, &[])
}

/// Admits a block at height 1 proposed by `node_id(1)`.
fn admit(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    coding: Coding,
    part_root: [u8; 32],
) -> BlockStep {
    admit_block(table, now, block_id, 1, coding, part_root)
}

/// Records a pull path to `peer` with `rtt_ms` and `rate_in`.
fn observe(table: &mut BlockTable, now: Instant, peer: NodeId, rtt_ms: u64, rate_in: u64) {
    table.step(
        now,
        BlockInput::PathsObservedBatch {
            estimates: vec![(
                peer,
                PathEstimate {
                    min_rtt: Some(Duration::from_millis(rtt_ms)),
                    rate_in: Some(rate_in),
                    rate_out: None,
                    loss_ppm: None,
                },
            )],
        },
    );
}

fn tick(table: &mut BlockTable, at: Instant, peer_states: &[PullPeerState]) -> BlockStep {
    table.step(
        at,
        BlockInput::Tick {
            peer_states: peer_states.to_vec(),
        },
    )
}

fn announce(
    table: &mut BlockTable,
    now: Instant,
    peer: NodeId,
    block_id: block::Hash,
    indices: Vec<u32>,
    peer_states: &[PullPeerState],
) -> BlockStep {
    table.step(
        now,
        BlockInput::PeerAnnounced {
            peer,
            block_id,
            indices,
            peer_states: peer_states.to_vec(),
        },
    )
}

fn release(
    table: &mut BlockTable,
    now: Instant,
    peer: NodeId,
    block_id: block::Hash,
    slots: Vec<u32>,
    reason: ReleaseReason,
    peer_states: &[PullPeerState],
) -> BlockStep {
    table.step(
        now,
        BlockInput::ReleaseClaims {
            peer,
            session_gen: 1,
            block_id,
            stripe: 0,
            slots,
            reason,
            peer_states: peer_states.to_vec(),
        },
    )
}

/// A pullable peer with no bytes ahead and room for 8 more parts.
fn pull_state(peer: NodeId) -> PullPeerState {
    PullPeerState {
        peer,
        session_gen: 1,
        ahead_bytes: 0,
        can_pull: true,
        split: true,
        window_remaining: 8,
    }
}

/// `pull_state(peer)` with room for `window` more parts.
fn pull_window(peer: NodeId, window: u32) -> PullPeerState {
    PullPeerState {
        window_remaining: window,
        ..pull_state(peer)
    }
}

/// Inserts the `k` source parts of one-stripe `encoded` from `node_id(2)`.
/// Returns the verifier and re-encode check work ids they start.
fn assemble(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    encoded: &EncodedBody,
) -> (WorkId, WorkId) {
    let (mut verify, mut check) = (None, None);
    for part in &encoded.parts[..encoded.coding.k as usize] {
        for o in insert(table, now, block_id, part, node_id(2), PartAuth::Want(1)).outputs {
            match o {
                BlockOutput::SubmitVerifier { work_id, .. } => verify = Some(work_id),
                BlockOutput::StartStripeJob {
                    work_id,
                    kind: StripeJob::Check,
                    ..
                } => check = Some(work_id),
                _ => {}
            }
        }
    }
    (
        verify.expect("k source parts assemble the stripe at once"),
        check.expect("an all-systematic stripe queues its re-encode check"),
    )
}

/// Every slot the step grants `to`.
fn granted_slots(step: &BlockStep, to: NodeId) -> Vec<u32> {
    step.outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::GrantPull {
                peer, requested, ..
            } if *peer == to => Some(requested.iter().collect::<Vec<u32>>()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// Steps `MetaReceived` for `envelope` from `node_id(2)`.
fn receive(table: &mut BlockTable, now: Instant, envelope: Box<MetaEnvelope>) -> BlockStep {
    table.step(
        now,
        BlockInput::MetaReceived {
            envelope,
            from_peer: node_id(2),
            session_gen: 1,
        },
    )
}

/// Completes the step's header admission with `result`.
pub(super) fn header_result(
    table: &mut BlockTable,
    now: Instant,
    received: &BlockStep,
    result: HeaderAdmissionResult,
) -> BlockStep {
    table.step(
        now,
        BlockInput::HeaderAdmitted {
            work_id: admit_work(received),
            result,
        },
    )
}

/// Answers the received step's header admission with `parent_hash` missing,
/// then passes the unknown-parent checks, as for an honest child that
/// arrives before its parent. Returns both steps' effects. A refused entry
/// starts no checks.
pub(super) fn missing_parent(
    table: &mut BlockTable,
    now: Instant,
    received: &BlockStep,
    parent_hash: block::Hash,
) -> BlockStep {
    let mut step = header_result(
        table,
        now,
        received,
        HeaderAdmissionResult::MissingParent { parent_hash },
    );
    if step
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::CheckUnknownParent { .. }))
    {
        let checked = unknown_parent_checked(table, now, &step, UnknownParentVerdict::Park);
        step.outputs
            .retain(|o| !matches!(o, BlockOutput::CheckUnknownParent { .. }));
        step.outputs.extend(checked.outputs);
        step.events.extend(checked.events);
    }
    step
}

/// Completes the step's unknown-parent check with `verdict`.
pub(super) fn unknown_parent_checked(
    table: &mut BlockTable,
    now: Instant,
    checking: &BlockStep,
    verdict: UnknownParentVerdict,
) -> BlockStep {
    let work_id = checking
        .outputs
        .iter()
        .find_map(|o| match o {
            BlockOutput::CheckUnknownParent { work_id, .. } => Some(*work_id),
            _ => None,
        })
        .expect("the step checks metadata with an unknown parent");
    table.step(now, BlockInput::UnknownParentChecked { work_id, verdict })
}

/// Records that `peer` flagged `indices` of `block_id` as pushes.
fn flag_push(
    table: &mut BlockTable,
    now: Instant,
    peer: NodeId,
    block_id: block::Hash,
    indices: Vec<u32>,
    relay: bool,
) -> BlockStep {
    table.step(
        now,
        BlockInput::PushFlagged {
            peer,
            session_gen: 1,
            block_id,
            indices,
            relay,
            live: true,
        },
    )
}

/// Completes the step's commitment check as valid, with no live sessions.
pub(super) fn commitment_ok(
    table: &mut BlockTable,
    now: Instant,
    header_step: &BlockStep,
) -> BlockStep {
    table.step(
        now,
        BlockInput::CommitmentChecked {
            work_id: commit_work(header_step),
            ok: true,
            peers: Vec::new(),
            rng_seed: 0,
            tree: None,
        },
    )
}

#[test]
fn scenario_missing_parent_then_parent_arrives_defers_commitment() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let parent = block::Hash([0x01; 32]);
    let child = block::Hash([0x02; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let s1 = receive(
        &mut table,
        now,
        make_envelope(child, coding, [0xAA; 32], node_id(1)),
    );

    // A missing parent parks the metadata and starts no commitment work (bpv1-1, -11).
    let s2 = missing_parent(&mut table, now, &s1, parent);
    assert!(!s2
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })));
    assert_eq!(table.pending_meta_len(), 1);

    // The parent wakes the child, which retries header admission.
    let s3 = table.step(
        now + Duration::from_millis(50),
        BlockInput::ParentAdmitted {
            hash: parent,
            height: 10,
        },
    );
    assert_eq!(table.pending_meta_len(), 0);
    let at = now + Duration::from_millis(60);
    let s4 = header_result(
        &mut table,
        at,
        &s3,
        HeaderAdmissionResult::Admitted {
            height: 11,
            parent_hash: TEST_TIP_HASH,
        },
    );
    let s5 = commitment_ok(&mut table, at, &s4);
    assert!(s5
        .events
        .contains(&BlockEvent::BlockAdmitted { block_id: child }));
    assert_eq!(table.block_phase(&child), Some(BlockPhase::Collecting));
    table.assert_invariants();
}

/// Header sync usually fetches a missing parent `P` together with the waiting
/// child `C`, so the best header jumps from below `P` straight to `C` (#2716).
/// The new best header wakes `C`'s own entry, whose admission then finds the
/// header already known, so the block still arrives through BPv1.
#[test]
fn best_header_jumping_past_the_parent_wakes_the_child() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let parent = block::Hash([0x51; 32]);
    let child = block::Hash([0x52; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    table.step(
        now,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0x50; 32]),
            height: 9,
        },
    );
    let received = receive(
        &mut table,
        now,
        make_envelope(child, coding, [0xAA; 32], node_id(1)),
    );
    missing_parent(&mut table, now, &received, parent);
    assert_eq!(table.pending_meta_len(), 1);

    let at = now + Duration::from_millis(50);
    let woken = table.step(
        at,
        BlockInput::ParentAdmitted {
            hash: child,
            height: 11,
        },
    );
    assert_eq!(table.pending_meta_len(), 0);
    let admitted = header_result(
        &mut table,
        at,
        &woken,
        HeaderAdmissionResult::Admitted {
            height: 11,
            parent_hash: parent,
        },
    );
    let committed = commitment_ok(&mut table, at, &admitted);
    assert!(committed
        .events
        .contains(&BlockEvent::BlockAdmitted { block_id: child }));
    table.assert_invariants();
}

/// The best header can move past the parent while the child's admission or
/// unknown-parent checks run, before the child parks. That move woke nothing,
/// so the child retries admission instead of parking until it ages out.
#[test]
fn best_header_moving_during_the_checks_retries_admission() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let parent = block::Hash([0x55; 32]);
    let child = block::Hash([0x56; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    table.step(
        now,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0x54; 32]),
            height: 9,
        },
    );
    let received = receive(
        &mut table,
        now,
        make_envelope(child, coding, [0xAA; 32], node_id(1)),
    );
    let checking = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::MissingParent {
            parent_hash: parent,
        },
    );
    let moved = table.step(
        now,
        BlockInput::ParentAdmitted {
            hash: child,
            height: 11,
        },
    );
    // The move raises `top` and wakes nothing.
    assert!(
        moved
            .outputs
            .iter()
            .all(|output| matches!(output, BlockOutput::PublishTopRaised { .. })),
        "nothing is pending yet"
    );

    let retried = unknown_parent_checked(&mut table, now, &checking, UnknownParentVerdict::Park);
    assert_eq!(table.pending_meta_len(), 0);
    let admitted = header_result(
        &mut table,
        now,
        &retried,
        HeaderAdmissionResult::Admitted {
            height: 11,
            parent_hash: parent,
        },
    );
    let committed = commitment_ok(&mut table, now, &admitted);
    assert!(committed
        .events
        .contains(&BlockEvent::BlockAdmitted { block_id: child }));
    table.assert_invariants();
}

/// An entry that a wake retries and that parks again keeps its first
/// deadline, so retries never extend its life, and it skips the checks it
/// already passed.
#[test]
fn retried_pending_entry_ages_out_at_its_first_deadline() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let parent = block::Hash([0x61; 32]);
    let child = block::Hash([0x62; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let received = receive(
        &mut table,
        now,
        make_envelope(child, coding, [0xAA; 32], node_id(1)),
    );
    missing_parent(&mut table, now, &received, parent);

    // The parent wakes the child, but headerchain still lacks an ancestor.
    let retried_at = now + Duration::from_secs(10);
    let woken = table.step(
        retried_at,
        BlockInput::ParentAdmitted {
            hash: parent,
            height: 10,
        },
    );
    let reparked = header_result(
        &mut table,
        retried_at,
        &woken,
        HeaderAdmissionResult::MissingParent {
            parent_hash: block::Hash([0x60; 32]),
        },
    );
    assert!(!reparked
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::CheckUnknownParent { .. })));
    assert_eq!(table.pending_meta_len(), 1);
    assert_eq!(table.next_deadline(), Some(now + PENDING_META_AGE));

    let before = tick(
        &mut table,
        now + PENDING_META_AGE - Duration::from_millis(1),
        &[],
    );
    assert!(!before
        .events
        .contains(&BlockEvent::MetaPendingAged { block_id: child }));
    let aged = tick(&mut table, now + PENDING_META_AGE, &[]);
    assert!(aged
        .events
        .contains(&BlockEvent::MetaPendingAged { block_id: child }));
    assert_eq!(table.pending_meta_len(), 0);
    table.assert_invariants();
}

/// Sends `block_id`'s metadata from `peer` and answers its header admission
/// with a missing parent.
fn park_unknown_parent(
    table: &mut BlockTable,
    now: Instant,
    peer: NodeId,
    block_id: block::Hash,
) -> BlockStep {
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let received = table.step(
        now,
        BlockInput::MetaReceived {
            envelope: make_envelope(block_id, coding, [0xAA; 32], peer),
            from_peer: peer,
            session_gen: 1,
        },
    );
    let parked = missing_parent(table, now, &received, block::Hash([0xEE; 32]));
    table.assert_invariants();
    parked
}

/// Unknown-parent checks run under the pending budget, so a peer whose fakes
/// keep their checks running holds at most its pending share and never fills
/// the admission budget that viable metadata needs (bpv1-75).
#[test]
fn bpv1_75_running_unknown_parent_checks_never_refuse_viable_metadata() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let flooder = node_id(100);
    let mut checks = 0;
    for i in 0..=u8::try_from(MAX_ADMITTING_META_COUNT).unwrap() {
        let fake = block::Hash([
            0xF2, i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0,
        ]);
        let received = table.step(
            now,
            BlockInput::MetaReceived {
                envelope: make_envelope(fake, coding, [0xAA; 32], flooder),
                from_peer: flooder,
                session_gen: 1,
            },
        );
        // The checks never finish.
        let checking = header_result(
            &mut table,
            now,
            &received,
            HeaderAdmissionResult::MissingParent {
                parent_hash: block::Hash([0xEE; 32]),
            },
        );
        checks += checking
            .outputs
            .iter()
            .filter(|o| matches!(o, BlockOutput::CheckUnknownParent { .. }))
            .count();
    }
    assert_eq!(checks, MAX_PENDING_META_PER_PEER);
    assert_eq!(table.admitting_meta_len(), 0);

    let honest = node_id(7);
    let viable = block::Hash([0x79; 32]);
    let received = table.step(
        now,
        BlockInput::MetaReceived {
            envelope: make_envelope(viable, coding, [0xAA; 32], honest),
            from_peer: honest,
            session_gen: 1,
        },
    );
    let admitted = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::Admitted {
            height: 11,
            parent_hash: TEST_TIP_HASH,
        },
    );
    let committed = commitment_ok(&mut table, now, &admitted);
    assert!(committed
        .events
        .contains(&BlockEvent::BlockAdmitted { block_id: viable }));
    table.assert_invariants();
}

/// Steps `MetaReceived` for `envelope` from `peer`, then answers its header
/// admission with an unknown parent. The step starts the unknown-parent
/// checks of a held entry.
fn park_checking(
    table: &mut BlockTable,
    now: Instant,
    envelope: Box<MetaEnvelope>,
    peer: NodeId,
) -> BlockStep {
    let received = table.step(
        now,
        BlockInput::MetaReceived {
            envelope,
            from_peer: peer,
            session_gen: 1,
        },
    );
    header_result(
        table,
        now,
        &received,
        HeaderAdmissionResult::MissingParent {
            parent_hash: block::Hash([0xEE; 32]),
        },
    )
}

/// Unknown-parent checks hold a copy of the envelope until their verdict.
/// The entry's charge covers that copy while the entry lives. An entry that
/// ages out during its checks leaves its envelope's bytes charged until the
/// verdict.
#[test]
fn a_pending_entry_aged_out_during_its_checks_stays_charged_until_their_verdict() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let block_id = block::Hash([0xF3; 32]);
    let envelope = make_envelope(block_id, coding, [0xAA; 32], node_id(2));
    // Widening usize to u64 is lossless on supported targets.
    let bytes = envelope.estimated_bytes() as u64;
    let checking = park_checking(&mut table, now, envelope, node_id(2));
    assert_eq!(table.retained_bytes(), bytes);
    table.assert_invariants();

    let later = now + PENDING_META_AGE;
    let aged = tick(&mut table, later, &[]);
    assert!(aged
        .events
        .contains(&BlockEvent::MetaPendingAged { block_id }));
    assert_eq!(table.pending_meta_len(), 0);
    assert_eq!(table.retained_bytes(), bytes, "the running checks' copy");
    table.assert_invariants();

    unknown_parent_checked(&mut table, later, &checking, UnknownParentVerdict::Park);
    assert_eq!(table.retained_bytes(), 0);
    table.assert_invariants();
}

/// An entry evicted during its unknown-parent checks frees its count at
/// once, and its envelope's bytes at the checks' verdict.
#[test]
fn a_pending_entry_evicted_during_its_checks_stays_charged_until_their_verdict() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let envelope = |peer: u8, index: u8| {
        let mut id = [0xF4; 32];
        (id[0], id[1]) = (peer, index);
        make_envelope(block::Hash(id), coding, [0xAA; 32], node_id(1))
    };
    // Widening usize to u64 is lossless on supported targets.
    let bytes = envelope(0, 0).estimated_bytes() as u64;
    // Sixteen peers fill the pending count, and every entry's checks run.
    let peers = MAX_PENDING_META_COUNT / MAX_PENDING_META_PER_PEER;
    let mut checking = HashMap::new();
    for peer in 0..peers {
        // Narrowing is lossless: the pending count bounds both indices.
        let (peer, max) = (peer as u8 + 10, MAX_PENDING_META_PER_PEER as u8);
        for index in 0..max {
            let step = park_checking(&mut table, now, envelope(peer, index), node_id(peer));
            checking.insert(envelope(peer, index).block_id, step);
        }
    }
    let full = table.retained_bytes();
    assert_eq!(full, MAX_PENDING_META_COUNT as u64 * bytes);

    let newcomer = park_checking(&mut table, now, envelope(0xF0, 0), node_id(0xF0));
    let evicted = newcomer
        .events
        .iter()
        .find_map(|e| match e {
            BlockEvent::MetaPendingDropped { block_id } => Some(*block_id),
            _ => None,
        })
        .expect("the heaviest peer loses its oldest entry");
    assert_eq!(table.pending_meta_len(), MAX_PENDING_META_COUNT);
    assert_eq!(
        table.retained_bytes(),
        full + bytes,
        "the evicted checks' copy"
    );
    table.assert_invariants();

    unknown_parent_checked(
        &mut table,
        now,
        &checking[&evicted],
        UnknownParentVerdict::Park,
    );
    assert_eq!(table.retained_bytes(), full);
    table.assert_invariants();
}

/// decision-23: the pending budget holds four maximum envelopes while their
/// unknown-parent checks run.
#[test]
fn four_maximum_envelopes_fit_the_pending_budget_while_their_checks_run() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    let coding = Profile::W2.derive_coding(64, 2).unwrap();
    for peer in 2..6 {
        let mut envelope = make_envelope(block::Hash([peer; 32]), coding, [0xAA; 32], node_id(1));
        // The largest header, paths, and the coinbase that fills the rest of
        // a maximum block: the count prefix is one byte.
        envelope.header_bytes.resize(W2_MAX_HEADER_BYTES, 0);
        let body = usize::try_from(coding.body_bytes).unwrap();
        let coinbase = W2_MAX_COINBASE_BYTES - W2_MAX_HEADER_BYTES - 1 - body;
        envelope.binding.coinbase = vec![0x01; coinbase];
        envelope.binding.txid_siblings = vec![[0; 32]; W2_MAX_COMMITMENT_PATH_DEPTH];
        envelope.binding.auth_siblings = vec![[0; 32]; W2_MAX_COMMITMENT_PATH_DEPTH];
        // Charge the largest extension while the parent check holds the envelope.
        envelope.compact = Some(super::compact::Compact(
            vec![0; super::compact::MAX_BYTES].into(),
        ));
        assert!(envelope.estimated_bytes() > MetaEnvelope::MAX_ESTIMATED_BYTES - 8 * 1024);
        let parked = park_checking(&mut table, now, envelope, node_id(peer));
        assert!(parked
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::CheckUnknownParent { .. })));
        assert!(parked
            .events
            .iter()
            .all(|e| !matches!(e, BlockEvent::MetaPendingDropped { .. })));
    }
    assert_eq!(table.pending_meta_len(), 4);
    table.assert_invariants();
}

/// A local solve ends a peer copy's admission while its commitment check
/// runs. The check holds a copy of the envelope, so the admitting budget
/// keeps the envelope's bytes charged until the check's verdict.
#[test]
fn a_local_solve_during_a_commitment_check_keeps_its_envelope_charged() {
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let block_id = block::Hash([44; 32]);
    let envelope = || make_envelope(block_id, encoded.coding, encoded.part_root, node_id(1));
    // Widening usize to u64 is lossless on supported targets.
    let bytes = envelope().estimated_bytes() as u64;
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let received = receive(&mut table, now, envelope());
    let checking = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::Admitted {
            height: 1,
            parent_hash: TEST_TIP_HASH,
        },
    );
    table.step(
        now,
        BlockInput::BlockAdmittedLocal {
            height: 1,
            envelope: envelope(),
            parts: encoded.parts.clone(),
        },
    );
    let solved = table.retained_bytes();
    table.assert_invariants();

    commitment_ok(&mut table, now, &checking);
    assert_eq!(table.retained_bytes(), solved - bytes);
    table.assert_invariants();
}

/// A made-up header with an unknown parent costs its sender only bytes, so
/// waiting metadata is bounded per peer and per node (bpv1-11), and it never
/// costs viable metadata its place (bpv1-75). Here sixteen peers fill the
/// node-wide pending budget with unknown parents, and a new peer still gets
/// both a viable block admitted and its own missing-parent entry parked.
#[test]
fn bpv1_75_headers_with_unknown_parents_never_refuse_viable_metadata() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let fake = |peer: u8, i: u8| {
        block::Hash([
            peer, i, 0xF1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0,
        ])
    };

    // One peer keeps at most its share waiting; the rest are refused neutrally.
    let flooder = node_id(100);
    for i in 0..10 {
        let step = park_unknown_parent(&mut table, now, flooder, fake(100, i));
        let refused = !rejected_sessions(&step, fake(100, i)).is_empty();
        assert_eq!(refused, usize::from(i) >= MAX_PENDING_META_PER_PEER);
        assert!(!step
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::ClosePeer { .. })));
    }
    assert_eq!(table.pending_meta_len(), MAX_PENDING_META_PER_PEER);

    // More flooders fill the node-wide pending budget.
    let flooders = (MAX_PENDING_META_COUNT / MAX_PENDING_META_PER_PEER) as u8;
    for peer in 101..100 + flooders {
        for i in 0..MAX_PENDING_META_PER_PEER as u8 {
            park_unknown_parent(&mut table, now, node_id(peer), fake(peer, i));
        }
    }
    assert_eq!(table.pending_meta_len(), MAX_PENDING_META_COUNT);

    // An honest peer's viable metadata is admitted despite the full budget.
    let honest = node_id(7);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let viable = block::Hash([0x77; 32]);
    let received = table.step(
        now,
        BlockInput::MetaReceived {
            envelope: make_envelope(viable, coding, [0xAA; 32], honest),
            from_peer: honest,
            session_gen: 1,
        },
    );
    let admitted = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::Admitted {
            height: 11,
            parent_hash: TEST_TIP_HASH,
        },
    );
    let committed = commitment_ok(&mut table, now, &admitted);
    assert!(committed
        .events
        .contains(&BlockEvent::BlockAdmitted { block_id: viable }));

    // Its own missing-parent entry takes the place of a flooder's oldest.
    let honest_wait = block::Hash([0x78; 32]);
    let parked = park_unknown_parent(&mut table, now, honest, honest_wait);
    assert!(rejected_sessions(&parked, honest_wait).is_empty());
    assert_eq!(table.pending_meta_len(), MAX_PENDING_META_COUNT);
    let evicted: Vec<_> = parked
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::MetaRejected { peer, .. } => Some(*peer),
            _ => None,
        })
        .collect();
    assert_eq!(evicted.len(), 1);
    assert_ne!(evicted[0], honest);
    table.assert_invariants();
}

/// Returns the sessions the step closed with `row`.
pub(super) fn closed_sessions(step: &BlockStep, row: Bpv1CloseRow) -> Vec<(NodeId, u64)> {
    let mut closed: Vec<(NodeId, u64)> = step
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::ClosePeer {
                peer,
                session_gen,
                row: r,
            } if *r == row => Some((*peer, *session_gen)),
            _ => None,
        })
        .collect();
    closed.sort();
    closed
}

/// A header that headerchain rejects as the sender's fault closes every
/// session that sent it, also after it waited for its parent: the block id
/// hashes the header bytes, so each sent the same invalid header.
#[test]
fn invalid_header_closes_every_session_that_sent_it() {
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let first = (node_id(2), 1);
    let second = (node_id(3), 7);
    let mut both = vec![first, second];
    both.sort();
    let send_twice = |table: &mut BlockTable, block_id| {
        let s = receive(
            table,
            now,
            make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
        );
        table.step(
            now,
            BlockInput::MetaReceived {
                envelope: make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
                from_peer: second.0,
                session_gen: second.1,
            },
        );
        s
    };

    // Known parent: admission refuses the header at once.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let direct = block::Hash([0x31; 32]);
    let s = send_twice(&mut table, direct);
    let refused = header_result(&mut table, now, &s, HeaderAdmissionResult::PeerInvalid);
    assert_eq!(
        closed_sessions(&refused, Bpv1CloseRow::Row3InvalidHeader),
        both
    );
    table.assert_invariants();

    // Unknown parent: the header waits, its parent arrives, and admission
    // then refuses it.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let parent = block::Hash([0x30; 32]);
    let parked = block::Hash([0x32; 32]);
    let s = send_twice(&mut table, parked);
    missing_parent(&mut table, now, &s, parent);
    let woken = table.step(
        now,
        BlockInput::ParentAdmitted {
            hash: parent,
            height: 10,
        },
    );
    let refused = header_result(&mut table, now, &woken, HeaderAdmissionResult::PeerInvalid);
    assert_eq!(
        closed_sessions(&refused, Bpv1CloseRow::Row3InvalidHeader),
        both
    );
    assert_eq!(table.pending_meta_len(), 0);
    table.assert_invariants();
}

/// Metadata whose parent header is unknown parks only after its checks pass
/// (#2715). An out-of-range height or a target above the bound drops it
/// without fault. A failed proof of work closes every session that sent the
/// header, and a failed binding closes every session that sent that same
/// binding (bpv1-61).
#[test]
fn unknown_parent_verdicts_park_drop_or_close() {
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let first = (node_id(2), 1);
    let second = (node_id(3), 7);
    let mut both = vec![first, second];
    both.sort();
    let check = |verdict, block_id| {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        let received = receive(
            &mut table,
            now,
            make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
        );
        table.step(
            now,
            BlockInput::MetaReceived {
                envelope: make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
                from_peer: second.0,
                session_gen: second.1,
            },
        );
        let checking = header_result(
            &mut table,
            now,
            &received,
            HeaderAdmissionResult::MissingParent {
                parent_hash: block::Hash([0x40; 32]),
            },
        );
        // The checks run under the pending budget, not the admission budget.
        assert_eq!(table.pending_meta_len(), 1);
        assert_eq!(table.admitting_meta_len(), 0);
        let checked = unknown_parent_checked(&mut table, now, &checking, verdict);
        table.assert_invariants();
        (table, checked)
    };

    let parked_id = block::Hash([0x41; 32]);
    let (table, parked) = check(UnknownParentVerdict::Park, parked_id);
    assert_eq!(table.pending_meta_len(), 1);
    assert!(parked.outputs.is_empty());

    let dropped_id = block::Hash([0x42; 32]);
    let (table, dropped) = check(UnknownParentVerdict::Drop, dropped_id);
    assert_eq!(table.pending_meta_len(), 0);
    assert_eq!(table.admitting_meta_len(), 0);
    assert_eq!(rejected_sessions(&dropped, dropped_id), both);
    assert!(!dropped
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::ClosePeer { .. })));

    let fake_header = block::Hash([0x43; 32]);
    let (table, closed) = check(
        UnknownParentVerdict::Invalid(Bpv1CloseRow::Row3InvalidHeader),
        fake_header,
    );
    assert_eq!(table.pending_meta_len(), 0);
    assert_eq!(
        closed_sessions(&closed, Bpv1CloseRow::Row3InvalidHeader),
        both
    );

    let bad_binding = block::Hash([0x44; 32]);
    let (table, closed) = check(
        UnknownParentVerdict::Invalid(Bpv1CloseRow::Row4BadMetaOrCommitment),
        bad_binding,
    );
    assert_eq!(table.pending_meta_len(), 0);
    assert_eq!(
        closed_sessions(&closed, Bpv1CloseRow::Row4BadMetaOrCommitment),
        both
    );
    assert!(rejected_sessions(&closed, bad_binding).is_empty());
}

/// Returns the sessions the step rejected `block_id`'s metadata for.
pub(super) fn rejected_sessions(step: &BlockStep, block_id: block::Hash) -> Vec<(NodeId, u64)> {
    let mut rejected: Vec<(NodeId, u64)> = step
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::MetaRejected {
                block_id: id,
                peer,
                session_gen,
            } if *id == block_id => Some((*peer, *session_gen)),
            _ => None,
        })
        .collect();
    rejected.sort();
    rejected
}

/// A `HeaderMeta` that a second session sends while the first copy waits
/// leaves that session a received marker. Every end that does not admit the
/// block rejects it for both sessions, so neither marker outlives the entry.
#[test]
fn duplicate_metadata_is_rejected_for_every_session_that_sent_it() {
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let first = (node_id(2), 1);
    let second = (node_id(3), 7);
    let mut both = vec![first, second];
    both.sort();
    let send_twice = |table: &mut BlockTable, block_id| {
        let s = receive(
            table,
            now,
            make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
        );
        let duplicate = table.step(
            now,
            BlockInput::MetaReceived {
                envelope: make_envelope(block_id, coding, [0xAA; 32], node_id(1)),
                from_peer: second.0,
                session_gen: second.1,
            },
        );
        assert!(duplicate.outputs.is_empty());
        s
    };

    // Missing parent: the pending entry ages out.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let pending = block::Hash([0x21; 32]);
    let s = send_twice(&mut table, pending);
    missing_parent(&mut table, now, &s, block::Hash([0x20; 32]));
    let aged = tick(&mut table, now + PENDING_META_AGE, &[]);
    assert_eq!(rejected_sessions(&aged, pending), both);

    // Below the window: header admission ends the entry at once.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        now,
        BlockInput::TipHeight {
            height: 100,
            hash: TEST_TIP_HASH,
        },
    );
    let old = block::Hash([0x22; 32]);
    let s = send_twice(&mut table, old);
    let refused = header_result(
        &mut table,
        now,
        &s,
        HeaderAdmissionResult::Admitted {
            height: 50,
            parent_hash: TEST_TIP_HASH,
        },
    );
    assert_eq!(rejected_sessions(&refused, old), both);
    table.assert_invariants();
}

/// bpv1-21: `top` rises with the verified tip and the best header, and the
/// table tells every session how far, which paces each session's
/// dropped-metadata allowance. A move that leaves `top` where it is says
/// nothing.
#[test]
fn a_rising_top_publishes_its_heights() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let raised = |step: &BlockStep| -> Vec<u32> {
        step.outputs
            .iter()
            .filter_map(|output| match output {
                BlockOutput::PublishTopRaised { heights } => Some(*heights),
                _ => None,
            })
            .collect()
    };
    let tip = BlockInput::TipHeight {
        height: 100,
        hash: TEST_TIP_HASH,
    };
    assert_eq!(raised(&table.step(now, tip)), [100]);
    let best = block::Hash([0x24; 32]);
    let header = BlockInput::ParentAdmitted {
        hash: best,
        height: 103,
    };
    assert_eq!(raised(&table.step(now, header.clone())), [3]);
    // A verified tip below `top`, and the same best header again, move nothing.
    let behind = BlockInput::TipHeight {
        height: 101,
        hash: block::Hash([0x25; 32]),
    };
    assert!(raised(&table.step(now, behind)).is_empty());
    assert!(raised(&table.step(now, header)).is_empty());
    table.assert_invariants();
}

/// decision-10, bpv1-41: `k` source parts assemble the block at once and
/// queue a re-encode check. A failed check falls back and retires the
/// encoding, so its parts stop circulating and no pull is planned.
#[test]
fn scenario_all_systematic_fast_path_and_reencode_failure_triggers_immediate_fallback() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0x33; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x42; 64], 2).unwrap();
    assert_eq!(encoded.coding.stripes, 1);
    admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
    let (_, check) = assemble(&mut table, now, block_id, &encoded);
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Verifying));

    let fail = table.step(
        now,
        BlockInput::StripeJobDone {
            work_id: check,
            block_id,
            stripe: 0,
            result: Err(()),
        },
    );
    assert!(fail.events.contains(&BlockEvent::FallbackStarted {
        block_id,
        reason: FallbackReason::ReencodeFailed,
    }));
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
    let p = node_id(2);
    let parity = vec![encoded.coding.k];
    let plan = announce(&mut table, now, p, block_id, parity, &[pull_state(p)]);
    assert!(plan.outputs.is_empty());
    table.assert_invariants();
}

/// bpv1-43, bpv1-45: a root mismatch falls back and a consensus-invalid
/// block retires. Both retire the encoding, release the body claim, and
/// close no relay.
#[test]
fn scenario_root_mismatch_falls_back_and_invalid_retires_without_faulting_relays() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x55; 64], 2).unwrap();
    let block_id = block::Hash([0x41; 32]);
    let invalid = VerifierVerdict::Invalid;
    for (verdict, event, claim) in [
        (
            VerifierVerdict::RootMismatch,
            BlockEvent::FallbackStarted {
                block_id,
                reason: FallbackReason::RootMismatch,
            },
            ClaimRelease::Fallback,
        ),
        (
            invalid,
            BlockEvent::Retired { block_id },
            ClaimRelease::Retired,
        ),
    ] {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
        let (work_id, _) = assemble(&mut table, now, block_id, &encoded);
        let s = table.step(
            now,
            BlockInput::VerifierVerdict {
                work_id,
                block_id,
                verdict,
            },
        );
        assert!(s.events.contains(&event), "{event:?}");
        assert!(s.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::ReleaseBodyClaim { block_id: b, reason } if *b == block_id && *reason == claim
        )));
        assert!(!s
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::ClosePeer { .. })));
        assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
        table.assert_invariants();
    }
}

#[test]
fn scenario_equal_height_forks_and_stale_headerchain_completion() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let fork_a = block::Hash([0x5A; 32]);
    let fork_b = block::Hash([0x5B; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();

    admit(&mut table, now, fork_a, coding, [1; 32]);
    admit(&mut table, now, fork_b, coding, [2; 32]);
    assert_eq!(table.block_phase(&fork_a), Some(BlockPhase::Collecting));
    assert_eq!(table.block_phase(&fork_b), Some(BlockPhase::Collecting));

    // Obsolete / stale headerchain completion is a pure no-op (bpv1-63).
    let stale = table.step(
        now,
        BlockInput::HeaderAdmitted {
            work_id: WorkId(999_999),
            result: HeaderAdmissionResult::PeerInvalid,
        },
    );
    assert!(stale.outputs.is_empty());
    assert!(stale.events.is_empty());
    table.assert_invariants();
}

/// Root cause of the multi-stripe `Want` overcommit: every stripe that one
/// input planned read the same snapshot, so each stripe spent the peer's
/// whole window again: two stripes took 4 parts each from a 4-part window.
/// The planner now counts the table's own claims, so the stripes share one
/// window.
#[test]
fn one_announce_plans_every_stripe_against_one_window() {
    let now = Instant::now();
    let block_id = block::Hash([0x61; 32]);
    let coding = Profile::TINY.derive_coding(200, 2).unwrap();
    assert_eq!((coding.stripes, coding.k), (2, 4));
    let part = u64::from(coding.part_bytes);
    let peer = node_id(10);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, now, block_id, coding, [0x66; 32]);
    // 2 x BDP holds 16 parts, so only the window limits the plan.
    observe(&mut table, now, peer, 100, 80 * part);
    let all = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .collect();
    let s = announce(
        &mut table,
        now,
        peer,
        block_id,
        all,
        &[pull_window(peer, 4)],
    );
    assert_eq!(granted_slots(&s, peer).len(), 4);
    table.assert_invariants();
}

/// A stripe with `k` parts held or pending plans nothing on later
/// announcements: the table skips its room and plan, and the stripe stops
/// waiting for the room of a peer it waited on before.
#[test]
fn announcements_for_a_fully_pending_stripe_grant_nothing() {
    let now = Instant::now();
    let block_id = block::Hash([0x63; 32]);
    let coding = Profile::TINY.derive_coding(200, 2).unwrap();
    let (full, free) = (node_id(10), node_id(11));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, now, block_id, coding, [0x67; 32]);
    for peer in [full, free] {
        observe(
            &mut table,
            now,
            peer,
            100,
            80 * u64::from(coding.part_bytes),
        );
    }
    let all: Vec<u32> = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .collect();
    // `full` has no room, so every stripe waits for it.
    let s = announce(
        &mut table,
        now,
        full,
        block_id,
        all.clone(),
        &[pull_window(full, 0)],
    );
    assert!(granted_slots(&s, full).is_empty());
    let states = [pull_window(full, 0), pull_window(free, 16)];
    let s = announce(&mut table, now, free, block_id, all.clone(), &states);
    // `free` takes every part each stripe lacks; the padding needs none.
    assert!(!granted_slots(&s, free).is_empty());
    // Room on `full` now plans nothing: every slot is pending from `free`.
    let states = [pull_window(full, 16), pull_window(free, 0)];
    let s = announce(&mut table, now, full, block_id, all, &states);
    assert!(granted_slots(&s, full).is_empty());
    assert!(granted_slots(&s, free).is_empty());
    table.assert_invariants();
}

/// Root cause of the stale-snapshot `Want` overcommit: a session counts a
/// grant only once it takes the `GrantPull`, so a second input planned
/// against a snapshot with nothing ahead and spent the 2 x BDP cap again.
/// The planner now counts the grants the table already made.
#[test]
fn a_stale_snapshot_still_counts_the_tables_earlier_grants() {
    let now = Instant::now();
    let block_id = block::Hash([0x62; 32]);
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    assert_eq!((coding.stripes, coding.k), (1, 64));
    let part = u64::from(coding.part_bytes);
    let peer = node_id(10);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    admit(&mut table, now, block_id, coding, [0x66; 32]);
    // 2 x BDP holds 16 parts.
    observe(&mut table, now, peer, 100, 80 * part);
    let stale = [pull_window(peer, 32)];
    let first = announce(&mut table, now, peer, block_id, (0..10).collect(), &stale);
    assert_eq!(granted_slots(&first, peer).len(), 10);
    let second = announce(&mut table, now, peer, block_id, (10..40).collect(), &stale);
    assert_eq!(
        granted_slots(&second, peer).len(),
        6,
        "the second plan fills only the rest of the cap"
    );
    table.assert_invariants();
}

/// A session's later push batch arrives behind the parts it already owes,
/// so it turns late after them. Its late time once ignored them, so a
/// holder's second batch turned late while its first still crossed the link.
#[test]
fn a_later_push_batch_turns_late_behind_the_parts_ahead_of_it() {
    let coding = Profile::TINY.derive_coding(2_048, 2).unwrap();
    assert_eq!(coding.part_bytes, 32);
    let block_id = block::Hash([0xAB; 32]);
    let p = node_id(2);
    let t0 = Instant::now();
    let target = coding.wire_index(1, 0).unwrap();
    // Whether the push of `target` turns late 200 ms after its flag, behind
    // flagged pushes of stripe 0's `ahead` slots.
    let late_at_200ms = |ahead: u32| {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        admit(&mut table, t0, block_id, coding, [0xAB; 32]);
        // 10 ms and 1 KB/s: one 32-byte part arrives in 42 ms. A holder push
        // turns late at the later of 84 ms and the 170 ms holder deadline.
        // Slow peers keep the stall interval, and so repair, far off.
        for (peer, rtt, rate) in [
            (p, 10, 1_000),
            (node_id(23), 500, 1_000),
            (node_id(24), 500, 1_000),
        ] {
            observe(&mut table, t0, peer, rtt, rate);
        }
        let flag = |table: &mut BlockTable, indices: Vec<u32>| {
            table.step(
                t0,
                BlockInput::PushFlagged {
                    peer: p,
                    session_gen: 1,
                    block_id,
                    indices,
                    relay: false,
                    live: true,
                },
            );
        };
        if ahead > 0 {
            flag(
                &mut table,
                (0..ahead)
                    .map(|slot| coding.wire_index(0, slot).unwrap())
                    .collect(),
            );
        }
        flag(&mut table, vec![target]);
        table.assert_invariants();
        let s = tick(&mut table, t0 + Duration::from_millis(200), &[]);
        assert!(!s
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { .. })));
        s.events.iter().any(
            |e| matches!(e, BlockEvent::PullLate { peer, stripe: 1, slot: 0, .. } if *peer == p),
        )
    };
    assert!(late_at_200ms(0), "a lone part turns late at 170 ms");
    assert!(
        !late_at_200ms(4),
        "four parts ahead delay the batch past 200 ms"
    );
}

/// Every slot of `block_id` that the step grants `to`.
fn granted_on(step: &BlockStep, to: NodeId, block: block::Hash) -> Vec<u32> {
    step.outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::GrantPull {
                peer,
                block_id,
                requested,
                ..
            } if *peer == to && *block_id == block => Some(requested.iter().collect::<Vec<u32>>()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// F-993: blocks share a peer's pull room, so block B waits while block A
/// holds the room. A part of A from that peer frees room, and the table
/// plans B with it, not only A's stripe.
#[test]
fn room_freed_on_one_block_plans_another_that_waits_for_it() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x55; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let (a, b) = (block::Hash([0x71; 32]), block::Hash([0x72; 32]));
    let p = node_id(10);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        now,
        BlockInput::TipHeight {
            height: 99,
            hash: TEST_TIP_HASH,
        },
    );
    admit_block(&mut table, now, a, 100, coding, encoded.part_root);
    admit_block(&mut table, now, b, 101, coding, [0x72; 32]);
    // 2 x BDP holds 16 parts, so only the window limits the plans.
    observe(&mut table, now, p, 100, 80 * u64::from(coding.part_bytes));
    let sources: Vec<u32> = (0..coding.k).filter(|&i| !coding.is_padding(i)).collect();
    let need = sources.len() as u32;
    assert!(need >= 2);
    let s = announce(
        &mut table,
        now,
        p,
        a,
        sources.clone(),
        &[pull_window(p, need)],
    );
    assert_eq!(granted_on(&s, p, a), sources);
    // The session took A's grants, so its window is full and B waits.
    let s = announce(&mut table, now, p, b, sources.clone(), &[pull_window(p, 0)]);
    assert!(granted_on(&s, p, b).is_empty());
    // A's first part frees one part of room, and B takes it.
    let part = &encoded.parts[sources[0] as usize];
    let _ = table.charge_part(now, &a, part.index(), p, 1, part.payload().len() as u64);
    let s = table.step(
        now,
        BlockInput::InsertPart {
            block_id: a,
            part: part.clone(),
            from_peer: p,
            session_gen: 1,
            auth: PartAuth::Want(1),
            peer_states: vec![pull_window(p, 1)],
        },
    );
    assert!(
        granted_on(&s, p, a).is_empty(),
        "A has all it needs pending"
    );
    assert_eq!(granted_on(&s, p, b).len(), 1, "B takes the freed room");
    table.assert_invariants();
}

/// F-992: one tick both releases a late push and starts a repair round on
/// the same stripe. The tick clears the round's claims before it plans, so
/// it never erases a grant it just made, and it grants each slot once.
#[test]
fn a_tick_with_a_late_push_and_a_repair_grants_each_slot_once() {
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0x73; 32]);
    let (p, q) = (node_id(10), node_id(11));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, t0, block_id, coding, [0x73; 32]);
    for peer in [p, q] {
        observe(&mut table, t0, peer, 10, 10_000_000);
    }
    let sources: Vec<u32> = (0..coding.k).filter(|&i| !coding.is_padding(i)).collect();
    // `p` flags every source slot, so `q`'s announcement plans nothing.
    flag_push(&mut table, t0, p, block_id, sources.clone(), false);
    let s = announce(
        &mut table,
        t0,
        q,
        block_id,
        (0..coding.n).collect(),
        &[pull_state(q)],
    );
    assert!(s.outputs.is_empty());
    // By 5 s the pushes are late and the stripe has stalled.
    let s = tick(&mut table, t0 + Duration::from_secs(5), &[pull_state(q)]);
    assert!(s
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::RepairRound { round: 1, .. })));
    let mut granted = granted_slots(&s, q);
    let total = granted.len();
    granted.sort_unstable();
    granted.dedup();
    assert_eq!(granted.len(), total, "a slot is granted twice in one tick");
    assert_eq!(granted, sources);
    table.assert_invariants();
}

/// F-995: a block in fallback owes nothing, so the pushes a peer flagged for
/// it never hold that peer's pull room on another block.
#[test]
fn a_fallback_blocks_pushes_hold_no_pull_room() {
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let (a, b) = (block::Hash([0x74; 32]), block::Hash([0x75; 32]));
    let p = node_id(10);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 99,
            hash: TEST_TIP_HASH,
        },
    );
    admit_block(&mut table, t0, a, 100, coding, [0x74; 32]);
    // 10 ms and 1 KB/s: the pull cap is the 2-part floor, and a flagged
    // push turns late long after the 1 ms before A's deadline.
    observe(&mut table, t0, p, 10, 1_000);
    let sources: Vec<u32> = (0..coding.k).filter(|&i| !coding.is_padding(i)).collect();
    assert!(sources.len() >= 2);
    let deadline = t0 + RECONSTRUCTION_DEADLINE;
    let t1 = deadline - Duration::from_millis(1);
    flag_push(&mut table, t1, p, a, sources.clone(), false);
    admit_block(&mut table, t1, b, 101, coding, [0x75; 32]);
    tick(&mut table, deadline, &[]);
    assert_eq!(table.block_phase(&a), Some(BlockPhase::Fallback));
    assert_eq!(table.block_phase(&b), Some(BlockPhase::Collecting));
    let s = announce(&mut table, deadline, p, b, sources, &[pull_state(p)]);
    assert_eq!(
        granted_on(&s, p, b).len(),
        2,
        "A's pushes no longer count ahead of B's pulls"
    );
    table.assert_invariants();
}

/// decision-21: an announcer's pull cap is twice its bandwidth-delay product,
/// with a 2-part floor. With no estimate at all a peer routes on the
/// unmeasured median: 0 RTT, so the floor. A later announcer then takes the
/// parts a capped one left.
#[test]
fn pull_cap_is_two_bdp_with_a_two_part_floor() {
    let now = Instant::now();
    let block_id = block::Hash([0x60; 32]);
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    assert_eq!((coding.stripes, coding.k), (1, 64));
    let part = u64::from(coding.part_bytes);
    let peer = node_id(10);
    // (RTT ms, rate_in) -> cap. 4x the bandwidth at one RTT gets 4x the parts.
    for (estimate, cap) in [
        (Some((100, 80 * part)), 16),
        (Some((100, 20 * part)), 4),
        (Some((10, 200_000)), 2),
        (None, 2),
    ] {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
        admit(&mut table, now, block_id, coding, [0x66; 32]);
        match estimate {
            Some((rtt, rate)) => observe(&mut table, now, peer, rtt, rate),
            None => {
                assert_eq!(table.paths().median_rtt(), Duration::ZERO);
                assert_eq!(
                    table.paths().median_rate(PathDirection::Pull),
                    DEFAULT_UNMEASURED_RATE_BPS
                );
            }
        }
        let all = (0..coding.k).collect();
        let s = announce(
            &mut table,
            now,
            peer,
            block_id,
            all,
            &[pull_window(peer, 32)],
        );
        assert_eq!(granted_slots(&s, peer).len(), cap, "{estimate:?}");
        table.assert_invariants();
    }

    // A 10 ms, 200 KB/s peer holds the floor of a k = 10 block; a 60 ms,
    // 10 MB/s peer announcing after it gets the other 8.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    let coding = Profile::W2.derive_coding(40_960, 10).unwrap();
    assert_eq!(coding.k, 10);
    admit(&mut table, now, block_id, coding, [0x67; 32]);
    let (thin, fat) = (node_id(20), node_id(21));
    observe(&mut table, now, thin, 10, 200_000);
    observe(&mut table, now, fat, 60, 10_000_000);
    let all: Vec<u32> = (0..coding.k).collect();
    let s = announce(
        &mut table,
        now,
        thin,
        block_id,
        all.clone(),
        &[pull_window(thin, 32)],
    );
    assert_eq!(granted_slots(&s, thin).len(), 2);
    let thin_after = PullPeerState {
        ahead_bytes: 2 * u64::from(coding.part_bytes),
        ..pull_window(thin, 30)
    };
    let later = now + Duration::from_millis(5);
    let s = announce(
        &mut table,
        later,
        fat,
        block_id,
        all,
        &[thin_after, pull_window(fat, 32)],
    );
    assert_eq!(
        granted_slots(&s, fat).len(),
        8,
        "the later announcer gets the rest"
    );
    table.assert_invariants();
}

/// A holder's pushes count against its pull room, and a holder push turns
/// late only after twice the holder's RTT plus the fanout grace.
#[test]
fn holder_pushes_count_against_pulls_and_keep_the_fanout_deadline() {
    let now = Instant::now();
    let block_id = block::Hash([0x63; 32]);
    let coding = Profile::TINY.derive_coding(160, 2).unwrap();
    let peer = node_id(20);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, now, block_id, coding, [0x6a; 32]);
    observe(&mut table, now, peer, 5, 1_000);
    flag_push(&mut table, now, peer, block_id, vec![0, 1], false);
    let snapshot = [pull_window(peer, super::peer::PULL_WINDOW)];
    let step = announce(&mut table, now, peer, block_id, vec![coding.k], &snapshot);
    assert!(granted_slots(&step, peer).is_empty());
    let early = tick(&mut table, now + Duration::from_millis(25), &snapshot);
    assert!(!early
        .events
        .iter()
        .any(|event| matches!(event, BlockEvent::PushLate { .. })));
    let late = table.next_deadline().unwrap();
    assert!(late >= now + 2 * Duration::from_millis(5) + super::blocks::HOLDER_PUSH_LATE_GRACE);
    let step = tick(&mut table, late, &snapshot);
    assert!(step
        .events
        .iter()
        .any(|event| matches!(event, BlockEvent::PushLate { .. })));
    table.assert_invariants();
}

#[test]
fn scenario_peer_paths_under_connection_churn() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let mut live: HashSet<NodeId> = HashSet::new();

    for i in 1..=20u8 {
        let p = node_id(i);
        table.step(
            now,
            BlockInput::PathsObservedBatch {
                estimates: vec![(
                    p,
                    PathEstimate {
                        min_rtt: Some(Duration::from_millis(u64::from(i) * 5)),
                        rate_in: Some(u64::from(i) * 100_000),
                        rate_out: Some(u64::from(i) * 100_000),
                        loss_ppm: None,
                    },
                )],
            },
        );
        live.insert(p);
        assert_eq!(table.paths().len(), live.len(), "bpv1-65 entries == live");

        if i % 3 == 0 {
            let drop_p = node_id(i - 2);
            table.step(
                now,
                BlockInput::SessionEnded {
                    peer: drop_p,
                    session_gen: 1,
                    peer_states: Vec::new(),
                },
            );
            live.remove(&drop_p);
            assert_eq!(table.paths().len(), live.len(), "bpv1-65 entries == live");
        }
    }
    for p in live.drain() {
        table.step(
            now,
            BlockInput::SessionEnded {
                peer: p,
                session_gen: 1,
                peer_states: Vec::new(),
            },
        );
    }
    assert_eq!(table.paths().len(), 0);
}

#[test]
fn scenario_monotonic_ladder_and_unmoved_reconstruction_deadline() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0x80; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x11; 128], 2).unwrap();
    let coding = encoded.coding;
    admit(&mut table, t0, block_id, coding, encoded.part_root);

    // One stall interval without a part -> Repair(1) (decision-22).
    let base = stall_base(table.paths(), &coding);
    let r1 = tick(&mut table, t0 + base, &[]);
    assert!(r1
        .events
        .contains(&BlockEvent::RepairRound { block_id, round: 1 }));

    // Partial progress neither lowers the ladder nor moves the deadline (bpv1-57).
    insert(
        &mut table,
        t0 + Duration::from_secs(5),
        block_id,
        &encoded.parts[0],
        node_id(2),
        PartAuth::Want(1),
    );
    // The next stall, `base × 2` after the progress, is round 2: the ladder never decreases.
    let r2 = tick(&mut table, t0 + Duration::from_secs(5) + base * 2, &[]);
    assert!(
        r2.events
            .contains(&BlockEvent::RepairRound { block_id, round: 2 }),
        "ladder never decreases on progress"
    );

    // At the original deadline from admission the block falls back despite progress.
    let dl = tick(&mut table, t0 + RECONSTRUCTION_DEADLINE, &[]);
    assert!(dl.events.contains(&BlockEvent::FallbackStarted {
        block_id,
        reason: FallbackReason::Deadline,
    }));
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Fallback));
    table.assert_invariants();
}

/// A body change starts a fresh encode, and a stale `EncodeDone` changes
/// nothing (bpv1-63). A solve whose coinbase lacks the commitment publishes
/// nothing. A committed solve admits the block before any seed (bpv1-8),
/// queues one seed batch per neighbour, and seeds no neighbour too slow to be
/// eligible (decision-19).
#[test]
fn scenario_proposer_reuse_recompute_entry_filter_solve_and_disconnect() {
    let (fast1, fast2, very_slow) = (node_id(2), node_id(3), node_id(4));
    let mut paths = PeerPaths::new();
    // The slow neighbour's rate is far below `SLOW_X ×` the median.
    for (peer, rtt, rate_out) in [
        (fast1, 20, 10_000_000),
        (fast2, 25, 9_000_000),
        (very_slow, 500, 50_000),
    ] {
        let estimate = PathEstimate {
            min_rtt: Some(Duration::from_millis(rtt)),
            rate_in: None,
            rate_out: Some(rate_out),
            loss_ppm: None,
        };
        paths.observe(peer, estimate);
    }
    let config = ProposerConfig::new([0x11; 32], node_id(1));
    let body = vec![0xAA; 128];
    let body_identity = compute_body_identity(2, &body);
    let (mut proposer, commitment) = encoded_proposer(config, &Profile::TINY, &body, [0; 32]);

    let changed = proposer.step(ProposerInput::TemplateBuilt {
        template_id: TemplateId(2),
        body_identity: compute_body_identity(2, &[0xBB; 128]),
        light_client_root: [0; 32],
    });
    assert!(changed.events.iter().any(|e| matches!(
        e,
        ProposerEvent::EncodeStarted {
            template_id: TemplateId(2),
            ..
        }
    )));
    let stale = proposer.step(ProposerInput::EncodeDone {
        work_id: WorkId(999),
        encoded: encode_body(&Profile::TINY, &body, 2).unwrap(),
        paths: TemplatePaths::default(),
    });
    assert!(stale.outputs.is_empty());

    let block_id = block::Hash([0xCC; 32]);
    let peers = [fast1, fast2, very_slow];
    let pool_solve = proposer.step(ProposerInput::Solved {
        block_id,
        height: 100,
        header_bytes: vec![0x01; 32],
        coinbase_bytes: vec![0x00; 16],
        txid_siblings: Vec::new(),
        auth_siblings: Vec::new(),
        body_identity,
        peers: peers.to_vec(),
        paths: Box::new(paths.clone()),
    });
    assert!(pool_solve.outputs.is_empty());

    let c = commitment.commitment_hash;
    let lcr = commitment.light_client_root;
    let solved = solve(
        &mut proposer,
        block_id,
        c,
        lcr,
        body_identity,
        &peers,
        &paths,
    );
    assert!(solved.events.contains(&ProposerEvent::Solved { block_id }));
    let position = |want: fn(&ProposerOutput) -> bool| solved.outputs.iter().position(want);
    let first_seed =
        position(|o| matches!(o, ProposerOutput::QueueSeeds { .. })).expect("seed parts queued");
    let admit = position(|o| matches!(o, ProposerOutput::AdmitSolvedLocal { .. }))
        .expect("AdmitSolvedLocal queued");
    assert!(
        admit < first_seed,
        "AdmitSolvedLocal, which broadcasts HeaderMeta and BlockDone, comes before any seed"
    );
    let mut seeded = HashSet::new();
    for o in &solved.outputs {
        if let ProposerOutput::QueueSeeds { peer, .. } = o {
            assert_ne!(*peer, very_slow, "the slow neighbour gets no seed");
            assert!(seeded.insert(*peer), "one seed batch per neighbour");
        }
    }
}

/// A pool that keeps the commitment but rebuilds the coinbase as v5 gets no
/// BPv1 publication. Receivers require a v6 coinbase and close the sender of
/// any other version (decision-9), so the block goes out through existing
/// relay instead.
#[test]
fn proposer_does_not_publish_a_v5_coinbase_that_receivers_refuse() {
    let config = ProposerConfig::new([0x11; 32], node_id(1));
    let body = vec![0xAA; 128];
    let body_identity = compute_body_identity(2, &body);
    let (mut proposer, commitment) = encoded_proposer(config, &Profile::TINY, &body, [0; 32]);
    let peers = [node_id(2), node_id(3)];
    let mut paths = PeerPaths::new();
    for peer in peers {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(20)),
                rate_in: None,
                rate_out: Some(10_000_000),
                loss_ppm: None,
            },
        );
    }

    let Transaction::V6 {
        lock_time,
        expiry_height,
        inputs,
        outputs,
        ..
    } = commit_coinbase(commitment.commitment_hash)
    else {
        unreachable!("commit_coinbase builds a v6 coinbase");
    };
    let v5 = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu7,
        lock_time,
        expiry_height,
        inputs,
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let solved = proposer.step(ProposerInput::Solved {
        block_id: block::Hash([0xCC; 32]),
        height: 100,
        header_bytes: solved_header(&v5, commitment.light_client_root),
        coinbase_bytes: v5.zcash_serialize_to_vec().unwrap(),
        txid_siblings: Vec::new(),
        auth_siblings: Vec::new(),
        body_identity,
        peers: peers.to_vec(),
        paths: Box::new(paths),
    });
    assert!(solved.outputs.is_empty(), "a v5 coinbase publishes nothing");
    assert_eq!(
        solved.events,
        [ProposerEvent::PublishSkipped {
            block_id: block::Hash([0xCC; 32]),
            reason: Bpv1PublishSkip::CoinbaseDecode,
        }]
    );
}

#[test]
fn tool4_sixteen_node_mesh_seeded_pull_converges_with_adversary_and_wrong_estimate() {
    // 16 nodes:
    // - node 0 proposes;
    // - nodes 1..=4 are its entry peers, in a ring whose link from 4 is silent;
    // - nodes 5..=15 hang off the honest entry peers in a downstream ring, and
    //   node 5 holds a wrong fast estimate for a slow link (tool-9).
    let block_cfg = BlockConfig::for_profile(Profile::TINY);
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let mut mesh = MachineMesh::new(16, block_cfg);

    let fast = LinkProfile::new(Duration::from_millis(15), 1_000_000);
    let slow = LinkProfile::new(Duration::from_millis(80), 4_000);
    let fast_est = PathEstimate {
        min_rtt: Some(Duration::from_millis(30)),
        rate_in: Some(1_000_000),
        rate_out: Some(1_000_000),
        loss_ppm: None,
    };
    let wrong_fast_est = PathEstimate {
        min_rtt: Some(Duration::from_millis(10)),
        rate_in: Some(5_000_000),
        rate_out: Some(5_000_000),
        loss_ppm: None,
    };
    let est = Some(fast_est);

    for e in 1..=4 {
        mesh.connect(0, e, fast, fast, peer_cfg, est, est);
    }
    for e in 1..=4 {
        let (next, out) = if e == 4 {
            (1, fast.silent())
        } else {
            (e + 1, fast)
        };
        mesh.connect(e, next, out, fast, peer_cfg, est, est);
    }
    for d in 5..16 {
        let e1 = 1 + (d % 3);
        let e2 = 1 + ((d + 1) % 3);
        let (l1, est1) = if d == 5 {
            (slow, Some(wrong_fast_est))
        } else {
            (fast, est)
        };
        mesh.connect(e1, d, l1, fast, peer_cfg, est, est1);
        mesh.connect(e2, d, fast, fast, peer_cfg, est, est);
        if d > 5 {
            mesh.connect(d - 1, d, fast, fast, peer_cfg, est, est);
        }
    }

    // 256 bytes = 8 source parts: 2 stripes of k=4, n=6.
    let block_id = block::Hash([0xFA; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x77; 256], 5).unwrap();
    assert_eq!(encoded.coding.stripes, 2);
    let envelope = make_envelope(
        block_id,
        encoded.coding,
        encoded.part_root,
        mesh.nodes[0].id,
    );
    mesh.propose(0, envelope, encoded.parts);

    let deadline = mesh.now + Duration::from_secs(5);
    mesh.run_until(deadline);
    mesh.assert_honest_links_open();

    // Holders pushed their pushed seeds on (decision-24).
    assert!(mesh.pushed_parts_accepted() > 0, "holders push");

    // Every node verifies well before the 15 s deadline, although node 4's
    // outgoing link is silent and node 5 trusts a wrong estimate.
    for idx in 0..16 {
        assert!(
            mesh.verified(idx, &block_id),
            "node {idx} failed to reconstruct block; phase={:?}",
            mesh.nodes[idx].table.block_phase(&block_id)
        );
    }
}

/// A TINY two-stripe block proposed by mesh node 0, seeded by its plan.
fn propose_two_stripe_block(mesh: &mut MachineMesh) -> block::Hash {
    let block_id = block::Hash([0xFB; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x77; 256], 5).unwrap();
    assert_eq!(encoded.coding.stripes, 2);
    let envelope = make_envelope(
        block_id,
        encoded.coding,
        encoded.part_root,
        mesh.nodes[0].id,
    );
    mesh.propose(0, envelope, encoded.parts);
    block_id
}

/// cov-4 (bpv1-59, level-7): a lying announcer that never answers and one
/// that answers with nothing cannot stop honest nodes fetching the parts
/// honest peers announced. Each looks faster than every honest peer, and
/// neither is granted a slot again after it failed it.
#[test]
fn bpv1_59_lying_and_empty_announcers_cannot_stop_honest_fetches() {
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let mut mesh = MachineMesh::new(7, BlockConfig::for_profile(Profile::TINY));
    mesh.make_adversary(5, Adversary::LiesThenSilent);
    mesh.make_adversary(6, Adversary::LiesThenEmpty);

    let honest = LinkProfile::new(Duration::from_millis(100), 500_000);
    let near = LinkProfile::new(Duration::from_millis(5), 500_000);
    let honest_est = Some(PathEstimate {
        min_rtt: Some(Duration::from_millis(60)),
        rate_in: Some(500_000),
        rate_out: Some(500_000),
        loss_ppm: None,
    });
    let lying_est = Some(PathEstimate {
        min_rtt: Some(Duration::from_millis(5)),
        rate_in: Some(50_000_000),
        rate_out: Some(50_000_000),
        loss_ppm: None,
    });
    for e in [1, 2] {
        mesh.connect(0, e, honest, honest, peer_cfg, honest_est, honest_est);
    }
    mesh.connect(1, 2, honest, honest, peer_cfg, honest_est, honest_est);
    // The entry peers' `HeaderMeta` leads their parts on the data stream. A
    // slow link spaces the parts behind it, so the adversaries announce and
    // the victims pull from them before most holder pushes arrive.
    let slow_data = LinkProfile {
        rate_bps: 2_000,
        ..honest
    };
    for victim in [3, 4] {
        for e in [1, 2] {
            mesh.connect(
                e, victim, slow_data, honest, peer_cfg, honest_est, honest_est,
            );
        }
        for adversary in [5, 6] {
            mesh.connect(victim, adversary, near, near, peer_cfg, lying_est, None);
        }
    }

    let block_id = propose_two_stripe_block(&mut mesh);
    let start = mesh.now;
    mesh.run_until(start + Duration::from_secs(5));
    mesh.assert_honest_links_open();

    for idx in 0..5 {
        assert!(mesh.verified(idx, &block_id), "honest node {idx} assembled");
    }
    for victim in [3, 4] {
        let node = &mesh.nodes[victim];
        let first_repair = node
            .block_events
            .iter()
            .find(
                |(_, e)| matches!(e, BlockEvent::RepairRound { block_id: b, .. } if *b == block_id),
            )
            .map(|(at, _)| *at);
        for adversary in [5, 6] {
            let liar = mesh.nodes[adversary].id;
            assert!(
                node.grants.iter().any(|(_, peer, ..)| *peer == liar),
                "node {victim} tried adversary {adversary}"
            );
            let mut granted = HashSet::new();
            for (at, peer, b, stripe, slots) in &node.grants {
                if *peer != liar || *b != block_id || first_repair.is_some_and(|r| *at >= r) {
                    continue;
                }
                for slot in slots.iter() {
                    assert!(
                        granted.insert((*stripe, slot)),
                        "node {victim} re-granted failed slot {stripe}/{slot} to adversary {adversary}"
                    );
                }
            }
        }
    }
}

/// cov-5 (bpv1-57, level-7): when no node can finish a block, each falls back
/// exactly once, at its reconstruction deadline. Partial progress, inserted
/// parts and repair rounds, never moves the deadline.
#[test]
fn bpv1_57_partial_progress_falls_back_once_at_the_unmoved_deadline() {
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let mut mesh = MachineMesh::new(4, BlockConfig::for_profile(Profile::TINY));
    let link = LinkProfile::new(Duration::from_millis(20), 500_000);
    // The proposer's data links carry two seed parts each, then go silent:
    // the entry peers jointly hold stripe 0 and nothing of stripe 1.
    let starved = LinkProfile {
        data_frames: Some(2),
        ..link
    };
    for e in [1, 2] {
        mesh.connect(0, e, starved, link, peer_cfg, None, None);
        mesh.connect(e, 3, link, link, peer_cfg, None, None);
    }
    mesh.connect(1, 2, link, link, peer_cfg, None, None);

    let block_id = propose_two_stripe_block(&mut mesh);
    let start = mesh.now;
    mesh.run_until(start + RECONSTRUCTION_DEADLINE + Duration::from_secs(5));

    for idx in 1..4 {
        let node = &mesh.nodes[idx];
        assert!(!mesh.verified(idx, &block_id), "node {idx} cannot assemble");
        let at = |want: fn(&BlockEvent) -> bool| -> Vec<Instant> {
            node.block_events
                .iter()
                .filter(|(_, e)| want(e))
                .map(|(at, _)| *at)
                .collect()
        };
        let admitted = at(|e| matches!(e, BlockEvent::BlockAdmitted { .. }));
        let fallbacks = at(|e| matches!(e, BlockEvent::FallbackStarted { .. }));
        assert_eq!(admitted.len(), 1, "node {idx} admitted once");
        assert_eq!(fallbacks.len(), 1, "node {idx} fell back exactly once");
        let waited = fallbacks[0].saturating_duration_since(admitted[0]);
        assert!(
            waited >= RECONSTRUCTION_DEADLINE
                && waited <= RECONSTRUCTION_DEADLINE + Duration::from_millis(100),
            "node {idx} fell back {waited:?} after admission"
        );
    }
    // The entry peers made progress before the deadline.
    assert!(mesh.nodes[1]
        .block_events
        .iter()
        .any(|(_, e)| matches!(e, BlockEvent::PartInserted { .. })));
}

/// bpv1-28 budgets pulls, so it binds only a block that still pulls. A part
/// that arrives while a stripe decodes is kept, and the reconstruction
/// deadline then ends the decode. The block in `Fallback` keeps its verified
/// parts to serve and pulls nothing, so it may hold more than `k` (#2714).
#[test]
fn bpv1_28_pull_budget_binds_only_a_collecting_block() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x5A; 128], 2).unwrap();
    let k = encoded.coding.k as usize;
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0x27; 32]);
    admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
    // `k - 1` source parts and one parity part start a decode.
    let mut parts: Vec<_> = encoded.parts[..k - 1].to_vec();
    parts.push(encoded.parts[k].clone());
    let mut decode = None;
    for part in &parts {
        for o in insert(
            &mut table,
            now,
            block_id,
            part,
            node_id(2),
            PartAuth::Want(1),
        )
        .outputs
        {
            if let BlockOutput::StartStripeJob {
                work_id,
                kind: StripeJob::Decode,
                ..
            } = o
            {
                decode = Some(work_id);
            }
        }
    }
    assert!(decode.is_some(), "a parity part starts a decode");
    insert(
        &mut table,
        now,
        block_id,
        &encoded.parts[k + 1],
        node_id(3),
        PartAuth::Want(1),
    );
    table.assert_invariants();
    tick(&mut table, now + RECONSTRUCTION_DEADLINE, &[]);
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Fallback));
    table.assert_invariants();
}

/// An empty body has no parts, so admission hands the block to the verifier
/// at once: no pull, no `StripeDone`, and `BlockDone` after assembly, as for
/// any assembled block. A `Have` for it plans nothing.
#[test]
fn empty_body_assembles_at_admission_without_parts() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xE0; 32]);
    let encoded = encode_body(&Profile::TINY, &[], 1).unwrap();
    assert!(encoded.parts.is_empty());
    let sender = node_id(2);
    let admitted = admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
    let position = |want: fn(&BlockOutput) -> bool| admitted.outputs.iter().position(want);
    let publish = position(|o| matches!(o, BlockOutput::PublishAdmitted { .. }))
        .expect("admission publishes the block");
    let submit = position(|o| {
        matches!(o, BlockOutput::SubmitVerifier { stripe_sources, .. } if stripe_sources.is_empty())
    })
    .expect("admission submits the block with no stripes");
    assert!(
        publish < submit,
        "peers learn the block before it assembles"
    );
    assert!(!admitted.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::GrantPull { .. }
            | BlockOutput::PartReady { .. }
            | BlockOutput::NotifyStripeDone { .. }
            | BlockOutput::NotifyBlockDone { .. }
    )));
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Verifying));

    // A `Have` naming an index the layout lacks plans nothing.
    let announced = announce(
        &mut table,
        now,
        sender,
        block_id,
        vec![0],
        &[pull_state(sender)],
    );
    assert!(announced.outputs.is_empty());

    let BlockOutput::SubmitVerifier { work_id, .. } = admitted.outputs[submit] else {
        unreachable!("`submit` indexes a SubmitVerifier");
    };
    let assembled = table.step(now, BlockInput::BlockAssembled { work_id, block_id });
    assert!(assembled
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::NotifyBlockDone { block_id: id } if *id == block_id)));
    let verdict = table.step(
        now,
        BlockInput::VerifierVerdict {
            work_id,
            block_id,
            verdict: VerifierVerdict::Valid,
        },
    );
    assert!(verdict.events.contains(&BlockEvent::Outcome {
        block_id,
        outcome: BlockOutcome::Normal,
    }));
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Done));
    table.assert_invariants();
}

/// An empty block crosses a three-hop line with control messages only:
/// every node assembles it from `HeaderMeta`, and no data frame crosses any
/// link.
#[test]
fn empty_body_crosses_a_line_with_no_data_frames() {
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let mut mesh = MachineMesh::new(4, BlockConfig::for_profile(Profile::TINY));
    let link = LinkProfile::new(Duration::from_millis(20), 500_000);
    for a in 0..3 {
        mesh.connect(a, a + 1, link, link, peer_cfg, None, None);
    }
    let block_id = block::Hash([0xE1; 32]);
    let encoded = encode_body(&Profile::TINY, &[], 1).unwrap();
    let envelope = make_envelope(
        block_id,
        encoded.coding,
        encoded.part_root,
        mesh.nodes[0].id,
    );
    mesh.propose(0, envelope, encoded.parts);
    let start = mesh.now;
    mesh.run_until(start + Duration::from_secs(1));

    for idx in 1..4 {
        assert!(
            mesh.verified(idx, &block_id),
            "node {idx} assembled the block"
        );
        assert!(mesh.nodes[idx]
            .block_events
            .iter()
            .any(|(_, e)| matches!(e, BlockEvent::Assembled { .. })));
    }
    assert_eq!(mesh.data_frames(), 0, "no Part, Have, or WantEnd crossed");
    assert!(mesh.nodes.iter().all(|node| node.grants.is_empty()));
    mesh.assert_honest_links_open();
}

proptest! {
    /// Level-4 / tool-2: the fuzz replay asserts every invariant after each step.
    #[test]
    fn block_replay_holds_invariants(bytes in prop::collection::vec(any::<u8>(), 0..192)) {
        replay_bpv1_block_bytes(&bytes);
    }
}

/// The expected transaction path depth is total over every `u32` count.
#[test]
fn bpv1_2_tx_path_depth_is_total_over_u32() {
    use super::commitment::expected_tx_path_depth;

    assert_eq!(expected_tx_path_depth(0), 0);
    assert_eq!(expected_tx_path_depth(1), 0);
    assert_eq!(expected_tx_path_depth(2), 1);
    assert_eq!(expected_tx_path_depth(u32::MAX), 32);
}

/// An invalid coding tuple closes its sender under row 4 before any header
/// port call.
#[test]
fn bpv1_61_invalid_layout_closes_row_4_before_header_admission() {
    use super::close::Bpv1CloseRow;
    let mut bad_coding = Profile::TINY.derive_coding(128, 2).unwrap();
    bad_coding.n = bad_coding.k; // breaks parity formula
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let step = receive(
        &mut table,
        Instant::now(),
        make_envelope(block::Hash([10; 32]), bad_coding, [0x11; 32], node_id(1)),
    );
    assert!(
        !step
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::AdmitHeader { .. })),
        "invalid layout must create zero header-port calls"
    );
    assert!(step.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::ClosePeer {
            row: Bpv1CloseRow::Row4BadMetaOrCommitment,
            ..
        }
    )));
}

/// cov-8 (bpv1-10): metadata whose header the headerchain refuses never
/// reaches the commitment check.
#[test]
fn bpv1_10_refused_header_never_reaches_the_commitment_check() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let received = receive(
        &mut table,
        now,
        make_envelope(block::Hash([0x10; 32]), coding, [0x22; 32], node_id(1)),
    );
    let refused = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::PeerInvalid,
    );
    assert!(!refused
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })));
    table.assert_invariants();
}

/// The window excludes `height + PROPAGATION_DEPTH == top`, and the node
/// rechecks it when the commitment check completes.
#[test]
fn bpv1_7_window_excludes_its_edge_and_rechecks_after_the_commitment() {
    let h = |b: u8| block::Hash([b; 32]);
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let _ = table.step(
        now,
        BlockInput::TipHeight {
            height: 116,
            hash: TEST_TIP_HASH,
        },
    );
    let s1 = receive(
        &mut table,
        now,
        make_envelope(h(20), coding, [0x22; 32], node_id(1)),
    );
    // height 100 + propagation_depth 16 == 116 == top -> must NOT admit (bpv1-7).
    let s2 = header_result(
        &mut table,
        now,
        &s1,
        HeaderAdmissionResult::Admitted {
            height: 100,
            parent_hash: TEST_TIP_HASH,
        },
    );
    assert!(
        !s2.outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })),
        "height + PROPAGATION_DEPTH == top must be excluded"
    );
    assert!(s2
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::MetaRejected { .. })));

    // Tip advancing between HeaderAdmitted and CommitmentChecked rejects neutrally.
    let r1 = receive(
        &mut table,
        now,
        make_envelope(h(21), coding, [0x33; 32], node_id(1)),
    );
    let r2 = header_result(
        &mut table,
        now,
        &r1,
        HeaderAdmissionResult::Admitted {
            height: 101,
            parent_hash: TEST_TIP_HASH,
        },
    );
    // The tip advances so 101 + 16 == 117 <= top(120) before CommitmentChecked returns.
    let _ = table.step(
        now,
        BlockInput::TipHeight {
            height: 120,
            hash: TEST_TIP_HASH,
        },
    );
    let r3 = commitment_ok(&mut table, now, &r2);
    assert!(
        !r3.outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::PublishAdmitted { .. })),
        "window recheck at commitment completion must drop out-of-window block"
    );
}

/// The table stores no part proven under another `part_root`.
#[test]
fn bpv1_12_part_under_another_part_root_is_not_stored() {
    let encoded_a = encode_body(&Profile::TINY, &[0xAA; 128], 2).unwrap();
    let encoded_b = encode_body(&Profile::TINY, &[0xBB; 128], 2).unwrap();
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let b_id = block::Hash([30; 32]);
    admit(&mut table, now, b_id, encoded_a.coding, encoded_a.part_root);
    let bad_insert = insert(
        &mut table,
        now,
        b_id,
        &encoded_b.parts[0],
        node_id(2),
        PartAuth::Want(1),
    );
    assert!(
        bad_insert.outputs.is_empty() && table.get_part(&b_id, 0).is_none(),
        "BlockTable must reject VerifiedPart verified under a different part_root"
    );
}

/// decision-26: no peer waits for this node's own block, because until its
/// `HeaderMeta` arrives a peer can do nothing with the block.
#[test]
fn decision26_the_proposers_own_block_has_no_advertisement_deadline() {
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let block_id = block::Hash([43; 32]);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let local = table.step(
        Instant::now(),
        BlockInput::BlockAdmittedLocal {
            height: 1,
            envelope: make_envelope(block_id, encoded.coding, encoded.part_root, node_id(1)),
            parts: encoded.parts,
        },
    );
    let deadlines: Vec<_> = local
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::PublishAdmitted { admitted } => Some(admitted.have_deadline),
            _ => None,
        })
        .collect();
    assert_eq!(deadlines, [None]);
}

/// A peer's copy whose commitment check finishes after this node admitted
/// the same block from its own miner never replaces the solved block.
#[test]
fn local_admission_during_a_peer_copy_check_keeps_the_solved_block() {
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let block_id = block::Hash([42; 32]);
    let envelope = || make_envelope(block_id, encoded.coding, encoded.part_root, node_id(1));
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let received = receive(&mut table, now, envelope());
    let checking = header_result(
        &mut table,
        now,
        &received,
        HeaderAdmissionResult::Admitted {
            height: 1,
            parent_hash: TEST_TIP_HASH,
        },
    );
    let local = table.step(
        now,
        BlockInput::BlockAdmittedLocal {
            height: 1,
            envelope: envelope(),
            parts: encoded.parts.clone(),
        },
    );
    assert!(
        local.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::ReleaseBodyClaim {
                block_id: released,
                reason: ClaimRelease::Committed,
            } if *released == block_id
        )),
        "local admission ends the peer copy's claim: {:?}",
        local.outputs
    );
    let late = commitment_ok(&mut table, now, &checking);
    table.assert_invariants();
    assert!(
        late.outputs.is_empty(),
        "the late copy publishes, claims and retires nothing: {:?}",
        late.outputs
    );
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Done));
}

/// decision-20: the proposer announces nothing for its own block.
#[test]
fn decision20_proposer_admission_announces_nothing() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let step = table.step(
        Instant::now(),
        BlockInput::BlockAdmittedLocal {
            height: 51,
            envelope: make_envelope(
                block::Hash([41; 32]),
                encoded.coding,
                encoded.part_root,
                node_id(1),
            ),
            parts: encoded.parts.clone(),
        },
    );
    assert!(
        !step
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::PartReady { .. })),
        "bpv1-9: the proposer emits no readiness for its own block"
    );
}

/// bpv1-45: a proposed block whose local commit failed retires and stops
/// serving. A peer's block is left to its own verdict.
#[test]
fn bpv1_45_a_failed_local_commit_retires_only_the_proposed_block() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x23; 128], 2).unwrap();
    let relayed = block::Hash([43; 32]);
    admit(&mut table, now, relayed, encoded.coding, encoded.part_root);
    let proposed = block::Hash([42; 32]);
    table.step(
        now,
        BlockInput::BlockAdmittedLocal {
            height: 2,
            envelope: make_envelope(proposed, encoded.coding, encoded.part_root, node_id(1)),
            parts: encoded.parts.clone(),
        },
    );

    let step = table.step(now, BlockInput::ProposedCommitFailed { block_id: relayed });
    assert!(step.outputs.is_empty(), "a peer's block keeps collecting");
    assert_eq!(table.block_phase(&relayed), Some(BlockPhase::Collecting));

    let step = table.step(now, BlockInput::ProposedCommitFailed { block_id: proposed });
    assert!(
        step.outputs.iter().any(|output| matches!(
            output,
            BlockOutput::PublishRetire { block_id, .. } if *block_id == proposed
        )),
        "the retirement reaches every session"
    );
    assert_eq!(table.block_phase(&proposed), Some(BlockPhase::Retired));
    assert!(
        table
            .active_admitted_blocks()
            .iter()
            .all(|(admitted, _)| admitted.block_id != proposed),
        "sessions that connect later never hear of it"
    );
}

/// decision-20: a `BlockDone` peer holds every part, so a repair round asks
/// it even without a `Have`; normal pulls never do.
#[test]
fn decision20_repair_asks_block_done_peers_and_normal_pulls_do_not() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xE1; 32]);
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    admit(&mut table, now, block_id, coding, [0xE1; 32]);
    let done = node_id(30);
    let states = vec![pull_state(done)];
    let s = table.step(
        now,
        BlockInput::PeerBlockDone {
            peer: done,
            block_id,
            peer_states: states.clone(),
        },
    );
    assert!(
        granted_slots(&s, done).is_empty(),
        "a normal pull asked a BlockDone peer"
    );
    let mut repaired = false;
    let mut granted_before_repair = false;
    let mut granted_after_repair = false;
    for ms in (10..20_000).step_by(10) {
        let s = tick(&mut table, now + Duration::from_millis(ms), &states);
        repaired |= s
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { .. }));
        let granted = !granted_slots(&s, done).is_empty();
        granted_before_repair |= granted && !repaired;
        table.assert_invariants();
        if repaired && granted {
            granted_after_repair = true;
            break;
        }
        assert!(
            !granted_before_repair,
            "a BlockDone peer was asked before repair"
        );
    }
    assert!(repaired, "the stalled block entered repair");
    assert!(granted_after_repair, "repair asked the BlockDone peer");
}

/// Unresolved fallback blocks yield their slot to a new block at the
/// concurrency cap, lowest first.
#[test]
fn bpv1_57_fallback_blocks_yield_to_a_new_block_at_the_cap() {
    let h = |b: u8| block::Hash([b; 32]);
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.max_concurrent_blocks = 2;
    let mut table = BlockTable::new(cfg);
    table.step(
        now,
        BlockInput::TipHeight {
            height: 99,
            hash: TEST_TIP_HASH,
        },
    );
    let late = now + RECONSTRUCTION_DEADLINE + Duration::from_secs(1);
    for i in 0..2u8 {
        admit_block(
            &mut table,
            now,
            h(60 + i),
            100 + u32::from(i),
            coding,
            [0x55; 32],
        );
        // The deadline sends the block to fallback, where it stays.
        tick(&mut table, late, &[]);
        assert_eq!(table.block_phase(&h(60 + i)), Some(BlockPhase::Fallback));
    }
    let b3 = h(62);
    admit_block(&mut table, late, b3, 102, coding, [0x55; 32]);
    assert_eq!(
        table.block_phase(&b3),
        Some(BlockPhase::Collecting),
        "unresolved Fallback entries must be evictable under concurrent cap"
    );
    assert_eq!(table.block_phase(&h(60)), Some(BlockPhase::Retired));
}

/// mem-5: the `Propagation` reserve funds one assembled block per concurrent
/// block until its verdict. A block retired while its verdict is owed still
/// holds its assembled lease, so it keeps its slot from peer blocks until
/// the verdict arrives. A local solve assembles nothing and still admits.
#[test]
fn mem5_a_retired_block_keeps_its_slot_until_its_verdict() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x56; 128], 2).unwrap();
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.max_concurrent_blocks = 1;
    let mut table = BlockTable::new(cfg);
    let verifying = block::Hash([0x71; 32]);
    admit(
        &mut table,
        now,
        verifying,
        encoded.coding,
        encoded.part_root,
    );
    let (verify, _) = assemble(&mut table, now, verifying, &encoded);

    // A local solve takes the only slot and retires the verifying block.
    let solved = block::Hash([0x72; 32]);
    table.step(
        now,
        BlockInput::BlockAdmittedLocal {
            height: 2,
            envelope: make_envelope(solved, encoded.coding, encoded.part_root, node_id(1)),
            parts: encoded.parts.clone(),
        },
    );
    assert_eq!(table.block_phase(&verifying), Some(BlockPhase::Retired));
    assert_eq!(table.block_phase(&solved), Some(BlockPhase::Done));

    // The retired block's verdict is owed, so a peer block finds no slot.
    let peer_block = || {
        make_envelope(
            block::Hash([0x73; 32]),
            encoded.coding,
            encoded.part_root,
            node_id(1),
        )
    };
    let try_admit = |table: &mut BlockTable| {
        let received = receive(table, now, peer_block());
        let admitted = header_result(
            table,
            now,
            &received,
            HeaderAdmissionResult::Admitted {
                height: 3,
                parent_hash: TEST_TIP_HASH,
            },
        );
        commitment_ok(table, now, &admitted)
    };
    let refused = try_admit(&mut table);
    assert!(
        !refused
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::BlockAdmitted { .. })),
        "an owed verdict holds the slot"
    );
    table.assert_invariants();

    // The verdict frees the slot.
    table.step(
        now,
        BlockInput::VerifierVerdict {
            work_id: verify,
            block_id: verifying,
            verdict: VerifierVerdict::Valid,
        },
    );
    let admitted = try_admit(&mut table);
    assert!(admitted.events.contains(&BlockEvent::BlockAdmitted {
        block_id: block::Hash([0x73; 32])
    }));
    table.assert_invariants();
}

/// mem-5: a block that passes its verification deadline falls back, but the
/// verifier still holds its assembled block until the verdict. The verdict
/// is owed, so it keeps a slot from peer blocks until it arrives.
#[test]
fn mem5_a_block_past_its_verification_deadline_keeps_its_slot_until_its_verdict() {
    let t0 = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x57; 128], 2).unwrap();
    let (coding, root) = (encoded.coding, encoded.part_root);
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.max_concurrent_blocks = 2;
    let mut table = BlockTable::new(cfg);
    let late = block::Hash([0x74; 32]);
    admit(&mut table, t0, late, coding, root);
    let (verify, _) = assemble(&mut table, t0, late, &encoded);

    let at = t0 + VERIFY_DEADLINE;
    let expired = tick(&mut table, at, &[]);
    assert!(expired.events.contains(&BlockEvent::FallbackStarted {
        block_id: late,
        reason: FallbackReason::VerifyDeadline,
    }));
    table.assert_invariants();

    // The owed verdict holds one of the two slots, so one peer block
    // admits and the next finds no slot.
    let first = block::Hash([0x75; 32]);
    assert!(was_admitted(
        &offer(&mut table, at, first, 2, coding, root),
        first
    ));
    let second = block::Hash([0x76; 32]);
    assert!(
        !was_admitted(&offer(&mut table, at, second, 3, coding, root), second),
        "the owed verdict holds a slot"
    );
    table.assert_invariants();

    // The late verdict frees the slot and changes nothing else.
    let verdict = table.step(
        at,
        BlockInput::VerifierVerdict {
            work_id: verify,
            block_id: late,
            verdict: VerifierVerdict::Valid,
        },
    );
    assert!(verdict.events.is_empty() && verdict.outputs.is_empty());
    assert!(was_admitted(
        &offer(&mut table, at, second, 3, coding, root),
        second
    ));
    table.assert_invariants();
}

#[test]
fn source_stream_uses_body_positions_and_skips_parity_and_duplicates() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0x77; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x58; 256], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 2);
    admit(&mut table, now, block_id, coding, encoded.part_root);
    let source = &encoded.parts[coding.n as usize];
    let parity = &encoded.parts[coding.k as usize];
    let mut receive =
        |part| insert(&mut table, now, block_id, part, node_id(2), PartAuth::Push).stream_source;
    let first = receive(source);
    if super::compact::private_switch("WAVE_STREAM_VERIFY")
        && super::compact::private_switch("WAVE_STREAM_PARTS")
    {
        let (id, ordinal, payload) = first.unwrap();
        assert_eq!(id, block_id);
        assert_eq!(ordinal, coding.k as usize);
        assert!(std::sync::Arc::ptr_eq(&payload, &source.payload_arc()));
    } else {
        assert!(first.is_none());
    }
    assert!(receive(source).is_none());
    assert!(receive(parity).is_none());
    table.assert_invariants();
}

/// The parts a stripe job regenerates stay in the table, so the retained
/// bytes, and the `Propagation` lease sized from them, count them.
#[test]
fn retained_bytes_count_the_parts_a_stripe_job_regenerates() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0x77; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x58; 128], 2).unwrap();
    assert_eq!(encoded.coding.stripes, 1);
    admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
    let (_, check) = assemble(&mut table, now, block_id, &encoded);
    table.step(
        now,
        BlockInput::StripeJobDone {
            work_id: check,
            block_id,
            stripe: 0,
            result: Ok(encoded.parts.clone()),
        },
    );
    assert_eq!(table.retained_part_count(), encoded.parts.len());

    let meta = make_envelope(block_id, encoded.coding, encoded.part_root, node_id(1));
    // Widening usize to u64 is lossless on supported targets.
    let held = encoded
        .parts
        .iter()
        .map(|part| part.payload().len() as u64)
        .sum::<u64>()
        + meta.estimated_bytes() as u64;
    assert!(
        table.retained_bytes() >= held,
        "retained {} < held {held}",
        table.retained_bytes()
    );
    table.assert_invariants();
}

/// A stripe job holds the parts it cloned until it reports. Retirement drops
/// the table's copies, but the part buffer budget, and the retained bytes
/// the `Propagation` lease covers, keep the job's parts charged until its
/// `StripeJobDone`, so no new part reuses their bytes first.
#[test]
fn a_retired_blocks_stripe_job_keeps_its_parts_charged_until_it_reports() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0x7A; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x5A; 128], 2).unwrap();
    assert_eq!(encoded.coding.stripes, 1);
    admit(&mut table, now, block_id, encoded.coding, encoded.part_root);
    let (verify, check) = assemble(&mut table, now, block_id, &encoded);
    let held = table.part_buffer_bytes();
    assert!(held > 0);

    table.step(
        now,
        BlockInput::VerifierVerdict {
            work_id: verify,
            block_id,
            verdict: VerifierVerdict::Invalid,
        },
    );
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
    assert_eq!(table.part_buffer_bytes(), held, "the check holds its parts");
    assert_eq!(table.retained_bytes(), held);
    table.assert_invariants();

    table.step(
        now,
        BlockInput::StripeJobDone {
            work_id: check,
            block_id,
            stripe: 0,
            result: Ok(encoded.parts.clone()),
        },
    );
    assert_eq!(table.part_buffer_bytes(), 0);
    assert_eq!(table.retained_bytes(), 0);
    table.assert_invariants();
}

/// A Valid verdict is terminal over a late failed stripe check: the block
/// starts no fallback and no second verification (bpv1-44). The failed check
/// still stops coded propagation (bpv1-41), so the encoding retires and its
/// parts stop circulating.
#[test]
fn bpv1_44_valid_verdict_is_terminal_over_a_late_check_failure() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x55; 128], 2).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let b_ok = block::Hash([70; 32]);
    admit(&mut table, now, b_ok, encoded.coding, encoded.part_root);
    let (verify, check) = assemble(&mut table, now, b_ok, &encoded);
    // The verifier commits Valid before the background check returns.
    table.step(
        now,
        BlockInput::VerifierVerdict {
            work_id: verify,
            block_id: b_ok,
            verdict: VerifierVerdict::Valid,
        },
    );
    assert_eq!(table.block_phase(&b_ok), Some(BlockPhase::Done));
    let late = table.step(
        now,
        BlockInput::StripeJobDone {
            work_id: check,
            block_id: b_ok,
            stripe: 0,
            result: Err(()),
        },
    );
    assert!(
        !late
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::FallbackStarted { .. })),
        "committed Done block is terminal over late CheckDone failure"
    );
    assert_eq!(table.block_phase(&b_ok), Some(BlockPhase::Retired));
    assert!(table.get_part(&b_ok, 0).is_none());
    table.assert_invariants();
}

/// `C` commits neither a timestamp nor the light-client root, so a template
/// refresh for the same body reuses the encoding and issues the same `C`. A
/// solve on either template publishes with the light-client root its header
/// commits (check-3). `C` names no peer (decision-19).
#[test]
fn bpv1_2_reused_encoding_keeps_c_and_each_solve_finds_its_light_client_root() {
    let peers = [node_id(2), node_id(3), node_id(4)];
    let body = vec![0x77; 128];
    let body_identity = compute_body_identity(2, &body);
    let (lcr_old, lcr_new) = ([0xA1; 32], [0xA2; 32]);
    let config = ProposerConfig::new([0x22; 32], node_id(1));
    let (mut proposer, commitment) = encoded_proposer(config, &Profile::TINY, &body, lcr_old);
    let c = commitment.commitment_hash;

    // A template on a new parent reuses the encoding and issues the same `C`.
    let refreshed = proposer.step(ProposerInput::TemplateBuilt {
        template_id: TemplateId(2),
        body_identity,
        light_client_root: lcr_new,
    });
    assert_eq!(set_commitment(&refreshed.outputs).commitment_hash, c);

    // A solve on either template publishes that template's light-client root.
    let paths = PeerPaths::new();
    for (block, lcr) in [(88u8, lcr_old), (89, lcr_new)] {
        let block_id = block::Hash([block; 32]);
        let solved = solve(
            &mut proposer,
            block_id,
            c,
            lcr,
            body_identity,
            &peers,
            &paths,
        );
        let published = solved
            .outputs
            .iter()
            .find_map(|o| match o {
                ProposerOutput::AdmitSolvedLocal { envelope, .. } => {
                    Some(envelope.binding.light_client_root)
                }
                _ => None,
            })
            .expect("an issued commitment still matches its solve");
        assert_eq!(published, lcr);
    }

    // A header that commits a root no template had is not published.
    let block_id = block::Hash([90; 32]);
    let unknown = solve(
        &mut proposer,
        block_id,
        c,
        [0xA3; 32],
        body_identity,
        &peers,
        &paths,
    );
    assert!(unknown.outputs.is_empty());
}

/// A failed encode ends the body's pending entry. Its templates get no
/// commitment, a late completion for it is stale, and the next template for
/// the body starts a fresh encode instead of joining the dead one.
#[test]
fn failed_encode_lets_the_next_template_for_its_body_encode() {
    let body = vec![0x66; 128];
    let body_identity = compute_body_identity(2, &body);
    let mut proposer = ProposerState::new(ProposerConfig::new([0x33; 32], node_id(1)));
    let build = |proposer: &mut ProposerState, id: u64| {
        proposer.step(ProposerInput::TemplateBuilt {
            template_id: TemplateId(id),
            body_identity,
            light_client_root: [0; 32],
        })
    };

    let first = start_encode(&build(&mut proposer, 1).outputs).expect("a new body encodes");
    assert!(
        build(&mut proposer, 2).outputs.is_empty(),
        "a template for the same body joins the encode"
    );
    let failed = proposer.step(ProposerInput::EncodeFailed { work_id: first });
    assert!(
        failed.outputs.is_empty(),
        "the failed encode commits nothing"
    );
    let late = proposer.step(ProposerInput::EncodeDone {
        work_id: first,
        encoded: encode_body(&Profile::TINY, &body, 2).unwrap(),
        paths: TemplatePaths::default(),
    });
    assert!(
        late.outputs.is_empty(),
        "a completion after the failure is stale"
    );
    assert_eq!(proposer.prepared_bytes(), 0);

    let retry = start_encode(&build(&mut proposer, 3).outputs)
        .expect("the next template starts a fresh encode");
    let done = proposer.step(ProposerInput::EncodeDone {
        work_id: retry,
        encoded: encode_body(&Profile::TINY, &body, 2).unwrap(),
        paths: TemplatePaths::default(),
    });
    let committed: Vec<TemplateId> = done
        .outputs
        .iter()
        .filter_map(|o| match o {
            ProposerOutput::SetCommitment { template_id, .. } => Some(*template_id),
            _ => None,
        })
        .collect();
    assert_eq!(
        committed,
        [TemplateId(3)],
        "only the retry's template commits"
    );
}

/// mem-5: the `Propagation` reserve funds `MAX_PREPARED_ENCODINGS` encodes
/// in flight. A template for another body gets no encode until one of them
/// ends, so the shell never holds more encode leases than the reserve covers.
#[test]
fn mem5_encodes_in_flight_stay_within_the_reserve() {
    let mut proposer = ProposerState::new(ProposerConfig::new([0x44; 32], node_id(1)));
    let build = |proposer: &mut ProposerState, body: u8| {
        proposer.step(ProposerInput::TemplateBuilt {
            template_id: TemplateId(u64::from(body)),
            body_identity: compute_body_identity(2, &[body; 128]),
            light_client_root: [0; 32],
        })
    };
    let max = u8::try_from(MAX_PREPARED_ENCODINGS).unwrap();
    let in_flight: Vec<WorkId> = (0..max)
        .map(|body| start_encode(&build(&mut proposer, body).outputs).expect("room to encode"))
        .collect();
    assert!(
        build(&mut proposer, max).outputs.is_empty(),
        "a body past the bound gets no encode"
    );

    proposer.step(ProposerInput::EncodeFailed {
        work_id: in_flight[0],
    });
    assert!(
        start_encode(&build(&mut proposer, max).outputs).is_some(),
        "an ended encode frees its place"
    );
}

/// The work id of the `StartEncode` in `outputs`, if any.
fn start_encode(outputs: &[ProposerOutput]) -> Option<WorkId> {
    outputs.iter().find_map(|o| match o {
        ProposerOutput::StartEncode { work_id } => Some(*work_id),
        _ => None,
    })
}

/// A proposer that built template 1 for `body` under `light_client_root`
/// and encoded it on `profile`. Returns the proposer and its commitment.
fn encoded_proposer(
    config: ProposerConfig,
    profile: &Profile,
    body: &[u8],
    light_client_root: [u8; 32],
) -> (ProposerState, PreparedCommitment) {
    let mut proposer = ProposerState::new(config);
    let built = proposer.step(ProposerInput::TemplateBuilt {
        template_id: TemplateId(1),
        body_identity: compute_body_identity(2, body),
        light_client_root,
    });
    let work_id = built
        .outputs
        .iter()
        .find_map(|o| match o {
            ProposerOutput::StartEncode { work_id, .. } => Some(*work_id),
            _ => None,
        })
        .expect("a new body starts an encode");
    let done = proposer.step(ProposerInput::EncodeDone {
        work_id,
        encoded: encode_body(profile, body, 2).unwrap(),
        paths: TemplatePaths::default(),
    });
    let commitment = set_commitment(&done.outputs);
    (proposer, commitment)
}

/// F-988: a body's Merkle paths live in its prepared encoding. Encodes that
/// finish out of order, then evictions, keep the paths of exactly the
/// encodings the proposer still holds.
#[test]
fn template_paths_live_and_die_with_their_encoding() {
    let mut proposer = ProposerState::new(ProposerConfig::new([0x22; 32], node_id(1)));
    let body = |tag: u8| vec![tag; 64];
    let paths = |tag: u8| TemplatePaths {
        compact: None,
        manifest: None,
        tx_count: 2,
        txid_siblings: vec![[tag; 32]],
        auth_siblings: vec![[tag; 32]],
    };
    let build = |proposer: &mut ProposerState, tag: u8| {
        let built = proposer.step(ProposerInput::TemplateBuilt {
            template_id: TemplateId(u64::from(tag)),
            body_identity: compute_body_identity(2, &body(tag)),
            light_client_root: [0; 32],
        });
        built
            .outputs
            .iter()
            .find_map(|o| match o {
                ProposerOutput::StartEncode { work_id } => Some(*work_id),
                _ => None,
            })
            .expect("a new body starts an encode")
    };
    let finish = |proposer: &mut ProposerState, tag: u8, work_id| {
        let done = proposer.step(ProposerInput::EncodeDone {
            work_id,
            encoded: encode_body(&Profile::TINY, &body(tag), 2).unwrap(),
            paths: paths(tag),
        });
        set_commitment(&done.outputs).commitment_hash
    };

    // Bodies 1 and 2 encode at once, and 2 finishes first.
    let (work_1, work_2) = (build(&mut proposer, 1), build(&mut proposer, 2));
    let mut commitments = vec![(2, finish(&mut proposer, 2, work_2))];
    commitments.push((1, finish(&mut proposer, 1, work_1)));
    // Later bodies evict the oldest encodings.
    for tag in 3..=u8::try_from(MAX_PREPARED_ENCODINGS + 2).unwrap() {
        let work_id = build(&mut proposer, tag);
        commitments.push((tag, finish(&mut proposer, tag, work_id)));

        for &(tag, commitment_hash) in &commitments {
            // A header-only refresh reuses the encoding only while it is held.
            let held = proposer
                .clone()
                .step(ProposerInput::TemplateBuilt {
                    template_id: TemplateId(1_000),
                    body_identity: compute_body_identity(2, &body(tag)),
                    light_client_root: [0; 32],
                })
                .events
                .iter()
                .any(|e| matches!(e, ProposerEvent::EncodeReused { .. }));
            let found = proposer
                .prepared_paths(commitment_hash, 2)
                .map(|(body_identity, paths)| (body_identity, paths.clone()));
            assert_eq!(
                found,
                held.then(|| (compute_body_identity(2, &body(tag)), paths(tag))),
                "body {tag}: the paths follow the encoding"
            );
            assert_eq!(proposer.prepared_paths(commitment_hash, 3), None);
        }
    }
    // Body 2 finished first, so it went first.
    assert_eq!(proposer.prepared_paths(commitments[0].1, 2), None);

    // The proposer's `Propagation` lease covers each held encoding's parts
    // and its two 32-byte siblings.
    let encoded_bytes = encode_body(&Profile::TINY, &body(1), 2)
        .unwrap()
        .coding
        .encoded_bytes();
    // Widening usize to u64 is lossless on supported targets.
    let held = MAX_PREPARED_ENCODINGS as u64;
    assert_eq!(proposer.prepared_bytes(), held * (encoded_bytes + 2 * 32));
}

/// Steps `Solved` for a block at height 100 whose coinbase commits
/// `commitment_hash` and whose header commits `light_client_root`.
fn solve(
    proposer: &mut ProposerState,
    block_id: block::Hash,
    commitment_hash: [u8; 32],
    light_client_root: [u8; 32],
    body_identity: [u8; 32],
    peers: &[NodeId],
    paths: &PeerPaths,
) -> ProposerStep {
    let coinbase = commit_coinbase(commitment_hash);
    proposer.step(ProposerInput::Solved {
        block_id,
        height: 100,
        header_bytes: solved_header(&coinbase, light_client_root),
        coinbase_bytes: coinbase.zcash_serialize_to_vec().unwrap(),
        txid_siblings: Vec::new(),
        auth_siblings: Vec::new(),
        body_identity,
        peers: peers.to_vec(),
        paths: Box::new(paths.clone()),
    })
}

/// The commitment of the only `SetCommitment` in `outputs`.
fn set_commitment(outputs: &[ProposerOutput]) -> PreparedCommitment {
    outputs
        .iter()
        .find_map(|o| match o {
            ProposerOutput::SetCommitment { commitment, .. } => Some(commitment.clone()),
            _ => None,
        })
        .expect("the step issued a commitment")
}

/// A one-transaction v6 coinbase at height 100 whose only output commits `c`.
fn commit_coinbase(c: [u8; 32]) -> Transaction {
    build_v6_coinbase(Height(100), &commitment_script(c), 0, vec![], &[])
}

/// Serialized header of a block holding only `coinbase`, whose
/// `hashBlockCommitments` commits `light_client_root`.
fn solved_header(coinbase: &Transaction, light_client_root: [u8; 32]) -> Vec<u8> {
    let block_commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
        &ChainHistoryMmrRootHash::from(light_client_root),
        &std::iter::once(coinbase).collect::<AuthDataRoot>(),
    );
    let mut header = *regtest_genesis_block().header;
    *header.commitment_bytes = <[u8; 32]>::from(block_commitment);
    header.zcash_serialize_to_vec().unwrap()
}

/// bpv1-59, bpv1-64: a `Late` or `Failed` release excludes the peer
/// from that slot, so the slot moves to the slower announcer. A `Refused`
/// release is local, so the peer is granted the slot again once it can pull.
/// Only `Late` emits `PullLate`, and only once per slot.
#[test]
fn released_slot_moves_to_another_announcer_unless_refused() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA1; 32]);
    let (fast, backup) = (node_id(2), node_id(3));
    let both = [pull_state(fast), pull_state(backup)];
    for reason in [
        ReleaseReason::Late,
        ReleaseReason::Failed,
        ReleaseReason::Refused,
    ] {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        let now = Instant::now();
        admit(&mut table, now, block_id, coding, [0xA1; 32]);
        observe(&mut table, now, fast, 5, 10_000_000);
        observe(&mut table, now, backup, 40, 1_000_000);
        announce(&mut table, now, backup, block_id, vec![0], &[]);
        let s = announce(&mut table, now, fast, block_id, vec![0], &both);
        assert_eq!(
            granted_slots(&s, fast),
            vec![0],
            "the faster announcer wins"
        );

        // The release offers only the parked releasing peer, so nothing is granted.
        let parked = PullPeerState {
            can_pull: false,
            split: true,
            ..pull_state(fast)
        };
        let s = release(&mut table, now, fast, block_id, vec![0], reason, &[parked]);
        assert!(s.outputs.is_empty(), "{reason:?}");
        let late = BlockEvent::PullLate {
            peer: fast,
            block_id,
            stripe: 0,
            slot: 0,
        };
        assert_eq!(s.events.contains(&late), reason == ReleaseReason::Late);

        // The next re-plan offers both announcers.
        let s = table.step(
            now,
            BlockInput::PlanPulls {
                peer: fast,
                block_id,
                stripe: 0,
                peer_states: both.to_vec(),
            },
        );
        let (owner, excluded) = if reason == ReleaseReason::Refused {
            (fast, backup)
        } else {
            (backup, fast)
        };
        assert_eq!(granted_slots(&s, owner), vec![0], "{reason:?}");
        assert!(granted_slots(&s, excluded).is_empty(), "{reason:?}");

        // A second late release of the slot is not late again (bpv1-64).
        if reason == ReleaseReason::Late {
            let s = release(&mut table, now, backup, block_id, vec![0], reason, &both);
            assert!(!s
                .events
                .iter()
                .any(|e| matches!(e, BlockEvent::PullLate { .. })));
        }
        table.assert_invariants();
    }
}

/// bpv1-63, bpv1-89: a pull claim belongs to the session that took the
/// grant. Session 2 of `p` replaces session 1 while session 1 still owes
/// slot 0, and a repair round grants slot 0 to session 2. Session 1's
/// `Refused` release and its `SessionEnded` then free nothing, so the table
/// grants slot 0 to no one else while session 2's `Want` is live.
#[test]
fn a_replaced_sessions_release_keeps_the_replacements_claim() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA4; 32]);
    let (p, q) = (node_id(2), node_id(3));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA4; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    observe(&mut table, t0, q, 40, 1_000_000);
    announce(&mut table, t0, q, block_id, vec![0], &[]);
    let s = announce(&mut table, t0, p, block_id, vec![0], &[pull_state(p)]);
    assert_eq!(granted_slots(&s, p), vec![0], "session 1 claims slot 0");

    let session_2 = PullPeerState {
        session_gen: 2,
        ..pull_state(p)
    };
    let live = [session_2, pull_state(q)];
    let repair = t0 + stall_base(table.paths(), &coding);
    let s = tick(&mut table, repair, &live);
    assert!(s
        .events
        .contains(&BlockEvent::RepairRound { block_id, round: 1 }));
    assert!(
        s.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::GrantPull { peer, session_gen: 2, .. } if *peer == p
        )),
        "the repair round grants slot 0 to session 2: {:?}",
        s.outputs
    );

    let stale = table.step(
        repair,
        BlockInput::ReleaseClaims {
            peer: p,
            session_gen: 1,
            block_id,
            stripe: 0,
            slots: vec![0],
            reason: ReleaseReason::Refused,
            peer_states: live.to_vec(),
        },
    );
    assert!(stale.outputs.is_empty(), "{:?}", stale.outputs);
    let ended = table.step(
        repair,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 1,
            peer_states: live.to_vec(),
        },
    );
    assert!(ended.outputs.is_empty(), "{:?}", ended.outputs);
    table.assert_invariants();

    // Session 2's own failure frees the slot for `q`.
    let failed = table.step(
        repair,
        BlockInput::ReleaseClaims {
            peer: p,
            session_gen: 2,
            block_id,
            stripe: 0,
            slots: vec![0],
            reason: ReleaseReason::Failed,
            peer_states: live.to_vec(),
        },
    );
    assert_eq!(granted_slots(&failed, q), vec![0]);
    table.assert_invariants();
}

/// bpv1-65, bpv1-89: the end of a peer's old session releases that
/// session's claims but keeps the node's path and announcements when a
/// later session of the peer is live, so the table grants the slot to the
/// later session at once. The end of the peer's last session drops them.
#[test]
fn an_old_sessions_end_keeps_a_reconnected_peers_node_facts() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA5; 32]);
    let p = node_id(2);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA5; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    let s = announce(&mut table, t0, p, block_id, vec![0], &[pull_state(p)]);
    assert_eq!(granted_slots(&s, p), vec![0], "session 1 claims slot 0");

    // Session 2 is live when session 1's end reaches the table. Session 1's
    // grant never reached it, so its end releases the claim.
    let session_2 = PullPeerState {
        session_gen: 2,
        ..pull_state(p)
    };
    let ended = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 1,
            peer_states: vec![session_2],
        },
    );
    assert_eq!(
        table.paths().len(),
        1,
        "the reconnected peer keeps its path"
    );
    assert!(
        ended.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::GrantPull { peer, session_gen: 2, .. } if *peer == p
        )),
        "session 2 takes slot 0 from the kept announcement: {:?}",
        ended.outputs
    );

    let last = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 2,
            peer_states: Vec::new(),
        },
    );
    assert!(last.outputs.is_empty(), "{:?}", last.outputs);
    assert_eq!(
        table.paths().len(),
        0,
        "the last session's end drops the path"
    );
    table.assert_invariants();
}

/// decision-24, bpv1-89: pending pushes belong to the session that flagged
/// them. Session 1 of `p` flagged slot 0 and session 2 flagged slot 1.
/// Session 1's end releases slot 0 to `q` and keeps slot 1 pending.
#[test]
fn an_old_sessions_end_releases_only_its_own_pending_pushes() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    assert!(coding.k >= 2);
    let block_id = block::Hash([0xA6; 32]);
    let (p, q) = (node_id(2), node_id(3));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA6; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    observe(&mut table, t0, q, 40, 1_000_000);
    let index = |slot| coding.wire_index(0, slot).unwrap();
    announce(&mut table, t0, q, block_id, vec![index(0), index(1)], &[]);
    for (session_gen, slot) in [(1, 0), (2, 1)] {
        table.step(
            t0,
            BlockInput::PushFlagged {
                peer: p,
                session_gen,
                block_id,
                indices: vec![index(slot)],
                relay: false,
                live: true,
            },
        );
    }

    let session_2 = PullPeerState {
        session_gen: 2,
        ..pull_state(p)
    };
    let ended = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 1,
            peer_states: vec![session_2, pull_state(q)],
        },
    );
    assert_eq!(granted_slots(&ended, q), vec![0], "{:?}", ended.outputs);
    table.assert_invariants();
}

/// decision-24, bpv1-89: a slot that a peer flags again on its live session
/// moves to that session. Session 1 and session 2 of `p` both flag slot 0.
/// Session 1's end keeps slot 0 pending, so `q` is not asked for it.
#[test]
fn a_replacement_sessions_push_flag_survives_the_old_sessions_end() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA7; 32]);
    let (p, q) = (node_id(2), node_id(3));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA7; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    observe(&mut table, t0, q, 40, 1_000_000);
    let index = coding.wire_index(0, 0).unwrap();
    announce(&mut table, t0, q, block_id, vec![index], &[]);
    for session_gen in [1, 2] {
        table.step(
            t0,
            BlockInput::PushFlagged {
                peer: p,
                session_gen,
                block_id,
                indices: vec![index],
                relay: false,
                live: true,
            },
        );
    }

    let session_2 = PullPeerState {
        session_gen: 2,
        ..pull_state(p)
    };
    let ended = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 1,
            peer_states: vec![session_2, pull_state(q)],
        },
    );
    assert!(
        granted_slots(&ended, q).is_empty(),
        "the old session's end dropped the live push: {:?}",
        ended.outputs
    );
    table.assert_invariants();
}

/// bpv1-64, bpv1-89: a slot that moves to the peer's new session keeps the
/// late time it already had. Session 1 of `p` flags slot 0 and session 2
/// flags it again 15 ms later. Slot 0 still turns late at session 1's time.
#[test]
fn a_reflag_on_a_new_session_never_delays_the_push() {
    let coding = Profile::TINY.derive_coding(2_048, 2).unwrap();
    let block_id = block::Hash([0xAA; 32]);
    let p = node_id(2);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xAA; 32]);
    // Slow peers keep the stall interval, and so repair, far off.
    for (peer, rtt) in [(p, 10), (node_id(23), 500), (node_id(24), 500)] {
        observe(&mut table, t0, peer, rtt, 10_000_000);
    }
    let index = coding.wire_index(0, 0).unwrap();
    let flag = |table: &mut BlockTable, at: Instant, session_gen: u64| {
        table.step(
            at,
            BlockInput::PushFlagged {
                peer: p,
                session_gen,
                block_id,
                indices: vec![index],
                relay: false,
                live: true,
            },
        )
    };
    flag(&mut table, t0, 1);
    let late_at = table.next_deadline().expect("the push is pending");
    let reflag_at = t0 + Duration::from_millis(15);
    assert!(reflag_at < late_at, "the reflag comes before the late time");

    flag(&mut table, reflag_at, 2);
    assert_eq!(
        table.next_deadline(),
        Some(late_at),
        "the new session's flag moved the late time"
    );
    let s = tick(&mut table, late_at, &[]);
    assert!(
        s.events.iter().any(|e| matches!(
            e,
            BlockEvent::PullLate { peer, stripe: 0, slot: 0, .. } if *peer == p
        )),
        "{:?}",
        s.events
    );
    assert!(!s
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::RepairRound { .. })));
    table.assert_invariants();
}

/// A push flag that reaches a block after it stopped collecting expects
/// nothing. A retired block's stripe buffers are gone, so the flag leaves
/// the table as it was.
#[test]
fn a_push_flag_for_a_retired_block_is_ignored() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xAC; 32]);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xAC; 32]);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 2 + super::wire::PROPAGATION_DEPTH,
            hash: TEST_TIP_HASH,
        },
    );
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));

    let index = coding.wire_index(0, 0).unwrap();
    flag_push(&mut table, t0, node_id(2), block_id, vec![index], false);
    table.assert_invariants();
}

/// bpv1-89: a flag from a session that is no longer live takes no slot. In
/// either generation order, the live session of `p` flags slot 0 and then
/// the replaced session flags it too. The replaced session's end keeps
/// slot 0 pending, so `q` is asked for it only once the live session ends.
#[test]
fn a_replaced_sessions_late_flag_never_takes_the_live_push() {
    for (live_gen, stale_gen) in [(2, 1), (1, 2)] {
        let coding = Profile::TINY.derive_coding(128, 2).unwrap();
        let block_id = block::Hash([0xAB; 32]);
        let (p, q) = (node_id(2), node_id(3));
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        let t0 = Instant::now();
        admit(&mut table, t0, block_id, coding, [0xAB; 32]);
        observe(&mut table, t0, p, 5, 10_000_000);
        observe(&mut table, t0, q, 40, 1_000_000);
        let index = coding.wire_index(0, 0).unwrap();
        announce(&mut table, t0, q, block_id, vec![index], &[]);
        for (session_gen, live) in [(live_gen, true), (stale_gen, false)] {
            table.step(
                t0,
                BlockInput::PushFlagged {
                    peer: p,
                    session_gen,
                    block_id,
                    indices: vec![index],
                    relay: false,
                    live,
                },
            );
        }

        let live_session = PullPeerState {
            session_gen: live_gen,
            ..pull_state(p)
        };
        let ended = table.step(
            t0,
            BlockInput::SessionEnded {
                peer: p,
                session_gen: stale_gen,
                peer_states: vec![live_session, pull_state(q)],
            },
        );
        assert!(
            granted_slots(&ended, q).is_empty(),
            "session {stale_gen}'s end dropped session {live_gen}'s push: {:?}",
            ended.outputs
        );
        let ended = table.step(
            t0,
            BlockInput::SessionEnded {
                peer: p,
                session_gen: live_gen,
                peer_states: vec![pull_state(q)],
            },
        );
        assert_eq!(granted_slots(&ended, q), vec![0], "{:?}", ended.outputs);
        table.assert_invariants();
    }
}

/// decision-24, bpv1-89: a push flag says nothing about the node, so its
/// session's end leaves the reconnected peer eligible. Session 1 of `p`
/// flagged slot 0, which `p` announced. Session 1's end grants slot 0 to
/// session 2.
#[test]
fn an_ended_push_leaves_the_replacement_session_eligible() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA8; 32]);
    let p = node_id(2);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA8; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    let index = coding.wire_index(0, 0).unwrap();
    announce(&mut table, t0, p, block_id, vec![index], &[]);
    flag_push(&mut table, t0, p, block_id, vec![index], false);

    let session_2 = PullPeerState {
        session_gen: 2,
        ..pull_state(p)
    };
    let ended = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 1,
            peer_states: vec![session_2],
        },
    );
    let grants: Vec<(u64, Vec<u32>)> = ended
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::GrantPull {
                peer,
                session_gen,
                requested,
                ..
            } if *peer == p => Some((*session_gen, requested.iter().collect())),
            _ => None,
        })
        .collect();
    assert_eq!(grants, vec![(2, vec![0])], "{:?}", ended.outputs);
    table.assert_invariants();
}

/// bpv1-89: the table never infers liveness from generation order. Session 1
/// of `p` is live and holds the claim on slot 0; session 2 registered first
/// and ended. Session 2's end keeps session 1's claim and `p`'s node facts.
#[test]
fn an_ended_later_generation_keeps_a_live_earlier_sessions_claim() {
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0xA9; 32]);
    let (p, q) = (node_id(2), node_id(3));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    admit(&mut table, t0, block_id, coding, [0xA9; 32]);
    observe(&mut table, t0, p, 5, 10_000_000);
    observe(&mut table, t0, q, 40, 1_000_000);
    let index = coding.wire_index(0, 0).unwrap();
    let s = announce(&mut table, t0, p, block_id, vec![index], &[pull_state(p)]);
    assert_eq!(granted_slots(&s, p), vec![0]);
    let states = vec![pull_state(p), pull_state(q)];
    let s = announce(&mut table, t0, q, block_id, vec![index], &states);
    assert!(granted_slots(&s, q).is_empty());

    let ended = table.step(
        t0,
        BlockInput::SessionEnded {
            peer: p,
            session_gen: 2,
            peer_states: states,
        },
    );
    assert!(
        granted_slots(&ended, q).is_empty(),
        "the ended session released the live session's claim: {:?}",
        ended.outputs
    );
    assert!(
        table.paths().get(&p).is_some(),
        "the ended session dropped the live peer's path"
    );
    table.assert_invariants();
}

/// Repair rounds repeat every `base × 2^r`,
/// with `base = SLOW_X ×` one part's estimated arrival, until the monotonic
/// deadline, which is the only bound and the only way into fallback. Only the
/// first round releases the body claim, so native block sync races.
#[test]
fn fix15_repair_rounds_repeat_until_the_deadline_falls_back() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xA3; 32]);
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    admit(&mut table, t0, block_id, coding, [0xA3; 32]);
    // A 500 ms median RTT makes the base a little over one second.
    observe(&mut table, t0, node_id(9), 500, 10_000_000);
    let base = stall_base(table.paths(), &coding);
    assert!(base > Duration::from_secs(1) && base < Duration::from_millis(1_100));

    let mut rounds = Vec::new();
    let mut fallback = None;
    let mut releases = Vec::new();
    let mut t = t0;
    while t <= t0 + RECONSTRUCTION_DEADLINE {
        let s = tick(&mut table, t, &[]);
        releases.extend(s.outputs.iter().filter_map(|o| match o {
            BlockOutput::ReleaseBodyClaim { reason, .. } => Some((*reason, t - t0)),
            _ => None,
        }));
        for ev in &s.events {
            match ev {
                BlockEvent::RepairRound { round, .. } => rounds.push((*round, t - t0)),
                BlockEvent::FallbackStarted { reason, .. } => {
                    assert!(fallback.is_none(), "fallback starts once");
                    fallback = Some((*reason, t - t0));
                }
                _ => {}
            }
        }
        table.assert_invariants();
        t += Duration::from_millis(250);
    }

    // Round r starts base × 2^(r−1) after the previous round, within one
    // 250 ms tick: about 1 s, 3 s, 7 s; the 15 s deadline comes before round 4.
    assert_eq!(rounds.len(), 3, "rounds {rounds:?}");
    let mut previous = Duration::ZERO;
    for (at, &(round, t)) in rounds.iter().enumerate() {
        let expected = previous + base * (1u32 << at);
        assert_eq!(usize::from(round), at + 1);
        assert!(
            t >= expected && t < expected + Duration::from_millis(250),
            "round {round} at {t:?}, expected {expected:?}"
        );
        previous = t;
    }
    assert_eq!(
        fallback,
        Some((FallbackReason::Deadline, RECONSTRUCTION_DEADLINE))
    );
    assert_eq!(
        releases,
        vec![(ClaimRelease::Repair, rounds[0].1)],
        "round 1 releases the claim; later rounds and fallback do not"
    );
}

/// fix-25: `GrantPull` carries the RTT and bandwidth its arrival used, and
/// `PartInserted` carries the part's sender and source.
#[test]
fn fix25_pull_and_part_events_carry_path_and_source() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xA4; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x44; 128], 2).unwrap();
    admit(&mut table, t0, block_id, encoded.coding, encoded.part_root);
    let peer = node_id(23);
    observe(&mut table, t0, peer, 40, 2_000_000);
    let s = announce(&mut table, t0, peer, block_id, vec![0], &[pull_state(peer)]);
    assert!(s.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::GrantPull { peer: p, arrival, .. }
            if *p == peer
                && arrival.rtt == Duration::from_millis(40)
                && arrival.rate_bps == 2_000_000
    )));

    let inserted = |table: &mut BlockTable, t: Instant, i: usize, auth: PartAuth| {
        insert(table, t, block_id, &encoded.parts[i], peer, auth)
            .events
            .into_iter()
            .find_map(|e| match e {
                BlockEvent::PartInserted {
                    from_peer, source, ..
                } => Some((from_peer, source)),
                _ => None,
            })
    };
    // Unlisted as a pushed seed, a seed-slot part is a direct copy.
    assert_eq!(
        inserted(&mut table, t0, 0, PartAuth::Seed),
        Some((peer, PartSource::Direct))
    );
    assert_eq!(
        inserted(&mut table, t0, 1, PartAuth::Want(1)),
        Some((peer, PartSource::Pull))
    );
    let base = stall_base(table.paths(), &encoded.coding);
    tick(&mut table, t0 + base, &[]);
    assert_eq!(
        inserted(&mut table, t0 + base, 2, PartAuth::Want(1)),
        Some((peer, PartSource::Repair))
    );
}

/// Templates for one body that arrive during its encode share that encode,
/// and each template id gets its commitment when the encode finishes.
#[test]
fn fix14_templates_during_one_encode_share_it_and_each_get_a_commitment() {
    let local = node_id(1);
    let mut proposer = ProposerState::new(ProposerConfig::new([0x11; 32], local));
    let body = vec![0xAB; 128];
    let body_identity = compute_body_identity(2, &body);

    let mut encodes = Vec::new();
    for t in 1..=3u64 {
        let s = proposer.step(ProposerInput::TemplateBuilt {
            template_id: TemplateId(t),
            body_identity,
            light_client_root: [0u8; 32],
        });
        encodes.extend(s.outputs.iter().filter_map(|o| match o {
            ProposerOutput::StartEncode { work_id, .. } => Some(*work_id),
            _ => None,
        }));
    }
    assert_eq!(encodes.len(), 1, "one encode per body");

    let done = proposer.step(ProposerInput::EncodeDone {
        work_id: encodes[0],
        encoded: encode_body(&Profile::TINY, &body, 2).unwrap(),
        paths: TemplatePaths::default(),
    });
    let mut committed: Vec<u64> = done
        .outputs
        .iter()
        .filter_map(|o| match o {
            ProposerOutput::SetCommitment { template_id, .. } => Some(template_id.0),
            _ => None,
        })
        .collect();
    committed.sort_unstable();
    assert_eq!(committed, vec![1, 2, 3]);
}

/// Block-keyed state exists only for admitting, pending, or admitted
/// blocks. Ten thousand distinct metadata messages that header admission
/// rejects leave nothing behind, and the block's arrival time lives in its
/// table entry.
#[test]
fn fix6_rejected_metadata_leaves_no_state_and_arrival_lives_in_the_entry() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x66; 128], 2).unwrap();
    let sender = node_id(2);
    let mut admissions = Vec::new();
    for i in 0..10_000u32 {
        let mut id = [0xF6; 32];
        id[..4].copy_from_slice(&i.to_le_bytes());
        let envelope = make_envelope(block::Hash(id), encoded.coding, encoded.part_root, sender);
        let s = receive(&mut table, t0, envelope);
        admissions.extend(s.outputs.iter().filter_map(|o| match o {
            BlockOutput::AdmitHeader { work_id, .. } => Some(*work_id),
            _ => None,
        }));
        table.assert_invariants();
    }
    assert!(admissions.len() <= MAX_ADMITTING_META_COUNT);
    for work_id in admissions {
        table.step(
            t0,
            BlockInput::HeaderAdmitted {
                work_id,
                result: HeaderAdmissionResult::LocalError,
            },
        );
    }
    table.assert_invariants();
    assert_eq!(table.admitting_meta_len(), 0);
    assert_eq!(table.pending_meta_len(), 0);
    assert!(table.active_admitted_blocks().is_empty());

    // An admitted block measures its first part from its own `HeaderMeta` arrival.
    let block_id = block::Hash([0xA6; 32]);
    admit(&mut table, t0, block_id, encoded.coding, encoded.part_root);
    let part = encoded.parts[0].clone();
    table
        .charge_part(
            t0 + Duration::from_secs(1),
            &block_id,
            part.index(),
            sender,
            1,
            part.payload().len() as u64,
        )
        .unwrap();
    let s = table.step(
        t0 + Duration::from_secs(3),
        BlockInput::InsertPart {
            block_id,
            part,
            from_peer: sender,
            session_gen: 1,
            auth: PartAuth::Want(1),
            peer_states: Vec::new(),
        },
    );
    assert!(s.events.contains(&BlockEvent::FirstPartStored {
        block_id,
        meta_to_first_part: Duration::from_secs(1),
        first_part_to_stored: Duration::from_secs(2),
    }));
}

/// fix-8: `BlockTable` charges each peer part before proof against the part
/// buffer budget. A refused part never enters the table, a failed proof or a
/// duplicate releases its charge, and retirement releases the rest.
#[test]
fn fix8_part_charge_before_proof_bounds_the_part_buffer() {
    let encoded = encode_body(&Profile::TINY, &[0x88; 128], 2).unwrap();
    let part_len = encoded.parts[0].payload().len() as u64;
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.part_buffer_bytes = 2 * part_len;
    let mut table = BlockTable::new(cfg);
    let t0 = Instant::now();
    let block_id = block::Hash([0xA8; 32]);
    admit(&mut table, t0, block_id, encoded.coding, encoded.part_root);
    let (a, b) = (node_id(31), node_id(32));
    // Each insert follows its own charge, so it charges nothing itself.
    let store = |table: &mut BlockTable, i: usize, from_peer: NodeId| {
        table.step(
            t0,
            BlockInput::InsertPart {
                block_id,
                part: encoded.parts[i].clone(),
                from_peer,
                session_gen: 1,
                auth: PartAuth::Want(1),
                peer_states: Vec::new(),
            },
        );
        table.assert_invariants();
    };

    assert_eq!(
        table.charge_part(t0, &block::Hash([0xEE; 32]), 0, a, 1, part_len),
        Err(PartRefusal::NotAdmitted)
    );
    assert!(table.charge_part(t0, &block_id, 0, a, 1, part_len).is_ok());
    assert!(table.charge_part(t0, &block_id, 1, a, 1, part_len).is_ok());
    assert_eq!(
        table.charge_part(t0, &block_id, 2, a, 1, part_len),
        Err(PartRefusal::LocalCapacity)
    );
    store(&mut table, 2, a);
    assert!(
        table.get_part(&block_id, 2).is_none(),
        "a refused part never enters the table"
    );

    table.step(
        t0,
        BlockInput::ReleasePartCharge {
            block_id,
            index: 1,
            from_peer: a,
            session_gen: 1,
            peer_states: Vec::new(),
        },
    );
    assert_eq!(table.part_buffer_bytes(), part_len, "failed proof releases");

    store(&mut table, 0, a);
    assert!(table.get_part(&block_id, 0).is_some());
    assert_eq!(
        table.part_buffer_bytes(),
        part_len,
        "a stored part keeps its charge"
    );

    assert!(table.charge_part(t0, &block_id, 0, b, 1, part_len).is_ok());
    store(&mut table, 0, b);
    assert_eq!(table.part_buffer_bytes(), part_len, "a duplicate releases");

    assert!(table.charge_part(t0, &block_id, 1, b, 1, part_len).is_ok());
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 2 + super::wire::PROPAGATION_DEPTH,
            hash: TEST_TIP_HASH,
        },
    );
    // The invariants check that a retired block holds no charge.
    table.assert_invariants();
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
}

/// A retired block's tombstone stays until `top` passes it by more than
/// twice the propagation window. Then the table drops it and tells every
/// session to drop its own (`PublishEvictRetired`).
#[test]
fn retired_tombstone_evicts_past_twice_the_window() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let old = block::Hash([0xB5; 32]);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 49,
            hash: TEST_TIP_HASH,
        },
    );
    admit_block(&mut table, t0, old, 50, coding, [0x21; 32]);
    let evicts = |step: &BlockStep| {
        step.outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::PublishEvictRetired { block_id } if *block_id == old))
    };

    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: 50 + PROPAGATION_DEPTH + 1,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(!evicts(&step));
    assert_eq!(table.block_phase(&old), Some(BlockPhase::Retired));

    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: 50 + 2 * PROPAGATION_DEPTH,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(!evicts(&step));
    assert_eq!(table.block_phase(&old), Some(BlockPhase::Retired));

    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: 50 + 2 * PROPAGATION_DEPTH + 1,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(evicts(&step));
    assert_eq!(table.block_phase(&old), None);
    table.assert_invariants();
}

/// Every input that raises `top` retires the blocks it pushes out of
/// the propagation window.
#[test]
fn fix2_raising_top_retires_out_of_window_blocks() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let old = block::Hash([0xB1; 32]);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 49,
            hash: TEST_TIP_HASH,
        },
    );
    admit_block(&mut table, t0, old, 50, coding, [0x21; 32]);

    // Headerchain admits a parent past the window.
    let parent_height = 50 + PROPAGATION_DEPTH + 1;
    let step = table.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xB2; 32]),
            height: parent_height,
        },
    );
    assert!(step.events.contains(&BlockEvent::Retired { block_id: old }));
    assert_eq!(table.block_phase(&old), Some(BlockPhase::Retired));

    // An admitted header proves only that headerchain retained it: a fork
    // or a future-dated header admits too. It moves no window, so a block
    // at the selected height still admits after it.
    table.step(
        t0,
        BlockInput::TipHeight {
            height: parent_height,
            hash: TEST_TIP_HASH,
        },
    );
    let high_height = parent_height + PROPAGATION_DEPTH;
    let high = make_envelope(block::Hash([0xB4; 32]), coding, [0x21; 32], node_id(1));
    let received = receive(&mut table, t0, high);
    let step = header_result(
        &mut table,
        t0,
        &received,
        HeaderAdmissionResult::Admitted {
            height: high_height,
            parent_hash: TEST_TIP_HASH,
        },
    );
    assert!(step
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })));
    let mid = block::Hash([0xB3; 32]);
    admit_block(&mut table, t0, mid, parent_height, coding, [0x21; 32]);
    assert_eq!(table.block_phase(&mid), Some(BlockPhase::Collecting));

    // The verified tip moving past the window retires the blocks below it.
    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: high_height,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(step.events.contains(&BlockEvent::Retired { block_id: mid }));

    table.assert_invariants();
}

/// bpv1-76: while header sync runs far ahead of the verified tip, BPv1 refuses
/// metadata more than `PROPAGATION_DEPTH` above the verified tip without
/// faulting the sender, and admits it once the verified tip catches up.
#[test]
fn bpv1_76_metadata_far_above_the_verified_tip_belongs_to_block_sync() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    // Header sync is near the network tip.
    table.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xC0; 32]),
            height: verified + 200,
        },
    );

    let far = make_envelope(block::Hash([0xC1; 32]), coding, [0x21; 32], node_id(1));
    let received = receive(&mut table, t0, far);
    let step = header_result(
        &mut table,
        t0,
        &received,
        HeaderAdmissionResult::Admitted {
            height: verified + 199,
            parent_hash: TEST_TIP_HASH,
        },
    );
    assert!(!step
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })));
    assert!(
        !step
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::ClosePeer { .. })),
        "a block above the gate is block sync's, not the sender's fault",
    );
    table.assert_invariants();

    // The verified tip catches up to within `PROPAGATION_DEPTH`.
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified + 199 - PROPAGATION_DEPTH,
            hash: TEST_TIP_HASH,
        },
    );
    admit_block(
        &mut table,
        t0,
        block::Hash([0xC2; 32]),
        verified + 199,
        coding,
        [0x21; 32],
    );
    assert_eq!(
        table.block_phase(&block::Hash([0xC2; 32])),
        Some(BlockPhase::Collecting)
    );
    table.assert_invariants();
}

/// bpv1-76: the verified-tip bound gates admission only. A reorg that lowers
/// the verified tip keeps a block admitted above the new bound, and refuses new
/// metadata at that height.
#[test]
fn bpv1_76_a_verified_tip_rollback_keeps_admitted_blocks() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let verified = 100;
    let height = verified + PROPAGATION_DEPTH;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    let admitted = block::Hash([0xE1; 32]);
    admit_block(&mut table, t0, admitted, height, coding, [0x21; 32]);

    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: verified - 2,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(!step
        .events
        .contains(&BlockEvent::Retired { block_id: admitted }));
    assert_eq!(table.block_phase(&admitted), Some(BlockPhase::Collecting));

    let late = make_envelope(block::Hash([0xE2; 32]), coding, [0x21; 32], node_id(1));
    let received = receive(&mut table, t0, late);
    let step = header_result(
        &mut table,
        t0,
        &received,
        HeaderAdmissionResult::Admitted {
            height,
            parent_hash: TEST_TIP_HASH,
        },
    );
    assert!(!step
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::VerifyCommitment { .. })));
    table.assert_invariants();
}

/// bpv1-7: retirement and admission use one propagation window, so a block
/// the window refuses is never kept, and a block it accepts is never retired.
#[test]
fn bpv1_7_retirement_matches_the_admission_window() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 49,
            hash: TEST_TIP_HASH,
        },
    );
    let edge = block::Hash([0xD1; 32]);
    admit_block(&mut table, t0, edge, 50, coding, [0x21; 32]);

    // `top = 50 + PROPAGATION_DEPTH - 1` keeps height 50 in the window.
    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: 50 + PROPAGATION_DEPTH - 1,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(!step
        .events
        .contains(&BlockEvent::Retired { block_id: edge }));
    // At `top = 50 + PROPAGATION_DEPTH`, admission refuses height 50, so it retires.
    let step = table.step(
        t0,
        BlockInput::TipHeight {
            height: 50 + PROPAGATION_DEPTH,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(step
        .events
        .contains(&BlockEvent::Retired { block_id: edge }));
    table.assert_invariants();
}

/// Native block sync committing a `Fallback` block frees its slot, so
/// the next admission evicts nothing.
#[test]
fn fix4_committed_fallback_block_frees_its_slot_without_eviction() {
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.max_concurrent_blocks = 1;
    let mut table = BlockTable::new(cfg);
    let t0 = Instant::now();
    let late = t0 + RECONSTRUCTION_DEADLINE;
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let fallen = block::Hash([0xC1; 32]);
    admit(&mut table, t0, fallen, coding, [0x41; 32]);
    tick(&mut table, late, &[]);
    assert_eq!(table.block_phase(&fallen), Some(BlockPhase::Fallback));

    // An unknown hash changes nothing.
    let step = table.step(
        late,
        BlockInput::FallbackDone {
            block_id: block::Hash([0xCF; 32]),
        },
    );
    assert!(step.events.is_empty() && step.outputs.is_empty());

    let step = table.step(late, BlockInput::FallbackDone { block_id: fallen });
    assert!(step
        .events
        .contains(&BlockEvent::Retired { block_id: fallen }));

    // The next block takes the freed slot; nothing is evicted.
    let next = admit(
        &mut table,
        late,
        block::Hash([0xC2; 32]),
        coding,
        [0x41; 32],
    );
    assert!(
        !next
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::Retired { .. })),
        "admission evicts nothing"
    );
}

/// bpv1-57: block sync commits a block BPv1 still collects. BPv1 can no
/// longer commit it, so it retires at once without faulting a peer: its
/// pulls stop, its claim goes as `Committed`, it records a `Fallback`
/// outcome, and the next block takes its slot without an eviction.
#[test]
fn bpv1_57_a_committed_collecting_block_retires_and_frees_its_slot() {
    let mut cfg = BlockConfig::for_profile(Profile::TINY);
    cfg.max_concurrent_blocks = 1;
    let mut table = BlockTable::new(cfg);
    let t0 = Instant::now();
    let block_id = block::Hash([0xC3; 32]);
    let encoded = encode_body(&Profile::TINY, &[0xC3; 128], 2).unwrap();
    admit(&mut table, t0, block_id, encoded.coding, encoded.part_root);
    insert(
        &mut table,
        t0,
        block_id,
        &encoded.parts[0],
        node_id(2),
        PartAuth::Want(1),
    );

    let step = table.step(t0, BlockInput::FallbackDone { block_id });
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
    assert!(step.events.contains(&BlockEvent::Outcome {
        block_id,
        outcome: BlockOutcome::Fallback,
    }));
    assert!(step.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::ReleaseBodyClaim {
            reason: ClaimRelease::Committed,
            ..
        }
    )));
    assert!(!step
        .outputs
        .iter()
        .any(|o| matches!(o, BlockOutput::ClosePeer { .. })));
    let late = tick(
        &mut table,
        t0 + RECONSTRUCTION_DEADLINE,
        &[pull_state(node_id(3))],
    );
    assert!(late.outputs.is_empty(), "a retired block pulls nothing");

    let next = admit_block(
        &mut table,
        t0,
        block::Hash([0xC4; 32]),
        2,
        encoded.coding,
        encoded.part_root,
    );
    assert!(
        !next
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::Retired { .. })),
        "admission evicts nothing"
    );
    table.assert_invariants();
}

/// bpv1-57: block sync commits a block while its metadata is in admission.
/// No `FallbackDone` can reach a block the table does not hold yet, so the
/// admission records it as retired, without fault and without collecting it.
/// Every session then drops the block's later parts, and a later copy starts
/// no new admission.
#[test]
fn bpv1_57_metadata_for_the_committed_tip_is_retired_at_admission() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xC5; 32]);
    let encoded = encode_body(&Profile::TINY, &[0xC5; 128], 2).unwrap();
    let envelope = make_envelope(block_id, encoded.coding, encoded.part_root, node_id(1));
    let received = receive(&mut table, t0, envelope.clone());
    let admitted = header_result(
        &mut table,
        t0,
        &received,
        HeaderAdmissionResult::Admitted {
            height: 1,
            parent_hash: TEST_TIP_HASH,
        },
    );
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 1,
            hash: block_id,
        },
    );

    let step = commitment_ok(&mut table, t0, &admitted);
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Retired));
    assert!(step.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::PublishRetire { block_id: id, .. } if *id == block_id
    )));
    assert!(!step.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::PublishAdmitted { .. }
            | BlockOutput::ClaimBody { .. }
            | BlockOutput::ClosePeer { .. }
    )));
    let again = receive(&mut table, t0, envelope);
    assert!(
        matches!(
            again.outputs.as_slice(),
            [BlockOutput::MetaRejected { block_id: id, .. }] if *id == block_id
        ),
        "a later copy starts no admission, and its session drops the \
         peer's later data for the block: {:?}",
        again.outputs
    );
    // A forged coding on a retired block's copy closes its sender instead of
    // setting the session's drop counters to the forged part count.
    let mut forged = make_envelope(block_id, encoded.coding, encoded.part_root, node_id(2));
    forged.coding.stripes = u32::MAX;
    let forged = receive(&mut table, t0, forged);
    assert!(
        matches!(
            forged.outputs.as_slice(),
            [BlockOutput::ClosePeer {
                row: Bpv1CloseRow::Row4BadMetaOrCommitment,
                ..
            }]
        ),
        "{:?}",
        forged.outputs
    );
    table.assert_invariants();
}

/// decision-18: a padding source part (`wire_len = 0`) is held from
/// admission. The planner never requests it, and the stripe decodes and
/// assembles once its real parts reach `k`.
#[test]
fn padding_part_is_held_at_admission_and_never_pulled() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0x7A; 32]);
    // 160 bytes at `S = 32`: K = 5 over two stripes of k = 3, so stripe 1's
    // last source slot holds only padding.
    let body: Vec<u8> = (0..160u8).collect();
    let encoded = encode_body(&Profile::TINY, &body, 2).unwrap();
    let coding = encoded.coding;
    assert_eq!((coding.part_bytes, coding.stripes, coding.k), (32, 2, 3));
    let padding = coding.wire_index(1, 2).unwrap();
    assert!(coding.is_padding(padding));
    admit(&mut table, now, block_id, coding, encoded.part_root);

    let peer = node_id(30);
    // One RTT of this peer's transfer covers every part.
    observe(&mut table, now, peer, 50, 10_000_000);
    let states = vec![pull_window(peer, 32)];
    let planned = announce(
        &mut table,
        now,
        peer,
        block_id,
        (0..coding.total_parts().unwrap()).collect(),
        &states,
    );
    let mut requested = Vec::new();
    for o in &planned.outputs {
        if let BlockOutput::GrantPull {
            stripe,
            requested: bm,
            ..
        } = o
        {
            requested.extend(
                (0..coding.n)
                    .filter(|&s| bm.contains(s))
                    .map(|s| (*stripe, s)),
            );
        }
    }
    assert_eq!(requested.iter().filter(|(s, _)| *s == 0).count(), 3);
    assert_eq!(
        requested.iter().filter(|(s, _)| *s == 1).count(),
        2,
        "stripe 1 needs only its two real source parts"
    );
    assert!(!requested.contains(&(1, 2)), "padding is never requested");

    // Stripe 1 reaches `k` with its two real parts and checks with padding as zeros.
    for slot in 0..2 {
        let part = &encoded.parts[(coding.n + slot) as usize];
        insert(&mut table, now, block_id, part, peer, PartAuth::Want(1));
    }
    let job = table.step(
        now,
        BlockInput::PlanPulls {
            peer,
            block_id,
            stripe: 1,
            peer_states: states,
        },
    );
    assert!(job.outputs.is_empty(), "a stripe at k plans nothing");
    table.assert_invariants();
}

/// The `Solved` outputs of a W2 proposer that encoded a `body_bytes` body and
/// solved it with `peers` live.
fn solved_with_paths(
    peers: &[NodeId],
    paths: &PeerPaths,
    body_bytes: usize,
    direct_copies: bool,
) -> Vec<ProposerOutput> {
    let config = ProposerConfig {
        direct_copies,
        ..ProposerConfig::new([0x19; 32], node_id(1))
    };
    solved_with_config(config, peers, paths, body_bytes)
}

/// The `Solved` outputs of a W2 proposer with `config` that encoded a
/// `body_bytes` body and solved it with `peers` live.
fn solved_with_config(
    config: ProposerConfig,
    peers: &[NodeId],
    paths: &PeerPaths,
    body_bytes: usize,
) -> Vec<ProposerOutput> {
    let body = vec![0x5A; body_bytes];
    let (mut proposer, commitment) = encoded_proposer(config, &Profile::W2, &body, [0; 32]);
    let block_id = block::Hash([0x19; 32]);
    let c = commitment.commitment_hash;
    let body_identity = compute_body_identity(2, &body);
    let solved = solve(
        &mut proposer,
        block_id,
        c,
        [0; 32],
        body_identity,
        peers,
        paths,
    );
    assert!(solved.events.contains(&ProposerEvent::Solved { block_id }));
    solved.outputs
}

/// Every pushed seed in `plan` as `(holder, index)`.
fn pushed_seeds(plan: &SeedPlan) -> Vec<(NodeId, u32)> {
    plan.covering
        .iter()
        .filter(|seed| seed.pushed)
        .map(|seed| (seed.peer, seed.index))
        .collect()
}

/// Each seeded neighbour's pushed and other seeds, each increasing.
fn seed_lists(plan: &SeedPlan) -> Vec<(NodeId, Vec<u32>, Vec<u32>)> {
    let seeds: Vec<PlannedSeed> = plan.covering.iter().chain(&plan.direct).copied().collect();
    by_peer(&seeds)
        .into_iter()
        .map(|(peer, seeds)| {
            let (mut pushed, mut other): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
            for seed in seeds {
                if seed.pushed {
                    pushed.push(seed.index);
                } else {
                    other.push(seed.index);
                }
            }
            pushed.sort_unstable();
            other.sort_unstable();
            (peer, pushed, other)
        })
        .collect()
}

/// The most pushed seeds any neighbour holds in one stripe.
fn most_pushed_in_a_stripe(plan: &SeedPlan, coding: &Coding) -> u32 {
    let mut counts: std::collections::HashMap<(NodeId, u32), u32> = Default::default();
    for (peer, index) in pushed_seeds(plan) {
        *counts
            .entry((peer, coding.split_index(index).unwrap().0))
            .or_default() += 1;
    }
    counts.values().copied().max().unwrap_or(0)
}

/// Paths with `rtt`, the proposer's `rate_out` to each peer, and each
/// peer's `rate_in` to the proposer, which stands in for its push rate.
fn plan_paths(peers: &[(NodeId, u64, u64)], rtt: Duration) -> PeerPaths {
    let mut paths = PeerPaths::new();
    for &(peer, rate_out, rate_in) in peers {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(rtt),
                rate_in: Some(rate_in),
                rate_out: Some(rate_out),
                loss_ppm: None,
            },
        );
    }
    paths
}

/// Each neighbour's seeds take their stripes in turn, source seeds before
/// parity seeds, for any stripe count, and the leading stripe rotates
/// across neighbours. The proposer's link once wrote every stripe-0 seed
/// before the first stripe-1 seed, so receivers finished stripe 0 about
/// 100 ms before stripe 1 on 8 MB blocks.
#[test]
fn queue_seeds_takes_stripes_in_turn_for_any_stripe_count() {
    let local = node_id(1);
    for (body_bytes, stripes) in [(64, 1), (200, 2), (480, 4), (1_000, 8)] {
        let encoded = encode_body(&Profile::TINY, &vec![0x5A; body_bytes], 2).unwrap();
        let coding = encoded.coding;
        assert_eq!(coding.stripes, stripes, "{body_bytes} bytes");
        let stripe = |index: u32| coding.split_index(index).unwrap().0;
        let peers: Vec<NodeId> = (2..5).map(node_id).collect();
        let plan = seed_plan(&coding, local, &peers, &PeerPaths::new(), false, false);
        let outputs = queue_seeds(
            block::Hash([0x5A; 32]),
            &coding,
            &plan,
            &encoded.parts,
            |_| Duration::ZERO,
        );
        let mut multi_stripe = [0u32; 2];
        for (output, (peer, planned)) in outputs.iter().zip(by_peer(&plan.covering)) {
            let ProposerOutput::QueueSeeds {
                peer: queued_peer,
                seeds,
                ..
            } = output
            else {
                unreachable!("queue_seeds emits QueueSeeds only");
            };
            assert_eq!(*queued_peer, peer);
            let queued: Vec<u32> = seeds.iter().map(|seed| seed.part.index()).collect();

            let mut expected = Vec::new();
            for (class, turns) in multi_stripe.iter_mut().enumerate() {
                let mut by_stripe = vec![Vec::new(); stripes as usize];
                for seed in &planned {
                    let slot = coding.split_index(seed.index).unwrap().1;
                    if usize::from(slot >= coding.k) == class {
                        by_stripe[stripe(seed.index) as usize].push(seed.index);
                    }
                }
                let lead = *turns % stripes;
                if by_stripe.iter().filter(|s| !s.is_empty()).count() > 1 {
                    *turns += 1;
                }
                for round in 0..by_stripe.iter().map(Vec::len).max().unwrap_or(0) {
                    for turn in 0..stripes {
                        if let Some(&index) =
                            by_stripe[((lead + turn) % stripes) as usize].get(round)
                        {
                            expected.push(index);
                        }
                    }
                }
            }
            assert_eq!(queued, expected, "{stripes} stripes");
        }
        if stripes > 1 {
            assert!(
                multi_stripe.iter().sum::<u32>() > 1,
                "several neighbours hold several stripes"
            );
        }
    }
}

/// A neighbour's source seeds leave before its parity seeds even when the
/// stripe turns would put a parity seed first: the B9 32 MB proposer queued
/// 127 parity parts among its first 496 seeds, which delayed the last
/// stripe's `k`-th seed.
#[test]
fn queue_seeds_puts_parity_after_every_source_seed() {
    let encoded = encode_body(&Profile::TINY, &[0x5A; 200], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 2);
    let peer = node_id(2);
    let seed = |stripe: u32, slot: u32| PlannedSeed {
        peer,
        index: coding.wire_index(stripe, slot).unwrap(),
        pushed: true,
        deal: SeedDeal::One,
    };
    // Stripe 0 has two extra sources. Rotating before separating the
    // classes would queue both parity parts of stripe 1 together.
    let plan = SeedPlan {
        covering: vec![
            seed(0, 0),
            seed(0, 1),
            seed(0, coding.k),
            seed(1, coding.k),
            seed(1, coding.k + 1),
        ],
        ..SeedPlan::default()
    };
    let outputs = queue_seeds(
        block::Hash([0x5A; 32]),
        &coding,
        &plan,
        &encoded.parts,
        |_| Duration::ZERO,
    );
    let [ProposerOutput::QueueSeeds { seeds, .. }] = outputs.as_slice() else {
        unreachable!("one neighbour gets one QueueSeeds");
    };
    let queued: Vec<u32> = seeds.iter().map(|seed| seed.part.index()).collect();
    assert_eq!(
        queued,
        vec![0, 1, coding.k, coding.n + coding.k, coding.n + coding.k + 1]
    );
}

/// decision-19 seed plan: deal-1 pushes every part once within the `n − k`
/// cap, any one neighbour's loss leaves every stripe recoverable (bpv1-67),
/// and no neighbour gets an index twice.
#[test]
fn decision19_seed_plan_pushes_every_part_once_and_survives_one_loss() {
    let local = node_id(1);
    let coding = Profile::TINY.derive_coding(4_000, 2).unwrap();
    let real: Vec<u32> = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .collect();
    let parity = coding.n - coding.k;
    // Widening u32 to usize is lossless on supported targets.
    let enough = coding.n.div_ceil(parity) as usize;
    for count in 1..=6u8 {
        let peers: Vec<NodeId> = (2..2 + count).map(node_id).collect();
        let plan = seed_plan(&coding, local, &peers, &PeerPaths::new(), false, false);
        assert_eq!(plan.holders.len(), peers.len());
        let deal1: Vec<u32> = plan
            .covering
            .iter()
            .filter(|seed| seed.deal == SeedDeal::One)
            .map(|seed| seed.index)
            .collect();
        assert_eq!(deal1, real, "deal-1 gives every part once");
        assert!(most_pushed_in_a_stripe(&plan, &coding) <= parity);
        if peers.len() >= enough {
            assert_eq!(
                pushed_seeds(&plan).len(),
                real.len(),
                "every part is pushed"
            );
        } else {
            // Below `ceil(n / (n − k))` neighbours each fills its cap, and
            // the rest go out as other seeds.
            let pushed = pushed_seeds(&plan);
            for stripe in 0..coding.stripes {
                let in_stripe = |index: &u32| coding.split_index(*index).unwrap().0 == stripe;
                let real_in = real.iter().filter(|i| in_stripe(i)).count();
                // Widening u32 to usize is lossless on supported targets.
                let room = parity as usize * peers.len();
                assert_eq!(
                    pushed.iter().filter(|(_, i)| in_stripe(i)).count(),
                    real_in.min(room)
                );
            }
            assert!(pushed.len() < real.len());
        }
        let lists = seed_lists(&plan);
        for (peer, pushed, other) in &lists {
            assert!(peers.contains(peer));
            let mut all: Vec<u32> = pushed.iter().chain(other).copied().collect();
            all.sort_unstable();
            assert!(
                all.windows(2).all(|w| w[0] < w[1]),
                "a neighbour gets each index once"
            );
            assert!(all.iter().all(|&i| !coding.is_padding(i)));
        }
        if peers.len() >= 2 {
            for lost in &peers {
                for stripe in 0..coding.stripes {
                    let held = (0..coding.n)
                        .filter(|&slot| {
                            let index = coding.wire_index(stripe, slot).unwrap();
                            coding.is_padding(index)
                                || lists.iter().any(|(p, pushed, other)| {
                                    p != lost && (pushed.contains(&index) || other.contains(&index))
                                })
                        })
                        .count() as u32;
                    assert!(
                        held >= coding.k,
                        "losing one neighbour strands stripe {stripe}"
                    );
                }
            }
        }
    }
}

/// Each stripe's even share of pushed seeds:
/// `min(n − k, ceil(real / eligible))` (Adam's finding 2).
fn even_share(coding: &Coding, stripe: u32, eligible: usize) -> u32 {
    // A stripe has at most `MAX_N` parts, so the count fits u32.
    let real = (0..coding.n)
        .filter(|&slot| !coding.is_padding(coding.wire_index(stripe, slot).unwrap()))
        .count() as u32;
    // A test plan has far fewer than u32::MAX neighbours.
    (coding.n - coding.k).min(real.div_ceil(eligible as u32))
}

/// Adam's finding 2: a holder whose push rate is four times the others'
/// fills its even share of every stripe first, and takes no more.
#[test]
fn decision19_a_faster_holder_takes_only_its_even_share() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(1_900_000, 2).unwrap();
    let fast = node_id(2);
    let mut peers = vec![(fast, 1_000_000_000, 40_000_000)];
    peers.extend((3..18).map(|b| (node_id(b), 1_000_000_000, 10_000_000)));
    let paths = plan_paths(&peers, Duration::from_millis(50));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
    let plan = seed_plan(&coding, local, &ids, &paths, false, false);
    assert_eq!(plan.holders.len(), ids.len());
    let pushed = pushed_seeds(&plan);
    for stripe in 0..coding.stripes {
        let cap = even_share(&coding, stripe, ids.len());
        // A stripe has at most `MAX_N` parts, so the count fits u32.
        let in_stripe = |peer: NodeId| {
            pushed
                .iter()
                .filter(|&&(p, i)| p == peer && coding.split_index(i).unwrap().0 == stripe)
                .count() as u32
        };
        assert_eq!(in_stripe(fast), cap, "stripe {stripe}");
        assert!(ids.iter().all(|&peer| in_stripe(peer) <= cap));
    }
}

/// Adam's finding 2: with 32 eligible neighbours, a 2 MB W2 block leaves
/// no neighbour more than 3 pushed seeds of a stripe, and every part is
/// pushed.
#[test]
fn decision19_thirty_two_neighbours_hold_at_most_three_pushed_seeds_a_stripe() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(2_000_000, 2).unwrap();
    let peers: Vec<(NodeId, u64, u64)> = (2..34)
        .map(|b| (node_id(b), 100_000_000, 25_000_000))
        .collect();
    let paths = plan_paths(&peers, Duration::from_millis(50));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
    let plan = seed_plan(&coding, local, &ids, &paths, false, false);
    assert_eq!(plan.holders.len(), 32, "every neighbour is eligible");
    assert!(most_pushed_in_a_stripe(&plan, &coding) <= 3);
    let real = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .count();
    assert_eq!(pushed_seeds(&plan).len(), real, "every part is pushed");
}

proptest! {
    /// Adam's finding 2: whichever `floor((n − k) / cap)` holders withhold
    /// their pushes, the other holders still push at least `k` distinct
    /// parts of every stripe, counting padding as held.
    #[test]
    fn decision19_withholding_holders_never_strand_a_stripe(
        body_bytes in 1_000u64..400_000,
        rates in prop::collection::vec((1u64..=8, 1u64..=8), 1..40),
    ) {
        let local = node_id(1);
        let coding = Profile::W2.derive_coding(body_bytes, 2).unwrap();
        let peers: Vec<(NodeId, u64, u64)> = rates
            .iter()
            .enumerate()
            // At most 40 neighbours, so the index fits u8 past node 1.
            .map(|(i, &(out, push))| (node_id(2 + i as u8), out * 10_000_000, push * 5_000_000))
            .collect();
        let paths = plan_paths(&peers, Duration::from_millis(50));
        let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
        let plan = seed_plan(&coding, local, &ids, &paths, false, false);
        let eligible = plan.holders.len();
        let parity = coding.n - coding.k;
        // Widening u32 to usize is lossless on supported targets.
        prop_assume!(eligible >= coding.n.div_ceil(parity) as usize);
        let pushed = pushed_seeds(&plan);
        for stripe in 0..coding.stripes {
            let cap = even_share(&coding, stripe, eligible);
            // Widening u32 to usize is lossless on supported targets.
            let withheld = (parity / cap) as usize;
            let mut per_holder: Vec<u32> = plan
                .holders
                .iter()
                .map(|h| {
                    // A stripe has at most `MAX_N` parts, so the count fits u32.
                    pushed
                        .iter()
                        .filter(|&&(p, i)| p == h.peer && coding.split_index(i).unwrap().0 == stripe)
                        .count() as u32
                })
                .collect();
            prop_assert!(per_holder.iter().all(|&c| c <= cap));
            // The holders with the most pushed seeds withhold: the worst case.
            per_holder.sort_unstable_by(|a, b| b.cmp(a));
            let kept: u32 = per_holder.iter().skip(withheld).sum();
            // A stripe has at most `MAX_N` parts, so the count fits u32.
            let padding = (0..coding.n)
                .filter(|&slot| coding.is_padding(coding.wire_index(stripe, slot).unwrap()))
                .count() as u32;
            prop_assert!(kept + padding >= coding.k, "stripe {stripe}: {kept} + {padding}");
        }
    }
}

/// 05 §3 "One fast neighbour among slow ones", with feedback: every
/// neighbour may get a direct copy of any part it lacks until it holds `k`
/// parts of the stripe, the closest neighbour's copies come first, and the
/// proposer hands each session its copies with its seeds.
#[test]
fn decision19_each_neighbour_gets_copies_up_to_k_parts_a_stripe() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(1_000_000, 2).unwrap();
    let fast = node_id(2);
    let mut peers = vec![(fast, 100_000_000, 100_000_000)];
    peers.extend((3..9).map(|b| (node_id(b), 5_000_000, 5_000_000)));
    let paths = plan_paths(&peers, Duration::from_millis(40));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
    let plan = seed_plan(&coding, local, &ids, &paths, true, false);
    assert_eq!(plan.direct.first().map(|seed| seed.peer), Some(fast));
    assert!(plan.direct.iter().all(|seed| !seed.pushed));
    for &peer in &ids {
        for stripe in 0..coding.stripes {
            let in_stripe = |seed: &&PlannedSeed| {
                seed.peer == peer && coding.split_index(seed.index).unwrap().0 == stripe
            };
            let seeded: Vec<u32> = plan
                .covering
                .iter()
                .filter(in_stripe)
                .map(|seed| seed.index)
                .collect();
            let copied: Vec<u32> = plan
                .direct
                .iter()
                .filter(in_stripe)
                .map(|seed| seed.index)
                .collect();
            assert!(
                copied.iter().all(|index| !seeded.contains(index)),
                "a direct copy is a part the neighbour lacks"
            );
            // A stripe has at most `MAX_N` parts, so the counts fit u32.
            let real = (0..coding.n)
                .filter(|&slot| !coding.is_padding(coding.wire_index(stripe, slot).unwrap()))
                .count() as u32;
            let (seeded, copied) = (seeded.len() as u32, copied.len() as u32);
            assert_eq!(
                seeded + copied,
                seeded.max(coding.k.min(real)),
                "copies fill stripe {stripe} to k parts"
            );
        }
    }

    // The solve hands each session its copies with its seeds.
    let outputs = solved_with_paths(&ids, &paths, 1_000_000, true);
    let copies: usize = outputs
        .iter()
        .map(|o| match o {
            ProposerOutput::QueueSeeds { copies, .. } => copies.len(),
            _ => 0,
        })
        .sum();
    assert!(copies > 0, "the solve queues direct copies");
}

#[test]
fn default_proposer_seeds_the_mesh_without_direct_copies() {
    let peers: Vec<(NodeId, u64, u64)> = (2..81)
        .map(|id| (node_id(id), 50_000_000, 50_000_000))
        .collect();
    let ids: Vec<NodeId> = peers.iter().map(|peer| peer.0).collect();
    let paths = plan_paths(&peers, Duration::from_millis(40));
    let direct_copies = ProposerConfig::new([0x19; 32], node_id(1)).direct_copies;
    let outputs = solved_with_paths(&ids, &paths, 1_989_000, direct_copies);
    let mut holder_seeds = 0;
    for output in outputs {
        if let ProposerOutput::QueueSeeds { seeds, copies, .. } = output {
            assert!(
                copies.is_empty(),
                "the proposer queues no optional copies by default"
            );
            holder_seeds += seeds.iter().filter(|seed| seed.relay).count();
        }
    }
    assert!(
        holder_seeds > 0,
        "the proposer still sends relay-flagged seeds"
    );
}

/// A block whose body fits one part reaches every neighbour in one hop under
/// each holder policy, with direct copies off. With `source_first_push` one
/// holder can take both parts, and the copies keep the block at every other
/// neighbour if that holder is lost (bpv1-67).
#[test]
fn a_one_part_block_reaches_every_neighbour_in_one_hop() {
    use super::{config::HolderPolicy, proposer::seed_plan_with_holders};
    let local = node_id(1);
    let peers: Vec<(NodeId, u64, u64)> = (2..81)
        .map(|id| (node_id(id), 50_000_000, 50_000_000))
        .collect();
    let paths = plan_paths(&peers, Duration::from_millis(40));
    let ids: Vec<NodeId> = peers.iter().map(|peer| peer.0).collect();
    let coding = Profile::W2.derive_coding(2_000, 3).unwrap();
    assert_eq!((coding.stripes, coding.k), (1, 1));
    for (policy, source_first) in [
        (HolderPolicy::Legacy, false),
        (HolderPolicy::Spread, false),
        (HolderPolicy::Spread, true),
    ] {
        let plan =
            seed_plan_with_holders(&coding, local, &ids, &paths, false, source_first, policy);
        let lists = seed_lists(&plan);
        for &peer in &ids {
            assert!(
                lists
                    .iter()
                    .any(|(p, pushed, other)| *p == peer && pushed.len() + other.len() >= 1),
                "{policy:?}, source first {source_first}: {peer:?} gets the block"
            );
        }
        assert!(
            plan.covering.iter().any(|seed| seed.pushed),
            "holders still push the block onward"
        );
        for copy in &plan.direct {
            assert_eq!((copy.index, copy.pushed), (0, false));
            assert!(
                !plan.covering.iter().any(|seed| seed.peer == copy.peer),
                "only a neighbour the plan seeded nothing gets a copy"
            );
        }
    }
}

/// 05 §3 "Small block, 50 neighbours": nearly every neighbour gets the whole
/// block from the proposer, by its own seeds and direct copies.
#[test]
fn decision19_small_block_reaches_nearly_every_neighbour_whole() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(20_000, 2).unwrap();
    let peers: Vec<(NodeId, u64, u64)> = (2..52)
        .map(|b| (node_id(b), 50_000_000, 50_000_000))
        .collect();
    let paths = plan_paths(&peers, Duration::from_millis(50));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
    let plan = seed_plan(&coding, local, &ids, &paths, true, false);
    let whole = seed_lists(&plan)
        .iter()
        .filter(|(_, pushed, other)| {
            // A stripe has at most `MAX_N` parts, so the count fits u32.
            (0..coding.stripes).all(|stripe| {
                pushed
                    .iter()
                    .chain(other)
                    .filter(|&&i| coding.split_index(i).unwrap().0 == stripe)
                    .count() as u32
                    >= coding.k
            })
        })
        .count();
    assert!(whole >= 45, "{whole} of 50 neighbours get the block whole");
}

/// A stripe's non-padding source parts and its parity parts.
fn source_and_parity(coding: &Coding, stripe: u32) -> (Vec<u32>, Vec<u32>) {
    let index = |slot| coding.wire_index(stripe, slot).unwrap();
    let source = (0..coding.k)
        .map(index)
        .filter(|&i| !coding.is_padding(i))
        .collect();
    let parity = (coding.k..coding.n).map(index).collect();
    (source, parity)
}

/// Checks a `source_first_push` plan: deal-1 gives every part once and
/// pushes only source parts within the even share, one neighbour holds each
/// stripe's parity unpushed, and losing any one neighbour leaves every
/// stripe `k` parts at the others (bpv1-67).
fn assert_source_first_plan(plan: &SeedPlan, coding: &Coding) {
    let real: Vec<u32> = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .collect();
    let mut deal1: Vec<u32> = plan
        .covering
        .iter()
        .filter(|seed| seed.deal == SeedDeal::One)
        .map(|seed| seed.index)
        .collect();
    deal1.sort_unstable();
    assert_eq!(deal1, real, "deal-1 gives every part once");
    // A test plan has far fewer than u32::MAX neighbours.
    let eligible = plan.holders.len() as u32;
    let parity_count = coding.n - coding.k;
    let pushed = pushed_seeds(plan);
    for stripe in 0..coding.stripes {
        let (source, parity) = source_and_parity(coding, stripe);
        let in_stripe = |index: u32| coding.split_index(index).unwrap().0 == stripe;
        let pushed_in: Vec<u32> = pushed
            .iter()
            .map(|&(_, index)| index)
            .filter(|&index| in_stripe(index))
            .collect();
        assert!(
            pushed_in.iter().all(|index| source.contains(index)),
            "stripe {stripe}: only source parts are pushed"
        );
        // A stripe has at most `MAX_N` parts, so the count fits u32.
        let source_count = source.len() as u32;
        let cap = parity_count.min(source_count.div_ceil(eligible));
        // Widening u32 to usize is lossless on supported targets.
        let room = (parity_count * eligible) as usize;
        assert_eq!(pushed_in.len(), source.len().min(room), "stripe {stripe}");
        for holder in &plan.holders {
            let held = pushed
                .iter()
                .filter(|&&(peer, index)| peer == holder.peer && in_stripe(index))
                .count();
            // Widening u32 to usize is lossless on supported targets.
            assert!(held <= cap as usize, "stripe {stripe}: even share");
        }
        let parity_seeds: Vec<&PlannedSeed> = plan
            .covering
            .iter()
            .filter(|seed| seed.deal == SeedDeal::One && parity.contains(&seed.index))
            .collect();
        assert_eq!(parity_seeds.len(), parity.len());
        assert!(parity_seeds.iter().all(|seed| !seed.pushed));
        let reserve = parity_seeds[0].peer;
        assert!(
            parity_seeds.iter().all(|seed| seed.peer == reserve),
            "stripe {stripe}: one neighbour holds the parity"
        );
        if eligible > source_count {
            assert!(
                pushed
                    .iter()
                    .all(|&(peer, index)| peer != reserve || !in_stripe(index)),
                "stripe {stripe}: the parity goes to a neighbour that pushes none of it"
            );
        }
    }
    if plan.holders.len() < 2 {
        return;
    }
    for holder in &plan.holders {
        for stripe in 0..coding.stripes {
            assert!(
                held_after_loss(plan, coding, stripe, &[holder.peer]) >= coding.k,
                "losing one neighbour strands stripe {stripe}"
            );
        }
    }
}

/// The distinct parts of `stripe` that the plan's neighbours outside `lost`
/// hold, counting padding.
fn held_after_loss(plan: &SeedPlan, coding: &Coding, stripe: u32, lost: &[NodeId]) -> u32 {
    let lists = seed_lists(plan);
    // A stripe has at most `MAX_N` parts, so the count fits u32.
    (0..coding.n)
        .filter(|&slot| {
            let index = coding.wire_index(stripe, slot).unwrap();
            coding.is_padding(index)
                || lists.iter().any(|(peer, pushed, other)| {
                    !lost.contains(peer) && (pushed.contains(&index) || other.contains(&index))
                })
        })
        .count() as u32
}

/// The fewest distinct parts of any stripe left at the other neighbours
/// after any two neighbours of the plan are lost.
fn fewest_after_two_losses(plan: &SeedPlan, coding: &Coding) -> u32 {
    let peers: Vec<NodeId> = plan.holders.iter().map(|holder| holder.peer).collect();
    let mut fewest = u32::MAX;
    for (at, &a) in peers.iter().enumerate() {
        for &b in &peers[at + 1..] {
            for stripe in 0..coding.stripes {
                fewest = fewest.min(held_after_loss(plan, coding, stripe, &[a, b]));
            }
        }
    }
    fewest
}

/// `proposer_source_first_push`: a 2 MB W2 block over 79 neighbours pushes
/// its 64 source parts one to a holder, and one neighbour that pushes
/// nothing holds all 22 parity parts. The proposer flags only the source
/// parts for relay.
#[test]
fn source_first_push_plan_pushes_only_source_parts() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(1_989_000, 2).unwrap();
    assert_eq!((coding.stripes, coding.k, coding.n), (1, 64, 86));
    let peers: Vec<(NodeId, u64, u64)> = (2..81)
        .map(|b| (node_id(b), 50_000_000, 50_000_000))
        .collect();
    let paths = plan_paths(&peers, Duration::from_millis(40));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
    let plan = seed_plan(&coding, local, &ids, &paths, false, true);
    assert_eq!(plan.holders.len(), 79, "every neighbour is eligible");
    assert_source_first_plan(&plan, &coding);
    let (source, _) = source_and_parity(&coding, 0);
    assert_eq!(pushed_seeds(&plan).len(), source.len());
    assert_eq!(most_pushed_in_a_stripe(&plan, &coding), 1);

    // The default plan pushes every part.
    let default = seed_plan(&coding, local, &ids, &paths, false, false);
    assert_eq!(pushed_seeds(&default).len(), 86);

    // The solve flags exactly the source parts for relay.
    let config = ProposerConfig {
        source_first_push: true,
        ..ProposerConfig::new([0x19; 32], node_id(1))
    };
    let mut relayed: Vec<u32> = solved_with_config(config, &ids, &paths, 1_989_000)
        .iter()
        .flat_map(|output| match output {
            ProposerOutput::QueueSeeds { seeds, .. } => seeds
                .iter()
                .filter(|seed| seed.relay)
                .map(|seed| seed.part.index())
                .collect(),
            _ => Vec::new(),
        })
        .collect();
    relayed.sort_unstable();
    assert_eq!(relayed, source);
}

/// `proposer_source_first_push` keeps bpv1-67 for any neighbour count: a
/// TINY two-stripe block pushes only source parts, and losing any one
/// neighbour leaves every stripe recoverable.
#[test]
fn source_first_push_plan_survives_one_loss_for_any_neighbour_count() {
    let local = node_id(1);
    let coding = Profile::TINY.derive_coding(256, 5).unwrap();
    assert_eq!(coding.stripes, 2);
    for count in 1..=8u8 {
        let peers: Vec<NodeId> = (2..2 + count).map(node_id).collect();
        let plan = seed_plan(&coding, local, &peers, &PeerPaths::new(), false, true);
        assert_eq!(plan.holders.len(), peers.len());
        assert_source_first_plan(&plan, &coding);
    }
}

/// `Spread` gives each holder at most its even share of a stripe's pushed
/// parts: with more neighbours than pushed parts, one part each, so every
/// stripe's pushed parts go to as many distinct holders. B5 found a
/// near-holder policy without this cap piling three 2 MB-block seeds on each
/// of its nearest holders.
#[test]
fn spread_pushes_one_part_per_holder_per_stripe_when_holders_suffice() {
    use super::{config::HolderPolicy, proposer::seed_plan_with_holders};
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let mut paths = PeerPaths::new();
    for (i, &peer) in peers.iter().enumerate() {
        let i = i as u64;
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(1 + i * 3)),
                rate_in: Some(250_000_000),
                rate_out: Some(250_000_000),
                loss_ppm: Some(0),
            },
        );
    }
    for coding in [
        Profile::W2.derive_coding(1_950_000, 100).unwrap(),
        Profile::W2
            .derive_coding(block::MAX_BLOCK_BYTES, 100)
            .unwrap(),
    ] {
        assert!(coding.k <= peers.len() as u32);
        let spread = seed_plan_with_holders(
            &coding,
            local,
            &peers,
            &paths,
            false,
            true,
            HolderPolicy::Spread,
        );
        assert_source_first_plan(&spread, &coding);
        assert_eq!(most_pushed_in_a_stripe(&spread, &coding), 1);
        for stripe in 0..coding.stripes {
            let in_stripe = |index: u32| coding.split_index(index).unwrap().0 == stripe;
            let pushed: Vec<(NodeId, u32)> = pushed_seeds(&spread)
                .into_iter()
                .filter(|&(_, index)| in_stripe(index))
                .collect();
            let holders: HashSet<NodeId> = pushed.iter().map(|&(peer, _)| peer).collect();
            assert_eq!(holders.len(), pushed.len());
        }
    }
}

/// `Spread` keeps bpv1-67 for any neighbour count, with or without
/// `proposer_source_first_push`: losing any one neighbour leaves every
/// stripe recoverable.
#[test]
fn spread_plan_survives_one_loss_for_any_neighbour_count() {
    use super::{config::HolderPolicy, proposer::seed_plan_with_holders};
    let local = node_id(1);
    let coding = Profile::TINY.derive_coding(256, 5).unwrap();
    let real: Vec<u32> = (0..coding.total_parts().unwrap())
        .filter(|&i| !coding.is_padding(i))
        .collect();
    for count in 1..=8u8 {
        let peers: Vec<NodeId> = (2..2 + count).map(node_id).collect();
        let mut paths = PeerPaths::new();
        for (i, &peer) in peers.iter().enumerate() {
            paths.observe(
                peer,
                PathEstimate {
                    min_rtt: Some(Duration::from_millis(5 + 20 * i as u64)),
                    rate_in: Some(10_000_000),
                    rate_out: Some(10_000_000),
                    loss_ppm: Some(if i % 3 == 0 { 200_000 } else { 0 }),
                },
            );
        }
        let plan = |source_first| {
            seed_plan_with_holders(
                &coding,
                local,
                &peers,
                &paths,
                false,
                source_first,
                HolderPolicy::Spread,
            )
        };
        assert_source_first_plan(&plan(true), &coding);
        let all = plan(false);
        let mut deal1: Vec<u32> = all
            .covering
            .iter()
            .filter(|seed| seed.deal == SeedDeal::One)
            .map(|seed| seed.index)
            .collect();
        deal1.sort_unstable();
        assert_eq!(deal1, real, "deal-1 gives every part once");
        assert!(most_pushed_in_a_stripe(&all, &coding) <= coding.n - coding.k);
        if all.holders.len() >= 2 {
            for holder in &all.holders {
                for stripe in 0..coding.stripes {
                    assert!(
                        held_after_loss(&all, &coding, stripe, &[holder.peer]) >= coding.k,
                        "losing one neighbour strands stripe {stripe}"
                    );
                }
            }
        }
    }
}

proptest! {
    /// `proposer_source_first_push` over random W2 bodies and neighbour
    /// rates: only source parts are pushed, one neighbour holds each
    /// stripe's parity, and bpv1-67 holds.
    #[test]
    fn source_first_push_plan_holds_for_any_body_and_rates(
        body_bytes in 1_000u64..2_000_000,
        rates in prop::collection::vec((1u64..=8, 1u64..=8), 1..80),
    ) {
        let local = node_id(1);
        let coding = Profile::W2.derive_coding(body_bytes, 2).unwrap();
        let peers: Vec<(NodeId, u64, u64)> = rates
            .iter()
            .enumerate()
            // At most 80 neighbours, so the index fits u8 past node 1.
            .map(|(i, &(out, push))| (node_id(2 + i as u8), out * 10_000_000, push * 5_000_000))
            .collect();
        let paths = plan_paths(&peers, Duration::from_millis(50));
        let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();
        let plan = seed_plan(&coding, local, &ids, &paths, false, true);
        assert_source_first_plan(&plan, &coding);
    }
}

/// A full mesh of `count` TINY nodes on equal links, every path measured.
/// Each node in `silent` sends nothing to any node but node 0.
fn equal_full_mesh(count: u8, silent: &[usize]) -> MachineMesh {
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let mut mesh = MachineMesh::new(count, BlockConfig::for_profile(Profile::TINY));
    let link = LinkProfile::new(Duration::from_millis(20), 1_000_000);
    let estimate = Some(PathEstimate {
        min_rtt: Some(Duration::from_millis(40)),
        rate_in: Some(1_000_000),
        rate_out: Some(1_000_000),
        loss_ppm: None,
    });
    let out = |from: usize, to: usize| {
        if silent.contains(&from) && to != 0 {
            link.silent()
        } else {
            link
        }
    };
    let count = usize::from(count);
    for a in 0..count {
        for b in a + 1..count {
            mesh.connect(a, b, out(a, b), out(b, a), peer_cfg, estimate, estimate);
        }
    }
    mesh
}

/// Proposes a TINY two-stripe block from mesh node `proposer`. Each
/// `block_id` gets its own body, so two blocks never share a part root.
fn propose_tiny_block(mesh: &mut MachineMesh, proposer: usize, block_id: block::Hash) -> Coding {
    let encoded = encode_body(&Profile::TINY, &[block_id.0[0]; 256], 5).unwrap();
    assert_eq!(encoded.coding.stripes, 2);
    let envelope = make_envelope(
        block_id,
        encoded.coding,
        encoded.part_root,
        mesh.nodes[proposer].id,
    );
    mesh.propose(proposer, envelope, encoded.parts);
    encoded.coding
}

/// The kinds of the stripe jobs `node` started for `block_id`, in order.
fn stripe_job_kinds(mesh: &MachineMesh, node: usize, block_id: &block::Hash) -> Vec<StripeJob> {
    mesh.nodes[node]
        .stripe_jobs
        .iter()
        .filter(|(b, ..)| b == block_id)
        .map(|&(.., kind)| kind)
        .collect()
}

/// decision-10 with `proposer_source_first_push`: holders flag only source
/// parts, and every node the proposer sent no parity reaches `k` on each
/// stripe with its source parts and takes the systematic fast path. Under
/// the default plan the same mesh decodes.
#[test]
fn source_first_push_mesh_takes_the_systematic_fast_path() {
    let block_id = block::Hash([0x07; 32]);
    let run = |source_first_push: bool| {
        let mut mesh = equal_full_mesh(8, &[]);
        mesh.nodes[0].source_first_push = source_first_push;
        let coding = propose_tiny_block(&mut mesh, 0, block_id);
        let start = mesh.now;
        mesh.run_until(start + Duration::from_secs(5));
        mesh.assert_honest_links_open();
        for node in 0..8 {
            assert!(mesh.verified(node, &block_id), "node {node} assembled");
        }
        (mesh, coding)
    };

    let (mesh, coding) = run(true);
    let is_parity = |index: &u32| coding.split_index(*index).unwrap().1 >= coding.k;
    let mut fast = 0;
    for node in 1..8 {
        for peer in (1..8).filter(|&peer| peer != node) {
            assert!(
                !mesh.flagged(node, peer, &block_id).iter().any(is_parity),
                "node {node} pushed parity"
            );
        }
        if mesh.sent_parts(0, node, &block_id).iter().any(is_parity) {
            continue;
        }
        let kinds = stripe_job_kinds(&mesh, node, &block_id);
        assert_eq!(kinds, [StripeJob::Check; 2], "node {node} decoded");
        fast += 1;
    }
    // One neighbour holds each stripe's parity.
    assert!(fast >= 5, "{fast} of 7 nodes took the fast path");

    let (mesh, _) = run(false);
    let decoded = (1..8)
        .filter(|&node| stripe_job_kinds(&mesh, node, &block_id).contains(&StripeJob::Decode))
        .count();
    assert!(decoded > 0, "the default plan decodes");
}

/// `proposer_source_first_push` trades the withholding margin. A holder
/// that pushes nothing costs the default plan no time, since the others
/// push `k` parts anyway. Under the source-first plan every other node
/// still assembles, but only after it pulls the withheld source parts,
/// once a parity holder has decoded and announced them.
#[test]
fn source_first_push_mesh_recovers_from_a_withholding_holder() {
    let block_id = block::Hash([0x08; 32]);
    let coding = Profile::TINY.derive_coding(256, 5).unwrap();
    // The slowest node's assembly time, with the holder of the plan's first
    // pushed seed withholding when `withhold` is set, and the withheld parts.
    let run = |source_first_push: bool, withhold: bool| {
        let plan_mesh = equal_full_mesh(8, &[]);
        let peers: Vec<NodeId> = (1..8).map(|node| plan_mesh.nodes[node].id).collect();
        let plan = seed_plan(
            &coding,
            plan_mesh.nodes[0].id,
            &peers,
            plan_mesh.nodes[0].table.paths(),
            false,
            source_first_push,
        );
        let (holder, _) = pushed_seeds(&plan)[0];
        let withholder = (1..8)
            .find(|&node| plan_mesh.nodes[node].id == holder)
            .unwrap();
        let withheld: Vec<u32> = pushed_seeds(&plan)
            .into_iter()
            .filter(|&(peer, _)| peer == holder)
            .map(|(_, index)| index)
            .collect();

        let mut mesh = equal_full_mesh(
            8,
            if withhold {
                std::slice::from_ref(&withholder)
            } else {
                &[]
            },
        );
        mesh.nodes[0].source_first_push = source_first_push;
        propose_tiny_block(&mut mesh, 0, block_id);
        let start = mesh.now;
        mesh.run_until(start + Duration::from_secs(5));
        let others: Vec<usize> = (1..8).filter(|&node| node != withholder).collect();
        let slowest = others
            .iter()
            .map(|&node| {
                let at = mesh.nodes[node].verified.get(&block_id);
                *at.unwrap_or_else(|| panic!("node {node} assembled")) - start
            })
            .max()
            .unwrap();
        (mesh, others, withheld, slowest)
    };

    let (_, _, _, honest) = run(false, false);
    let (_, _, _, default_withheld) = run(false, true);
    assert_eq!(
        default_withheld, honest,
        "the default plan absorbs one withholder"
    );

    let (_, _, _, honest) = run(true, false);
    let (mesh, others, withheld, slowest) = run(true, true);
    assert!(slowest > honest, "{slowest:?} vs {honest:?}");
    for node in others {
        for &index in &withheld {
            let pulled = mesh.nodes[node].block_events.iter().any(|(_, event)| {
                matches!(
                    event,
                    BlockEvent::PartInserted { block_id: b, index: i, first: true, source: PartSource::Pull | PartSource::Repair, .. }
                        if *b == block_id && *i == index
                )
            });
            let decoded = stripe_job_kinds(&mesh, node, &block_id).contains(&StripeJob::Decode);
            assert!(pulled || decoded, "node {node} recovered part {index}");
        }
    }
}

/// F-997: bpv1-67 promises that the other neighbours keep `k` parts of a
/// stripe after one loss, and both plans keep it. The default deal-1 also
/// survives two losses through its even share. The source-first plan gives
/// that margin up: on a 2 MB W2 block over 79 neighbours, losing the parity
/// holder and one source holder leaves the others `k - 1` parts.
#[test]
fn source_first_push_plan_trades_the_two_loss_margin() {
    let local = node_id(1);
    let coding = Profile::W2.derive_coding(1_989_000, 2).unwrap();
    assert_eq!((coding.stripes, coding.k, coding.n), (1, 64, 86));
    let peers: Vec<(NodeId, u64, u64)> = (2..81)
        .map(|b| (node_id(b), 50_000_000, 50_000_000))
        .collect();
    let paths = plan_paths(&peers, Duration::from_millis(40));
    let ids: Vec<NodeId> = peers.iter().map(|p| p.0).collect();

    // The default cap is min(22, ceil(86 / 79)) = 2, so any 11 holders
    // withhold at most 22 parts.
    let default = seed_plan(&coding, local, &ids, &paths, false, false);
    assert_eq!(most_pushed_in_a_stripe(&default, &coding), 2);
    assert_eq!(fewest_after_two_losses(&default, &coding), coding.n - 4);

    let plan = seed_plan(&coding, local, &ids, &paths, false, true);
    assert_eq!(fewest_after_two_losses(&plan, &coding), coding.k - 1);
}

/// F-997: when the source-first plan loses a stripe's parity holder and one
/// of its source holders before they relay, no other neighbour can reach
/// `k` parts of the stripe. The others repair from the proposer through its
/// `BlockDone` (decision-20) and still assemble.
#[test]
fn source_first_push_mesh_repairs_from_the_proposer_after_two_losses() {
    let block_id = block::Hash([0x0B; 32]);
    let coding = Profile::TINY.derive_coding(256, 5).unwrap();
    let plan_mesh = equal_full_mesh(8, &[]);
    let node_of = |peer: NodeId| {
        (1..8)
            .find(|&node| plan_mesh.nodes[node].id == peer)
            .unwrap()
    };
    let peers: Vec<NodeId> = (1..8).map(|node| plan_mesh.nodes[node].id).collect();
    let plan = seed_plan(
        &coding,
        plan_mesh.nodes[0].id,
        &peers,
        plan_mesh.nodes[0].table.paths(),
        false,
        true,
    );
    // A parity holder and a source holder whose loss strands a stripe.
    let lost = peers
        .iter()
        .flat_map(|&a| peers.iter().map(move |&b| (a, b)))
        .find(|&(a, b)| {
            a < b
                && (0..coding.stripes)
                    .any(|stripe| held_after_loss(&plan, &coding, stripe, &[a, b]) < coding.k)
        })
        .expect("two losses strand a stripe");
    let lost = [node_of(lost.0), node_of(lost.1)];

    let mut mesh = equal_full_mesh(8, &lost);
    mesh.nodes[0].source_first_push = true;
    propose_tiny_block(&mut mesh, 0, block_id);
    let start = mesh.now;
    mesh.run_until(start + Duration::from_secs(5));
    let proposer = mesh.nodes[0].id;
    let mut from_proposer = 0;
    for node in (1..8).filter(|node| !lost.contains(node)) {
        assert!(mesh.verified(node, &block_id), "node {node} assembled");
        let repairs: Vec<NodeId> = mesh.nodes[node]
            .block_events
            .iter()
            .filter_map(|(_, event)| match event {
                BlockEvent::PartInserted {
                    block_id: b,
                    first: true,
                    from_peer,
                    source: PartSource::Repair,
                    ..
                } if *b == block_id => Some(*from_peer),
                _ => None,
            })
            .collect();
        assert!(!repairs.is_empty(), "node {node} repaired");
        from_proposer += usize::from(repairs.contains(&proposer));
    }
    // A node whose repair round runs later may repair from a node that the
    // proposer already repaired.
    assert!(from_proposer > 0, "a node repaired from the proposer");
}

/// `proposer_source_first_push` is local to the proposer: in one mesh, a
/// block from an opted-in proposer and a block from a default proposer both
/// reach every node.
#[test]
fn source_first_push_mixed_proposers_both_deliver() {
    let mut mesh = equal_full_mesh(8, &[]);
    mesh.nodes[0].source_first_push = true;
    let first = block::Hash([0x09; 32]);
    let second = block::Hash([0x0A; 32]);
    propose_tiny_block(&mut mesh, 0, first);
    let start = mesh.now;
    mesh.run_until(start + Duration::from_secs(5));
    propose_tiny_block(&mut mesh, 1, second);
    let start = mesh.now;
    mesh.run_until(start + Duration::from_secs(5));
    mesh.assert_honest_links_open();
    for node in 0..8 {
        for block_id in [first, second] {
            assert!(
                mesh.verified(node, &block_id),
                "node {node} assembled {block_id}"
            );
        }
    }
}

#[test]
fn source_first_push_is_off_by_default() {
    assert!(!ZakuraBpv1Config::default().proposer_source_first_push);
    assert!(!ProposerConfig::new([0; 32], node_id(1)).source_first_push);
}

/// Plan 15 Fix 2.1: an 8 MB block's 164 pushed parts over 79 holders
/// under a balanced `Spread`. 73 holders push 2 parts, one per stripe, and
/// 6 push 3. The per-stripe cap alone let near holders push 4. Every stripe
/// still survives the loss of any one holder (deal-2).
#[test]
fn spread_balance_per_block_pushes_two_parts_per_holder() {
    use super::{
        config::HolderPolicy,
        proposer::{seed_plan_with_options, SpreadOptions},
    };
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let mut paths = PeerPaths::new();
    for (i, &peer) in peers.iter().enumerate() {
        let i = i as u64;
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(1 + i * 2)),
                rate_in: Some(250_000_000),
                rate_out: Some(250_000_000),
                loss_ppm: Some(0),
            },
        );
    }
    let plan = |coding: &Coding| {
        seed_plan_with_options(
            coding,
            local,
            &peers,
            &paths,
            false,
            false,
            HolderPolicy::Spread,
            SpreadOptions::default(),
        )
    };
    if Profile::W2.max_block_bytes >= 32_000_000 {
        let large = Profile::W2.derive_coding(32_000_000, 144).unwrap();
        let wide = plan(&large);
        assert_eq!(wide.audit.active_holders, 79);
        assert_eq!(wide.audit.max_pushed_per_block, 9);
    }
    if Profile::W2.max_block_bytes < 8_000_000 {
        return;
    }
    let coding = Profile::W2.derive_coding(122 * 65_536, 100).unwrap();
    let per_holder = |plan: &SeedPlan| {
        let mut counts: std::collections::HashMap<NodeId, Vec<u32>> = Default::default();
        for (peer, index) in pushed_seeds(plan) {
            counts
                .entry(peer)
                .or_default()
                .push(coding.split_index(index).unwrap().0);
        }
        counts
    };
    let balanced_plan = plan(&coding);
    let balanced = per_holder(&balanced_plan);
    assert_eq!(pushed_seeds(&balanced_plan).len(), 164);
    assert_eq!(balanced.len(), 79, "every holder pushes");
    let twos: Vec<_> = balanced.values().filter(|s| s.len() == 2).collect();
    let threes = balanced.values().filter(|s| s.len() == 3).count();
    assert_eq!((twos.len(), threes), (73, 6), "{balanced:?}");
    assert!(balanced.values().all(|stripes| stripes.len() <= 3));
    for stripes in twos {
        let mut stripes = stripes.clone();
        stripes.sort_unstable();
        assert_eq!(stripes, vec![0, 1], "a 2-part holder pushes one per stripe");
    }
    assert!(most_pushed_in_a_stripe(&balanced_plan, &coding) <= 2);
    for stripe in 0..coding.stripes {
        for &lost in &peers {
            assert!(held_after_loss(&balanced_plan, &coding, stripe, &[lost]) >= coding.k);
        }
    }
}

/// decision-21: `transfer = max(t_last − t_sent − min_rtt, t_last − t_first)`;
/// `bw` is the larger of the samples' recency-weighted rate and `rate_in`,
/// and one fast response lifts the pull cap.
#[test]
fn decision21_rate_samples_set_bw_and_lift_the_pull_cap() {
    let t0 = Instant::now();
    let peer = node_id(40);
    let mut paths = PeerPaths::new();
    paths.observe(
        peer,
        PathEstimate {
            min_rtt: Some(Duration::from_millis(100)),
            rate_in: Some(100_000),
            rate_out: None,
            loss_ppm: None,
        },
    );
    // 1 MB over 200 ms after one RTT: 1 MB / 100 ms = 10 MB/s.
    let sample = |at: Instant, bytes: u64| super::paths::RateSample {
        bytes,
        sent_at: at,
        first_at: at + Duration::from_millis(150),
        last_at: at + Duration::from_millis(200),
    };
    assert_eq!(paths.record_sample(peer, sample(t0, 1_000_000)), 10_000_000);
    let arrival = paths.pull_arrival(&peer, 0, 1, t0);
    assert_eq!(
        arrival.rate_bps, 10_000_000,
        "bw is the max of samples and rate_in"
    );
    // A lower sample moves the rate a quarter of the way down.
    assert_eq!(paths.record_sample(peer, sample(t0, 100_000)), 1_000_000);
    assert_eq!(paths.pull_arrival(&peer, 0, 1, t0).rate_bps, 7_750_000);
    // When the second term dominates: first and last 500 ms apart.
    let slow = super::paths::RateSample {
        bytes: 1_000_000,
        sent_at: t0,
        first_at: t0 + Duration::from_millis(100),
        last_at: t0 + Duration::from_millis(600),
    };
    assert_eq!(paths.record_sample(node_id(41), slow), 2_000_000);
    // Two windows later the old samples have expired; rate_in remains.
    let later = t0 + super::paths::RATE_WINDOW * 3;
    paths.record_sample(peer, sample(later, 10_000));
    assert_eq!(paths.pull_arrival(&peer, 0, 1, later).rate_bps, 100_000);
    // The session end drops the samples with the entry (bpv1-65).
    paths.remove(&peer);
    assert!(paths.get(&peer).is_none());

    // In the table, one fast response lifts the peer's cap.
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    let block_id = block::Hash([0xF1; 32]);
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    let part = u64::from(coding.part_bytes);
    admit(&mut table, t0, block_id, coding, [0xF1; 32]);
    observe(&mut table, t0, peer, 100, part);
    let states = vec![pull_window(peer, 64)];
    let s = announce(
        &mut table,
        t0,
        peer,
        block_id,
        (0..coding.k).collect(),
        &states,
    );
    assert_eq!(granted_slots(&s, peer).len(), 2, "the 2-part floor");
    table.step(
        t0,
        BlockInput::RateSample {
            peer,
            sample: sample(t0, 10 * part),
        },
    );
    let s = release(
        &mut table,
        t0,
        peer,
        block_id,
        vec![0, 1],
        ReleaseReason::Refused,
        &states,
    );
    assert!(
        granted_slots(&s, peer).is_empty(),
        "a refusal must not immediately repeat the grant"
    );
    let s = tick(&mut table, t0, &states);
    assert_eq!(
        granted_slots(&s, peer).len(),
        20,
        "2 x 100 parts/s x 100 ms after one fast response"
    );
    table.assert_invariants();
}

/// bpv1-28: a part outside the stripe's claims drops the excess claims, so
/// held + claims never exceeds `k`.
#[test]
fn unclaimed_arrival_drops_excess_claims() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xC1; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x5C; 128], 2).unwrap();
    let coding = encoded.coding;
    admit(&mut table, now, block_id, coding, encoded.part_root);
    let peers: Vec<NodeId> = (50..54).map(node_id).collect();
    let states: Vec<PullPeerState> = peers.iter().map(|&p| pull_state(p)).collect();
    let source: Vec<u32> = (0..coding.k).collect();
    let mut granted = 0;
    for &peer in &peers {
        let s = announce(&mut table, now, peer, block_id, source.clone(), &states);
        granted += peers
            .iter()
            .map(|&p| granted_slots(&s, p).len())
            .sum::<usize>();
    }
    // Padding parts are held from admission (decision-18).
    let padding = (0..coding.n).filter(|&i| coding.is_padding(i)).count();
    assert_eq!(
        (granted + padding) as u32,
        coding.k,
        "held padding and claims fill the stripe"
    );
    // A parity part nobody claimed arrives.
    let parity = coding.wire_index(0, coding.k).unwrap();
    insert(
        &mut table,
        now,
        block_id,
        &encoded.parts[parity as usize],
        node_id(60),
        PartAuth::Want(1),
    );
    table.assert_invariants();
}

/// decision-24: flagged pushes are pending claims held by the holder, so no
/// one is asked for them until they turn late; the late rule then releases
/// each once and names the holder. The late batch is one miss (F-1011).
#[test]
fn decision24_flagged_pushes_wait_for_late_then_release_once() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xD5; 32]);
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    admit(&mut table, now, block_id, coding, [0xD5; 32]);
    let holder = node_id(21);
    let other = node_id(22);
    let states = vec![pull_state(holder), pull_state(other)];
    // Two slow neighbours lift the median, so the 170 ms holder deadline
    // still expires before repair starts at about 510 ms.
    for (peer, rtt) in [
        (holder, 10),
        (other, 10),
        (node_id(23), 500),
        (node_id(24), 500),
    ] {
        observe(&mut table, now, peer, rtt, 10_000_000);
    }
    flag_push(&mut table, now, holder, block_id, vec![0, 1], false);
    let s = announce(&mut table, now, other, block_id, vec![0, 1], &states);
    assert!(
        granted_slots(&s, other).is_empty(),
        "a flagged push is pulled before it is late"
    );
    table.assert_invariants();

    // Repair rounds re-plan on their own, so count grants until the first one.
    let mut late = Vec::new();
    let mut push_late = 0;
    let mut misses_at_late = None;
    let mut granted = Vec::new();
    for ms in (10..1_000).step_by(10) {
        let s = tick(&mut table, now + Duration::from_millis(ms), &states);
        if s.events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { .. }))
        {
            break;
        }
        for e in &s.events {
            match e {
                BlockEvent::PullLate { peer, slot, .. } if *peer == holder => late.push(*slot),
                BlockEvent::PushLate { peer, .. } if *peer == holder => {
                    push_late += 1;
                    misses_at_late = Some(table.paths().decayed_misses_milli(&holder));
                }
                _ => {}
            }
        }
        assert!(
            granted_slots(&s, holder).is_empty(),
            "the holder is never asked for a part it pushes"
        );
        granted.extend(granted_slots(&s, other));
        table.assert_invariants();
    }
    assert_eq!(late, vec![0, 1], "each push turns late once");
    assert_eq!(push_late, 1, "one PushLate per late holder");
    assert_eq!(
        misses_at_late,
        Some(1_000),
        "two late slots and their PushLate count as one miss"
    );
    // The pull cap may hold the second slot until the first arrives.
    assert!(!granted.is_empty() && granted.iter().all(|s| *s <= 1));
    let mut once = granted.clone();
    once.sort_unstable();
    once.dedup();
    assert_eq!(once.len(), granted.len(), "a late push is granted once");
}

/// bpv1-64: each flagged push turns late at its own time. A holder that
/// keeps flagging new indices never delays the release of one it withholds.
#[test]
fn decision24_later_flags_never_delay_a_withheld_push() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xDB; 32]);
    let coding = Profile::TINY.derive_coding(2_048, 2).unwrap();
    admit(&mut table, now, block_id, coding, [0xDB; 32]);
    let holder = node_id(21);
    let states = vec![pull_state(holder), pull_state(node_id(22))];
    // Slow peers keep the stall interval, and so repair, far off.
    for (peer, rtt) in [(holder, 10), (node_id(23), 500), (node_id(24), 500)] {
        observe(&mut table, now, peer, rtt, 10_000_000);
    }
    let flag = |table: &mut BlockTable, at: Instant, stripe: u32| {
        flag_push(
            table,
            at,
            holder,
            block_id,
            vec![coding.wire_index(stripe, 0).unwrap()],
            false,
        );
    };
    // The holder flags stripe 0's first part and withholds it, then flags
    // one more stripe every 10 ms.
    flag(&mut table, now, 0);
    let mut released_at = None;
    for (i, ms) in (10..300).step_by(10).enumerate() {
        let at = now + Duration::from_millis(ms);
        let stripe = 1 + i as u32 % (coding.stripes - 1);
        flag(&mut table, at, stripe);
        let s = tick(&mut table, at, &states);
        if s.events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { .. }))
        {
            break;
        }
        if s.events.iter().any(|e| {
            matches!(e, BlockEvent::PullLate { peer, stripe: 0, slot: 0, .. } if *peer == holder)
        }) {
            released_at = Some(ms);
            break;
        }
        table.assert_invariants();
    }
    // The original flag's 10 ms RTT sets its 170 ms holder deadline.
    // Later flags leave that deadline unchanged.
    assert_eq!(released_at, Some(2 * 10 + 150));
}

/// bpv1-71: a pushed seed goes on from whichever source delivered it first:
/// the proposer, a push, a pull, or a checked stripe's regeneration. Any
/// other part is only announced.
#[test]
fn decision24_pushed_seeds_go_on_from_any_source() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xD6; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x46; 128], 2).unwrap();
    let coding = encoded.coding;
    let proposer = node_id(1);
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    // Stripe 0's slots 2 and its last parity slot are this node's pushed seeds.
    let wire = |slot: u32| coding.wire_index(0, slot).unwrap();
    let parity = wire(coding.n - 1);
    flag_push(
        &mut table,
        t0,
        proposer,
        block_id,
        vec![wire(2), parity],
        true,
    );
    flag_push(&mut table, t0, proposer, block_id, vec![wire(1)], false);
    let insert_slot = |table: &mut BlockTable, slot: u32, from_peer: NodeId, auth: PartAuth| {
        insert(
            table,
            t0,
            block_id,
            &encoded.parts[wire(slot) as usize],
            from_peer,
            auth,
        )
    };
    let source_and_push = |s: &BlockStep| {
        let source = s.events.iter().find_map(|e| match e {
            BlockEvent::PartInserted { source, .. } => Some(*source),
            _ => None,
        });
        let push = s.outputs.iter().find_map(|o| match o {
            BlockOutput::PartReady { push, .. } => Some(*push),
            _ => None,
        });
        (source, push)
    };
    assert_eq!(
        source_and_push(&insert_slot(&mut table, 0, node_id(5), PartAuth::Want(1))),
        (Some(PartSource::Pull), Some(false))
    );
    assert_eq!(
        source_and_push(&insert_slot(&mut table, 1, proposer, PartAuth::Seed)),
        (Some(PartSource::Direct), Some(false))
    );
    // The pushed seed arrives by push from another holder before the
    // proposer's copy: it still goes on.
    assert_eq!(
        source_and_push(&insert_slot(&mut table, 2, node_id(5), PartAuth::Push)),
        (Some(PartSource::Push), Some(true))
    );
    // Slot 3 completes the stripe's `k` source parts and starts the check.
    let s = insert_slot(&mut table, 3, node_id(6), PartAuth::Want(2));
    assert_eq!(source_and_push(&s), (Some(PartSource::Pull), Some(false)));
    let work_id = s
        .outputs
        .iter()
        .find_map(|o| match o {
            BlockOutput::StartStripeJob { work_id, .. } => Some(*work_id),
            _ => None,
        })
        .expect("the stripe reached k");
    // The pushed parity seed never arrived; the check regenerates it.
    let checked = table.step(
        t0,
        BlockInput::StripeJobDone {
            work_id,
            block_id,
            stripe: 0,
            result: Ok((0..coding.n)
                .map(|slot| encoded.parts[wire(slot) as usize].clone())
                .collect()),
        },
    );
    let ready: Vec<(Vec<u32>, bool)> = checked
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::PartReady { indices, push, .. } => Some((indices.clone(), *push)),
            _ => None,
        })
        .collect();
    let regenerated: Vec<u32> = (coding.k..coding.n - 1).map(wire).collect();
    assert_eq!(ready, vec![(regenerated, false), (vec![parity], true)]);
    table.assert_invariants();

    // A pushed seed held before the proposer's lists arrive goes on then.
    let block_id = block::Hash([0xDD; 32]);
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    let s = insert(
        &mut table,
        t0,
        block_id,
        &encoded.parts[0],
        node_id(5),
        PartAuth::Want(3),
    );
    assert_eq!(source_and_push(&s), (Some(PartSource::Pull), Some(false)));
    let listed = flag_push(&mut table, t0, proposer, block_id, vec![0], true);
    let ready: Vec<(Vec<u32>, bool)> = listed
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::PartReady { indices, push, .. } => Some((indices.clone(), *push)),
            _ => None,
        })
        .collect();
    assert_eq!(ready, vec![(vec![0], true)]);
    table.assert_invariants();
}

/// A relay flag that reaches the table after the block's other parts made it
/// assemblable still relays the seeds this holder holds. The urgent lane
/// lets inserts overtake the flag, so the block can be `Verifying` by then.
#[test]
fn a_relay_flag_after_assembly_still_relays_the_held_seeds() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xD7; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x47; 128], 2).unwrap();
    let coding = encoded.coding;
    let proposer = node_id(1);
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    let wire = |stripe: u32, slot: u32| coding.wire_index(stripe, slot).unwrap();
    // Every stripe's source parts arrive by pull, and each check passes.
    for stripe in 0..coding.stripes {
        let mut work = None;
        for slot in 0..coding.k {
            let s = insert(
                &mut table,
                t0,
                block_id,
                &encoded.parts[wire(stripe, slot) as usize],
                node_id(5),
                PartAuth::Want(slot),
            );
            work = work.or(s.outputs.iter().find_map(|o| match o {
                BlockOutput::StartStripeJob { work_id, .. } => Some(*work_id),
                _ => None,
            }));
        }
        table.step(
            t0,
            BlockInput::StripeJobDone {
                work_id: work.expect("the stripe reached k"),
                block_id,
                stripe,
                result: Ok((0..coding.n)
                    .map(|slot| encoded.parts[wire(stripe, slot) as usize].clone())
                    .collect()),
            },
        );
    }
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Verifying));

    // The proposer's relay flag for a source and a parity slot comes last.
    let seeds = vec![wire(0, 0), wire(0, coding.n - 1)];
    let listed = flag_push(&mut table, t0, proposer, block_id, seeds.clone(), true);
    let ready: Vec<(Vec<u32>, bool)> = listed
        .outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::PartReady { indices, push, .. } => Some((indices.clone(), *push)),
            _ => None,
        })
        .collect();
    assert_eq!(ready, vec![(seeds, true)]);
    table.assert_invariants();
}

/// 05 §3 "A holder push crosses a pull response or a direct copy of the same
/// index": the second copy drops as surplus, nothing closes, and retirement
/// counts it for `part.duplicates`.
#[test]
fn decision19_push_crossing_a_direct_copy_drops_as_surplus() {
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let t0 = Instant::now();
    let block_id = block::Hash([0xD8; 32]);
    let encoded = encode_body(&Profile::TINY, &[0x47; 128], 2).unwrap();
    let proposer = node_id(1);
    admit(&mut table, t0, block_id, encoded.coding, encoded.part_root);
    let part_1 = |table: &mut BlockTable, from_peer: NodeId, auth: PartAuth| {
        insert(table, t0, block_id, &encoded.parts[1], from_peer, auth)
    };
    let copy = part_1(&mut table, proposer, PartAuth::Seed);
    assert!(copy.events.iter().any(|e| matches!(
        e,
        BlockEvent::PartInserted {
            first: true,
            source: PartSource::Direct,
            ..
        }
    )));
    for (from, auth) in [
        (node_id(5), PartAuth::Push),
        (node_id(6), PartAuth::Want(1)),
    ] {
        let again = part_1(&mut table, from, auth);
        assert!(again
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::PartInserted { first: false, .. })));
        assert!(!again.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::ClosePeer { .. } | BlockOutput::PartReady { .. }
        )));
    }
    table.assert_invariants();
    let retired = table.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xDA; 32]),
            height: 1 + PROPAGATION_DEPTH + 1,
        },
    );
    assert!(retired
        .events
        .contains(&BlockEvent::PartDuplicates { block_id, count: 2 }));
}

// Catch-up handoff between block sync and BPv1 (#2718). Each test names the
// property it checks:
//
// - bpv1-76: BPv1 never admits or submits a block more than `PROPAGATION_DEPTH`
//   above the verified tip.
// - bpv1-82: every `Verifying` block reaches a verdict or its verification
//   deadline, then frees its slot.
// - bpv1-44: for a block BPv1 admits, block sync fetches no body until BPv1
//   releases the claim by fallback, repair, retirement, or commit.
// - bpv1-57: when BPv1 fails a block, it releases the claim at the deadline of
//   the block's phase, so block sync fetches it within one fetch.
// - bpv1-83: in-window metadata whose parent is the verified tip is never
//   refused because slots hold blocks waiting on parents.
// - bpv1-84: a retryable verdict on a block whose parent is not committed keeps
//   the body, and BPv1 resubmits it once the parent commits. A resubmission's
//   parent is always committed, so only a block's first submission can wait in
//   the state's orphan queue.
//
// `service_tests` runs the handoff through the service, and `ports_tests` checks
// that block sync wakes when a claim expires and that no retryable verdict
// reports `Invalid`.

/// Applies the step's body-claim outputs to `claims` at `now`, as the IO shell's
/// `BlockFallbackPort` does, so a test reads block sync's view of each claim.
fn apply_claims(claims: &SharedBodyClaims, now: Instant, step: &BlockStep) {
    for output in &step.outputs {
        match output {
            BlockOutput::ClaimBody { block_id, deadline } => {
                claims.claim_at(*block_id, *deadline, now);
            }
            BlockOutput::ExtendBodyClaim { block_id, deadline } => {
                claims.extend_at(*block_id, *deadline, now);
            }
            BlockOutput::ReleaseBodyClaim { block_id, reason } => {
                BlockFallbackPort::release(claims, *block_id, *reason);
            }
            _ => {}
        }
    }
}

/// The work ids of the step's verifier submissions.
fn submissions(step: &BlockStep) -> Vec<WorkId> {
    step.outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::SubmitVerifier { work_id, .. } => Some(*work_id),
            _ => None,
        })
        .collect()
}

/// Offers metadata for `block_id` at `height` from its proposer `node_id(1)`,
/// as the shell would, and returns the last step. The block is admitted iff
/// that step holds `BlockEvent::BlockAdmitted`.
fn offer(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    height: u32,
    coding: Coding,
    part_root: [u8; 32],
) -> BlockStep {
    offer_child(
        table,
        now,
        block_id,
        height,
        TEST_TIP_HASH,
        coding,
        part_root,
    )
}

/// [`offer`] for a header whose parent is `parent_hash`. Returns the effects
/// of every admission step, in order.
fn offer_child(
    table: &mut BlockTable,
    now: Instant,
    block_id: block::Hash,
    height: u32,
    parent_hash: block::Hash,
    coding: Coding,
    part_root: [u8; 32],
) -> BlockStep {
    let received = table.step(
        now,
        BlockInput::MetaReceived {
            envelope: make_envelope(block_id, coding, part_root, node_id(1)),
            from_peer: node_id(1),
            session_gen: 1,
        },
    );
    let admitted = header_result(
        table,
        now,
        &received,
        HeaderAdmissionResult::Admitted {
            height,
            parent_hash,
        },
    );
    let mut offered = received;
    let Some(work_id) = admitted.outputs.iter().find_map(|o| match o {
        BlockOutput::VerifyCommitment { work_id, .. } => Some(*work_id),
        _ => None,
    }) else {
        merge_step(&mut offered, admitted);
        return offered;
    };
    merge_step(&mut offered, admitted);
    let checked = table.step(
        now,
        BlockInput::CommitmentChecked {
            work_id,
            ok: true,
            peers: Vec::new(),
            rng_seed: 7,
            tree: None,
        },
    );
    merge_step(&mut offered, checked);
    offered
}

/// Appends `next`'s events and outputs to `step`, in order.
fn merge_step(step: &mut BlockStep, next: BlockStep) {
    step.events.extend(next.events);
    step.outputs.extend(next.outputs);
}

fn was_admitted(step: &BlockStep, block_id: block::Hash) -> bool {
    step.events
        .contains(&BlockEvent::BlockAdmitted { block_id })
}

/// bpv1-44: assembly extends the body claim to the verification deadline, so a
/// block that assembles just before its reconstruction deadline stays claimed
/// while it verifies. The commit releases the claim.
#[test]
fn bpv1_44_the_body_claim_covers_verification() {
    let t0 = Instant::now();
    let claims = SharedBodyClaims::new();
    let encoded = encode_body(&Profile::TINY, &[0x55; 128], 2).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0xA1; 32]);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    let admitted = offer(
        &mut table,
        t0,
        block_id,
        10,
        encoded.coding,
        encoded.part_root,
    );
    apply_claims(&claims, t0, &admitted);
    assert_eq!(claims.next_expiry(), Some(t0 + RECONSTRUCTION_DEADLINE));

    let assembled_at = t0 + RECONSTRUCTION_DEADLINE - Duration::from_secs(1);
    let mut work = Vec::new();
    for part in &encoded.parts[..encoded.coding.k as usize] {
        let step = insert(
            &mut table,
            assembled_at,
            block_id,
            part,
            node_id(2),
            PartAuth::Want(1),
        );
        apply_claims(&claims, assembled_at, &step);
        work.extend(submissions(&step));
    }
    let [work_id] = work[..] else {
        panic!("one submission, got {work:?}");
    };
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Verifying));
    assert_eq!(claims.next_expiry(), Some(assembled_at + VERIFY_DEADLINE));

    // Past the reconstruction deadline, the verifying block keeps its claim, so
    // block sync still skips it.
    let later = t0 + RECONSTRUCTION_DEADLINE + Duration::from_secs(30);
    let ticked = tick(&mut table, later, &[]);
    apply_claims(&claims, later, &ticked);
    assert!(!ticked
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::FallbackStarted { .. })));
    assert!(claims.is_claimed(block_id, later));

    let committed = table.step(
        later,
        BlockInput::VerifierVerdict {
            work_id,
            block_id,
            verdict: VerifierVerdict::Valid,
        },
    );
    apply_claims(&claims, later, &committed);
    assert!(!claims.is_claimed(block_id, later));
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Done));
    table.assert_invariants();
}

/// bpv1-76 and bpv1-82 during catch-up: the best header runs 20 blocks ahead of
/// the verified tip. BPv1 refuses the tip block, and four blocks inside both
/// windows wait on a verifier that never answers. At the verification deadline each
/// falls back, releases its claim, and frees its slot, and a late verdict
/// changes nothing.
#[test]
fn bpv1_82_verification_ends_by_its_deadline_and_frees_the_slot() {
    let t0 = Instant::now();
    let claims = SharedBodyClaims::new();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let (coding, root) = (empty.coding, empty.part_root);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    table.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xB0; 32]),
            height: verified + 20,
        },
    );

    let tip = block::Hash([0xB1; 32]);
    let refused = offer(&mut table, t0, tip, verified + 20, coding, root);
    assert!(!was_admitted(&refused, tip), "bpv1-76: block sync owns it");

    // Each empty body assembles and submits at admission.
    let mut work = Vec::new();
    for i in 0..4u8 {
        let block_id = block::Hash([0xB2 + i; 32]);
        let step = offer(
            &mut table,
            t0,
            block_id,
            verified + 5 + u32::from(i),
            coding,
            root,
        );
        assert!(was_admitted(&step, block_id));
        apply_claims(&claims, t0, &step);
        work.extend(submissions(&step).into_iter().map(|w| (w, block_id)));
    }
    assert_eq!(work.len(), 4, "one submission per block");
    let blocked = block::Hash([0xBF; 32]);
    let full = offer(&mut table, t0, blocked, verified + 9, coding, root);
    assert!(!was_admitted(&full, blocked), "every slot is verifying");
    assert_eq!(table.next_deadline(), Some(t0 + VERIFY_DEADLINE));

    let before = tick(
        &mut table,
        t0 + VERIFY_DEADLINE - Duration::from_millis(1),
        &[],
    );
    assert!(before.events.is_empty() && before.outputs.is_empty());

    let at = t0 + VERIFY_DEADLINE;
    let expired = tick(&mut table, at, &[]);
    apply_claims(&claims, at, &expired);
    for &(_, block_id) in &work {
        assert!(expired.events.contains(&BlockEvent::FallbackStarted {
            block_id,
            reason: FallbackReason::VerifyDeadline,
        }));
        assert!(
            !claims.is_claimed(block_id, at),
            "bpv1-57: block sync fetches it"
        );
        assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Fallback));
    }

    // bpv1-63: the verifier answering late changes nothing.
    let (late_work, late_block) = work[0];
    let late = table.step(
        at,
        BlockInput::VerifierVerdict {
            work_id: late_work,
            block_id: late_block,
            verdict: VerifierVerdict::Valid,
        },
    );
    assert!(late.events.is_empty() && late.outputs.is_empty());
    assert_eq!(table.block_phase(&late_block), Some(BlockPhase::Fallback));

    let freed = offer(&mut table, at, blocked, verified + 9, coding, root);
    assert!(
        was_admitted(&freed, blocked),
        "a fallback block yields its slot"
    );
    table.assert_invariants();
}

/// bpv1-83: with every slot verifying blocks that wait on their parents, the
/// block whose parent is the verified tip retires the highest of them. Other
/// metadata displaces nothing.
#[test]
fn bpv1_83_the_next_block_displaces_a_block_waiting_on_its_parent() {
    let t0 = Instant::now();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let (coding, root) = (empty.coding, empty.part_root);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    for i in 0..4u8 {
        let block_id = block::Hash([0xC2 + i; 32]);
        let step = offer(
            &mut table,
            t0,
            block_id,
            verified + 2 + u32::from(i),
            coding,
            root,
        );
        assert!(was_admitted(&step, block_id));
    }
    let highest = block::Hash([0xC5; 32]);

    let other = block::Hash([0xCE; 32]);
    let refused = offer(&mut table, t0, other, verified + 3, coding, root);
    assert!(!was_admitted(&refused, other));

    let next = block::Hash([0xC1; 32]);
    let step = offer(&mut table, t0, next, verified + 1, coding, root);
    assert!(was_admitted(&step, next));
    assert!(step
        .events
        .contains(&BlockEvent::Retired { block_id: highest }));
    assert!(step.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::ReleaseBodyClaim { block_id, reason: ClaimRelease::Retired }
            if *block_id == highest
    )));
    assert_eq!(
        submissions(&step).len(),
        1,
        "the next block verifies at once"
    );
    table.assert_invariants();
}

/// bpv1-83 bounds what competing metadata at the next height can evict. Each
/// sibling retires one block above that height, a retired block never takes a
/// slot again, and siblings never displace each other.
#[test]
fn bpv1_83_siblings_of_the_next_block_evict_each_block_above_it_once() {
    let t0 = Instant::now();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let (coding, root) = (empty.coding, empty.part_root);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    let above: Vec<block::Hash> = (0..4u8).map(|i| block::Hash([0xF2 + i; 32])).collect();
    for (i, &block_id) in above.iter().enumerate() {
        let height = verified + 2 + u32::try_from(i).unwrap();
        assert!(was_admitted(
            &offer(&mut table, t0, block_id, height, coding, root),
            block_id
        ));
    }

    let mut retired = Vec::new();
    for i in 0..4u8 {
        let sibling = block::Hash([0xE0 + i; 32]);
        let step = offer(&mut table, t0, sibling, verified + 1, coding, root);
        assert!(was_admitted(&step, sibling));
        retired.extend(step.events.iter().filter_map(|e| match e {
            BlockEvent::Retired { block_id } => Some(*block_id),
            _ => None,
        }));
    }
    let highest_first: Vec<block::Hash> = above.iter().rev().copied().collect();
    assert_eq!(
        retired, highest_first,
        "each block above, highest first, once"
    );

    let fifth = block::Hash([0xE9; 32]);
    let refused = offer(&mut table, t0, fifth, verified + 1, coding, root);
    assert!(
        !was_admitted(&refused, fifth),
        "a sibling displaces no sibling"
    );
    assert!(!refused
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::Retired { .. })));

    // A retired block's metadata starts no admission, so it cannot thrash.
    let again = table.step(
        t0,
        BlockInput::MetaReceived {
            envelope: make_envelope(above[3], coding, root, node_id(1)),
            from_peer: node_id(1),
            session_gen: 1,
        },
    );
    assert!(
        matches!(
            again.outputs.as_slice(),
            [BlockOutput::MetaRejected { block_id, .. }] if *block_id == above[3]
        ) && again.events.is_empty(),
        "only the copy's rejection: {:?}",
        again.outputs
    );
    assert_eq!(table.block_phase(&above[3]), Some(BlockPhase::Retired));
    table.assert_invariants();
}

/// bpv1-84: a retryable verdict on a block whose parent is not committed keeps
/// the assembled body and the claim. BPv1 resubmits the same body once the
/// verified tip reaches the parent, and not before. A retryable verdict with the
/// parent committed falls back.
#[test]
fn bpv1_84_a_retryable_verdict_keeps_the_body_until_the_parent_commits() {
    let t0 = Instant::now();
    let claims = SharedBodyClaims::new();
    let encoded = encode_body(&Profile::TINY, &[0x66; 128], 2).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0xD7; 32]);
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    let admitted = offer(
        &mut table,
        t0,
        block_id,
        verified + 3,
        encoded.coding,
        encoded.part_root,
    );
    apply_claims(&claims, t0, &admitted);
    let mut sources = Vec::new();
    let mut first = None;
    for part in &encoded.parts[..encoded.coding.k as usize] {
        let step = insert(
            &mut table,
            t0,
            block_id,
            part,
            node_id(2),
            PartAuth::Want(1),
        );
        apply_claims(&claims, t0, &step);
        for o in step.outputs {
            if let BlockOutput::SubmitVerifier {
                work_id,
                stripe_sources,
                ..
            } = o
            {
                first = Some(work_id);
                sources.push(stripe_sources);
            }
        }
    }
    let first = first.expect("k source parts assemble the block");

    let parked = table.step(
        t0,
        BlockInput::VerifierVerdict {
            work_id: first,
            block_id,
            verdict: VerifierVerdict::LocalCapacity,
        },
    );
    apply_claims(&claims, t0, &parked);
    assert!(parked.events.contains(&BlockEvent::Parked { block_id }));
    assert!(parked.outputs.is_empty(), "no fallback and no release");
    assert_eq!(table.block_phase(&block_id), Some(BlockPhase::Verifying));
    assert!(claims.is_claimed(block_id, t0));
    table.assert_invariants();

    let grandparent = table.step(
        t0,
        BlockInput::TipHeight {
            height: verified + 1,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(
        submissions(&grandparent).is_empty(),
        "the parent is not committed"
    );

    let parent = table.step(
        t0,
        BlockInput::TipHeight {
            height: verified + 2,
            hash: TEST_TIP_HASH,
        },
    );
    let mut resubmitted = None;
    for o in parent.outputs {
        if let BlockOutput::SubmitVerifier {
            work_id,
            stripe_sources,
            ..
        } = o
        {
            assert!(resubmitted.is_none(), "one resubmission");
            resubmitted = Some(work_id);
            sources.push(stripe_sources);
        }
    }
    let resubmitted = resubmitted.expect("the committed parent resubmits the block");
    assert_eq!(sources[0], sources[1], "BPv1 resubmits the body it kept");

    // The parent is committed now, so another retryable verdict falls back.
    let fallen = table.step(
        t0,
        BlockInput::VerifierVerdict {
            work_id: resubmitted,
            block_id,
            verdict: VerifierVerdict::LocalCapacity,
        },
    );
    apply_claims(&claims, t0, &fallen);
    assert!(fallen.events.contains(&BlockEvent::FallbackStarted {
        block_id,
        reason: FallbackReason::LocalCapacity,
    }));
    assert!(!claims.is_claimed(block_id, t0));
    table.assert_invariants();
}

/// bpv1-82: a parked block whose parent never commits falls back at its
/// verification deadline.
#[test]
fn bpv1_82_a_parked_block_falls_back_at_its_verification_deadline() {
    let t0 = Instant::now();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 100,
            hash: TEST_TIP_HASH,
        },
    );
    let block_id = block::Hash([0xE7; 32]);
    let step = offer(&mut table, t0, block_id, 105, empty.coding, empty.part_root);
    let [work_id] = submissions(&step)[..] else {
        panic!("an empty body submits at admission");
    };
    table.step(
        t0,
        BlockInput::VerifierVerdict {
            work_id,
            block_id,
            verdict: VerifierVerdict::LocalCapacity,
        },
    );
    assert_eq!(table.next_deadline(), Some(t0 + VERIFY_DEADLINE));
    let expired = tick(&mut table, t0 + VERIFY_DEADLINE, &[]);
    assert!(expired.events.contains(&BlockEvent::FallbackStarted {
        block_id,
        reason: FallbackReason::VerifyDeadline,
    }));
    assert!(expired.outputs.iter().any(|o| matches!(
        o,
        BlockOutput::ReleaseBodyClaim {
            reason: ClaimRelease::Fallback,
            ..
        }
    )));
    // A late tip move resubmits nothing.
    let moved = table.step(
        t0 + VERIFY_DEADLINE,
        BlockInput::TipHeight {
            height: 104,
            hash: TEST_TIP_HASH,
        },
    );
    assert!(submissions(&moved).is_empty());
    table.assert_invariants();
}

/// bpv1-44: a block that assembles after its claim expired, before the tick
/// that falls it back, claims nothing again. Block sync may already fetch the
/// body, so the verification claim only extends a live claim.
#[test]
fn bpv1_44_a_late_assembly_does_not_reclaim_an_expired_body() {
    let t0 = Instant::now();
    let claims = SharedBodyClaims::new();
    let encoded = encode_body(&Profile::TINY, &[0x57; 128], 2).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let block_id = block::Hash([0xA7; 32]);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    let admitted = offer(
        &mut table,
        t0,
        block_id,
        10,
        encoded.coding,
        encoded.part_root,
    );
    apply_claims(&claims, t0, &admitted);

    let late = t0 + RECONSTRUCTION_DEADLINE;
    let mut work = Vec::new();
    for part in &encoded.parts[..encoded.coding.k as usize] {
        let step = insert(
            &mut table,
            late,
            block_id,
            part,
            node_id(2),
            PartAuth::Want(1),
        );
        apply_claims(&claims, late, &step);
        work.extend(submissions(&step));
    }
    assert_eq!(work.len(), 1, "the late body still verifies");
    assert!(
        !claims.is_claimed(block_id, late),
        "the expired claim stays expired"
    );
    table.assert_invariants();
}

/// bpv1-83: metadata one above the verified tip on another branch is not the
/// next block, so it displaces nothing. Headerchain admits retained forks.
#[test]
fn bpv1_83_a_fork_block_at_the_next_height_displaces_nothing() {
    let t0 = Instant::now();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let (coding, root) = (empty.coding, empty.part_root);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let verified = 100;
    table.step(
        t0,
        BlockInput::TipHeight {
            height: verified,
            hash: TEST_TIP_HASH,
        },
    );
    for i in 0..4u8 {
        let block_id = block::Hash([0x92 + i; 32]);
        let height = verified + 2 + u32::from(i);
        assert!(was_admitted(
            &offer(&mut table, t0, block_id, height, coding, root),
            block_id
        ));
    }

    let fork = block::Hash([0x9E; 32]);
    let other_parent = block::Hash([0x9F; 32]);
    let step = offer_child(
        &mut table,
        t0,
        fork,
        verified + 1,
        other_parent,
        coding,
        root,
    );
    assert!(!was_admitted(&step, fork));
    assert!(!step
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::Retired { .. })));

    let next = block::Hash([0x91; 32]);
    let step = offer(&mut table, t0, next, verified + 1, coding, root);
    assert!(was_admitted(&step, next), "the tip's child still displaces");
    table.assert_invariants();
}

/// bpv1-84: a parked block whose height the verified tip reaches on another
/// branch is not resubmitted. Its parent is not the tip, so it falls back to
/// block sync.
#[test]
fn bpv1_84_a_tip_on_another_branch_falls_back_a_parked_block() {
    let t0 = Instant::now();
    let empty = encode_body(&Profile::TINY, &[], 1).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 100,
            hash: TEST_TIP_HASH,
        },
    );
    let block_id = block::Hash([0xE8; 32]);
    let step = offer(&mut table, t0, block_id, 103, empty.coding, empty.part_root);
    let [work_id] = submissions(&step)[..] else {
        panic!("an empty body submits at admission");
    };
    let parked = table.step(
        t0,
        BlockInput::VerifierVerdict {
            work_id,
            block_id,
            verdict: VerifierVerdict::LocalCapacity,
        },
    );
    assert!(parked.events.contains(&BlockEvent::Parked { block_id }));

    let fork_tip = table.step(
        t0,
        BlockInput::TipHeight {
            height: 102,
            hash: block::Hash([0xEF; 32]),
        },
    );
    assert!(submissions(&fork_tip).is_empty());
    assert!(fork_tip.events.contains(&BlockEvent::FallbackStarted {
        block_id,
        reason: FallbackReason::LocalCapacity,
    }));
    table.assert_invariants();
}

/// 06 §6: metadata claims its body before headerchain sees the header, and
/// every way it leaves admission without a slot releases the claim, so native
/// block sync fetches the body at once.
#[test]
fn every_admission_exit_releases_the_early_claim() {
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let root = [0x5A; 32];
    let release_of = |step: &BlockStep, id: block::Hash| {
        step.outputs.iter().find_map(|o| match o {
            BlockOutput::ReleaseBodyClaim { block_id, reason } if *block_id == id => Some(*reason),
            _ => None,
        })
    };
    let start = |table: &mut BlockTable, claims: &SharedBodyClaims, id: block::Hash| {
        let received = receive(table, t0, make_envelope(id, coding, root, node_id(1)));
        assert_claim_precedes_admission(&received, id);
        apply_claims(claims, t0, &received);
        assert!(
            claims.is_claimed(id, t0),
            "the claim is live during admission"
        );
        received
    };
    let admitted_at = |height| HeaderAdmissionResult::Admitted {
        height,
        parent_hash: TEST_TIP_HASH,
    };

    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    let claims = SharedBodyClaims::new();
    let cases: [(u8, HeaderAdmissionResult, ClaimRelease); 4] = [
        (
            0xC1,
            admitted_at(9 + PROPAGATION_DEPTH + 1),
            ClaimRelease::Fallback,
        ),
        (
            0xC2,
            HeaderAdmissionResult::PeerInvalid,
            ClaimRelease::Retired,
        ),
        (
            0xC3,
            HeaderAdmissionResult::LocalError,
            ClaimRelease::Fallback,
        ),
        (
            0xC4,
            HeaderAdmissionResult::MissingParent {
                parent_hash: block::Hash([0xEE; 32]),
            },
            ClaimRelease::Parked,
        ),
    ];
    for (byte, result, reason) in cases {
        let id = block::Hash([byte; 32]);
        let received = start(&mut table, &claims, id);
        let ended = header_result(&mut table, t0, &received, result);
        apply_claims(&claims, t0, &ended);
        assert_eq!(release_of(&ended, id), Some(reason), "block {byte:#x}");
        assert!(!claims.is_claimed(id, t0), "block {byte:#x}");
        table.assert_invariants();
    }

    // A failed commitment with no other copy releases the claim, and no later
    // copy claims the body again.
    let id = block::Hash([0xC5; 32]);
    let received = start(&mut table, &claims, id);
    let checking = header_result(&mut table, t0, &received, admitted_at(10));
    let failed = table.step(
        t0,
        BlockInput::CommitmentChecked {
            work_id: commit_work(&checking),
            ok: false,
            peers: Vec::new(),
            rng_seed: 0,
            tree: None,
        },
    );
    apply_claims(&claims, t0, &failed);
    assert_eq!(
        release_of(&failed, id),
        Some(ClaimRelease::FailedCommitment)
    );
    assert!(!claims.is_claimed(id, t0));

    // Block sync committed the block while its commitment check ran.
    let id = block::Hash([0xC7; 32]);
    let received = start(&mut table, &claims, id);
    let checking = header_result(&mut table, t0, &received, admitted_at(10));
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 10,
            hash: id,
        },
    );
    let committed = commitment_ok(&mut table, t0, &checking);
    apply_claims(&claims, t0, &committed);
    assert_eq!(release_of(&committed, id), Some(ClaimRelease::Committed));
    assert!(!claims.is_claimed(id, t0));
    table.assert_invariants();

    // The window moved past the block while its commitment check ran. The
    // move would end the later cases' window, so it runs on its own table.
    let mut moved = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    moved.step(
        t0,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    let id = block::Hash([0xC8; 32]);
    let received = start(&mut moved, &claims, id);
    let checking = header_result(&mut moved, t0, &received, admitted_at(10));
    moved.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xB8; 32]),
            height: 10 + PROPAGATION_DEPTH,
        },
    );
    let passed = commitment_ok(&mut moved, t0, &checking);
    apply_claims(&claims, t0, &passed);
    assert_eq!(release_of(&passed, id), Some(ClaimRelease::Fallback));
    assert!(!claims.is_claimed(id, t0));
    moved.assert_invariants();

    // An admitted block keeps the claim, extended to its reconstruction
    // deadline.
    let id = block::Hash([0xC6; 32]);
    let received = start(&mut table, &claims, id);
    let checking = header_result(&mut table, t0, &received, admitted_at(10));
    let at = t0 + Duration::from_millis(5);
    let admitted = commitment_ok(&mut table, at, &checking);
    apply_claims(&claims, at, &admitted);
    assert!(was_admitted(&admitted, id));
    assert_eq!(release_of(&admitted, id), None);
    assert_eq!(claims.next_expiry(), Some(at + RECONSTRUCTION_DEADLINE));
    table.assert_invariants();
}

/// 06 §6: a child whose metadata arrives before its parent's header releases
/// its early claim while it waits, and its retry claims the body again, so
/// native block sync skips the body once headerchain admits the child.
#[test]
fn a_parked_child_claims_its_body_again_on_retry() {
    let claims = SharedBodyClaims::new();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let parent = block::Hash([0x01; 32]);
    let child = block::Hash([0x02; 32]);
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    // Publishes the window as the shell does, then applies the step's claims.
    let sync = |table: &mut BlockTable, at: Instant, step: &BlockStep| {
        if let Some(window) = table.take_window_change() {
            claims.set_bpv1_window(Some(window));
        }
        apply_claims(&claims, at, step);
    };
    let tip = table.step(
        now,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    sync(&mut table, now, &tip);
    let received = receive(
        &mut table,
        now,
        make_envelope(child, coding, [0xAA; 32], node_id(1)),
    );
    sync(&mut table, now, &received);
    assert!(claims.is_claimed(child, now), "claimed before headerchain");

    let parked = missing_parent(&mut table, now, &received, parent);
    sync(&mut table, now, &parked);
    assert_eq!(
        table.pending_meta_len(),
        1,
        "the child waits for its parent"
    );
    assert!(!claims.is_claimed(child, now), "released while it waits");

    let at = now + Duration::from_millis(50);
    let retried = table.step(
        at,
        BlockInput::ParentAdmitted {
            hash: parent,
            height: 10,
        },
    );
    sync(&mut table, at, &retried);
    assert_claim_precedes_admission(&retried, child);
    assert!(
        claims.is_claimed(child, at),
        "the retry holds native block sync off the body"
    );
    table.assert_invariants();
}

/// A child that the table refuses to keep waiting, here at its peer's
/// pending cap, hands its body to native block sync, so a fresh copy can't
/// claim it again.
#[test]
fn a_refused_waiting_child_hands_its_body_over() {
    let claims = SharedBodyClaims::new();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    // Publishes the window as the shell does, then applies the step's claims.
    let sync = |table: &mut BlockTable, step: &BlockStep| {
        if let Some(window) = table.take_window_change() {
            claims.set_bpv1_window(Some(window));
        }
        apply_claims(&claims, now, step);
    };
    let release_of = |step: &BlockStep, id: block::Hash| {
        step.outputs.iter().find_map(|o| match o {
            BlockOutput::ReleaseBodyClaim { block_id, reason } if *block_id == id => Some(*reason),
            _ => None,
        })
    };
    let tip = table.step(
        now,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    sync(&mut table, &tip);

    let cap = u8::try_from(MAX_PENDING_META_PER_PEER).expect("the cap fits in a byte");
    let child = |i: u8| block::Hash([0x30 + i; 32]);
    for i in 0..cap {
        let parked = park_unknown_parent(&mut table, now, node_id(1), child(i));
        sync(&mut table, &parked);
        assert_eq!(release_of(&parked, child(i)), Some(ClaimRelease::Parked));
    }
    let refused = park_unknown_parent(&mut table, now, node_id(1), child(cap));
    sync(&mut table, &refused);
    assert_eq!(table.pending_meta_len(), MAX_PENDING_META_PER_PEER);
    assert_eq!(
        release_of(&refused, child(cap)),
        Some(ClaimRelease::Fallback)
    );

    let fresh = table.step(
        now,
        BlockInput::MetaReceived {
            envelope: make_envelope(child(cap), coding, [0xAA; 32], node_id(2)),
            from_peer: node_id(2),
            session_gen: 1,
        },
    );
    assert_claim_precedes_admission(&fresh, child(cap));
    sync(&mut table, &fresh);
    assert!(
        !claims.is_claimed(child(cap), now),
        "a fresh copy can't claim the body again"
    );
    table.assert_invariants();
}

/// A block that passes its commitment check while every slot is busy
/// releases its early claim, so native block sync fetches it at once.
#[test]
fn a_block_without_a_slot_releases_its_early_claim() {
    let t0 = Instant::now();
    let coding = Profile::TINY.derive_coding(64, 2).unwrap();
    let root = [0x5A; 32];
    let mut config = BlockConfig::for_profile(Profile::TINY);
    config.max_concurrent_blocks = 1;
    let mut table = BlockTable::new(config);
    table.step(
        t0,
        BlockInput::TipHeight {
            height: 9,
            hash: TEST_TIP_HASH,
        },
    );
    let claims = SharedBodyClaims::new();
    let admitted_at = |height| HeaderAdmissionResult::Admitted {
        height,
        parent_hash: TEST_TIP_HASH,
    };
    let admit = |table: &mut BlockTable, byte: u8, height: u32| {
        let id = block::Hash([byte; 32]);
        let received = receive(table, t0, make_envelope(id, coding, root, node_id(1)));
        apply_claims(&claims, t0, &received);
        let checking = header_result(table, t0, &received, admitted_at(height));
        let checked = commitment_ok(table, t0, &checking);
        apply_claims(&claims, t0, &checked);
        (id, checked)
    };

    let (first, holds_slot) = admit(&mut table, 0xD1, 10);
    assert!(was_admitted(&holds_slot, first));
    let (second, refused) = admit(&mut table, 0xD2, 11);
    assert!(!was_admitted(&refused, second));
    assert!(
        refused.outputs.iter().any(|o| matches!(
            o,
            BlockOutput::ReleaseBodyClaim { block_id, reason: ClaimRelease::Fallback }
                if *block_id == second
        )),
        "the refused block releases its claim"
    );
    assert!(!claims.is_claimed(second, t0));
    assert!(claims.is_claimed(first, t0));
    table.assert_invariants();
}

/// 06 §6: the window BPv1 publishes to native block sync is its admission
/// window, `(top - PROPAGATION_DEPTH, verified + PROPAGATION_DEPTH]`, and the
/// grace is two median round trips plus the floor, at most `META_GRACE_MAX`.
#[test]
fn the_published_window_is_the_admission_window() {
    let t0 = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let first = table
        .take_window_change()
        .expect("the first call publishes");
    assert_eq!(first.grace, META_GRACE_FLOOR, "no measured path yet");
    assert_eq!(table.take_window_change(), None, "nothing changed");

    table.step(
        t0,
        BlockInput::TipHeight {
            height: 100,
            hash: TEST_TIP_HASH,
        },
    );
    table.step(
        t0,
        BlockInput::ParentAdmitted {
            hash: block::Hash([0xB0; 32]),
            height: 110,
        },
    );
    observe(&mut table, t0, node_id(3), 80, 1_000_000);
    let window = table.take_window_change().expect("the window moved");
    assert_eq!(window.low_exclusive, 110 - PROPAGATION_DEPTH);
    assert_eq!(window.high_inclusive, 100 + PROPAGATION_DEPTH);
    assert_eq!(
        window.grace,
        Duration::from_millis(160) + META_GRACE_FLOOR,
        "two median round trips plus the floor"
    );
    for height in [110 - PROPAGATION_DEPTH, 100 + PROPAGATION_DEPTH + 1] {
        assert!(
            !table.would_admit_height(height),
            "height {height} is outside the window"
        );
    }
    for height in [110 - PROPAGATION_DEPTH + 1, 100 + PROPAGATION_DEPTH] {
        assert!(
            table.would_admit_height(height),
            "height {height} is inside the window"
        );
    }

    // A peer can delay its packets to look slower, so the grace stops at its
    // ceiling.
    for peer in [4, 5] {
        observe(&mut table, t0, node_id(peer), 4_000, 1_000_000);
    }
    let slow = table.take_window_change().expect("the grace changed");
    assert_eq!(slow.grace, META_GRACE_MAX, "the grace has a ceiling");
}

/// The source slots of `stripe` that carry data, as wire indices.
fn data_sources(coding: &Coding, stripe: u32) -> Vec<u32> {
    (0..coding.k)
        .filter_map(|slot| coding.wire_index(stripe, slot))
        .filter(|&index| !coding.is_padding(index))
        .collect()
}

/// The part of `encoded` at wire `index`.
fn part_at(encoded: &EncodedBody, index: u32) -> &VerifiedPart {
    encoded
        .parts
        .iter()
        .find(|part| part.index() == index)
        .expect("the body has a part at every wire index")
}

/// Every `(stripe, slot)` that the step grants `to`.
fn granted_stripe_slots(step: &BlockStep, to: NodeId) -> Vec<(u32, u32)> {
    step.outputs
        .iter()
        .filter_map(|o| match o {
            BlockOutput::GrantPull {
                peer,
                stripe,
                requested,
                ..
            } if *peer == to => Some(
                requested
                    .iter()
                    .map(|slot| (*stripe, slot))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A stripe one part short repairs on its own clock while another
/// stripe still trickles in. With one block-wide clock, each part of
/// stripe 1 restarted the stall interval, so stripe 0 waited at `k - 1`
/// until stripe 1 stopped.
#[test]
fn per_stripe_repair_does_not_starve_stripe0_during_stripe1_trickle() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x5B; 200], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 2);
    let block_id = block::Hash([0x5B; 32]);
    let (holder, done) = (node_id(10), node_id(30));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    // Fast paths keep the stall interval at its 250 ms floor.
    for peer in [holder, done] {
        observe(&mut table, t0, peer, 10, 10_000_000);
    }
    let states = [pull_state(done)];
    table.step(
        t0,
        BlockInput::PeerBlockDone {
            peer: done,
            block_id,
            peer_states: states.to_vec(),
        },
    );
    // Stripe 0 stops one source part short at 10 ms.
    let stripe0 = data_sources(&coding, 0);
    let (&missing, held) = stripe0.split_last().unwrap();
    for &index in held {
        insert(
            &mut table,
            ms(10),
            block_id,
            part_at(&encoded, index),
            holder,
            PartAuth::Push,
        );
    }
    // Stripe 1 gets a part every 100 ms and stays short of `k`.
    let stripe1 = data_sources(&coding, 1);
    assert!(stripe1.len() >= 3);
    for (i, &index) in stripe1.iter().take(2).enumerate() {
        let at = ms(100 * (i as u64 + 1));
        insert(
            &mut table,
            at,
            block_id,
            part_at(&encoded, index),
            holder,
            PartAuth::Push,
        );
        assert!(!tick(&mut table, at, &states)
            .events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { .. })));
    }
    table.assert_invariants();

    // 260 ms after stripe 0's last part, it repairs although stripe 1 got a
    // part 70 ms ago.
    let s = tick(&mut table, ms(270), &states);
    assert!(
        s.events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { round: 1, .. })),
        "stripe 0 stalled on its own clock"
    );
    let (_, missing_slot) = coding.split_index(missing).unwrap();
    assert_eq!(
        granted_stripe_slots(&s, done),
        vec![(0, missing_slot)],
        "repair asks the BlockDone peer for stripe 0's part only"
    );
    table.assert_invariants();
}

/// F-1009: a stripe's stall interval doubles only with the repair rounds it
/// stalled into itself. Stripe 0's round must not stretch stripe 1, which
/// stalls one base interval after its own last part.
#[test]
fn another_stripes_repair_round_does_not_stretch_a_stripes_stall_interval() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x5C; 200], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 2);
    let block_id = block::Hash([0x5C; 32]);
    let (holder, done) = (node_id(10), node_id(30));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    // Fast paths keep the stall interval at its 250 ms floor.
    for peer in [holder, done] {
        observe(&mut table, t0, peer, 10, 10_000_000);
    }
    assert_eq!(
        stall_base(table.paths(), &coding),
        Duration::from_millis(250)
    );
    let states = [pull_state(done)];
    table.step(
        t0,
        BlockInput::PeerBlockDone {
            peer: done,
            block_id,
            peer_states: states.to_vec(),
        },
    );
    let stripe0 = data_sources(&coding, 0);
    for &index in &stripe0[..stripe0.len() - 1] {
        let part = part_at(&encoded, index);
        insert(&mut table, ms(10), block_id, part, holder, PartAuth::Push);
    }
    let stripe1 = data_sources(&coding, 1);
    assert!(stripe1.len() >= 3);
    for (i, &index) in stripe1.iter().take(2).enumerate() {
        let part = part_at(&encoded, index);
        let at = ms(100 * (i as u64 + 1));
        insert(&mut table, at, block_id, part, holder, PartAuth::Push);
    }
    // Round 1 repairs stripe 0 alone.
    let s = tick(&mut table, ms(270), &states);
    assert!(s
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::RepairRound { round: 1, .. })));
    assert!(granted_stripe_slots(&s, done)
        .iter()
        .all(|&(st, _)| st == 0));

    // Stripe 1 stalls 250 ms after its last part at 200 ms, not 500 ms.
    let s = tick(&mut table, ms(460), &states);
    assert!(
        s.events
            .iter()
            .any(|e| matches!(e, BlockEvent::RepairRound { round: 2, .. })),
        "stripe 1 stalls on its own round-0 interval"
    );
    let grants = granted_stripe_slots(&s, done);
    assert!(!grants.is_empty());
    assert!(
        grants.iter().all(|&(st, _)| st == 1),
        "stripe 0 waits for its own doubled interval: {grants:?}"
    );
    table.assert_invariants();
}

/// Records `peer`'s path with `rtt_ms` and both directions' rates.
fn observe_both(table: &mut BlockTable, now: Instant, peer: NodeId, rtt_ms: u64, rate: u64) {
    table.step(
        now,
        BlockInput::PathsObservedBatch {
            estimates: vec![(
                peer,
                PathEstimate {
                    min_rtt: Some(Duration::from_millis(rtt_ms)),
                    rate_in: Some(rate),
                    rate_out: Some(rate),
                    loss_ppm: None,
                },
            )],
        },
    );
}

/// A block config with a four-peer `Have` initial group and the nearby
/// rescue at `nearby_ms`.
fn nearby_config(nearby_ms: u64) -> BlockConfig {
    let mut config = BlockConfig::for_profile(Profile::TINY);
    config.have_pacing.full_block_window = 4;
    config.have_pacing.small_block_window = 4;
    config.nearby_backup_pull_rtt = Duration::from_millis(nearby_ms);
    config
}

/// With the nearby rescue on, the `Have` initial group takes
/// the nearby peers first, nearest first, even when slow upload estimates
/// rank them last. Off, the group follows main's arrival ranking.
#[test]
fn have_group_prioritizes_lowest_rtt_peers() {
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0x5D; 32]);
    let near: Vec<NodeId> = (20..23).map(node_id).collect();
    let far: Vec<NodeId> = (30..36).map(node_id).collect();
    let group = |nearby_ms: u64| {
        let mut table = BlockTable::new(nearby_config(nearby_ms));
        // Same-region peers measure a slow upload, so main's ranking puts
        // every far peer ahead of them.
        for (i, &peer) in near.iter().enumerate() {
            observe_both(&mut table, now, peer, 4 - i as u64, 100);
        }
        for &peer in &far {
            observe_both(&mut table, now, peer, 90, 1_000_000_000);
        }
        let peers: Vec<NodeId> = far.iter().chain(near.iter()).copied().collect();
        let envelope = make_envelope(block_id, coding, [0x5D; 32], node_id(1));
        let s = admit_meta(&mut table, now, envelope, 1, &peers);
        s.outputs
            .iter()
            .find_map(|o| match o {
                BlockOutput::PublishAdmitted { admitted } => Some(admitted.have_group.clone()),
                _ => None,
            })
            .expect("admission publishes the block")
    };
    let on = group(25);
    assert_eq!(on.len(), 4);
    assert_eq!(
        on[..3],
        [near[2], near[1], near[0]],
        "nearby peers come first, nearest first"
    );
    assert!(far.contains(&on[3]), "a far peer takes the last slot");
    let off = group(0);
    assert_eq!(off.len(), 4);
    assert!(
        off[..3].iter().all(|peer| far.contains(peer)),
        "off, main's ranking leads with fast uploads: {off:?}"
    );
}

/// F-1016: nearby peers take the ranked slots of the `Have` initial group,
/// but every `ADVERT_RANDOM_INTERVAL`th slot stays random, so more nearby
/// peers than the window never fill the whole group.
#[test]
fn nearby_peers_never_take_the_random_have_group_slot() {
    let now = Instant::now();
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let block_id = block::Hash([0x62; 32]);
    let near: Vec<NodeId> = (20..26).map(node_id).collect();
    let far: Vec<NodeId> = (30..36).map(node_id).collect();
    let peers: Vec<NodeId> = far.iter().chain(near.iter()).copied().collect();
    let mut far_picks = 0;
    for seed in 0..32 {
        let mut table = BlockTable::new(nearby_config(25));
        for (i, &peer) in near.iter().enumerate() {
            observe_both(&mut table, now, peer, 2 + 3 * i as u64, 1_000_000);
        }
        for &peer in &far {
            observe_both(&mut table, now, peer, 90, 1_000_000_000);
        }
        let envelope = make_envelope(block_id, coding, [0x62; 32], node_id(1));
        let s = admit_meta_seeded(&mut table, now, envelope, 1, &peers, seed);
        let group = s
            .outputs
            .iter()
            .find_map(|o| match o {
                BlockOutput::PublishAdmitted { admitted } => Some(admitted.have_group.clone()),
                _ => None,
            })
            .expect("admission publishes the block");
        assert_eq!(group.len(), 4);
        assert_eq!(group[..3], near[..3], "the nearest peers take ranked slots");
        assert!(!near[..3].contains(&group[3]));
        far_picks += usize::from(far.contains(&group[3]));
    }
    assert!(
        far_picks > 0,
        "the fourth slot is random over every peer left"
    );
}

/// In a stripe's tail, a nearby peer that announced a missing
/// source part, or a nearby `BlockDone` peer, serves it at once, although a
/// distant holder's push of it is still pending and its late time is
/// 390 ms off. The proposer is never asked, and no repair round runs. Off,
/// both parts wait for the push.
#[test]
fn nearby_done_or_have_peer_rescues_tail_overriding_wan_push_late() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x5E; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let block_id = block::Hash([0x5E; 32]);
    let proposer = node_id(1);
    let (wan, have, done, holder) = (node_id(40), node_id(41), node_id(42), node_id(43));
    let sources = data_sources(&coding, 0);
    assert!(sources.len() >= 2 && coding.k <= NEARBY_RESCUE_TAIL_PARTS + 2);
    let (a, b) = (sources[sources.len() - 2], sources[sources.len() - 1]);
    let (_, slot_a) = coding.split_index(a).unwrap();
    let (_, slot_b) = coding.split_index(b).unwrap();
    let states = [
        pull_state(proposer),
        pull_state(have),
        pull_state(done),
        pull_state(wan),
    ];
    let run = |nearby_ms: u64| {
        let mut table = BlockTable::new(nearby_config(nearby_ms));
        admit(&mut table, t0, block_id, coding, encoded.part_root);
        for (peer, rtt) in [
            (proposer, 2),
            (have, 3),
            (done, 4),
            (holder, 30),
            (wan, 120),
        ] {
            observe(&mut table, t0, peer, rtt, 10_000_000);
        }
        for &index in &sources[..sources.len() - 2] {
            insert(
                &mut table,
                ms(5),
                block_id,
                part_at(&encoded, index),
                holder,
                PartAuth::Push,
            );
        }
        // The distant holder flags both missing source parts.
        flag_push(&mut table, ms(10), wan, block_id, vec![a, b], false);
        let proposer_done = table.step(
            ms(15),
            BlockInput::PeerBlockDone {
                peer: proposer,
                block_id,
                peer_states: states.to_vec(),
            },
        );
        assert!(granted_slots(&proposer_done, proposer).is_empty());
        let announced = announce(&mut table, ms(20), have, block_id, vec![a], &states);
        let finished = table.step(
            ms(25),
            BlockInput::PeerBlockDone {
                peer: done,
                block_id,
                peer_states: states.to_vec(),
            },
        );
        table.assert_invariants();
        let ticked = tick(&mut table, ms(30), &states);
        assert!(!ticked.events.iter().any(|e| matches!(
            e,
            BlockEvent::RepairRound { .. } | BlockEvent::PushLate { .. }
        )));
        for step in [&proposer_done, &announced, &finished, &ticked] {
            assert!(
                granted_slots(step, proposer).is_empty(),
                "the proposer is never asked"
            );
            assert!(granted_slots(step, wan).is_empty());
        }
        (
            granted_slots(&announced, have),
            granted_slots(&finished, done),
        )
    };
    assert_eq!(run(25), (vec![slot_a], vec![slot_b]));
    assert_eq!(run(0), (vec![], vec![]), "off, the pending push holds both");
}

/// F-1012: a nearby `BlockDone` peer whose pull window is full when the
/// stripe's tail plans waits for room. Room freed on that peer by another
/// block plans the tail rescue again, although `held + pending` already
/// covers `k`.
#[test]
fn a_full_nearby_window_waits_for_room_and_retries_the_tail_rescue() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x60; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let block_id = block::Hash([0x60; 32]);
    let (wan, done, holder) = (node_id(40), node_id(42), node_id(43));
    let sources = data_sources(&coding, 0);
    assert!(sources.len() >= 2 && coding.k <= NEARBY_RESCUE_TAIL_PARTS + 2);
    let missing = sources[sources.len() - 1];
    let (_, slot) = coding.split_index(missing).unwrap();
    let mut table = BlockTable::new(nearby_config(25));
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    for (peer, rtt) in [(done, 4), (holder, 30), (wan, 120)] {
        observe(&mut table, t0, peer, rtt, 10_000_000);
    }
    for &index in &sources[..sources.len() - 1] {
        let part = part_at(&encoded, index);
        insert(&mut table, ms(5), block_id, part, holder, PartAuth::Push);
    }
    flag_push(&mut table, ms(10), wan, block_id, vec![missing], false);
    let full = table.step(
        ms(15),
        BlockInput::PeerBlockDone {
            peer: done,
            block_id,
            peer_states: vec![pull_window(done, 0), pull_state(wan)],
        },
    );
    assert!(granted_slots(&full, done).is_empty());
    table.assert_invariants();

    // Room frees on `done` through another block's pull.
    let freed = table.step(
        ms(20),
        BlockInput::PlanPulls {
            peer: done,
            block_id: block::Hash([0x61; 32]),
            stripe: 0,
            peer_states: vec![pull_state(done), pull_state(wan)],
        },
    );
    assert_eq!(granted_slots(&freed, done), vec![slot]);
    table.assert_invariants();
}

/// In a stripe's tail, open distant `Want`s that fill
/// `k` no longer block the nearby rescue. A nearby peer that announced a
/// part, and a nearby `BlockDone` peer, each race a distant claim, the
/// distant peer counts as tried for that slot, and `held + claims` stays
/// within `k`. Off, the distant claims hold both slots.
#[test]
fn nearby_rescue_races_distant_pull_claims_in_the_tail() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x5F; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let block_id = block::Hash([0x5F; 32]);
    let proposer = node_id(1);
    let (wan, have, done, holder) = (node_id(40), node_id(41), node_id(42), node_id(43));
    let sources = data_sources(&coding, 0);
    assert!(sources.len() >= 2 && coding.k <= NEARBY_RESCUE_TAIL_PARTS + 2);
    let (a, b) = (sources[sources.len() - 2], sources[sources.len() - 1]);
    let (_, slot_a) = coding.split_index(a).unwrap();
    let (_, slot_b) = coding.split_index(b).unwrap();
    let states = [pull_state(have), pull_state(done), pull_state(wan)];
    let run = |nearby_ms: u64| {
        let mut table = BlockTable::new(nearby_config(nearby_ms));
        admit(&mut table, t0, block_id, coding, encoded.part_root);
        for (peer, rtt) in [
            (proposer, 2),
            (have, 3),
            (done, 4),
            (holder, 30),
            (wan, 120),
        ] {
            observe(&mut table, t0, peer, rtt, 10_000_000);
        }
        for &index in &sources[..sources.len() - 2] {
            let part = part_at(&encoded, index);
            insert(&mut table, ms(5), block_id, part, holder, PartAuth::Push);
        }
        // Only the distant peer holds the missing parts yet: it claims both.
        let claimed = announce(&mut table, ms(10), wan, block_id, vec![a, b], &states);
        assert_eq!(granted_slots(&claimed, wan), vec![slot_a, slot_b]);
        let announced = announce(&mut table, ms(20), have, block_id, vec![a], &states);
        table.assert_invariants();
        let finished = table.step(
            ms(25),
            BlockInput::PeerBlockDone {
                peer: done,
                block_id,
                peer_states: states.to_vec(),
            },
        );
        table.assert_invariants();
        for step in [&announced, &finished] {
            assert!(granted_slots(step, wan).is_empty());
            assert!(granted_slots(step, proposer).is_empty());
        }
        (
            granted_slots(&announced, have),
            granted_slots(&finished, done),
        )
    };
    assert_eq!(run(25), (vec![slot_a], vec![slot_b]));
    assert_eq!(
        run(0),
        (vec![], vec![]),
        "off, the distant claims hold both"
    );
}

#[test]
fn proof_queue_time_does_not_count_against_a_holder() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x63; 128], 2).unwrap();
    let id = block::Hash([0x63; 32]);
    let holder = node_id(40);
    let mut table = BlockTable::new(nearby_config(25));
    admit(&mut table, now, id, encoded.coding, encoded.part_root);
    observe(&mut table, now, holder, 10, 10_000_000);
    flag_push(&mut table, now, holder, id, vec![0], false);
    table
        .charge_part(now, &id, 0, holder, 1, u64::from(encoded.coding.part_bytes))
        .unwrap();
    let step = tick(&mut table, now + Duration::from_secs(1), &[]);
    assert!(!step
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::PushLate { .. })));
    assert_eq!(table.paths().decayed_misses_milli(&holder), 0);
    table.assert_invariants();
}

/// A push flag that doesn't relay waits on the driver's normal lane, so the
/// copy it announces can charge first. The holder delivered on time, so the
/// late flag sets no deadline and the proof queue gives the holder no miss.
#[test]
fn a_flag_after_its_copy_charged_sets_no_deadline() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x63; 128], 2).unwrap();
    let id = block::Hash([0x63; 32]);
    let holder = node_id(40);
    let mut table = BlockTable::new(nearby_config(25));
    admit(&mut table, now, id, encoded.coding, encoded.part_root);
    observe(&mut table, now, holder, 10, 10_000_000);
    table
        .charge_part(now, &id, 0, holder, 1, u64::from(encoded.coding.part_bytes))
        .unwrap();
    flag_push(&mut table, now, holder, id, vec![0], false);
    let step = tick(&mut table, now + Duration::from_secs(1), &[]);
    assert!(!step
        .events
        .iter()
        .any(|e| matches!(e, BlockEvent::PushLate { .. } | BlockEvent::PullLate { .. })));
    assert_eq!(table.paths().decayed_misses_milli(&holder), 0);
    table.assert_invariants();
}

/// A push the nearby rescue takes over still has its deadline. The distant
/// holder counts as tried for the slot, so a late nearby pull reopens the
/// slot to other peers only. If the holder's copy is still missing at its
/// late time, the holder takes its `PushLate` and its miss, as it would
/// unrescued. A copy that arrives in time clears it.
#[test]
fn a_rescued_distant_push_still_turns_late_and_stays_tried() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x63; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let block_id = block::Hash([0x63; 32]);
    let (wan, have, holder) = (node_id(40), node_id(41), node_id(43));
    let sources = data_sources(&coding, 0);
    assert!(sources.len() >= 2 && coding.k <= NEARBY_RESCUE_TAIL_PARTS + 2);
    // `a` is pushed by `wan`; nobody holds `b`, so the stripe keeps
    // collecting after `a` arrives.
    let a = sources[sources.len() - 2];
    let (_, slot_a) = coding.split_index(a).unwrap();
    let states = [pull_state(have), pull_state(wan)];
    let run = |wan_delivers: bool| {
        let mut table = BlockTable::new(nearby_config(25));
        admit(&mut table, t0, block_id, coding, encoded.part_root);
        for (peer, rtt) in [(have, 3), (holder, 30), (wan, 120)] {
            observe(&mut table, t0, peer, rtt, 10_000_000);
        }
        for &index in &sources[..sources.len() - 2] {
            let part = part_at(&encoded, index);
            insert(&mut table, ms(5), block_id, part, holder, PartAuth::Push);
        }
        flag_push(&mut table, ms(10), wan, block_id, vec![a], false);
        announce(&mut table, ms(10), wan, block_id, vec![a], &states);
        let rescued = announce(&mut table, ms(20), have, block_id, vec![a], &states);
        assert_eq!(granted_slots(&rescued, have), vec![slot_a]);
        // The nearby pull turns late: the slot reopens, but not to `wan`.
        let reopened = release(
            &mut table,
            ms(60),
            have,
            block_id,
            vec![slot_a],
            ReleaseReason::Late,
            &states,
        );
        assert!(
            granted_slots(&reopened, wan).is_empty(),
            "the rescued holder counts as tried"
        );
        table.assert_invariants();
        if wan_delivers {
            let part = part_at(&encoded, a);
            insert(&mut table, ms(100), block_id, part, wan, PartAuth::Push);
        }
        let mut late_misses = None;
        for at in (110..2_000).step_by(10) {
            let s = tick(&mut table, ms(at), &states);
            if s.events
                .iter()
                .any(|e| matches!(e, BlockEvent::PushLate { peer, .. } if *peer == wan))
            {
                late_misses = Some(table.paths().decayed_misses_milli(&wan));
                break;
            }
            table.assert_invariants();
        }
        late_misses
    };
    assert_eq!(run(false), Some(1_000), "the missing push is one miss");
    assert_eq!(run(true), None, "a copy in time clears the deadline");
}

/// A distant `Want` the nearby rescue races stays live. When its session
/// reports it late, the distant peer takes the `PullLate` and the miss it
/// would have taken unraced, although the claim moved to the nearby peer.
#[test]
fn a_raced_distant_want_still_counts_late() {
    let t0 = Instant::now();
    let ms = |ms: u64| t0 + Duration::from_millis(ms);
    let encoded = encode_body(&Profile::TINY, &[0x64; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!(coding.stripes, 1);
    let block_id = block::Hash([0x64; 32]);
    let (wan, have, holder) = (node_id(40), node_id(41), node_id(43));
    let sources = data_sources(&coding, 0);
    assert!(sources.len() >= 2 && coding.k <= NEARBY_RESCUE_TAIL_PARTS + 2);
    let (a, b) = (sources[sources.len() - 2], sources[sources.len() - 1]);
    let (_, slot_a) = coding.split_index(a).unwrap();
    let states = [pull_state(have), pull_state(wan)];
    let mut table = BlockTable::new(nearby_config(25));
    admit(&mut table, t0, block_id, coding, encoded.part_root);
    for (peer, rtt) in [(have, 3), (holder, 30), (wan, 120)] {
        observe(&mut table, t0, peer, rtt, 10_000_000);
    }
    for &index in &sources[..sources.len() - 2] {
        let part = part_at(&encoded, index);
        insert(&mut table, ms(5), block_id, part, holder, PartAuth::Push);
    }
    let claimed = announce(&mut table, ms(10), wan, block_id, vec![a, b], &states);
    assert!(granted_slots(&claimed, wan).contains(&slot_a));
    let raced = announce(&mut table, ms(20), have, block_id, vec![a], &states);
    assert_eq!(granted_slots(&raced, have), vec![slot_a]);
    let late = release(
        &mut table,
        ms(200),
        wan,
        block_id,
        vec![slot_a],
        ReleaseReason::Late,
        &states,
    );
    assert!(late.events.iter().any(|e| matches!(
        e,
        BlockEvent::PullLate { peer, slot, .. } if *peer == wan && *slot == slot_a
    )));
    assert_eq!(table.paths().decayed_misses_milli(&wan), 1_000);
    table.assert_invariants();
}

/// With `pipeline_pulls`, a part that arrived under a `Want`
/// frees its peer's room before its proof finishes, so the plan its arrival
/// triggers pipelines the next `Want` within the 2-part cold-start cap. Off,
/// the arrived part still holds the room until it is inserted.
#[test]
fn pipeline_pulls_sends_a_second_want_before_proof() {
    let now = Instant::now();
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    assert_eq!((coding.stripes, coding.k), (1, 64));
    let part = u64::from(coding.part_bytes);
    let block_id = block::Hash([0x5F; 32]);
    let peer = node_id(10);
    let run = |pipeline_pulls: bool| {
        let mut config = BlockConfig::for_profile(Profile::W2);
        config.pipeline_pulls = pipeline_pulls;
        let mut table = BlockTable::new(config);
        admit(&mut table, now, block_id, coding, [0x5F; 32]);
        // A tenth of a part per RTT: the floor alone sets the cap.
        observe(&mut table, now, peer, 100, part);
        let first = granted_slots(
            &announce(
                &mut table,
                now,
                peer,
                block_id,
                (0..64).collect(),
                &[pull_window(peer, 64)],
            ),
            peer,
        );
        // The first granted part arrives and waits for its proof; the
        // session no longer counts it.
        table
            .charge_part(now, &block_id, first[0], peer, 1, part)
            .expect("the block is admitted");
        let owes = first.len() as u64 - 1;
        let after = table.step(
            now,
            BlockInput::PlanPulls {
                peer,
                block_id,
                stripe: 0,
                peer_states: vec![PullPeerState {
                    ahead_bytes: owes * part,
                    ..pull_window(peer, 64 - owes as u32)
                }],
            },
        );
        table.assert_invariants();
        (first.len(), granted_slots(&after, peer).len())
    };
    assert_eq!(run(false), (2, 0), "off, the arrived part holds its room");
    assert_eq!(
        run(true),
        (2, 1),
        "the arrived part's room pipelines one more"
    );
}

/// A slot whose copy from one peer waits for its proof is not
/// asked of another peer. A failed proof of that copy reopens the slot and
/// plans the stripe again at once.
#[test]
fn pending_proof_dedup_suppresses_duplicate_want() {
    let now = Instant::now();
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    assert_eq!((coding.stripes, coding.k), (1, 64));
    let part = u64::from(coding.part_bytes);
    let block_id = block::Hash([0x71; 32]);
    let (pusher, supplier) = (node_id(10), node_id(11));
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    admit(&mut table, now, block_id, coding, [0x71; 32]);
    // A fast path: the pull cap is far above the 64-part window.
    observe(&mut table, now, supplier, 100, 1_000 * part);
    // Slot 0 arrived unasked from `pusher` and waits for its proof.
    table
        .charge_part(now, &block_id, 0, pusher, 1, part)
        .expect("the block is admitted");
    let first = granted_slots(
        &announce(
            &mut table,
            now,
            supplier,
            block_id,
            (0..64).collect(),
            &[pull_window(supplier, 64)],
        ),
        supplier,
    );
    table.assert_invariants();
    assert!(!first.contains(&0), "the verifying slot is not asked again");
    assert_eq!(first, (1..64).collect::<Vec<u32>>());
    // The copy fails its proof: the slot reopens and the planner asks the
    // supplier for it in the same step.
    let replan = table.step(
        now,
        BlockInput::ReleasePartCharge {
            block_id,
            index: 0,
            from_peer: pusher,
            session_gen: 1,
            peer_states: vec![pull_window(supplier, 1)],
        },
    );
    table.assert_invariants();
    assert_eq!(granted_slots(&replan, supplier), vec![0]);
}

/// With `pipeline_pulls`, a part that arrived under a
/// `Want` frees its room before its proof while the node's unverified
/// parts stay below four times `verify_concurrency`. At that backlog the
/// arrived part stays owed, and the room returns once proofs drain.
#[test]
fn owed_by_session_restores_backpressure_under_proof_backlog() {
    let now = Instant::now();
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    let part = u64::from(coding.part_bytes);
    let block_id = block::Hash([0x72; 32]);
    let peer = node_id(10);
    let mut config = BlockConfig::for_profile(Profile::W2);
    config.pipeline_pulls = true;
    config.verify_concurrency = 2;
    let threshold: u32 = 8;
    let mut table = BlockTable::new(config);
    admit(&mut table, now, block_id, coding, [0x72; 32]);
    // A tenth of a part per RTT: the floor alone sets the cap.
    observe(&mut table, now, peer, 100, part);
    let first = granted_slots(
        &announce(
            &mut table,
            now,
            peer,
            block_id,
            (0..64).collect(),
            &[pull_window(peer, 64)],
        ),
        peer,
    );
    assert_eq!(first.len(), 2);
    let plan = |table: &mut BlockTable, arrived: u64| {
        let owes = first.len() as u64 - arrived;
        let step = table.step(
            now,
            BlockInput::PlanPulls {
                peer,
                block_id,
                stripe: 0,
                peer_states: vec![PullPeerState {
                    ahead_bytes: owes * part,
                    ..pull_window(peer, 64 - owes as u32)
                }],
            },
        );
        table.assert_invariants();
        granted_slots(&step, peer).len()
    };
    // Below the backlog, the arrived part's room pipelines one more pull.
    table
        .charge_part(now, &block_id, first[0], peer, 1, part)
        .unwrap();
    assert_eq!(plan(&mut table, 1), 1, "a healthy node pipelines");
    // Unasked copies from other peers fill the proof queue to the threshold.
    let backlog: Vec<(u32, NodeId)> = (0..threshold - 2)
        .map(|i| (40 + i, node_id(20 + i as u8)))
        .collect();
    for &(index, from) in &backlog {
        table
            .charge_part(now, &block_id, index, from, 1, part)
            .unwrap();
    }
    table
        .charge_part(now, &block_id, first[1], peer, 1, part)
        .unwrap();
    assert_eq!(
        plan(&mut table, 2),
        0,
        "the backlog keeps arrived parts owed"
    );
    // Proofs drain: the copies fail and release their charges.
    for &(index, from) in &backlog {
        table.step(
            now,
            BlockInput::ReleasePartCharge {
                block_id,
                index,
                from_peer: from,
                session_gen: 1,
                peer_states: Vec::new(),
            },
        );
    }
    table.assert_invariants();
    assert!(plan(&mut table, 2) > 0, "the drained queue pipelines again");
}

/// A fast supplier that turns pulls late, or loses packets, falls
/// behind a healthy supplier of the same RTT at once. Three misses mark it
/// degraded; the score halves every 90 s, and the mark clears. A lower
/// delivery rate lowers the recency-weighted rate within a few samples.
#[test]
fn peer_paths_ewma_and_miss_decay_demote_degraded_supplier() {
    use super::paths::{RateSample, MISS_HALF_LIFE};
    let t0 = Instant::now();
    let (fast, missed, lossy) = (node_id(10), node_id(11), node_id(12));
    let mut paths = PeerPaths::new();
    for (peer, loss) in [(fast, 1_000), (missed, 1_000), (lossy, 50_000)] {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(10)),
                rate_in: Some(50_000_000),
                rate_out: Some(50_000_000),
                loss_ppm: Some(loss),
            },
        );
    }
    paths.tick(t0);
    let part = 65_536;
    let at = |paths: &PeerPaths, peer: NodeId| {
        let arrival = paths.pull_arrival(&peer, 0, part, t0);
        paths.ranked_duration(&peer, &arrival, part)
    };
    assert_eq!(at(&paths, fast), at(&paths, missed));
    assert_eq!(
        paths.pull_arrival(&lossy, 0, part, t0),
        paths.pull_arrival(&fast, 0, part, t0)
    );
    assert!(!paths.is_degraded(&fast), "0.1% loss is healthy");
    assert!(paths.is_degraded(&lossy), "5% loss exceeds 2.5%");
    assert!(
        at(&paths, lossy) > at(&paths, fast),
        "loss slows the estimate"
    );

    paths.record_miss(missed, t0);
    assert!(
        at(&paths, missed) > at(&paths, fast),
        "one miss demotes at once"
    );
    assert!(!paths.is_degraded(&missed));
    paths.record_miss(missed, t0);
    paths.record_miss(missed, t0);
    assert!(paths.is_degraded(&missed), "three misses degrade");
    paths.tick(t0 + MISS_HALF_LIFE);
    assert_eq!(paths.decayed_misses_milli(&missed), 1_500);
    assert!(!paths.is_degraded(&missed), "the score halves in 90 s");
    // Three misses keep more than half their score across a 75 s block
    // gap, where a 30 s half-life forgot most of it.
    let mut gap = PeerPaths::new();
    for _ in 0..3 {
        gap.record_miss(missed, t0);
    }
    gap.tick(t0 + Duration::from_secs(75));
    assert!(gap.decayed_misses_milli(&missed) > 1_500);

    // A supplier measured at 50 MB/s that now delivers at 5 MB/s drops
    // below 25 MB/s within three samples.
    let sample = |at: Instant, bytes: u64| RateSample {
        bytes,
        sent_at: at,
        first_at: at,
        last_at: at + Duration::from_millis(1_000),
    };
    let ewma = node_id(13);
    paths.observe(
        ewma,
        PathEstimate {
            min_rtt: Some(Duration::ZERO),
            ..PathEstimate::default()
        },
    );
    paths.record_sample(ewma, sample(t0, 50_000_000));
    for _ in 0..3 {
        paths.record_sample(ewma, sample(t0, 5_000_000));
    }
    assert!(paths.pull_arrival(&ewma, 0, part, t0).rate_bps < 25_000_000);
}

/// Nearby receivers whose suppliers tie on RTT and arrival spread
/// over them. Twenty receivers with their own block seeds pick varied
/// `Have` group heads and first pull suppliers, where `NodeId` order sent
/// all of them to the same peer.
#[test]
fn have_group_and_plan_stripe_spread_equal_rtt_ties() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x73; 400], 2).unwrap();
    let coding = encoded.coding;
    let block_id = block::Hash([0x73; 32]);
    let suppliers: Vec<NodeId> = (20..24).map(node_id).collect();
    let mut heads: std::collections::HashMap<NodeId, u32> = Default::default();
    let mut firsts: std::collections::HashMap<NodeId, u32> = Default::default();
    for receiver in 0..20u64 {
        let mut config = nearby_config(25);
        config.have_pacing.full_block_window = 1;
        config.have_pacing.small_block_window = 1;
        let mut table = BlockTable::new(config);
        for &peer in &suppliers {
            observe_both(&mut table, now, peer, 5, 100_000_000);
        }
        let envelope = make_envelope(block_id, coding, encoded.part_root, node_id(1));
        let seed = 0x5EED_0000 + receiver * 0x9E37_79B9;
        let s = admit_meta_seeded(&mut table, now, envelope, 1, &suppliers, seed);
        let group = s
            .outputs
            .iter()
            .find_map(|o| match o {
                BlockOutput::PublishAdmitted { admitted } => Some(admitted.have_group.clone()),
                _ => None,
            })
            .expect("admission publishes the block");
        *heads.entry(group[0]).or_default() += 1;
        // Every supplier announces every part; the receiver's first pull
        // goes to one of them.
        let states: Vec<PullPeerState> = suppliers.iter().map(|&p| pull_window(p, 1)).collect();
        let all: Vec<u32> = (0..coding.total_parts().unwrap())
            .filter(|&i| !coding.is_padding(i))
            .collect();
        // Every supplier announces every part before any has room, so one
        // plan compares them all.
        let full: Vec<PullPeerState> = suppliers.iter().map(|&p| pull_window(p, 0)).collect();
        for &peer in &suppliers {
            announce(&mut table, now, peer, block_id, all.clone(), &full);
        }
        let step = table.step(
            now,
            BlockInput::PlanPulls {
                peer: suppliers[0],
                block_id,
                stripe: 0,
                peer_states: states,
            },
        );
        table.assert_invariants();
        let first = suppliers
            .iter()
            .copied()
            .find(|&p| granted_slots(&step, p).contains(&0))
            .expect("slot 0 is granted");
        *firsts.entry(first).or_default() += 1;
    }
    for counts in [&heads, &firsts] {
        assert!(
            counts.len() >= 3,
            "ties spread over the suppliers: {heads:?} {firsts:?}"
        );
        assert!(
            counts.values().all(|&n| n <= 10),
            "no supplier takes most receivers: {counts:?}"
        );
    }
}

/// Under `holder_policy = "spread"`, five holders with 5% loss and
/// three recent late pushes get no pushed seeds when 74 healthy holders can
/// each push at most two parts per stripe. Every stripe still survives the
/// loss of any one holder (deal-2).
#[test]
fn proposer_spread_excludes_degraded_holders_keeping_deal2() {
    use super::{config::HolderPolicy, proposer::seed_plan_with_holders};
    let now = Instant::now();
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let degraded: Vec<NodeId> = peers[..5].to_vec();
    let mut paths = PeerPaths::new();
    paths.tick(now);
    for (i, &peer) in peers.iter().enumerate() {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(1 + i as u64)),
                rate_in: Some(250_000_000),
                rate_out: Some(250_000_000),
                loss_ppm: Some(if degraded.contains(&peer) {
                    50_000
                } else {
                    500
                }),
            },
        );
    }
    for &peer in &degraded {
        for _ in 0..3 {
            paths.record_miss(peer, now);
        }
        assert!(paths.is_degraded(&peer));
    }
    for coding in [
        Profile::W2.derive_coding(1_950_000, 100).unwrap(),
        Profile::W2
            .derive_coding(block::MAX_BLOCK_BYTES, 100)
            .unwrap(),
    ] {
        let plan = seed_plan_with_holders(
            &coding,
            local,
            &peers,
            &paths,
            false,
            false,
            HolderPolicy::Spread,
        );
        assert!(
            plan.covering
                .iter()
                .all(|seed| !degraded.contains(&seed.peer)),
            "degraded holders get no seeds"
        );
        assert!(most_pushed_in_a_stripe(&plan, &coding) <= 2);
        // deal-2: without any one holder, every stripe keeps `k` parts.
        let held: Vec<(NodeId, u32)> = plan.covering.iter().map(|s| (s.peer, s.index)).collect();
        for &lost in &peers[5..] {
            for stripe in 0..coding.stripes {
                let others: HashSet<u32> = held
                    .iter()
                    .filter(|&&(peer, index)| {
                        peer != lost && coding.split_index(index).unwrap().0 == stripe
                    })
                    .map(|&(_, index)| index)
                    .collect();
                let padding = (0..coding.n)
                    .filter(|&slot| {
                        coding
                            .wire_index(stripe, slot)
                            .is_some_and(|index| coding.is_padding(index))
                    })
                    .count();
                assert!(others.len() + padding >= coding.k as usize);
            }
        }
    }
    // Too few healthy holders: the degraded ones push again.
    let few: Vec<NodeId> = peers[..20].to_vec();
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    let plan = seed_plan_with_holders(
        &coding,
        local,
        &few,
        &paths,
        false,
        false,
        HolderPolicy::Spread,
    );
    assert!(plan
        .covering
        .iter()
        .any(|seed| degraded.contains(&seed.peer)));
}

/// Paths to `peers`, neighbour `i` at `1 + i` ms with loss `loss(i)`.
fn lossy_paths(peers: &[NodeId], loss: impl Fn(usize) -> u32) -> PeerPaths {
    let mut paths = PeerPaths::new();
    for (i, &peer) in peers.iter().enumerate() {
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(1 + i as u64)),
                rate_in: Some(250_000_000),
                rate_out: Some(250_000_000),
                loss_ppm: Some(loss(i)),
            },
        );
    }
    paths
}

/// Regression: a proposer that drops about 3% of its own
/// outbound packets sees 1.5–4.5% loss to every neighbour. Loss counts
/// from the median peer loss, so no neighbour is degraded and every one of
/// the 79 holders still pushes. Under the old absolute 2.5% rule about half
/// of them dropped out (B7-2 `h=325`: 35 of 79). A neighbour far above the
/// median still drops out.
#[test]
fn proposer_self_loss_does_not_collapse_active_holders() {
    use super::{
        config::HolderPolicy,
        proposer::{seed_plan_with_options, SpreadOptions},
    };
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let coding = Profile::W2.derive_coding(122 * 65_536, 100).unwrap();
    let plan = |paths: &PeerPaths| {
        seed_plan_with_options(
            &coding,
            local,
            &peers,
            paths,
            false,
            false,
            HolderPolicy::Spread,
            SpreadOptions::default(),
        )
    };
    // 15,000 to 46,200 ppm, median about 30,600.
    let self_loss = |i: usize| 15_000 + 400 * i as u32;
    let paths = lossy_paths(&peers, self_loss);
    assert!((30_000..31_000).contains(&paths.median_loss_ppm()));
    let over_absolute = peers
        .iter()
        .filter(|peer| paths.get(peer).unwrap().loss_ppm.unwrap() > 25_000)
        .count();
    assert!(over_absolute > 40, "the old rule degraded {over_absolute}");
    assert!(peers.iter().all(|peer| !paths.is_degraded(peer)));
    let audit = plan(&paths).audit;
    assert_eq!(audit.excluded_total, 0, "{audit:?}");
    assert_eq!(audit.active_holders, 79, "{audit:?}");
    assert_eq!(audit.max_pushed_per_block, 3, "{audit:?}");
    assert_eq!(audit.median_peer_loss_ppm, paths.median_loss_ppm());

    // One neighbour at 9% loss sits 2.5% above the median and drops out.
    let bad = peers[40];
    let paths = lossy_paths(&peers, |i| if i == 40 { 90_000 } else { self_loss(i) });
    assert!(paths.is_loss_degraded(&bad));
    let degraded_plan = plan(&paths);
    let audit = degraded_plan.audit;
    assert_eq!(
        (
            audit.excluded_total,
            audit.excluded_loss,
            audit.excluded_miss
        ),
        (1, 1, 0),
        "{audit:?}"
    );
    assert_eq!(audit.active_holders, 78, "{audit:?}");
    assert!(degraded_plan.covering.iter().all(|seed| seed.peer != bad));
}

/// When 30 of 79 holders are degraded, exclusion drops
/// only the worst 20% of the eligible holders (15), by excess loss then by
/// recent misses, and the audit counts the 15 it kept.
#[test]
fn proposer_degraded_exclusion_is_capped_at_the_worst_fifth() {
    use super::{
        config::HolderPolicy,
        proposer::{seed_plan_with_options, SpreadOptions},
    };
    let now = Instant::now();
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    // 20 lossy neighbours at 5–24% loss, 10 with three recent misses each.
    let lossy = |i: usize| (10..30).contains(&i);
    let mut paths = lossy_paths(&peers, |i| {
        if lossy(i) {
            50_000 + 10_000 * (i as u32 - 10)
        } else {
            500
        }
    });
    paths.tick(now);
    let missed: Vec<NodeId> = peers[50..60].to_vec();
    for &peer in &missed {
        for _ in 0..3 {
            paths.record_miss(peer, now);
        }
    }
    let degraded = peers.iter().filter(|p| paths.is_degraded(p)).count();
    assert_eq!(degraded, 30);
    let coding = Profile::W2.derive_coding(122 * 65_536, 100).unwrap();
    let plan = seed_plan_with_options(
        &coding,
        local,
        &peers,
        &paths,
        false,
        false,
        HolderPolicy::Spread,
        SpreadOptions::default(),
    );
    let audit = plan.audit;
    assert_eq!(audit.eligible, 79);
    assert_eq!(
        (audit.excluded_total, audit.capped_exclusions),
        (15, 15),
        "{audit:?}"
    );
    assert_eq!((audit.excluded_loss, audit.excluded_miss), (15, 0));
    // The 15 lossiest neighbours drop out; the rest stay holders.
    let holders: HashSet<NodeId> = plan.holders.iter().map(|holder| holder.peer).collect();
    assert_eq!(holders.len(), 64);
    for (i, peer) in peers.iter().enumerate().take(30).skip(10) {
        assert_eq!(holders.contains(peer), i < 15, "neighbour {i}");
    }
    assert!(missed.iter().all(|peer| holders.contains(peer)));
    assert!(plan
        .covering
        .iter()
        .all(|seed| holders.contains(&seed.peer)));
    let active = plan
        .holders
        .iter()
        .filter(|holder| holder.pushed > 0)
        .count();
    assert_eq!(audit.active_holders, active, "{audit:?}");
}

/// Stress: a 12-node mesh where three nodes are throttled
/// (slow, lossy outgoing links) and hold some of the proposer's source
/// parts. Every node, the throttled ones included, reconstructs the block.
/// Healthy receivers fill the gaps by pulling from healthy suppliers, ask
/// the throttled nodes for almost nothing, and see no `WantLate` storm.
#[test]
fn plan14_throttled_nodes_stay_out_of_pulls_without_late_storm() {
    let mut block_cfg = BlockConfig::for_profile(Profile::TINY);
    block_cfg.nearby_backup_pull_rtt = Duration::from_millis(25);
    block_cfg.pipeline_pulls = true;
    let peer_cfg = PeerConfig::for_profile(Profile::TINY);
    let count = 12;
    let mut mesh = MachineMesh::new(count, block_cfg);
    let throttled = [9usize, 10, 11];
    let fast = LinkProfile::new(Duration::from_millis(5), 2_000_000);
    let slow = LinkProfile::new(Duration::from_millis(1_500), 50);
    let estimate = |to: usize| {
        let lossy = throttled.contains(&to);
        Some(PathEstimate {
            min_rtt: Some(Duration::from_millis(10)),
            rate_in: Some(2_000_000),
            rate_out: Some(2_000_000),
            // Throttled hosts lost 6–12% in B6-2.
            loss_ppm: Some(if lossy { 80_000 } else { 1_000 }),
        })
    };
    // The proposer links only to nodes 1..=4 and the throttled nodes, so
    // receivers 5..=8 get every part from those holders.
    for a in 0..count as usize {
        for b in a + 1..count as usize {
            if a == 0 && (5..=8).contains(&b) {
                continue;
            }
            let link = |from: usize| {
                if throttled.contains(&from) {
                    slow
                } else {
                    fast
                }
            };
            mesh.connect(a, b, link(a), link(b), peer_cfg, estimate(b), estimate(a));
        }
    }
    // The proposer pushes source parts only, so a stripe whose source part
    // sits on a throttled holder needs a pull or a decode.
    mesh.nodes[0].source_first_push = true;
    let block_id = propose_two_stripe_block(&mut mesh);
    let deadline = mesh.now + Duration::from_secs(10);
    mesh.run_until(deadline);
    mesh.assert_honest_links_open();
    for idx in 0..count as usize {
        assert!(
            mesh.verified(idx, &block_id),
            "node {idx} reconstructs; phase={:?}",
            mesh.nodes[idx].table.block_phase(&block_id)
        );
    }
    let healthy: Vec<usize> = (1..count as usize)
        .filter(|idx| !throttled.contains(idx))
        .collect();
    let id_of = |idx: usize| mesh.nodes[idx].id;
    let mut to_throttled = 0usize;
    // Pulls from the healthy suppliers, by supplier.
    let mut to_tied: std::collections::HashMap<NodeId, usize> = Default::default();
    let mut late = 0usize;
    for &idx in &healthy {
        let node = &mesh.nodes[idx];
        for (_, peer, _, _, slots) in &node.grants {
            let parts = slots.iter().count();
            if throttled.iter().any(|&t| id_of(t) == *peer) {
                to_throttled += parts;
            }
            if !throttled.iter().any(|&t| id_of(t) == *peer) {
                *to_tied.entry(*peer).or_default() += parts;
            }
        }
        late += node
            .block_events
            .iter()
            .filter(|(_, event)| matches!(event, BlockEvent::PullLate { .. }))
            .count();
    }
    let pulled: usize = to_tied.values().sum();
    assert!(pulled > 0, "the gaps need pulls");
    assert!(
        to_throttled * 10 <= pulled,
        "healthy receivers rarely pull from throttled nodes: {to_throttled} vs {pulled}"
    );
    assert!(
        late <= healthy.len(),
        "no WantLate storm: {late} late pulls"
    );
}

/// Plan 17 Commit 1A: `Spread` prices holder aggregate egress from
/// `HOLDER_EGRESS_BYTES_PER_SEC` penalized by excess loss and misses rather
/// than noisy single-connection `rate_in`, keeping equal-RTT healthy holders
/// balanced and logging the effective holder egress rate in `HolderPlan`.
#[test]
fn spread_ignores_noisy_single_stream_rate_in_and_penalizes_excess_loss() {
    use super::{
        config::HolderPolicy,
        paths::HOLDER_EGRESS_BYTES_PER_SEC,
        proposer::{seed_plan_with_options, SpreadOptions},
    };
    let now = Instant::now();
    let local = node_id(1);
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let mut paths = PeerPaths::new();
    // 78 healthy peers at identical 50 ms RTT: half have noisy low single-stream
    // `rate_in` (3 MB/s) and half have high `rate_in` (60 MB/s). One extra peer
    // has 1.5% excess loss + 1 miss (not excluded, but penalized).
    let degraded = peers[78];
    for (i, &peer) in peers.iter().enumerate() {
        let rate_in = if i % 2 == 0 { 3_000_000 } else { 60_000_000 };
        let loss_ppm = if peer == degraded { 15_000 } else { 0 };
        paths.observe(
            peer,
            PathEstimate {
                min_rtt: Some(Duration::from_millis(50)),
                rate_in: Some(rate_in),
                rate_out: Some(80_000_000),
                loss_ppm: Some(loss_ppm),
            },
        );
    }
    paths.record_miss(degraded, now);
    // 8 MB coding: 2 stripes of k = 61, n = 82 (164 pushed parts).
    let coding = Profile::W2.derive_coding(122 * 65_536, 100).unwrap();
    let plan = seed_plan_with_options(
        &coding,
        local,
        &peers,
        &paths,
        false,
        false,
        HolderPolicy::Spread,
        SpreadOptions::default(),
    );
    let mut low_in_pushed = 0usize;
    let mut high_in_pushed = 0usize;
    let mut degraded_plan = None;
    for holder in &plan.holders {
        if holder.peer == degraded {
            degraded_plan = Some(*holder);
            continue;
        }
        assert_eq!(
            holder.push_rate, HOLDER_EGRESS_BYTES_PER_SEC,
            "healthy Spread holder logs baseline aggregate egress rate"
        );
        // 50 ms * 2 + ~2–4 * 64 ms fanout is well under 450 ms (was 1,000–1,357 ms).
        assert!(
            holder.finish < Duration::from_millis(450),
            "realistic Spread finish_ms expected, got {:?}",
            holder.finish
        );
        let idx = peers.iter().position(|&p| p == holder.peer).unwrap();
        if idx % 2 == 0 {
            low_in_pushed += holder.pushed;
        } else {
            high_in_pushed += holder.pushed;
        }
    }
    // Equal-RTT healthy holders split seeds evenly regardless of 20x `rate_in` noise.
    assert!(
        low_in_pushed.abs_diff(high_in_pushed) <= 4,
        "noisy rate_in skewed Spread holders: low={low_in_pushed} high={high_in_pushed}"
    );
    let degraded_plan = degraded_plan.expect("degraded peer still eligible under cap");
    assert!(
        degraded_plan.push_rate < HOLDER_EGRESS_BYTES_PER_SEC,
        "excess loss / miss lowers logged Spread push_rate: {:?}",
        degraded_plan
    );
    assert!(
        degraded_plan.pushed <= 2,
        "penalized peer takes no more than average seeds: {:?}",
        degraded_plan
    );
}

#[test]
fn retired_supplier_stays_excluded_through_repair_until_reconnect() {
    use super::{
        peer::PeerOutput,
        route::{route_peer_output, PeerRoute},
        wire::WantEndReason,
    };
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    let now = Instant::now();
    let block_id = block::Hash([0xA3; 32]);
    let coding = Profile::TINY.derive_coding(128, 2).unwrap();
    let peer = node_id(2);
    let live = [pull_state(peer)];
    admit(&mut table, now, block_id, coding, [0xA3; 32]);
    observe(&mut table, now, peer, 5, 10_000_000);
    let step = announce(&mut table, now, peer, block_id, vec![0], &live);
    assert_eq!(granted_slots(&step, peer), vec![0]);
    let output = PeerOutput::WantCompleted {
        want_id: 1,
        block_id,
        stripe: 0,
        reason: WantEndReason::Retired,
        unreceived_slots: vec![0],
    };
    let PeerRoute::Table(input) = route_peer_output(peer, 1, output, || live.to_vec()) else {
        panic!("the table needs the retirement notice");
    };
    assert!(granted_slots(&table.step(now, input), peer).is_empty());
    let repair = now + stall_base(table.paths(), &coding);
    let step = tick(&mut table, repair, &live);
    assert!(step
        .events
        .contains(&BlockEvent::RepairRound { block_id, round: 1 }));
    assert!(granted_slots(&step, peer).is_empty());
    let replacement = PullPeerState {
        session_gen: 2,
        ..live[0]
    };
    let step = announce(&mut table, repair, peer, block_id, vec![0], &[replacement]);
    assert_eq!(granted_slots(&step, peer), vec![0]);
    table.assert_invariants();
}

#[test]
fn verified_tip_survives_a_competing_collector_or_fallback() {
    let now = Instant::now();
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let tip = block::Hash([41; 32]);
    let other = block::Hash([42; 32]);
    for fallback in [false, true] {
        let mut config = BlockConfig::for_profile(Profile::TINY);
        config.max_concurrent_blocks = 2;
        let mut table = BlockTable::new(config);
        table.step(
            now,
            BlockInput::BlockAdmittedLocal {
                height: 1,
                envelope: make_envelope(tip, encoded.coding, encoded.part_root, node_id(1)),
                parts: encoded.parts.clone(),
            },
        );
        table.step(
            now,
            BlockInput::TipHeight {
                height: 1,
                hash: tip,
            },
        );
        admit(&mut table, now, other, encoded.coding, encoded.part_root);
        let at = if fallback {
            now + RECONSTRUCTION_DEADLINE
        } else {
            now
        };
        tick(&mut table, at, &[]);
        assert_eq!(
            table.block_phase(&other),
            Some(if fallback {
                BlockPhase::Fallback
            } else {
                BlockPhase::Collecting
            })
        );
        admit_block(
            &mut table,
            at,
            block::Hash([43; 32]),
            2,
            encoded.coding,
            encoded.part_root,
        );
        assert_eq!(table.block_phase(&tip), Some(BlockPhase::Done));
        assert_eq!(table.block_phase(&other), Some(BlockPhase::Retired));
        table.assert_invariants();
    }
}

#[test]
fn compact_pull_wait_ends_on_miss_or_timeout() {
    let now = Instant::now();
    let peer = node_id(2);
    let live = [pull_state(peer)];
    let encoded = encode_body(&Profile::TINY, &[0x22; 128], 2).unwrap();
    let id = block::Hash([41; 32]);
    for timeout in [false, true] {
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
        let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
        env.compact = Some(super::compact::Compact(
            vec![super::compact::MODE; super::compact::Compact::size(&encoded.coding).unwrap()]
                .into(),
        ));
        let step = admit_meta(&mut table, now, env, 1, &[]);
        let work_id = step
            .outputs
            .iter()
            .find_map(|o| match o {
                BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
                _ => None,
            })
            .unwrap();
        observe(&mut table, now, peer, 5, 10_000_000);
        let first = announce(&mut table, now, peer, id, vec![0], &live);
        assert!(granted_slots(&first, peer).is_empty());
        let step = if timeout {
            tick(&mut table, now + Duration::from_millis(125), &live)
        } else {
            table.step(
                now,
                BlockInput::CompactDone {
                    work_id,
                    parts: vec![],
                    peer_states: live.to_vec(),
                },
            )
        };
        assert_eq!(granted_slots(&step, peer), vec![0]);
        table.assert_invariants();
    }
}

// The last active claim covers parity. An earlier source push may still arrive.
fn last_part_fixture(
    now: Instant,
    id: block::Hash,
    config: BlockConfig,
) -> (BlockTable, EncodedBody) {
    let encoded = encode_body(&Profile::TINY, &[0x5F; 128], 2).unwrap();
    let coding = encoded.coding;
    assert_eq!((coding.k, coding.n, coding.stripes), (4, 6, 1));
    let mut table = BlockTable::new(config);
    admit(&mut table, now, id, coding, encoded.part_root);
    let wan = node_id(40);
    for (peer, rtt) in [(wan, 120), (node_id(41), 3), (node_id(42), 85)] {
        observe(&mut table, now, peer, rtt, 10_000_000);
    }
    for index in 0..3 {
        insert(
            &mut table,
            now,
            id,
            part_at(&encoded, index),
            node_id(42),
            PartAuth::Push,
        );
    }
    let requested = announce(&mut table, now, wan, id, vec![4], &[pull_state(wan)]);
    assert_eq!(granted_slots(&requested, wan), vec![4]);
    table.assert_invariants();
    (table, encoded)
}

#[test]
fn last_part_races_a_distant_parity_claim_only_once() {
    let now = Instant::now();
    let id = block::Hash([0x5F; 32]);
    let local = node_id(41);
    let states = [pull_state(local), pull_state(node_id(40))];
    let enabled = last_part_enabled();
    for nearby_ms in [0, 25] {
        for pushed in [false, true] {
            for local_wins in [false, true] {
                let (mut table, encoded) = last_part_fixture(now, id, nearby_config(nearby_ms));
                if pushed {
                    flag_push(&mut table, now, node_id(42), id, vec![3], false);
                }
                let grant = announce(&mut table, now, local, id, vec![3], &states);
                let expected = if enabled && nearby_ms > 0 {
                    vec![3]
                } else {
                    vec![]
                };
                assert_eq!(granted_slots(&grant, local), expected);
                table.assert_invariants();
                let repeat = announce(&mut table, now, local, id, vec![3, 5], &states);
                assert!(granted_slots(&repeat, local).is_empty());
                if local_wins && expected.is_empty() {
                    continue;
                }
                let (slot, peer) = if local_wins {
                    (3, local)
                } else {
                    (4, node_id(40))
                };
                let complete = insert(
                    &mut table,
                    now,
                    id,
                    part_at(&encoded, slot),
                    peer,
                    PartAuth::Want(1),
                );
                assert!(complete.events.contains(&BlockEvent::StripeReachedK {
                    block_id: id,
                    stripe: 0
                }));
                table.assert_invariants();
            }
        }
    }
}

#[test]
fn last_part_requires_a_live_nearby_advertiser_with_room() {
    let now = Instant::now();
    let id = block::Hash([0x61; 32]);
    let local = node_id(41);
    let (mut table, _) = last_part_fixture(now, id, nearby_config(25));
    observe(&mut table, now, node_id(1), 1, 10_000_000);
    observe(&mut table, now, node_id(43), 26, 10_000_000);
    for peer in [node_id(1), node_id(43), node_id(44)] {
        let step = announce(&mut table, now, peer, id, vec![3], &[pull_state(peer)]);
        assert!(granted_slots(&step, peer).is_empty());
    }
    for state in [
        pull_window(local, 0),
        PullPeerState {
            can_pull: false,
            split: true,
            ..pull_state(local)
        },
        PullPeerState {
            ahead_bytes: u64::MAX,
            ..pull_state(local)
        },
    ] {
        let step = announce(&mut table, now, local, id, vec![3], &[state]);
        assert!(granted_slots(&step, local).is_empty());
    }
    table.step(
        now,
        BlockInput::SessionEnded {
            peer: local,
            session_gen: 1,
            peer_states: vec![],
        },
    );
    observe(&mut table, now, local, 3, 10_000_000);
    let live = PullPeerState {
        session_gen: 2,
        ..pull_state(local)
    };
    let step = table.step(
        now,
        BlockInput::PlanPulls {
            peer: local,
            block_id: id,
            stripe: 0,
            peer_states: vec![live],
        },
    );
    assert!(
        granted_slots(&step, local).is_empty(),
        "the previous session advertised this part"
    );
    let grant = announce(&mut table, now, local, id, vec![3, 5], &[live]);
    if last_part_enabled() {
        assert_eq!(
            granted_slots(&grant, local),
            vec![5],
            "prefer parity when arrival estimates tie"
        );
    } else {
        assert!(granted_slots(&grant, local).is_empty());
    }
    table.assert_invariants();
}

#[test]
fn last_part_waits_for_proof_and_respects_the_global_proof_limit() {
    let now = Instant::now();
    let id = block::Hash([0x62; 32]);
    let local = node_id(41);
    for backlog in [false, true] {
        let mut config = nearby_config(25);
        config.verify_concurrency = 1;
        let (mut table, encoded) = last_part_fixture(now, id, config);
        let bytes = u64::from(encoded.coding.part_bytes);
        if backlog {
            let other = block::Hash([0x63; 32]);
            admit(&mut table, now, other, encoded.coding, encoded.part_root);
            for slot in 0..4 {
                table
                    .charge_part(now, &other, slot, node_id(42), 1, bytes)
                    .unwrap();
            }
        } else {
            table
                .charge_part(now, &id, 4, node_id(40), 1, bytes)
                .unwrap();
        }
        let grant = announce(&mut table, now, local, id, vec![3], &[pull_state(local)]);
        assert!(granted_slots(&grant, local).is_empty());
        table.assert_invariants();
    }
}

#[test]
fn last_part_keeps_deadlines_when_the_nearby_supplier_fails() {
    let now = Instant::now();
    let id = block::Hash([0x64; 32]);
    let local = node_id(41);
    let wan = node_id(40);
    for disconnected in [true, false] {
        let (mut table, _) = last_part_fixture(now, id, nearby_config(25));
        let grant = announce(&mut table, now, local, id, vec![3], &[pull_state(local)]);
        assert_eq!(
            !granted_slots(&grant, local).is_empty(),
            last_part_enabled()
        );
        if disconnected {
            table.step(
                now,
                BlockInput::SessionEnded {
                    peer: local,
                    session_gen: 1,
                    peer_states: vec![pull_state(wan)],
                },
            );
        } else {
            release(
                &mut table,
                now,
                local,
                id,
                vec![3],
                ReleaseReason::Failed,
                &[],
            );
        }
        let late = release(&mut table, now, wan, id, vec![4], ReleaseReason::Late, &[]);
        assert!(late.events.contains(&BlockEvent::PullLate {
            peer: wan,
            block_id: id,
            stripe: 0,
            slot: 4
        }));
        table.assert_invariants();
        let fallback = tick(&mut table, now + RECONSTRUCTION_DEADLINE, &[]);
        assert!(fallback.events.contains(&BlockEvent::FallbackStarted {
            block_id: id,
            reason: FallbackReason::Deadline
        }));
        table.assert_invariants();
    }
}

fn last_part_enabled() -> bool {
    option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
        && option_env!("ZAKURA_LAST_PART") == Some("1")
}

/// Model Cold 11 stripe 58. Twelve new sources leave one of 13 parity claims active.
#[test]
fn last_part_cold11_stripe_58_with_79_peers() {
    if option_env!("ZAKURA_PRIVATE_BLOCK_MB") != Some("256") {
        return;
    }
    let now = Instant::now();
    let id = block::Hash([0x58; 32]);
    let mut config = BlockConfig::for_profile(Profile::W2);
    config.nearby_backup_pull_rtt = Duration::from_millis(25);
    let mut table = BlockTable::new(config);
    let encoded = encode_body(&Profile::W2, &vec![0x31; 32_039 * 7_990], 32_040).unwrap();
    let coding = encoded.coding;
    assert_eq!((coding.k, coding.n, coding.stripes), (64, 86, 62));
    assert_eq!(coding.split_index(4998), Some((58, 10)));
    admit(&mut table, now, id, coding, encoded.part_root);
    let wan = node_id(33);
    let holder = node_id(71);
    let local = node_id(18);
    let states: Vec<_> = (1..=79).map(|n| pull_window(node_id(n), 64)).collect();
    for (peer, rtt) in [(wan, 120), (holder, 180), (local, 3)] {
        observe(&mut table, now, peer, rtt, 100_000_000);
    }
    let (mut sources, parity) = source_and_parity(&coding, 58);
    sources.retain(|i| *i != 4998);
    for &index in &sources[..51] {
        insert(
            &mut table,
            now,
            id,
            part_at(&encoded, index),
            holder,
            PartAuth::Push,
        );
    }
    let first = announce(&mut table, now, wan, id, parity[..13].to_vec(), &states);
    assert_eq!(granted_slots(&first, wan).len(), 13);
    flag_push(&mut table, now, holder, id, vec![4998], false);
    let offer = announce(&mut table, now, local, id, vec![4998], &states);
    assert!(granted_slots(&offer, local).is_empty());
    for &index in &sources[51..] {
        let part = part_at(&encoded, index);
        table
            .charge_part(now, &id, index, holder, 1, part.payload().len() as u64)
            .unwrap();
        let step = table.step(
            now,
            BlockInput::InsertPart {
                block_id: id,
                part: part.clone(),
                from_peer: holder,
                session_gen: 1,
                auth: PartAuth::Push,
                peer_states: states.clone(),
            },
        );
        let expected = if last_part_enabled() && Some(&index) == sources.last() {
            vec![(58, 10)]
        } else {
            vec![]
        };
        assert_eq!(granted_stripe_slots(&step, local), expected);
        table.assert_invariants();
    }
    let (peer, auth) = if last_part_enabled() {
        (local, PartAuth::Want(1))
    } else {
        (holder, PartAuth::Push)
    };
    let done = insert(&mut table, now, id, part_at(&encoded, 4998), peer, auth);
    assert!(done.events.contains(&BlockEvent::StripeReachedK {
        block_id: id,
        stripe: 58
    }));
    table.assert_invariants();
}

#[test]
fn parity_trial_solve_queues_the_requested_relays() {
    use super::config::HolderPolicy;
    if block::MAX_BLOCK_BYTES != 256_000_000 {
        return;
    }
    let peers: Vec<_> = (2..81).map(node_id).collect();
    let paths = PeerPaths::new();
    let config = ProposerConfig {
        source_first_push: true,
        direct_copies: false,
        holder_policy: HolderPolicy::Spread,
        ..ProposerConfig::new([0x19; 32], node_id(1))
    };
    let mut sources = 0;
    let mut parity = 0;
    for item in solved_with_config(config, &peers, &paths, 255_991_610) {
        if let ProposerOutput::QueueSeeds { seeds, .. } = item {
            for seed in seeds.into_iter().filter(|s| s.relay) {
                if seed.part.index() % 86 < 64 {
                    sources += 1;
                } else {
                    parity += 1;
                }
            }
        }
    }
    let expected = if super::compact::private_switch("WAVE_COLD_MESH") {
        match std::env::var("WAVE_PARITY_RELAY").as_deref() {
            Ok("4") => 244,
            Ok("8") => 488,
            Ok("4+2") => 246,
            Ok("8+2") => 490,
            Ok("10+2") => 612,
            _ => 0,
        }
    } else {
        0
    };
    assert_eq!((sources, parity), (3907, expected));
}

#[path = "peer_replay.rs"]
mod peer_replay;

#[test]
fn joint_offers_share_slot_ownership_and_session_credit() {
    let now = Instant::now();
    let id = block::Hash([0x18; 32]);
    let coding = Profile::TINY.derive_coding(200, 2).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, now, id, coding, [0x33; 32]);
    let a = node_id(10);
    let b = node_id(11);
    let peers = [pull_window(a, 1), pull_window(b, 1)];
    let offers = [
        (a, &[0_u32, 1][..]),
        (b, &[0_u32, 1][..]),
        (a, &[coding.n][..]),
    ];
    let step = table.step_offers(now, id, &offers, &peers);
    let left = granted_slots(&step, a);
    let right = granted_slots(&step, b);
    assert_eq!((left.len(), right.len()), (1, 1));
    assert_ne!(left, right);
    // Neither supplier can reclaim an occupied slot from a stale snapshot.
    let duplicate = table.step_offers(now, id, &[(a, &[0, 1]), (b, &[0, 1])], &peers);
    assert!(granted_slots(&duplicate, a).is_empty() && granted_slots(&duplicate, b).is_empty());
    // Both sessions accepted their grants and published full windows.
    let full = [pull_window(a, 0), pull_window(b, 0)];
    let later = table.step_offers(now, id, &[(a, &[2]), (b, &[2])], &full);
    assert!(granted_slots(&later, a).is_empty() && granted_slots(&later, b).is_empty());
    table.assert_invariants();
}

#[test]
fn joint_offers_cannot_spend_a_stale_sessions_full_cap_twice() {
    let now = Instant::now();
    let id = block::Hash([0x19; 32]);
    let coding = Profile::W2.derive_coding(1_950_000, 100).unwrap();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    admit(&mut table, now, id, coding, [0x77; 32]);
    let peer = node_id(10);
    observe(
        &mut table,
        now,
        peer,
        100,
        80 * u64::from(coding.part_bytes),
    );
    let stale = [pull_window(peer, 32)];
    let first = table.step_offers(now, id, &[(peer, &[0, 1, 2]), (peer, &[3, 4, 5])], &stale);
    assert_eq!(granted_slots(&first, peer).len(), 6);
    let rest: Vec<u32> = (6..40).collect();
    let second = table.step_offers(now, id, &[(peer, &rest)], &stale);
    assert_eq!(granted_slots(&second, peer).len(), 10);
    table.assert_invariants();
}

#[test]
fn replacement_charges_keep_only_the_latest_copy_per_generation() {
    let encoded = encode_body(&Profile::TINY, &[0x88; 128], 2).unwrap();
    let now = Instant::now();
    let id = block::Hash([19; 32]);
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::TINY));
    admit(&mut table, now, id, encoded.coding, encoded.part_root);
    let peer = node_id(3);
    for (gen, bytes, total) in [(1, 12, 12), (1, 8, 8), (2, 10, 18), (1, 13, 23)] {
        table.charge_part(now, &id, 0, peer, gen, bytes).unwrap();
        assert_eq!(table.part_buffer_bytes(), total);
        table.assert_invariants();
    }
    for (session_gen, total) in [(1, 10), (1, 10), (2, 0)] {
        table.step(
            now,
            BlockInput::ReleasePartCharge {
                block_id: id,
                index: 0,
                from_peer: peer,
                session_gen,
                peer_states: Vec::new(),
            },
        );
        assert_eq!(table.part_buffer_bytes(), total);
        table.assert_invariants();
    }
}

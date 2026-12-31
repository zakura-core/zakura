//! Split announcements: the manifest, its pieces, and both state machines.

use std::{sync::Arc, time::Duration};

use zakura_chain::{
    block::{self, Height},
    transaction::UnminedTx,
};
use zakura_rt::time::Instant;

use super::{
    blocks::{PullPeerState, RECONSTRUCTION_DEADLINE},
    close::Bpv1CloseRow,
    codec::EncodedBody,
    commitment::{commit_hash, CommitmentFields},
    compact::{Compact, PieceHits},
    compact_tests::{prepare, PoolMesh},
    fuzz::chain::name_pool,
    peer::PartAuth,
    split::{
        sample_manifest, HintMode, Manifest, PieceFrame, Pieces, Stored, MAX_PIECES,
        MAX_PIECE_ENTRIES,
    },
    test_support::{admit_meta, build_large_v6_tx, make_envelope, node_id},
    tree::{TreeUse, VerifiedPart},
    wire::{BPV1_CONTROL_KIND, BPV1_DATA_KIND},
    *,
};
use crate::zakura::{
    wire_codec::{encode_frame, BoundedReader},
    FRAME_HEADER_BYTES,
};

/// A 40-transaction body with its hints.
pub(super) fn body() -> (EncodedBody, Compact) {
    prepare(Profile::W2, &body_txs())
}

fn body_txs() -> Vec<UnminedTx> {
    (0..40)
        .map(|seed| UnminedTx::from(build_large_v6_tx(Height(seed + 1), 1, 3_000)))
        .collect()
}

pub(super) fn id() -> block::Hash {
    block::Hash([7; 32])
}

/// The committed bytes that `frame` carries.
fn piece(frame: &PieceFrame) -> Vec<u8> {
    frame.body().to_vec()
}

fn decode(bytes: &[u8], coding: &Coding) -> Option<Manifest> {
    let mut reader = BoundedReader::new(bytes);
    let manifest = Manifest::decode(&mut reader, coding).ok()?;
    (reader.remaining() == 0).then_some(manifest)
}

#[test]
fn pieces_join_in_any_order_at_every_size() {
    let (encoded, compact) = body();
    let coding = encoded.coding;
    for entries in [1, 7, 39, 40, 41, 1_024] {
        let manifest = Manifest::prepare(&coding, &compact, entries).unwrap();
        assert!(manifest.fits(&coding));
        let frames = manifest.frames(id(), &compact);
        assert_eq!(frames.len(), manifest.pieces());
        assert_eq!(frames.len(), 40usize.div_ceil(entries.into()) + 1);
        for turn in 0..frames.len() {
            let mut pieces = Pieces::new(manifest.clone(), &coding).unwrap();
            let mut order = frames.clone();
            order.rotate_left(turn);
            order.reverse();
            let last = order.len() - 1;
            for (at, frame) in order.iter().enumerate() {
                assert!(pieces.wants(frame.piece()).is_some());
                assert!(manifest.accepts(frame.piece(), &piece(frame)));
                let stored = if at == last {
                    Stored::Last
                } else {
                    Stored::More
                };
                assert_eq!(pieces.store(frame.piece(), &piece(frame)), stored);
                assert!(pieces.wants(frame.piece()).is_none());
            }
            assert_eq!(pieces.join(&coding).unwrap(), compact);
        }
    }
}

#[test]
fn a_shared_frame_is_the_encoded_message() {
    let (encoded, compact) = body();
    let manifest = Manifest::prepare(&encoded.coding, &compact, 7).unwrap();
    for frame in manifest.frames(id(), &compact) {
        let message = Bpv1Message::CompactHints {
            block_id: id(),
            piece: u16::try_from(frame.piece()).unwrap(),
            bytes: piece(&frame),
        };
        let encoded = encode_frame(&message).unwrap();
        assert_eq!(encoded.payload, frame.wire()[FRAME_HEADER_BYTES..]);
        let item = DataQueueItem::Hints {
            block_id: id(),
            frame,
        };
        assert_eq!(item.encode(), Some(encoded));
    }
}

#[test]
fn a_piece_verifies_only_as_itself() {
    let (encoded, compact) = body();
    let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    let frames = manifest.frames(id(), &compact);
    for frame in &frames {
        let bytes = piece(frame);
        for other in 0..frames.len() + 2 {
            assert_eq!(manifest.accepts(other, &bytes), other == frame.piece());
        }
        for at in [0, bytes.len() / 2, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 1;
            assert!(!manifest.accepts(frame.piece(), &changed));
        }
        assert!(!manifest.accepts(frame.piece(), &bytes[..bytes.len() - 1]));
        assert!(!manifest.accepts(frame.piece(), &[bytes.clone(), vec![0]].concat()));
        assert!(!manifest.accepts(frame.piece(), &[]));
    }
}

#[test]
fn the_commitment_covers_every_manifest_byte() {
    let (encoded, compact) = body();
    let coding = encoded.coding;
    let manifest = Manifest::prepare(&coding, &compact, 10).unwrap();
    let fields = |compact: Option<&Compact>, manifest: Option<Manifest>| CommitmentFields {
        compact: compact.cloned(),
        manifest,
        chain_id: [1; 32],
        profile_id: W2_PROFILE_ID,
        coding,
        part_root: encoded.part_root,
        proposer_node: node_id(1),
    };
    let committed = commit_hash(&fields(None, Some(manifest.clone())));
    // The table adds the hints to an admitted envelope. Its commitment stays.
    let filled = commit_hash(&fields(Some(&compact), Some(manifest.clone())));
    assert_eq!(filled, committed);
    // Neither older format gives the same hash.
    assert_ne!(commit_hash(&fields(Some(&compact), None)), committed);
    assert_ne!(commit_hash(&fields(None, None)), committed);

    let mut bytes = Vec::new();
    manifest.encode(&mut bytes);
    assert_eq!(bytes.len(), manifest.encoded_len());
    assert_eq!(decode(&bytes, &coding).unwrap(), manifest);
    for at in 0..bytes.len() {
        let mut changed = bytes.clone();
        changed[at] ^= 1;
        if let Some(other) = decode(&changed, &coding) {
            assert_ne!(commit_hash(&fields(None, Some(other))), committed);
        }
        assert!(decode(&bytes[..at], &coding).is_none());
    }
}

#[test]
fn a_manifest_must_describe_the_announced_body() {
    let (encoded, compact) = body();
    let coding = encoded.coding;
    let manifest = Manifest::prepare(&coding, &compact, 10).unwrap();
    for other in [
        Coding {
            tx_count: coding.tx_count + 1,
            ..coding
        },
        Coding {
            body_bytes: coding.body_bytes + 1,
            ..coding
        },
        Coding {
            stripes: coding.stripes + 2_048,
            ..coding
        },
    ] {
        assert!(!manifest.fits(&other), "{other:?}");
    }
    assert!(!Manifest::can_split(&coding, 0));
    assert!(Manifest::can_split(&coding, 1));
    assert!(Manifest::prepare(&coding, &compact, u16::MAX).is_none());
    // One hint in each piece runs out of pieces.
    let long = Coding {
        tx_count: 258,
        ..coding
    };
    assert!(!Manifest::can_split(&long, 1));
    assert!(Manifest::can_split(&long, 2));
    assert!(sample_manifest(&long, 2).pieces() <= MAX_PIECES);
    const { assert!(MAX_PIECE_ENTRIES >= 1_024) };
}

#[test]
fn hints_that_contradict_the_manifest_offsets_never_join() {
    let (encoded, compact) = body();
    let coding = encoded.coding;
    // A proposer commits to pieces whose lengths don't add up to the body.
    let mut lies = compact.clone();
    Arc::make_mut(&mut lies.0)[1] ^= 1;
    assert!(Manifest::prepare(&coding, &lies, 10).is_none());
    // The offsets of `sample_manifest` are not the real ones.
    let mut pieces = Pieces::new(sample_manifest(&coding, 10), &coding).unwrap();
    let manifest = Manifest::prepare(&coding, &compact, 10).unwrap();
    for frame in manifest.frames(id(), &compact) {
        pieces.store(frame.piece(), &piece(&frame));
    }
    assert!(pieces.join(&coding).is_none());
}

/// A session with a manifest that names its block's pieces.
struct Session {
    state: PeerState,
    now: Instant,
    frames: Arc<[PieceFrame]>,
    admitted: BlockAdmitted,
}

impl Session {
    /// A session with node 2 about node 1's block.
    fn new(split: bool) -> Self {
        let (encoded, compact) = body();
        let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
        let mut envelope = make_envelope(id(), encoded.coding, encoded.part_root, node_id(1));
        envelope.manifest = Some(manifest.clone());
        let config = PeerConfig {
            split,
            ..PeerConfig::for_profile(Profile::W2)
        };
        Self {
            state: PeerState::new(config, node_id(2), 1),
            now: Instant::now(),
            frames: manifest.frames(id(), &compact).into(),
            admitted: BlockAdmitted {
                block_id: id(),
                coding: encoded.coding,
                proposer_node: node_id(1),
                header_meta: envelope.header_meta(),
                as_proposer: false,
                have_held_until: None,
            },
        }
    }

    fn step(&mut self, input: PeerInput) -> Vec<PeerOutput> {
        let step = self.state.step(self.now, input);
        self.state.assert_invariants();
        step.outputs
    }

    fn admit(&mut self) -> Vec<PeerOutput> {
        self.step(PeerInput::BlockAdmitted(self.admitted.clone()))
    }

    fn ready(&mut self) -> Vec<PeerOutput> {
        self.step(PeerInput::HintsReady {
            block_id: id(),
            frames: self.frames.clone(),
            start: None,
        })
    }

    fn hints(&self, piece_at: usize) -> PeerInput {
        PeerInput::RecvHints(RecvHints {
            block_id: id(),
            piece: piece_at,
            bytes: piece(&self.frames[piece_at]),
        })
    }

    fn announce(&self) -> PeerInput {
        PeerInput::RecvHeaderMeta {
            block_id: id(),
            message: self.admitted.header_meta.clone(),
        }
    }

    fn row(&self) -> Option<(u16, Bpv1CloseRow)> {
        let cause = self.state.close_cause()?;
        Some((cause.stream_kind, cause.row))
    }
}

/// The pieces that `outputs` send.
fn sent(outputs: &[PeerOutput]) -> Vec<usize> {
    let pieces = outputs.iter().filter_map(|output| match output {
        PeerOutput::SendHints { frame, .. } => Some(frame.piece()),
        _ => None,
    });
    pieces.collect()
}

fn verified(outputs: &[PeerOutput]) -> Vec<usize> {
    let pieces = outputs.iter().filter_map(|output| match output {
        PeerOutput::VerifyHints(hints) => Some(hints.piece),
        _ => None,
    });
    pieces.collect()
}

#[test]
fn a_session_sends_each_piece_once_and_none_that_the_peer_sent() {
    let mut session = Session::new(true);
    let outputs = session.admit();
    assert!(matches!(&outputs[..], [PeerOutput::SendHeaderMeta(m)]
        if matches!(**m, Bpv1Message::HeaderAnnounce { .. })));
    assert_eq!(verified(&session.step(session.hints(3))), [3]);
    assert_eq!(sent(&session.ready()), [0, 1, 2, 4]);
    assert!(sent(&session.ready()).is_empty());
    // A copy that crosses this node's cancels it.
    let outputs = session.step(session.hints(1));
    assert!(outputs.contains(&PeerOutput::CancelQueuedHints {
        block_id: id(),
        piece: 1
    }));
    assert_eq!(verified(&outputs), [1]);
    assert_eq!(session.row(), None);
    // A repeat breaks the protocol.
    session.step(session.hints(3));
    assert_eq!(
        session.row(),
        Some((BPV1_DATA_KIND, Bpv1CloseRow::Row5DuplicateHeaderMeta))
    );
}

#[test]
fn a_peer_that_needs_no_hints_gets_none() {
    for input in [
        PeerInput::RecvNoPush { block_id: id() },
        PeerInput::RecvBlockDone { block_id: id() },
    ] {
        let mut session = Session::new(true);
        session.admit();
        let outputs = session.step(input);
        assert!(outputs.contains(&PeerOutput::PurgeQueuedBlock {
            block_id: id(),
            include_haves: false
        }));
        assert!(sent(&session.ready()).is_empty());
    }
    let mut session = Session::new(true);
    session.admitted.proposer_node = node_id(2);
    session.admit();
    assert!(sent(&session.ready()).is_empty(), "the proposer has them");
}

#[test]
fn held_hints_follow_the_held_announcement() {
    let mut session = Session::new(true);
    session.admitted.have_held_until = Some(session.now + Duration::from_millis(80));
    assert!(session.admit().is_empty());
    assert!(session.ready().is_empty());
    session.now += Duration::from_millis(80);
    let outputs = session.step(PeerInput::Tick);
    assert!(matches!(outputs[0], PeerOutput::SendHeaderMeta(_)));
    assert_eq!(sent(&outputs), [0, 1, 2, 3, 4]);
}

#[test]
fn scheduled_hints_wait_for_their_own_start_and_no_longer() {
    let mut session = Session::new(true);
    session.admit();
    let ms = Duration::from_millis;
    let start = session.now + ms(20);
    let ready = |session: &mut Session, frames: &[PieceFrame], start| {
        let frames = frames.to_vec().into();
        let block_id = id();
        session.step(PeerInput::HintsReady {
            block_id,
            frames,
            start: Some(start),
        })
    };
    let frames = session.frames.clone();
    assert!(sent(&ready(&mut session, &frames[1..], start)).is_empty());
    assert_eq!(session.state.next_deadline(), Some(start));
    // A later start of another piece does not delay the first ones, and a piece
    // that the peer sent meanwhile stays here.
    assert!(sent(&ready(&mut session, &frames[..1], start + ms(9))).is_empty());
    session.step(session.hints(2));
    session.now = start;
    let outputs = session.step(PeerInput::Tick);
    let expected: Vec<_> = (1..frames.len())
        .filter(|&piece| piece != 2)
        .chain([0])
        .collect();
    assert_eq!(sent(&outputs), expected);
    assert_eq!(session.state.next_deadline(), None);
    // No piece goes twice.
    let now = session.now;
    assert!(sent(&ready(&mut session, &frames, now)).is_empty());
}

#[test]
fn a_relay_target_gets_the_announcement_with_its_first_piece() {
    let mut session = Session::new(true);
    session.admitted.have_held_until = Some(session.now + Duration::from_millis(500));
    assert!(session.admit().is_empty());
    let (block_id, frames) = (id(), session.frames.clone());
    let outputs = session.step(PeerInput::HintsReady {
        block_id,
        start: Some(session.now),
        frames: frames.clone(),
    });
    assert!(matches!(outputs[0], PeerOutput::SendHeaderMeta(_)));
    assert_eq!(sent(&outputs), (0..frames.len()).collect::<Vec<_>>());
    assert_eq!(outputs.len(), 1 + frames.len());
}

#[test]
fn a_peer_that_finishes_during_the_hold_gets_no_hints() {
    let mut session = Session::new(true);
    session.admit();
    let (block_id, start) = (id(), session.now + Duration::from_millis(20));
    session.step(PeerInput::HintsReady {
        block_id,
        frames: session.frames.clone(),
        start: Some(start),
    });
    session.step(PeerInput::RecvNoPush { block_id });
    session.now = start;
    assert!(sent(&session.step(PeerInput::Tick)).is_empty());
}

#[test]
fn data_that_overtakes_its_announcement_waits_for_it() {
    let mut session = Session::new(true);
    assert!(session.step(session.hints(0)).is_empty());
    assert!(session.step(session.hints(1)).is_empty());
    assert_eq!(session.row(), None);
    let outputs = session.step(session.announce());
    assert!(matches!(
        &outputs[..],
        [PeerOutput::SubmitHeaderMeta { .. }]
    ));
    assert!(session.step(session.hints(2)).is_empty());
    assert_eq!(verified(&session.admit()), [0, 1, 2]);
    assert_eq!(session.state.early_data_bytes(), 0);
    // A repeated announcement names the stream it came on.
    session.step(session.announce());
    assert_eq!(
        session.row(),
        Some((BPV1_CONTROL_KIND, Bpv1CloseRow::Row5DuplicateHeaderMeta))
    );

    // The released layout keeps one order, so the same data breaks it.
    let mut released = Session::new(false);
    released.step(released.hints(0));
    assert_eq!(
        released.row(),
        Some((BPV1_DATA_KIND, Bpv1CloseRow::Row21DataBeforeHeaderMeta))
    );
}

#[test]
fn data_without_an_announcement_is_bounded() {
    let mut session = Session::new(true);
    let bytes = vec![1; split::MAX_PIECE_BYTES];
    let mut rounds = 0u32;
    while session.row().is_none() {
        rounds += 1;
        assert!(rounds < 1_000_000, "the allowance never ran out");
        for piece in 0..2 {
            let mut block_id = [0; 32];
            block_id[..4].copy_from_slice(&rounds.to_le_bytes());
            session.step(PeerInput::RecvHints(RecvHints {
                block_id: block::Hash(block_id),
                piece,
                bytes: bytes.clone(),
            }));
            assert!(
                session.state.early_data_bytes() <= peer::DEFAULT_EARLY_PEER_BYTES_CAP,
                "the early record outgrew its cap"
            );
        }
        session.now += peer::DEFAULT_EARLY_AGE;
        session.step(PeerInput::Tick);
        assert_eq!(session.state.early_data_bytes(), 0);
    }
    assert_eq!(
        session.row(),
        Some((BPV1_DATA_KIND, Bpv1CloseRow::Row21DataBeforeHeaderMeta))
    );
}

#[test]
fn an_older_session_ignores_a_split_block() {
    let mut session = Session::new(false);
    assert!(session.admit().is_empty());
    assert!(session.ready().is_empty());
    let retire = PeerInput::Retire(Retire {
        block_id: id(),
        stripes: 1,
        n: 1,
    });
    session.step(retire);
    assert_eq!(session.row(), None);
}

#[test]
fn a_false_or_unknown_piece_closes_its_sender() {
    let mut session = Session::new(true);
    session.admit();
    session.step(PeerInput::HintsFailed { block_id: id() });
    let row = Some((BPV1_DATA_KIND, Bpv1CloseRow::Row4BadMetaOrCommitment));
    assert_eq!(session.row(), row);

    let mut session = Session::new(true);
    session.admit();
    session.step(PeerInput::RecvHints(RecvHints {
        block_id: id(),
        piece: session.frames.len(),
        bytes: vec![1],
    }));
    assert_eq!(session.row(), row);
}

#[test]
fn a_retired_block_takes_only_the_pieces_still_owed() {
    let mut session = Session::new(true);
    session.admit();
    session.step(session.hints(0));
    session.step(PeerInput::Retire(Retire {
        block_id: id(),
        stripes: session.admitted.coding.stripes,
        n: session.admitted.coding.n,
    }));
    for at in 1..session.frames.len() {
        assert!(session.step(session.hints(at)).is_empty());
    }
    assert_eq!(session.row(), None);
    session.step(session.hints(1));
    assert_eq!(
        session.row(),
        Some((BPV1_DATA_KIND, Bpv1CloseRow::Row15RetiredCounterExhausted))
    );
}

/// The table's hint inputs and outputs for one admitted split block.
pub(super) struct Table {
    pub(super) table: BlockTable,
    pub(super) now: Instant,
    frames: Vec<PieceFrame>,
}

impl Table {
    fn new(manifest: Manifest, encoded: &EncodedBody, compact: &Compact) -> Self {
        Self::with_mode(HintMode::Buffer, manifest, encoded, compact)
    }

    fn with_mode(
        hint_mode: HintMode,
        manifest: Manifest,
        encoded: &EncodedBody,
        compact: &Compact,
    ) -> Self {
        let config = BlockConfig {
            hint_mode,
            ..BlockConfig::for_profile(Profile::W2)
        };
        Self::with_config(config, manifest, encoded, compact)
    }

    pub(super) fn with_config(
        config: BlockConfig,
        manifest: Manifest,
        encoded: &EncodedBody,
        compact: &Compact,
    ) -> Self {
        let mut envelope = make_envelope(id(), encoded.coding, encoded.part_root, node_id(1));
        envelope.manifest = Some(manifest);
        Self::with_envelope(config, *envelope, compact)
    }

    /// Admits a split announcement, which came without its hints.
    pub(super) fn with_envelope(
        config: BlockConfig,
        envelope: MetaEnvelope,
        compact: &Compact,
    ) -> Self {
        let now = Instant::now();
        let manifest = envelope.manifest.as_ref().expect("a split announcement");
        let frames = manifest.frames(id(), compact);
        let mut table = BlockTable::new(config);
        let step = admit_meta(&mut table, now, Box::new(envelope), 1, &[]);
        assert!(step
            .outputs
            .iter()
            .any(|output| matches!(output, BlockOutput::PublishAdmitted { .. })));
        assert!(!starts_lookup(&step.outputs));
        Self { table, now, frames }
    }

    pub(super) fn pieces(&self) -> usize {
        self.frames.len()
    }

    /// The block's hints, once all of them came.
    pub(super) fn hints(&self) -> Option<Compact> {
        Some(self.table.split_hints(&id())?.1)
    }

    pub(super) fn store(&mut self, at: usize) -> Vec<BlockOutput> {
        let step = self.table.step(
            self.now,
            BlockInput::HintsVerified {
                block_id: id(),
                frame: self.frames[at].clone(),
            },
        );
        self.table.assert_invariants();
        let mut outputs = Vec::new();
        for output in step.outputs {
            if let BlockOutput::CheckHints {
                block_id,
                work_id,
                coding,
                part_root,
                compact,
            } = output
            {
                assert!(self.table.split_hints(&block_id).is_none());
                let tree = compact.checked_tree(&coding, &part_root).map(Arc::new);
                let checked = self.table.step(
                    self.now,
                    BlockInput::HintsChecked {
                        block_id,
                        work_id,
                        tree,
                        peer_states: vec![],
                    },
                );
                self.table.assert_invariants();
                outputs.extend(checked.outputs);
            } else if let BlockOutput::HintsRefused { block_id } = output {
                let refused = BlockInput::HintsRefused {
                    block_id,
                    peer_states: vec![],
                };
                outputs.extend(self.table.step(self.now, refused).outputs);
                outputs.push(output);
            } else {
                outputs.push(output);
            }
        }
        outputs
    }

    pub(super) fn insert(&mut self, part: &VerifiedPart) {
        let (index, from_peer) = (part.index(), node_id(1));
        let bytes = part.payload().len() as u64;
        let _ = self
            .table
            .charge_part(self.now, &id(), index, from_peer, 1, bytes);
        self.table.step(
            self.now,
            BlockInput::InsertPart {
                block_id: id(),
                part: part.clone(),
                from_peer,
                session_gen: 1,
                auth: PartAuth::Seed,
                peer_states: vec![],
            },
        );
    }
}

fn starts_lookup(outputs: &[BlockOutput]) -> bool {
    outputs
        .iter()
        .any(|output| matches!(output, BlockOutput::StartCompact { .. }))
}

fn relays(outputs: &[BlockOutput]) -> bool {
    outputs
        .iter()
        .any(|output| matches!(output, BlockOutput::HintsReady { .. }))
}

#[test]
fn the_table_waits_for_every_piece_before_lookup_and_relay() {
    let (encoded, compact) = body();
    let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    let mut case = Table::new(manifest, &encoded, &compact);
    let before = case.table.retained_bytes();
    assert!(before > compact.0.len() as u64);
    // The part hashes come first, and one piece comes twice.
    for at in [4, 2, 0, 0, 3] {
        case.store(at);
        assert!(case.table.wants_hints(&id(), at).is_none());
        assert!(case.table.split_hints(&id()).is_none());
    }
    assert!(case.table.wants_hints(&id(), 1).is_some());
    let outputs = case.store(1);
    assert!(starts_lookup(&outputs) && relays(&outputs));
    let position = |wanted: fn(&BlockOutput) -> bool| outputs.iter().position(wanted);
    assert!(
        position(|output| matches!(output, BlockOutput::HintsReady { .. }))
            < position(|output| matches!(output, BlockOutput::StartCompact { .. }))
    );
    assert_eq!(case.table.split_hints(&id()).unwrap().1, compact);
    assert_eq!(case.table.retained_bytes(), before);
    assert!(case.store(1).is_empty(), "a late copy changes nothing");
}

#[test]
fn only_the_current_table_check_can_publish_hints() {
    let (encoded, compact) = body();
    let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    let mut case = Table::with_mode(HintMode::Forward, manifest, &encoded, &compact);
    let before = case.table.retained_bytes();
    let last = case.frames.len() - 1;
    for at in 0..last {
        case.store(at);
    }
    let step = case.table.step(
        case.now,
        BlockInput::HintsVerified {
            block_id: id(),
            frame: case.frames[last].clone(),
        },
    );
    let [BlockOutput::ForwardHints { .. }, BlockOutput::CheckHints { work_id, .. }] =
        step.outputs.as_slice()
    else {
        panic!("the final piece must start exactly one check");
    };
    assert_eq!(case.table.retained_bytes(), before);
    // A session that joins during the check gets every piece.
    assert_eq!(case.table.held_hints(&id()).len(), case.frames.len());
    let tree = compact.checked_tree(&encoded.coding, &encoded.part_root);
    let tree = tree.map(Arc::new);
    let reply = |work_id| BlockInput::HintsChecked {
        block_id: id(),
        work_id,
        tree: tree.clone(),
        peer_states: vec![],
    };
    let stale = case
        .table
        .step(case.now, reply(WorkId(work_id.0.wrapping_add(1))));
    assert!(stale.outputs.is_empty());
    assert!(case.table.split_hints(&id()).is_none());
    let current = case.table.step(case.now, reply(*work_id));
    assert!(starts_lookup(&current.outputs));
    assert!(case
        .table
        .step(case.now, reply(*work_id))
        .outputs
        .is_empty());
}

#[test]
fn committed_pieces_with_a_wrong_part_root_leave_repair_available() {
    let (encoded, mut compact) = body();
    *Arc::make_mut(&mut compact.0).last_mut().unwrap() ^= 1;
    let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    for mode in [HintMode::Buffer, HintMode::Lookup, HintMode::Forward] {
        let mut case = Table::with_mode(mode, manifest.clone(), &encoded, &compact);
        for at in 0..case.frames.len() {
            assert!(manifest.accepts(at, &piece(&case.frames[at])));
            let outputs = case.store(at);
            assert!(!starts_lookup(&outputs) && !relays(&outputs));
        }
        assert!(case.table.split_hints(&id()).is_none());
        assert_eq!(case.table.block_phase(&id()), Some(BlockPhase::Collecting));
    }
}

#[test]
fn hints_that_do_not_fit_leave_the_block_to_its_parts() {
    let (encoded, compact) = body();
    // The digests aside, this manifest's offsets are false.
    let mut case = Table::new(sample_manifest(&encoded.coding, 10), &encoded, &compact);
    let mut outputs = Vec::new();
    for at in 0..case.frames.len() {
        outputs.extend(case.store(at));
    }
    assert!(!starts_lookup(&outputs) && !relays(&outputs));
    assert_eq!(
        case.table.block_phase(&id()),
        Some(BlockPhase::Collecting),
        "the parts still decide"
    );
}

/// The proposer can commit to a piece of a length that the layout has no place
/// for. Every honest relay then sends it, so the first copy ends the hints.
#[test]
fn a_committed_piece_of_a_wrong_length_ends_the_hints_once() {
    let (encoded, compact) = body();
    let honest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    let frames = honest.frames(id(), &compact);
    for at in [1, frames.len() - 1] {
        let bytes = piece(&frames[at]);
        for wrong in [
            bytes[..bytes.len() - 1].to_vec(),
            [&bytes[..], &[0]].concat(),
        ] {
            let manifest = honest.clone().commit_to(at, &wrong);
            assert!(manifest.fits(&encoded.coding) && manifest.accepts(at, &wrong));
            let mut case = Table::with_mode(HintMode::Forward, manifest, &encoded, &compact);
            case.frames = frames.clone();
            case.frames[at] = PieceFrame::new(id(), at as u16, &wrong).unwrap();
            let before = case.table.retained_bytes();
            let outputs = case.store(at);
            assert!(
                matches!(outputs[..], [BlockOutput::HintsRefused { .. }]),
                "neither a relay nor a lookup: {outputs:?}"
            );
            assert!(case.table.retained_bytes() < before);
            // The copies of a second peer change nothing.
            for other in 0..frames.len() {
                assert!(case.table.wants_hints(&id(), other).is_none());
                assert!(case.store(other).is_empty());
            }
            assert_eq!(case.table.block_phase(&id()), Some(BlockPhase::Collecting));
        }
    }
}

/// Both framings deliver the same block over the machine mesh, whichever
/// stream is slower.
#[test]
fn split_blocks_cross_the_mesh_like_compact_ones() {
    let ms = Duration::from_millis;
    for (name, pooled, parts, limit) in [
        (
            "full",
            (|_, _| true) as fn(usize, usize) -> bool,
            0..1,
            ms(45),
        ),
        ("one miss", |_, tx| tx != 40, 14..15, ms(120)),
        ("empty pools", |node, _| node == 0, 0..2 * 7 * 62, ms(520)),
    ] {
        let check = TreeUse::Check;
        for (ctrl, hint_mode, two_suppliers, late_suppliers, tree_use) in [
            (ms(1), HintMode::Buffer, false, false, check),
            (ms(20), HintMode::Buffer, false, false, check),
            (ms(35), HintMode::Buffer, false, false, check),
            (ms(20), HintMode::Lookup, false, false, check),
            (ms(20), HintMode::Forward, false, false, check),
            (ms(20), HintMode::Forward, true, false, check),
            (ms(20), HintMode::Forward, false, true, check),
            (ms(20), HintMode::Forward, false, false, TreeUse::Keep),
            (ms(20), HintMode::Forward, false, false, TreeUse::Pull),
        ] {
            let config = BlockConfig {
                hint_mode,
                two_suppliers,
                late_suppliers,
                tree_use,
                ..BlockConfig::for_profile(Profile::W2)
            };
            let run = PoolMesh::run_split((16, config), ctrl, pooled);
            let slowest = run.times().into_iter().max().unwrap();
            assert!(
                slowest < limit,
                "{name}: {slowest:?} with {hint_mode:?}, suppliers {two_suppliers} {late_suppliers}, {tree_use:?} and control {ctrl:?}"
            );
            assert!(
                parts.contains(&run.parts()),
                "{name}: {} parts",
                run.parts()
            );
        }
    }
}

/// The answer to the one piece lookup in `outputs`, from a pool that `holds`
/// each transaction of [`body`].
pub(super) fn look_up(outputs: &[BlockOutput], holds: impl Fn(u8) -> bool) -> PieceHits {
    let mut runs = outputs.iter().filter_map(|output| match output {
        BlockOutput::LookupHints { coding, run, .. } => Some((coding, run.clone())),
        _ => None,
    });
    let (coding, run) = runs.next().unwrap();
    assert!(runs.next().is_none());
    let pool: Vec<_> = body_txs()
        .into_iter()
        .zip(0..)
        .filter_map(|(tx, at)| holds(at).then_some(tx))
        .collect();
    PieceHits::find(coding, run, None, name_pool(&pool))
}

#[test]
fn lookup_repair_and_relay_start_before_the_last_piece() {
    let (encoded, compact) = body();
    let coding = encoded.coding;
    let manifest = Manifest::prepare(&coding, &compact, 10).unwrap();
    for mode in [HintMode::Lookup, HintMode::Forward] {
        let mut case = Table::with_mode(mode, manifest.clone(), &encoded, &compact);
        let holder = node_id(3);
        let peers = vec![PullPeerState {
            peer: holder,
            session_gen: 1,
            ahead_bytes: 0,
            can_pull: true,
            split: true,
            window_remaining: peer::PULL_WINDOW,
        }];
        case.table.step(
            case.now,
            BlockInput::PeerBlockDone {
                block_id: id(),
                peer: holder,
                peer_states: peers.clone(),
            },
        );
        // The second piece comes first. The pool lacks its transaction 15.
        let outputs = case.store(1);
        let relayed: Vec<_> = outputs
            .iter()
            .filter_map(|output| match output {
                BlockOutput::ForwardHints { frame, .. } => Some(frame.piece()),
                _ => None,
            })
            .collect();
        assert_eq!(relayed.is_empty(), mode == HintMode::Lookup);
        assert_eq!(case.table.held_hints(&id()).len(), relayed.len());
        assert!(!starts_lookup(&outputs) && !relays(&outputs));
        let hits = look_up(&outputs, |at| at != 15);
        let gaps = hits.missing_parts.clone();
        assert!(!gaps.is_empty());
        let step = case.table.step(
            case.now,
            BlockInput::HintsLookedUp {
                block_id: id(),
                hits: Arc::new(hits),
                peer_states: peers,
            },
        );
        case.table.assert_invariants();
        let asked: Vec<_> = step
            .outputs
            .iter()
            .flat_map(|output| match output {
                BlockOutput::GrantPull {
                    peer,
                    stripe,
                    requested,
                    ..
                } => {
                    assert_eq!(*peer, holder);
                    let slots = requested.iter().map(|slot| (*stripe, slot));
                    slots.collect::<Vec<_>>()
                }
                _ => vec![],
            })
            .collect();
        let expected: Vec<_> = gaps
            .iter()
            .map(|&part| coding.source_slot(part))
            .map(|(stripe, slot)| (stripe as u32, slot as u32))
            .collect();
        assert_eq!(asked, expected);
        assert!(!step
            .outputs
            .iter()
            .any(|output| matches!(output, BlockOutput::NotifyNoPush { .. })));
    }
}

#[test]
fn a_hint_that_two_pieces_repeat_matches_neither() {
    let mut txs = body_txs();
    txs[25] = txs[5].clone();
    let (encoded, compact) = prepare(Profile::W2, &txs);
    let coding = encoded.coding;
    let manifest = Manifest::prepare(&coding, &compact, 10).unwrap();
    let mut case = Table::with_mode(HintMode::Lookup, manifest, &encoded, &compact);
    // Alone, the first piece finds every transaction.
    let outputs = case.store(0);
    let hits = Arc::new(look_up(&outputs, |_| true));
    assert!(hits.missing_parts.is_empty());
    case.table.step(
        case.now,
        BlockInput::HintsLookedUp {
            block_id: id(),
            hits: Arc::clone(&hits),
            peer_states: vec![],
        },
    );
    let outputs: Vec<_> = [3, 4, 1, 2]
        .into_iter()
        .flat_map(|at| case.store(at))
        .collect();
    let known = outputs.iter().find_map(|output| match output {
        BlockOutput::StartCompact { known, .. } => Some(known),
        _ => None,
    });
    let known = known.unwrap();
    assert_eq!(known.len(), 1);
    // The block's lookup takes the earlier hits, except the repeated one.
    let matches = compact.lookup_rest(&coding, known, |_| None);
    let found = compact.body(&coding, &matches, None).unwrap();
    let held: Vec<_> = (0..)
        .zip(&found.transactions)
        .filter_map(|(at, (_, tx))| tx.is_some().then_some(at))
        .collect();
    assert_eq!(held, [0, 1, 2, 3, 4, 6, 7, 8, 9]);
}

#[test]
fn a_block_that_stops_collecting_drops_its_piece_hits() {
    let (encoded, compact) = body();
    let manifest = Manifest::prepare(&encoded.coding, &compact, 10).unwrap();
    for by_parts in [true, false] {
        let mut case = Table::with_mode(HintMode::Lookup, manifest.clone(), &encoded, &compact);
        let hits = Arc::new(look_up(&case.store(0), |_| true));
        case.table.step(
            case.now,
            BlockInput::HintsLookedUp {
                block_id: id(),
                hits: Arc::clone(&hits),
                peer_states: vec![],
            },
        );
        assert_eq!(Arc::strong_count(&hits), 2);
        // The other pieces never come.
        if by_parts {
            let coding = encoded.coding;
            for part in &encoded.parts {
                if part.index() % coding.n < coding.k {
                    case.insert(part);
                }
            }
        } else {
            let late = case.now + RECONSTRUCTION_DEADLINE;
            let peer_states = vec![];
            case.table.step(late, BlockInput::Tick { peer_states });
        }
        let phase = if by_parts {
            BlockPhase::Verifying
        } else {
            BlockPhase::Fallback
        };
        assert_eq!(case.table.block_phase(&id()), Some(phase));
        assert_eq!(Arc::strong_count(&hits), 1);
    }
}

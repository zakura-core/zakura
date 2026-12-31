//! Tests for parts that verify against a block's checked part tree.

use std::sync::Arc;

use zakura_chain::block;
use zakura_rt::time::Instant;

use super::{
    blocks::PartProofKey,
    close::Bpv1CloseRow,
    codec::EncodedBody,
    compact::Compact,
    peer::{PartCheck, PeerConfig, PeerInput, PeerOutput, PeerState, PeerStep, RecvPartPrefix},
    peer_tests::{admitted, pull, recv_want},
    profile::{Coding, Profile},
    service::{parse_and_verify_part_frame, parse_and_verify_payload_frame},
    split_tests::body,
    test_support::node_id,
    tree::{verify_tree_part, PartTree, ProofError, VerifiedPart},
    wire::{Bpv1Message, DataQueueItem, PartForm, BPV1_DATA_KIND},
};
use crate::zakura::{transport::OutboundFrame, FRAME_HEADER_BYTES};

const ID: block::Hash = block::Hash([9; 32]);

fn checked(encoded: &EncodedBody, compact: &Compact) -> Arc<PartTree> {
    let tree = compact.checked_tree(&encoded.coding, &encoded.part_root);
    Arc::new(tree.unwrap())
}

fn key(encoded: &EncodedBody) -> PartProofKey {
    PartProofKey {
        coding: encoded.coding,
        part_root: encoded.part_root,
        enc_id: encoded.encoding_id,
    }
}

fn frame(part: &VerifiedPart, form: PartForm) -> Vec<u8> {
    let item = DataQueueItem::Part {
        block_id: ID,
        stripe: 0,
        part: part.clone(),
        form,
    };
    let frame = item.encode().unwrap();
    let Some(OutboundFrame::PreEncoded(written)) = item.encode_outbound() else {
        panic!("a part goes out as encoded bytes");
    };
    assert_eq!(written.message_type, frame.message_type);
    assert_eq!(written.bytes[FRAME_HEADER_BYTES..], frame.payload);
    frame.payload
}

/// Every part, source, short or parity, verifies in both forms, and either copy
/// can serve either form.
#[test]
fn both_forms_carry_the_same_parts() {
    let (encoded, compact) = body();
    let (tree, key) = (checked(&encoded, &compact), key(&encoded));
    let coding = &encoded.coding;
    let sent = encoded
        .parts
        .iter()
        .filter(|part| !coding.is_padding(part.index()));
    let mut short = 0;
    for part in sent {
        let index = part.index();
        let proven = frame(part, PartForm::Proven);
        let bare = frame(part, PartForm::Payload);
        assert_eq!(proven.len() - bare.len(), 1 + 32 * coding.tree_depth());
        let first = parse_and_verify_part_frame(&proven, &key, index).unwrap();
        let second = parse_and_verify_payload_frame(&bare, &key, &tree, index).unwrap();
        assert_eq!(&first, part);
        assert_eq!(&second, part);
        assert_eq!(second.stripe_root(), part.stripe_root());
        // The first form written must not stand in for the second.
        assert_eq!(frame(&second, PartForm::Payload), bare);
        assert_eq!(frame(&second, PartForm::Proven), proven);
        short += usize::from(part.wire_payload().len() < part.payload().len());

        // Neither parser reads the other form, a cut frame or another index.
        assert!(parse_and_verify_payload_frame(&proven, &key, &tree, index).is_none());
        assert!(parse_and_verify_part_frame(&bare, &key, index).is_none());
        let cut = &bare[..bare.len() - 1];
        assert!(parse_and_verify_payload_frame(cut, &key, &tree, index).is_none());
        assert!(parse_and_verify_payload_frame(&bare, &key, &tree, index ^ 1).is_none());
    }
    assert_eq!(short, 1, "the last source part is short");
}

#[test]
fn a_different_part_or_table_fails() {
    let (encoded, compact) = body();
    let (tree, key) = (checked(&encoded, &compact), key(&encoded));
    let coding = &encoded.coding;
    let part = &encoded.parts[1];
    let verify = |tree, index, bytes: &[u8]| {
        verify_tree_part(coding, &key.enc_id, tree, index, bytes).map(|_| ())
    };
    assert_eq!(verify(&tree, 1, part.wire_payload()), Ok(()));
    assert_eq!(
        verify(&tree, 0, part.wire_payload()),
        Err(ProofError::RootMismatch)
    );
    let mut bytes = part.wire_payload().to_vec();
    bytes[7] ^= 1;
    assert_eq!(verify(&tree, 1, &bytes), Err(ProofError::RootMismatch));
    let past = coding.total_parts().unwrap();
    assert_eq!(
        verify(&tree, past, &bytes),
        Err(ProofError::IndexOutOfRange)
    );

    // A changed leaf gives another root, so the table never passes its check.
    let mut table = compact.0.to_vec();
    *table.last_mut().unwrap() ^= 1;
    let table = Compact(table.into());
    assert!(table.checked_tree(coding, &encoded.part_root).is_none());
    // The key's root also guards the check of each part.
    let other = Arc::new(table.tree(coding).unwrap());
    let bare = frame(part, PartForm::Payload);
    assert!(parse_and_verify_payload_frame(&bare, &key, &other, 1).is_none());
}

/// A grant with the tree asks a version 4 peer for bare parts, and any other
/// peer for parts with proofs.
#[test]
fn only_a_split_session_pulls_without_proofs() {
    let (encoded, compact) = body();
    let tree = checked(&encoded, &compact);
    for (split, has_tree, form) in [
        (true, true, PartForm::Payload),
        (true, false, PartForm::Proven),
        (false, true, PartForm::Proven),
    ] {
        let mut peer = Peer::new(split, encoded.coding);
        assert_eq!(peer.pull(&[1], has_tree.then(|| tree.clone())), Some(form));
        // Both answers of the honest peer reach a proof worker.
        let step = peer.part(&encoded.parts[1], form);
        let [PeerOutput::VerifyPart { check, .. }] = step.outputs.as_slice() else {
            panic!("{:?}", step.outputs);
        };
        assert_eq!(
            matches!(check, PartCheck::Tree(_)),
            form == PartForm::Payload
        );
    }
}

/// A bare part needs a live `Want` for it that holds the tree.
#[test]
fn an_unrequested_bare_part_closes_the_session() {
    let (encoded, compact) = body();
    let tree = checked(&encoded, &compact);
    let bare = PartForm::Payload;
    let closes = |step: &PeerStep, row: Bpv1CloseRow| {
        let cause = row.cause(BPV1_DATA_KIND);
        step.outputs.contains(&PeerOutput::CloseProtocol(cause))
    };
    let unwanted = Bpv1CloseRow::Row14UnwantedOrDuplicatePart;

    let mut idle = Peer::new(true, encoded.coding);
    assert!(closes(&idle.part(&encoded.parts[1], bare), unwanted));

    let mut proven = Peer::new(true, encoded.coding);
    proven.pull(&[1], None);
    assert!(closes(&proven.part(&encoded.parts[1], bare), unwanted));

    let mut other = Peer::new(true, encoded.coding);
    other.pull(&[1], Some(tree.clone()));
    assert!(closes(&other.part(&encoded.parts[2], bare), unwanted));

    let mut twice = Peer::new(true, encoded.coding);
    twice.pull(&[1], Some(tree.clone()));
    assert!(!closes(&twice.part(&encoded.parts[1], bare), unwanted));
    assert!(closes(&twice.part(&encoded.parts[1], bare), unwanted));

    // A frame of the wrong length never reaches a proof worker.
    let mut cut = Peer::new(true, encoded.coding);
    cut.pull(&[1], Some(tree));
    let mut payload = frame(&encoded.parts[1], bare);
    payload.pop();
    let step = cut.receive(1, payload, bare);
    assert!(closes(&step, Bpv1CloseRow::Row13BadPartIndexOrProof));
}

/// The server answers in the form of the request, and ends it in that form.
#[test]
fn a_server_answers_in_the_requested_form() {
    let (encoded, _) = body();
    for form in [PartForm::Proven, PartForm::Payload] {
        let mut peer = Peer::new(true, encoded.coding);
        let PeerInput::RecvWant(mut want) = recv_want(5, ID, 0, &[1]) else {
            unreachable!("recv_want builds a Want");
        };
        want.form = form;
        let step = peer.state.step(peer.now, PeerInput::RecvWant(want));
        assert!(step.outputs.iter().any(
            |output| matches!(output, PeerOutput::ServeWant { form: served, .. } if *served == form)
        ));
        let unknown = block::Hash([8; 32]);
        let PeerInput::RecvWant(mut want) = recv_want(6, unknown, 0, &[1]) else {
            unreachable!("recv_want builds a Want");
        };
        want.form = form;
        let step = peer.state.step(peer.now, PeerInput::RecvWant(want));
        assert!(matches!(
            step.outputs.as_slice(),
            [PeerOutput::SendWantEnd { form: ended, .. }] if *ended == form
        ));
    }
}

/// A session with one admitted block.
struct Peer {
    state: PeerState,
    now: Instant,
}

impl Peer {
    fn new(split: bool, coding: Coding) -> Self {
        let now = Instant::now();
        let config = PeerConfig {
            split,
            ..PeerConfig::for_profile(Profile::W2)
        };
        let mut state = PeerState::new(config, node_id(2), 1);
        state.step(now, admitted(ID, coding, node_id(3)));
        Self { state, now }
    }

    /// The form of the `Want` that a grant of `slots` sends.
    fn pull(&mut self, slots: &[u32], tree: Option<Arc<PartTree>>) -> Option<PartForm> {
        let PeerInput::PullGranted(mut grant) = pull(ID, 0, slots, self.now) else {
            unreachable!("pull builds a grant");
        };
        grant.check = tree.map_or(PartCheck::Proof, PartCheck::Tree);
        let step = self.state.step(self.now, PeerInput::PullGranted(grant));
        step.outputs.iter().find_map(|output| match output {
            PeerOutput::SendControl(message) => match **message {
                Bpv1Message::Want { form, .. } => Some(form),
                _ => None,
            },
            _ => None,
        })
    }

    fn part(&mut self, part: &VerifiedPart, form: PartForm) -> PeerStep {
        self.receive(part.index(), frame(part, form), form)
    }

    fn receive(&mut self, index: u32, payload: Vec<u8>, form: PartForm) -> PeerStep {
        let prefix = RecvPartPrefix {
            block_id: ID,
            index,
            payload,
            form,
        };
        self.state.step(self.now, PeerInput::RecvPartPrefix(prefix))
    }
}

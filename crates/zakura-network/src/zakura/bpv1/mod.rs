//! BPv1: block propagation for Zakura v2 P2P.
//!
//! Organized along the clean separation of pure functions, pure state machines,
//! ports, and runtime IO:
//! - [`profile`]: `Profile` (`W2`, `TINY`), coding layout derivation and checked arithmetic
//! - [`tree`]: BLAKE3 KDF part Merkle tree and proof-gated [`VerifiedPart`]
//! - [`codec`]: systematic Reed–Solomon GF(2^16) stripe encoding, decoding, and re-encode check
//! - [`compact`]: authenticated transaction hints and proof-checked pool reconstruction
//! - [`commitment`]: post-NU7 v6 coinbase commitment construction and verification
//! - [`unknown_parent`]: binding, height, target, and proof-of-work checks on metadata whose parent header is unknown
//! - [`assemble`]: canonical block assembly with zero-padding and size checks
//! - [`close`]: versioned `bpv1-close-N` close-cause enum
//! - [`wire`]: seven-message wire grammar, message tables, `WireMessage`, and FIFO data writer

pub mod assemble;
pub mod blocks;
pub(in crate::zakura) mod boundary;
pub mod close;
pub mod codec;
pub mod commitment;
pub mod compact;
pub mod config;
mod hint_schedule;
mod interest;
pub mod memory;
pub(in crate::zakura) mod overlap;
#[cfg(not(zakura_sim))]
mod parity;
pub mod paths;
pub mod peer;
pub mod ports;
pub mod profile;
pub mod proposer;
mod pull_trace;
mod relay;
mod route;
pub mod service;
mod slices;
#[cfg(test)]
mod slices_tests;
mod split;
pub mod stripe_gate;
pub mod tree;
pub(in crate::zakura) mod tx_holders;
pub mod unknown_parent;
pub mod wire;

#[cfg(test)]
mod blocks_tests;
#[cfg(test)]
mod close_tests;
#[cfg(test)]
mod compact_tests;
#[cfg(all(test, not(zakura_sim)))]
mod conformance_tests;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub mod fuzz;
#[cfg(all(test, not(zakura_sim)))]
mod integration_tests;
#[cfg(test)]
mod interest_tests;
#[cfg(test)]
mod miner_mesh;
#[cfg(all(test, not(zakura_sim)))]
mod overlap_replay;
#[cfg(test)]
mod peer_tests;
#[cfg(test)]
mod ports_tests;
#[cfg(test)]
mod reconnect_tests;
#[cfg(all(test, not(zakura_sim)))]
mod repair_bytes;
#[cfg(test)]
mod service_tests;
#[cfg(test)]
mod split_tests;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tree_use_tests;
#[cfg(test)]
mod unknown_parent_tests;

pub use assemble::{assemble_block, AssembleError};
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use blocks::{replay_bpv1_block_bytes, BlockReplaySummary};
pub use blocks::{
    AdmittedBlock, BlockConfig, BlockEvent, BlockInput, BlockOutcome, BlockOutput, BlockPhase,
    BlockStep, BlockTable, ClaimRelease, FallbackReason, HeaderAdmissionResult, MetaEnvelope,
    PartProofKey, PartRefusal, PartSource, PullPeerState, ReleaseReason, StripeJob,
    VerifierVerdict, WorkId, VERIFY_DEADLINE,
};
pub use close::{Bpv1CloseCause, Bpv1CloseRow};
pub use codec::{
    coding_threads, decode_and_check_stripe, encode_body, CodecError, CoderPool, EncodedBody,
};
pub use commitment::{
    coinbase_paths, commit_hash, commitment_payload, commitment_script, expected_tx_path_depth,
    extract_single_commitment, verify_commitment, CoinbaseBinding, CommitmentError,
    CommitmentFields, COMMITMENT_PAYLOAD_LEN, COMMITMENT_SCRIPT_LEN, COMMITMENT_SCRIPT_PREFIX,
};
pub use config::{HavePacing, HolderPolicy, ZakuraBpv1Config, BPV1_SESSION_HELD_OUTPUT_BYTES};
pub use memory::{block_push_bytes, PropagationReserve, SessionBase, ASSEMBLED_BLOCK_BYTES};
pub use paths::{
    arrival_duration, Arrival, PathDirection, PathEstimate, PeerPaths, DEFAULT_UNMEASURED_RATE_BPS,
};
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use peer::{replay_bpv1_peer_bytes, PeerReplaySummary};
pub use peer::{
    BitSet, BlockAdmitted, DropReason, PartAuth, PartToken, PeerConfig, PeerEvent, PeerInput,
    PeerOutput, PeerState, PeerStep, PullGranted, RecvHave, RecvHints, RecvPartPrefix, RecvWant,
    RecvWantEnd, Retire, Seed, Seeds, ServeDone, ServePartQueued, LIVENESS_COOLDOWN, PULL_WINDOW,
    SLOW_X,
};
pub use ports::{
    classify_body_verification_class, BlockFallbackPort, BlockStreamHandle, BlockVerifierPort,
    BodyStorePort, HeaderAdmissionPort, HeaderChainAdmissionAdapter, MemoryBodyStore, PortFuture,
};
pub use profile::{Coding, LayoutError, Profile, NODE_PROFILE, W2_PROFILE_ID};
pub use proposer::{
    compute_body_identity, seed_plan, Bpv1PublishSkip, PreparedCommitment, ProposerConfig,
    ProposerEvent, ProposerInput, ProposerOutput, ProposerState, ProposerStep, SeedPlan,
    SeedPlanAudit, TemplateId,
};
pub use service::{bpv1_service_id, Bpv1Handle, Bpv1Ports, Bpv1Service, Bpv1Startup};
pub use tree::{
    build_part_tree, encoding_id, pad_hash, verify_part_proof, Bpv1Hash, ProofError, VerifiedPart,
};
pub use unknown_parent::{
    check_binding_and_height, check_proof_of_work, check_target_bound, target_bound_applies,
    TargetBound, UnknownParentVerdict,
};
pub use wire::{
    encode_have_frame, encode_part_frame, read_part_prefix, Bpv1FifoQueue, Bpv1Message,
    DataQueueItem, HaveFlags, HaveForm, PartPrefix, WantBitmap, WantEndReason, BPV1_CONTROL_BUDGET,
    BPV1_CONTROL_KIND, BPV1_DATA_BUDGET, BPV1_DATA_KIND, BPV1_STREAMS, BPV1_STREAM_VERSION,
    MAX_WANTS_INFLIGHT, PROPAGATION_DEPTH, ZAKURA_CAP_BPV1,
};
pub use zakura_quic::NodeId;

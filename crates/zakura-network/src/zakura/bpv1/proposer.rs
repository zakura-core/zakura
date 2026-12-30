//! Pure proposer state machine (`ProposerState`, `decision-1`).
//!
//! Moves Reed–Solomon encoding from solve time to template-build time so the
//! coinbase can commit to `C = T("commit", ...)` before the miner starts
//! hashing. `C` names no peer (decision-19). Header-only template updates
//! reuse the prepared encoding (`opt-8`); body changes trigger a fresh encode.
//! A solved block verifies its coinbase commitment, then the proposer builds
//! the seed plan from the neighbours live at that moment, queues `HeaderMeta`
//! and `BlockDone` to every peer, and pushes each neighbour its seeds behind
//! flagged `Have`s (`bpv1-9`, `bpv1-17`, `bpv1-67`).

use std::{cmp::Reverse, collections::VecDeque, time::Duration};

use zakura_chain::{
    block::{self, Header},
    serialization::ZcashDeserialize,
};
use zakura_quic::NodeId;
use zakura_rt::collections::{HashMap, HashSet};

use super::{
    blocks::{MetaEnvelope, WorkId},
    codec::EncodedBody,
    commitment::{
        check_block_commitments, commit_hash, commitment_script, decode_coinbase,
        versioned_commitment, CoinbaseBinding, CommitmentFields, MetaForm, COMMITMENT_SCRIPT_LEN,
    },
    compact::rebuild_time,
    config::HolderPolicy,
    paths::{PeerPaths, DEFAULT_MAX_DEGRADED_HOLDER_PPM, HOLDER_EGRESS_BYTES_PER_SEC},
    profile::{Coding, W2_PROFILE_ID},
    tree::VerifiedPart,
};

/// Maximum prepared encodings, and maximum in-flight encodes, keyed by `body_identity`.
///
/// A miner can solve a template many refreshes old while the mempool
/// fills, so the bound holds more than the last few bodies. A solve whose
/// encoding was evicted anyway encodes its body again
/// ([`ProposerState::restore_encoding`]).
pub const MAX_PREPARED_ENCODINGS: usize = if block::MAX_BLOCK_BYTES >= 128_000_000 {
    4
} else {
    16
};

/// Maximum issued commitments the proposer remembers across every body, so
/// a solve whose encoding was evicted can still be recognized as this
/// node's and encoded again. Each entry is about 200 bytes.
pub const MAX_RECENT_COMMITMENTS: usize = 1024;

/// Opaque mining template identifier.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct TemplateId(pub u64);

/// Configuration for [`ProposerState`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ProposerConfig {
    /// Chain identifier committed in `C`.
    pub chain_id: [u8; 32],
    /// Local node's transport identity (`proposer_node`).
    pub local_node: NodeId,
    /// Permit the experimental deal-3 scheduler to queue direct copies. A
    /// one-part block's copies go out without it ([`seed_plan`]).
    pub direct_copies: bool,
    /// Push only the source parts in deal-1, and seed each stripe's parity
    /// to one neighbour with the push flag only ([`seed_plan`]).
    pub source_first_push: bool,
    /// How the proposer chooses holders for pushed parts.
    pub holder_policy: HolderPolicy,
    /// The most of [`HolderPolicy::Spread`]'s eligible holders that
    /// degraded-holder exclusion drops, in parts per million
    /// ([`SpreadOptions::max_degraded_holder_ppm`]).
    pub max_degraded_holder_ppm: u32,
}

impl ProposerConfig {
    /// Creates the configuration for `chain_id` and `local_node`, with every
    /// policy at its base behaviour: no direct copies, no source-first push
    /// and `legacy` holders. A node takes its policies from
    /// [`super::config::ZakuraBpv1Config`], whose default holder policy is
    /// `spread`.
    pub const fn new(chain_id: [u8; 32], local_node: NodeId) -> Self {
        Self {
            chain_id,
            local_node,
            direct_copies: false,
            source_first_push: false,
            holder_policy: HolderPolicy::Legacy,
            max_degraded_holder_ppm: DEFAULT_MAX_DEGRADED_HOLDER_PPM,
        }
    }
}

/// The index-0 Merkle paths of a template body, which a solve of the body
/// reuses instead of hashing its transactions again.
///
/// No sibling on a path from leaf 0 covers leaf 0, so the paths hold for every
/// coinbase.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TemplatePaths {
    /// The body's transaction count, including the coinbase.
    pub tx_count: u32,
    /// Lookup hints from this exact encoding.
    pub compact: Option<super::compact::Compact>,
    /// Commits to the hints in pieces. Its templates announce themselves
    /// without the hints.
    pub manifest: Option<super::split::Manifest>,
    /// Index-0 txid Merkle siblings.
    pub txid_siblings: Vec<[u8; 32]>,
    /// Index-0 ZIP 244 auth-data Merkle siblings.
    pub auth_siblings: Vec<[u8; 32]>,
}

/// Prepared commitment output ready to embed in the v6 coinbase transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedCommitment {
    /// 32-byte commitment hash `C`.
    pub commitment_hash: [u8; 32],
    /// Exact 37-byte `OP_RETURN` script (`6a 23 BP version C`).
    pub script: [u8; COMMITMENT_SCRIPT_LEN],
    /// Coding tuple committed by `C`.
    pub coding: Coding,
    /// `part_root` committed by `C`.
    pub part_root: [u8; 32],
    /// The template's light-client root, which `HeaderMeta` carries once the
    /// block is solved. `C` does not commit it, so templates for one body on
    /// different parents share `C` and differ only here.
    pub light_client_root: [u8; 32],
}

/// Synchronous input to [`ProposerState::step`].
#[derive(Clone, Debug)]
pub enum ProposerInput {
    /// A new or updated mining template was built.
    TemplateBuilt {
        /// Template identifier.
        template_id: TemplateId,
        /// BLAKE3 identity of `tx_count || B'` (same across header-only changes).
        body_identity: [u8; 32],
        /// The template's light-client root (`hashLightClientRoot`).
        light_client_root: [u8; 32],
    },
    /// Background encode worker completed for `work_id`.
    ///
    /// Each template waiting on the encode keeps the `light_client_root` from
    /// its own `TemplateBuilt`.
    EncodeDone {
        /// Work identity from `StartEncode`.
        work_id: WorkId,
        /// Encoded body (`coding`, `part_root`, `parts`).
        encoded: EncodedBody,
        /// The body's Merkle paths, which the encoding keeps for a solve.
        paths: TemplatePaths,
    },
    /// The encode for `work_id` ended without an encoding: the reserve
    /// refused its lease or the body failed to encode. Its templates get no
    /// commitment, and the next template for the body starts a fresh encode.
    ///
    /// Every encode ends in `EncodeDone` or `EncodeFailed`, so the encodes
    /// the machine counts in flight are the ones the IO shell holds leases
    /// for.
    EncodeFailed {
        /// Work identity from `StartEncode`.
        work_id: WorkId,
    },
    /// A block was solved (locally mined or externally submitted).
    Solved {
        /// Consensus hash of the solved block.
        block_id: block::Hash,
        /// Height of the solved block.
        height: u32,
        /// Serialized full header bytes.
        header_bytes: Vec<u8>,
        /// Serialized coinbase transaction bytes.
        coinbase_bytes: Vec<u8>,
        /// Txid Merkle siblings for index 0.
        txid_siblings: Vec<[u8; 32]>,
        /// ZIP 244 auth-data Merkle siblings for index 0.
        auth_siblings: Vec<[u8; 32]>,
        /// BLAKE3 identity of `tx_count || B'` of the solved block.
        body_identity: [u8; 32],
        /// The neighbours live now, the seed plan's candidates.
        peers: Vec<NodeId>,
        /// Current [`PeerPaths`] snapshot, for `rate_out` and RTT.
        paths: Box<PeerPaths>,
    },
}

/// Effect emitted by [`ProposerState::step`].
#[derive(Clone, Debug)]
pub enum ProposerOutput {
    /// Start encoding `B'` on the encode worker pool.
    StartEncode {
        /// Work identity for staleness filtering (`bpv1-63`).
        work_id: WorkId,
    },
    /// Install the BPv1 commitment output on `template_id`.
    SetCommitment {
        /// Target template.
        template_id: TemplateId,
        /// Computed commitment fields & script.
        commitment: PreparedCommitment,
    },
    /// Admit the solved block locally into `BlockTable` (`as_proposer: true`),
    /// which broadcasts `HeaderMeta` + `BlockDone` to every peer BEFORE seed parts (`bpv1-8`).
    AdmitSolvedLocal {
        /// Solved block height.
        height: u32,
        /// Full metadata envelope.
        envelope: Box<MetaEnvelope>,
        /// All `stripes * n` verified parts.
        parts: Vec<VerifiedPart>,
    },
    /// Queue `peer`'s seeds (`bpv1-9`, `bpv1-17`). After `hold`, the session
    /// writes the deal-1 and deal-2 seeds at once and releases the direct
    /// copies to its idle data writer.
    QueueSeeds {
        /// Seeded neighbour.
        peer: NodeId,
        /// Block hash.
        block_id: block::Hash,
        /// deal-1 and deal-2 seeds, in queue order.
        seeds: Vec<QueuedSeed>,
        /// deal-3 direct copies, in release order.
        copies: Vec<VerifiedPart>,
        /// How long the session keeps them for a peer that may rebuild the
        /// block from its pool. See [`seed_hold`].
        hold: Duration,
    },
}

/// One seed a [`ProposerOutput::QueueSeeds`] queues.
#[derive(Clone, Debug)]
pub struct QueuedSeed {
    /// Verified part to push.
    pub part: VerifiedPart,
    /// Whether the neighbour pushes it onward: a relay flag (decision-24).
    pub relay: bool,
    /// The deal that gave it, for `seed.bytes{deal}`.
    pub deal: SeedDeal,
}

/// Why BPv1 did not publish a solved block. The block still goes out
/// through existing relay.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Bpv1PublishSkip {
    /// The block has no transactions.
    NoCoinbase,
    /// The coinbase holds no single BPv1 commitment: a pool-built or
    /// pre-NU7 block, or a template built while BPv1 had no peers.
    NoCommitment,
    /// The header, transaction count, or body did not serialize.
    Serialize,
    /// No prepared encoding holds the body, and this node issued no recent
    /// template with the block's commitment, so it cannot be this node's.
    NotPrepared,
    /// Encoding the body again on demand failed.
    EncodeFailed,
    /// The coinbase is not a form BPv1 receivers accept, such as v5.
    CoinbaseDecode,
    /// The coinbase is longer than a `HeaderAnnounce` carries.
    CoinbaseTooLong,
    /// The header did not parse.
    HeaderDecode,
    /// No prepared commitment matches both the coinbase's `C` and the
    /// header's block commitments.
    CommitmentMismatch,
}

impl Bpv1PublishSkip {
    /// The metric and trace label.
    pub fn label(self) -> &'static str {
        match self {
            Self::NoCoinbase => "no_coinbase",
            Self::NoCommitment => "no_commitment",
            Self::Serialize => "serialize",
            Self::NotPrepared => "not_prepared",
            Self::EncodeFailed => "encode_failed",
            Self::CoinbaseDecode => "coinbase_decode",
            Self::CoinbaseTooLong => "coinbase_too_long",
            Self::HeaderDecode => "header_decode",
            Self::CommitmentMismatch => "commitment_mismatch",
        }
    }
}

/// Typed event emitted by [`ProposerState::step`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ProposerEvent {
    /// Existing prepared encoding reused across a header-only template update (`opt-8`).
    EncodeReused {
        /// Template id.
        template_id: TemplateId,
        /// Reused body identity.
        body_identity: [u8; 32],
    },
    /// New encoding job started for a changed body.
    EncodeStarted {
        /// Template id.
        template_id: TemplateId,
        /// Work identity.
        work_id: WorkId,
    },
    /// Solved block matched prepared commitment and started BPv1 publication.
    Solved {
        /// Block hash.
        block_id: block::Hash,
    },
    /// A solved block did not start BPv1 publication; existing relay
    /// carries it.
    PublishSkipped {
        /// Block hash.
        block_id: block::Hash,
        /// Why BPv1 skipped it.
        reason: Bpv1PublishSkip,
    },
    /// One seeded neighbour's share of a solved block's seed plan
    /// (decision-19).
    SeedPlanned {
        /// Block hash.
        block_id: block::Hash,
        /// Seeded neighbour.
        peer: NodeId,
        /// Pushed seeds.
        pushed: usize,
        /// Other seeds, direct copies included.
        other: usize,
        /// The `push_rate` the plan assumed, in bytes per second.
        push_rate: u64,
        /// Predicted `finish(H)` after the plan starts.
        finish: Duration,
    },
    /// One solved block's seed plan as a whole: holder exclusion and
    /// balance.
    SeedPlanAudit {
        /// Block hash.
        block_id: block::Hash,
        /// The plan's audit counts.
        audit: SeedPlanAudit,
    },
}

/// Result of one [`ProposerState::step`] transition.
#[derive(Clone, Debug, Default)]
pub struct ProposerStep {
    /// Effects for IO to execute.
    pub outputs: Vec<ProposerOutput>,
    /// Typed events for traces, metrics, and tests.
    pub events: Vec<ProposerEvent>,
}

/// A template waiting on an in-flight encode of its body.
#[derive(Clone, Debug)]
struct Waiter {
    template_id: TemplateId,
    light_client_root: [u8; 32],
}

/// One in-flight encode, shared by every template for its body.
#[derive(Clone, Debug)]
struct PendingEncode {
    work_id: WorkId,
    body_identity: [u8; 32],
    /// Newest at the back, at most [`MAX_COMMITMENTS_PER_BODY`].
    waiters: Vec<Waiter>,
}

/// Maximum issued commitments retained per body identity so solves on earlier
/// templates still match.
const MAX_COMMITMENTS_PER_BODY: usize = 4;

#[derive(Clone, Debug)]
struct PreparedEntry {
    body_identity: [u8; 32],
    encoded: EncodedBody,
    /// The body's Merkle paths, which live and die with its encoding.
    paths: TemplatePaths,
    /// Commitments issued for this body, newest at the back, at most
    /// [`MAX_COMMITMENTS_PER_BODY`]. They share one `C` and differ only by
    /// light-client root.
    commitments: Vec<PreparedCommitment>,
}

impl PreparedEntry {
    /// Records `commitment` unless an equal one is already held, dropping the
    /// oldest past the bound.
    fn remember(&mut self, commitment: &PreparedCommitment) {
        if self.commitments.contains(commitment) {
            return;
        }
        push_bounded(
            &mut self.commitments,
            commitment.clone(),
            MAX_COMMITMENTS_PER_BODY,
        );
    }
}

/// Appends `item` and drops the oldest entries until `items.len() <= max`.
fn push_bounded<T>(items: &mut Vec<T>, item: T, max: usize) {
    items.push(item);
    let excess = items.len().saturating_sub(max);
    items.drain(..excess);
}

/// Pure BPv1 proposer state machine.
#[derive(Clone, Debug)]
pub struct ProposerState {
    config: ProposerConfig,
    next_work_id: u64,
    /// In-flight encodes keyed by body, oldest first, at most
    /// [`MAX_PREPARED_ENCODINGS`]. A template for another body gets no
    /// encode while that many are in flight, so the encode leases stay
    /// within the `Propagation` reserve (mem-5).
    pending: Vec<PendingEncode>,
    /// Prepared encodings keyed by body, oldest first, at most [`MAX_PREPARED_ENCODINGS`].
    prepared: Vec<PreparedEntry>,
    /// Commitments issued to templates, oldest first, at most
    /// [`MAX_RECENT_COMMITMENTS`]. They outlive the encodings they came from.
    recent: VecDeque<PreparedCommitment>,
}

impl ProposerState {
    /// Creates a fresh proposer machine.
    pub fn new(config: ProposerConfig) -> Self {
        Self {
            config,
            next_work_id: 1,
            pending: Vec::new(),
            prepared: Vec::new(),
            recent: VecDeque::new(),
        }
    }

    /// The bytes the prepared encodings hold: each encoding's parts at
    /// [`Coding::encoded_bytes`] and the 32-byte siblings of its Merkle paths.
    /// An encode in flight holds its bytes outside the machine until
    /// [`ProposerInput::EncodeDone`].
    pub fn prepared_bytes(&self) -> u64 {
        self.prepared
            .iter()
            .map(|entry| {
                let siblings = entry.paths.txid_siblings.len() + entry.paths.auth_siblings.len();
                // Widening usize to u64 is lossless on supported targets.
                entry
                    .encoded
                    .coding
                    .encoded_bytes()
                    .saturating_add(32 * siblings as u64)
                    .saturating_add(
                        entry
                            .paths
                            .compact
                            .as_ref()
                            .map_or(0, |data| data.0.len() as u64),
                    )
                    .saturating_add(
                        entry
                            .paths
                            .manifest
                            .as_ref()
                            .map_or(0, |manifest| manifest.encoded_len() as u64),
                    )
            })
            .fold(0, u64::saturating_add)
    }

    /// Whether a solve of `body_identity` whose coinbase commits to
    /// `commitment_hash` has lost its prepared encoding, though this node
    /// issued that commitment to a recent template. The caller then encodes
    /// the body again and passes it to [`Self::restore_encoding`].
    pub fn needs_encoding(&self, body_identity: [u8; 32], commitment_hash: [u8; 32]) -> bool {
        !self.prepared.iter().any(|entry| {
            entry.body_identity == body_identity
                && entry
                    .commitments
                    .iter()
                    .any(|c| c.commitment_hash == commitment_hash)
        }) && self
            .recent
            .iter()
            .any(|commitment| commitment.commitment_hash == commitment_hash)
    }

    /// Prepares `encoded` again for `body_identity` after its encoding was
    /// evicted, with every recent commitment issued for it. Returns `false`,
    /// and keeps nothing, unless `encoded` hashes to `commitment_hash`, the
    /// commitment the solved coinbase holds, and this node issued that
    /// commitment to a recent template.
    pub fn restore_encoding(
        &mut self,
        body_identity: [u8; 32],
        commitment_hash: [u8; 32],
        encoded: EncodedBody,
        paths: TemplatePaths,
    ) -> bool {
        if self.hash_with_metadata(encoded.coding, encoded.part_root, &paths) != commitment_hash {
            return false;
        }
        let mut commitments: Vec<PreparedCommitment> = self
            .recent
            .iter()
            .filter(|commitment| commitment.commitment_hash == commitment_hash)
            .cloned()
            .collect();
        if commitments.is_empty() {
            return false;
        }
        let excess = commitments.len().saturating_sub(MAX_COMMITMENTS_PER_BODY);
        commitments.drain(..excess);
        self.prepared
            .retain(|entry| entry.body_identity != body_identity);
        push_bounded(
            &mut self.prepared,
            PreparedEntry {
                body_identity,
                encoded,
                paths,
                commitments,
            },
            MAX_PREPARED_ENCODINGS,
        );
        true
    }

    /// Executes one synchronous proposer transition.
    pub fn step(&mut self, input: ProposerInput) -> ProposerStep {
        let mut step = ProposerStep::default();
        match input {
            ProposerInput::TemplateBuilt {
                template_id,
                body_identity,
                light_client_root,
            } => {
                let waiter = Waiter {
                    template_id,
                    light_client_root,
                };
                if let Some(at) = self
                    .prepared
                    .iter()
                    .position(|e| e.body_identity == body_identity)
                {
                    // opt-8: a header-only update reuses the encoding; `C` is a cheap hash.
                    step.events.push(ProposerEvent::EncodeReused {
                        template_id,
                        body_identity,
                    });
                    self.commit(at, &waiter, &mut step);
                } else if let Some(pending) = self
                    .pending
                    .iter_mut()
                    .find(|p| p.body_identity == body_identity)
                {
                    // Join the body's in-flight encode instead of restarting it.
                    push_bounded(&mut pending.waiters, waiter, MAX_COMMITMENTS_PER_BODY);
                } else if self.pending.len() < MAX_PREPARED_ENCODINGS {
                    let work_id = WorkId(self.next_work_id);
                    self.next_work_id = self.next_work_id.wrapping_add(1).max(1);
                    self.pending.push(PendingEncode {
                        work_id,
                        body_identity,
                        waiters: vec![waiter],
                    });
                    step.events.push(ProposerEvent::EncodeStarted {
                        template_id,
                        work_id,
                    });
                    step.outputs.push(ProposerOutput::StartEncode { work_id });
                }
            }
            ProposerInput::EncodeDone {
                work_id,
                encoded,
                paths,
            } => {
                // bpv1-63: a completion for an unknown or evicted encode is stale.
                let Some(at) = self.pending.iter().position(|p| p.work_id == work_id) else {
                    return step;
                };
                let pending = self.pending.remove(at);
                push_bounded(
                    &mut self.prepared,
                    PreparedEntry {
                        body_identity: pending.body_identity,
                        encoded,
                        paths,
                        commitments: Vec::new(),
                    },
                    MAX_PREPARED_ENCODINGS,
                );
                let at = self.prepared.len() - 1;
                for waiter in &pending.waiters {
                    self.commit(at, waiter, &mut step);
                }
            }
            ProposerInput::EncodeFailed { work_id } => {
                self.pending.retain(|p| p.work_id != work_id);
            }
            ProposerInput::Solved {
                block_id,
                height,
                header_bytes,
                coinbase_bytes,
                txid_siblings,
                auth_siblings,
                body_identity,
                peers,
                paths,
            } => {
                let skip = |mut step: ProposerStep, reason| {
                    step.events
                        .push(ProposerEvent::PublishSkipped { block_id, reason });
                    step
                };
                let Some(entry) = self
                    .prepared
                    .iter()
                    .find(|e| e.body_identity == body_identity)
                else {
                    // No prepared encoding (e.g., external submission miss) -> existing relay.
                    return skip(step, Bpv1PublishSkip::NotPrepared);
                };
                // bpv1-9 & 06 §1: verify coinbase holds a committed hash C from this prepared entry.
                // A pool may rebuild the coinbase in a form receivers refuse,
                // such as v5; that block goes out through existing relay.
                let Ok(coinbase_tx) = decode_coinbase(&coinbase_bytes) else {
                    return skip(step, Bpv1PublishSkip::CoinbaseDecode);
                };
                let Ok((version, found_commit)) = versioned_commitment(&coinbase_tx) else {
                    return skip(step, Bpv1PublishSkip::NoCommitment);
                };
                let mut hdr_slice = header_bytes.as_slice();
                let Ok(header) = Header::zcash_deserialize(&mut hdr_slice) else {
                    return skip(step, Bpv1PublishSkip::HeaderDecode);
                };
                // Templates for one body on different parents share `C`; the
                // header's `hashBlockCommitments` picks the light-client root
                // the block was built on, which receivers check (check-3).
                let Some(commitment) = entry.commitments.iter().rev().find(|c| {
                    c.script[4] == version
                        && c.commitment_hash == found_commit
                        && check_block_commitments(
                            &header,
                            &coinbase_tx,
                            &auth_siblings,
                            c.light_client_root,
                        )
                        .is_ok()
                }) else {
                    return skip(step, Bpv1PublishSkip::CommitmentMismatch);
                };

                if entry.paths.manifest.is_some()
                    && coinbase_bytes.len() > super::wire::MAX_ANNOUNCE_COINBASE_BYTES
                {
                    return skip(step, Bpv1PublishSkip::CoinbaseTooLong);
                }

                let coding = entry.encoded.coding;
                let part_root = entry.encoded.part_root;
                let parts = entry.encoded.parts.clone();

                let binding = CoinbaseBinding {
                    coinbase: coinbase_bytes,
                    txid_siblings,
                    auth_siblings,
                    light_client_root: commitment.light_client_root,
                };
                let envelope = Box::new(MetaEnvelope {
                    block_id,
                    header_bytes,
                    binding,
                    coding,
                    part_root,
                    proposer_node: self.config.local_node,
                    compact: entry.paths.compact.clone(),
                    manifest: entry.paths.manifest.clone(),
                });

                tracing::info!(%block_id, compact = envelope.compact.is_some(), version, "bpv1_proposer_form");
                let plan_start = std::time::Instant::now();
                let plan = seed_plan_with_options(
                    &coding,
                    self.config.local_node,
                    &peers,
                    &paths,
                    self.config.direct_copies,
                    self.config.source_first_push,
                    self.config.holder_policy,
                    SpreadOptions {
                        max_degraded_holder_ppm: self.config.max_degraded_holder_ppm,
                        parity_relays: cold_parity_count(&coding),
                    },
                );
                let plan_us = plan_start.elapsed().as_micros();
                step.events.push(ProposerEvent::Solved { block_id });
                step.events.push(ProposerEvent::SeedPlanAudit {
                    block_id,
                    audit: plan.audit,
                });
                for holder in &plan.holders {
                    step.events.push(ProposerEvent::SeedPlanned {
                        block_id,
                        peer: holder.peer,
                        pushed: holder.pushed,
                        other: holder.other,
                        push_rate: holder.push_rate,
                        finish: holder.finish,
                    });
                }
                // 1. AdmitSolvedLocal emits PublishAdmitted -> HeaderMeta, then
                //    BlockDone, to every connected peer BEFORE any seed
                //    (`bpv1-8`, `bpv1-9`).
                step.outputs.push(ProposerOutput::AdmitSolvedLocal {
                    height,
                    envelope,
                    parts: parts.clone(),
                });
                // 2. Each neighbour's seeds and direct copies; its session
                //    releases the copies once its data writer is idle.
                let compact = entry.paths.compact.is_some();
                let mut seeds = queue_seeds(block_id, &coding, &plan, &parts, |peer| {
                    if compact {
                        seed_hold(&coding, &paths, peer)
                    } else {
                        Duration::ZERO
                    }
                });
                eprintln!(
                    "BPPLAN {block_id} {plan_us} {} {}",
                    plan_start.elapsed().as_micros(),
                    coding.stripes
                );
                if self.config.holder_policy == HolderPolicy::Spread {
                    // The longest proposer-to-holder links start first.
                    seeds.sort_by_key(|output| match output {
                        ProposerOutput::QueueSeeds { peer, .. } => (
                            Reverse(paths.get(peer).and_then(|path| path.min_rtt)),
                            *peer.as_bytes(),
                        ),
                        _ => (Reverse(None), [0; 32]),
                    });
                }
                step.outputs.extend(seeds);
            }
        }
        step
    }

    /// Builds `C` for `waiter` over prepared entry `at`, records it, and installs it.
    fn commit(&mut self, at: usize, waiter: &Waiter, step: &mut ProposerStep) {
        let coding = self.prepared[at].encoded.coding;
        let part_root = self.prepared[at].encoded.part_root;
        let commitment = self.build_commitment(coding, part_root, waiter, &self.prepared[at].paths);
        self.prepared[at].remember(&commitment);
        if !self.recent.contains(&commitment) {
            if self.recent.len() == MAX_RECENT_COMMITMENTS {
                self.recent.pop_front();
            }
            self.recent.push_back(commitment.clone());
        }
        step.outputs.push(ProposerOutput::SetCommitment {
            template_id: waiter.template_id,
            commitment,
        });
    }

    /// Returns the body identity and Merkle paths of the prepared body with
    /// `tx_count` transactions whose templates commit to `commitment_hash`.
    ///
    /// The paths share their encoding's lifetime, so a solve the proposer can
    /// publish always finds them.
    pub fn prepared_paths(
        &self,
        commitment_hash: [u8; 32],
        tx_count: u32,
    ) -> Option<([u8; 32], &TemplatePaths)> {
        self.prepared
            .iter()
            .find(|entry| {
                entry.paths.tx_count == tx_count
                    && entry
                        .commitments
                        .iter()
                        .any(|c| c.commitment_hash == commitment_hash)
            })
            .map(|entry| (entry.body_identity, &entry.paths))
    }

    /// Returns this proposer's `C` for an encoding with `coding` and `part_root`.
    ///
    /// It retains nothing, so a solve cannot match it unless a template
    /// registers the body.
    pub fn commitment_hash(&self, coding: Coding, part_root: [u8; 32]) -> [u8; 32] {
        self.hash_with_metadata(coding, part_root, &TemplatePaths::default())
    }

    fn hash_with_metadata(
        &self,
        coding: Coding,
        part_root: [u8; 32],
        paths: &TemplatePaths,
    ) -> [u8; 32] {
        commit_hash(&CommitmentFields {
            compact: paths.compact.clone(),
            manifest: paths.manifest.clone(),
            chain_id: self.config.chain_id,
            profile_id: W2_PROFILE_ID,
            coding,
            part_root,
            proposer_node: self.config.local_node,
        })
    }

    fn build_commitment(
        &self,
        coding: Coding,
        part_root: [u8; 32],
        waiter: &Waiter,
        paths: &TemplatePaths,
    ) -> PreparedCommitment {
        let Waiter {
            light_client_root, ..
        } = *waiter;
        let version = MetaForm::of(paths.compact.as_ref(), paths.manifest.as_ref()).version();
        let commitment_hash = self.hash_with_metadata(coding, part_root, paths);
        let mut script = commitment_script(commitment_hash);
        script[4] = version;
        PreparedCommitment {
            commitment_hash,
            script,
            coding,
            part_root,
            light_client_root,
        }
    }
}

/// Which deal of the seed plan queued a seed.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum SeedDeal {
    /// deal-1: every part once, pushed unless every neighbour is at its cap
    /// or the part is parity under `source_first_push`.
    One,
    /// deal-2: cover copies so the loss of one neighbour costs parity only.
    Two,
    /// deal-3: a direct copy of a part the neighbour lacks, released while
    /// its data writer would otherwise idle.
    Direct,
}

/// One seed of the plan.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PlannedSeed {
    /// Seeded neighbour.
    pub peer: NodeId,
    /// Wire part index.
    pub index: u32,
    /// Whether the neighbour pushes it on (decision-24).
    pub pushed: bool,
    /// The deal that gave it.
    pub deal: SeedDeal,
}

/// One seeded neighbour's share of the plan, for traces.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HolderPlan {
    /// Seeded neighbour.
    pub peer: NodeId,
    /// Pushed seeds.
    pub pushed: usize,
    /// Other seeds, direct copies included.
    pub other: usize,
    /// The `push_rate` the plan assumed.
    pub push_rate: u64,
    /// Predicted `finish(H)` after the plan starts: when the holder's push
    /// reaches its slowest peer. Without pushed seeds, when its seeds arrive.
    pub finish: Duration,
}

/// One seed plan's holder exclusion and balance, for the `seed_plan_audit`
/// trace.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct SeedPlanAudit {
    /// Neighbours the plan could seed before degraded-holder exclusion.
    pub eligible: usize,
    /// Holders that push at least one part.
    pub active_holders: usize,
    /// The most parts one holder pushes across the block.
    pub max_pushed_per_block: usize,
    /// Degraded holders left out of the pushes.
    pub excluded_total: usize,
    /// Excluded holders whose excess loss exceeds the maximum.
    pub excluded_loss: usize,
    /// Excluded holders with recent deadline misses. A holder can count
    /// here and under `excluded_loss`.
    pub excluded_miss: usize,
    /// Degraded holders kept because the exclusion cap was reached.
    pub capped_exclusions: usize,
    /// The median peer loss that excess loss counts from, in parts per
    /// million.
    pub median_peer_loss_ppm: u32,
}

/// The proposer's seeds for one solved block (decision-19).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SeedPlan {
    /// The private cold trial queues its extra parity relays before sources.
    pub(super) early_parity: bool,
    /// deal-1 and deal-2 seeds, in queue order.
    pub covering: Vec<PlannedSeed>,
    /// deal-3 direct copies, closest neighbour first, each neighbour's in
    /// release order.
    pub direct: Vec<PlannedSeed>,
    /// Each eligible neighbour's share, in neighbour order.
    pub holders: Vec<HolderPlan>,
    /// Holder exclusion and balance across the plan.
    pub audit: SeedPlanAudit,
}

/// Groups `seeds` by neighbour, each in queue order, the neighbours in
/// order of their first seed.
pub fn by_peer(seeds: &[PlannedSeed]) -> Vec<(NodeId, Vec<PlannedSeed>)> {
    let mut groups: Vec<(NodeId, Vec<PlannedSeed>)> = Vec::new();
    for seed in seeds {
        match groups.iter_mut().find(|(peer, _)| *peer == seed.peer) {
            Some((_, group)) => group.push(*seed),
            None => groups.push((seed.peer, vec![*seed])),
        }
    }
    groups
}

// Preserve the normal seed hold for smaller blocks during the private trial.
pub(super) fn cold_mesh(coding: &Coding) -> bool {
    (coding.k, coding.n, coding.stripes) == (64, 86, 62)
        && super::compact::private_switch("WAVE_COLD_MESH")
}

fn cold_parity_count(coding: &Coding) -> (u32, u32) {
    if !cold_mesh(coding) {
        return (0, 0);
    }
    match std::env::var("WAVE_PARITY_RELAY").as_deref() {
        Ok("4") => (4, 0),
        Ok("8") => (8, 0),
        Ok("4+2") => (4, 2),
        Ok("8+2") => (8, 2),
        Ok("10+2") => (10, 2),
        _ => (0, 0),
    }
}

/// How long the proposer keeps `peer`'s seeds of a compact block. A peer whose
/// pool holds the block needs none of them, and says so with `BlockDone` once
/// it has rebuilt the parts. That takes a round trip and the rebuild. A peer
/// that is not done by then gets every seed it may still want, so a block that
/// no pool holds spreads as one without hints does, this much later.
pub(super) fn seed_hold(coding: &Coding, paths: &PeerPaths, peer: &NodeId) -> Duration {
    let rtt = paths.get(peer).and_then(|path| path.min_rtt);
    // The private disjoint-pool experiment gives every miner its own spends.
    // No peer can cancel a seed by rebuilding this body.
    if cold_mesh(coding) {
        return Duration::ZERO;
    }
    let hold = if std::env::var_os("WAVE_EARLY_SEEDS").is_some() {
        Duration::from_millis(30)
    } else {
        rebuild_time(coding)
    };
    rtt.unwrap_or_else(|| paths.median_rtt())
        .saturating_add(hold)
}

/// One [`ProposerOutput::QueueSeeds`] per neighbour in `plan`: its deal-1
/// and deal-2 seeds, then its direct copies, the neighbours in order of
/// their first seed. `hold` says how long each neighbour's session keeps them.
///
/// A neighbour's source seeds go before its parity seeds. The proposer
/// queues every seed at once, and its link drains the neighbours' queues
/// side by side, so the source parts mostly leave before the parity parts.
/// Parity mixed in delays the last stripe's `k`-th seed: in B9's 32 MB
/// blocks, 127 of the first 496 seeds were parity.
///
/// Within each class, a neighbour's seeds take their stripes in turn, so
/// the proposer's link never writes one stripe whole before the next one
/// starts. The stripe that leads rotates across neighbours that hold seeds
/// of more than one stripe.
pub fn queue_seeds(
    block_id: block::Hash,
    coding: &Coding,
    plan: &SeedPlan,
    parts: &[VerifiedPart],
    hold: impl Fn(&NodeId) -> Duration,
) -> Vec<ProposerOutput> {
    // Widening u32 to usize is lossless on supported targets.
    let part = |seed: &PlannedSeed| parts[seed.index as usize].clone();
    let mut copies = by_peer(&plan.direct);
    let mut outputs = Vec::new();
    let (mut source_lead, mut parity_lead) = (0, 0);
    let parity = |seed: &PlannedSeed| {
        coding
            .split_index(seed.index)
            .is_some_and(|(_, slot)| slot >= coding.k)
    };
    let stripe_order = cold_mesh(coding) && super::compact::private_switch("WAVE_STRIPE_ORDER");
    // Start the short stripe early. It can tolerate only two late seeds.
    let short_first = stripe_order && super::compact::private_switch("WAVE_TREE");
    for (peer, seeds) in by_peer(&plan.covering) {
        let seeds = if stripe_order {
            let mut ordered = seeds;
            ordered.sort_by_key(|seed| {
                let (stripe, slot) = coding
                    .split_index(seed.index)
                    .unwrap_or((u32::MAX, u32::MAX));
                let is_parity = slot >= coding.k;
                let unpushed_parity = is_parity && !seed.pushed;
                let full = short_first && stripe != coding.stripes - 1;
                (unpushed_parity, full, stripe, is_parity, slot)
            });
            ordered
        } else {
            let (parity_seeds, sources) = seeds.into_iter().partition(parity);
            let mut seeds = interleave_stripes(coding, sources, &mut source_lead);
            let mut parity_first = interleave_stripes(coding, parity_seeds, &mut parity_lead);
            if std::env::var_os("WAVE_PARITY_FIRST").is_some() {
                std::mem::swap(&mut seeds, &mut parity_first);
            }
            seeds.extend(parity_first);
            if plan.early_parity {
                seeds.sort_by_key(|seed| !(seed.pushed && parity(seed)));
            }
            seeds
        };
        let copies = copies
            .iter()
            .position(|(p, _)| *p == peer)
            .map_or_else(Vec::new, |at| copies.remove(at).1);
        outputs.push(ProposerOutput::QueueSeeds {
            peer,
            block_id,
            seeds: seeds
                .iter()
                .map(|seed| QueuedSeed {
                    part: part(seed),
                    relay: seed.pushed,
                    deal: seed.deal,
                })
                .collect(),
            copies: copies.iter().map(part).collect(),
            hold: hold(&peer),
        });
    }
    for (peer, copies) in copies {
        outputs.push(ProposerOutput::QueueSeeds {
            peer,
            block_id,
            seeds: Vec::new(),
            copies: copies.iter().map(part).collect(),
            hold: hold(&peer),
        });
    }
    outputs
}

/// Reorders one neighbour's `seeds` to take the stripes in turn, starting
/// at `leading_stripe`, each stripe in its planned order. When the seeds
/// span more than one stripe, the next neighbour starts at the next stripe.
fn interleave_stripes(
    coding: &Coding,
    seeds: Vec<PlannedSeed>,
    leading_stripe: &mut u32,
) -> Vec<PlannedSeed> {
    if coding.stripes < 2 {
        return seeds;
    }
    // Widening u32 to usize is lossless on supported targets.
    let stripes = coding.stripes as usize;
    let mut by_stripe: Vec<VecDeque<PlannedSeed>> = vec![VecDeque::new(); stripes];
    for seed in seeds {
        let stripe = coding.split_index(seed.index).map_or(0, |(s, _)| s);
        by_stripe[stripe as usize].push_back(seed);
    }
    if by_stripe.iter().filter(|seeds| !seeds.is_empty()).count() < 2 {
        return by_stripe.into_iter().flatten().collect();
    }
    let start = *leading_stripe as usize;
    *leading_stripe = (*leading_stripe + 1) % coding.stripes;
    let mut ordered = Vec::new();
    loop {
        let before = ordered.len();
        for turn in 0..stripes {
            if let Some(seed) = by_stripe[(start + turn) % stripes].pop_front() {
                ordered.push(seed);
            }
        }
        if ordered.len() == before {
            return ordered;
        }
    }
}

/// One neighbour's share of the plan as the deals build it.
struct Share {
    peer: NodeId,
    /// Seed bytes given so far; the next seed queues behind them.
    bytes: u64,
    /// Pushed seed bytes given so far, in push order.
    pushed_bytes: u64,
    held: HashSet<u32>,
    /// Seeds per stripe, indexed by stripe.
    held_in: Vec<u32>,
    /// Pushed seeds per stripe, indexed by stripe.
    pushed_in: Vec<u32>,
}

impl Share {
    fn new(coding: &Coding, peer: NodeId) -> Self {
        // Widening u32 to usize is lossless on supported targets.
        let stripes = coding.stripes as usize;
        Self {
            peer,
            bytes: 0,
            pushed_bytes: 0,
            held: HashSet::new(),
            held_in: vec![0; stripes],
            pushed_in: vec![0; stripes],
        }
    }

    fn give(&mut self, coding: &Coding, index: u32, pushed: bool) {
        // Widening u32 to usize is lossless on supported targets.
        let stripe = coding.split_index(index).map_or(0, |(s, _)| s) as usize;
        let bytes = u64::from(coding.wire_len(index).unwrap_or(0));
        self.bytes = self.bytes.saturating_add(bytes);
        self.held.insert(index);
        self.held_in[stripe] += 1;
        if pushed {
            self.pushed_bytes = self.pushed_bytes.saturating_add(bytes);
            self.pushed_in[stripe] += 1;
        }
    }
}

/// Move parity off the backup only when every relay gets a different holder.
/// Keep all source assignments, including the three in the partial stripe.
fn promote_parity(
    coding: &Coding,
    plan: &mut SeedPlan,
    peers: &[NodeId],
    (full, partial): (u32, u32),
) {
    if !matches!(full, 4 | 8 | 10)
        || !matches!(partial, 0 | 2)
        || peers.len() < (coding.k + full + 1) as usize
        || (coding.k, coding.n, coding.stripes) != (64, 86, 62)
    {
        return;
    }
    let mut load: HashMap<NodeId, usize> = peers.iter().map(|&peer| (peer, 0)).collect();
    let mut occupied = vec![HashSet::<NodeId>::default(); coding.stripes as usize];
    for seed in &plan.covering {
        occupied[(seed.index / coding.n) as usize].insert(seed.peer);
        if seed.pushed {
            *load.entry(seed.peer).or_default() += 1;
        }
    }
    let mut promoted = vec![0; coding.stripes as usize];
    for seed in &mut plan.covering {
        let stripe = (seed.index / coding.n) as usize;
        let slot = seed.index % coding.n;
        let count = if coding.is_padding(stripe as u32 * coding.n + coding.k - 1) {
            partial
        } else {
            full
        };
        if slot < coding.k || slot >= coding.k + count || seed.pushed {
            continue;
        }
        let taken = &mut occupied[stripe];
        if peers.len().saturating_sub(taken.len()) < (count - promoted[stripe]) as usize {
            continue;
        }
        let Some(&peer) = peers
            .iter()
            .filter(|p| !taken.contains(*p))
            .min_by_key(|p| (load[*p], *p.as_bytes()))
        else {
            continue;
        };
        seed.peer = peer;
        seed.pushed = true;
        taken.insert(peer);
        *load.entry(peer).or_default() += 1;
        promoted[stripe] += 1;
        plan.early_parity = true;
    }
}

/// Builds the seed plan over `peers` (decision-19).
///
/// A neighbour outside `SLOW_X` × the median seed arrival of an even share
/// is not eligible. Seed arrival uses the proposer's `rate_out`.
/// - deal-1 gives every non-padding part once, as a pushed seed, to the
///   neighbour with the earliest push finish
///   [`PeerPaths::push_arrival`]. A neighbour takes at most
///   `cap = min(n − k, ceil(real / eligible))` pushed seeds of a stripe,
///   where `real` counts the stripe's non-padding parts. The even share
///   bounds what any `floor((n − k) / cap)` withholding holders can take
///   from a stripe to `n − k` parts, so the others still push `k` (counting
///   padding). A part left once every neighbour is at its cap goes to the
///   earliest seed arrival as an other seed; that happens only with fewer
///   than `ceil(real / (n − k))` eligible neighbours.
///
///   With `source_first_push`, deal-1 pushes only the source parts, and
///   `real` counts only the stripe's non-padding source parts. All of a
///   stripe's parity parts then go as other seeds to one neighbour: the one
///   with the fewest pushed seeds of the stripe, then the earliest seed
///   arrival. A node whose holders all push reaches `k` with source parts
///   only and skips the decode (decision-10). One withholding holder leaves
///   its stripe short, and the nodes it serves must pull. If the parity
///   holder is lost too, they repair from the proposer (decision-20).
/// - deal-2 copies a neighbour's parts to the next-earliest neighbour as
///   other seeds while losing it would leave a stripe below `k` distinct
///   parts at the others (bpv1-67). Padding counts as held.
/// - deal-3 lists direct copies: each neighbour may get any part it lacks
///   while it holds fewer than `k` parts of the stripe. A neighbour's
///   copies go latest holder push first (a part nobody pushes counts as
///   latest), so the copies most likely to beat the push go out first, and
///   the neighbours go closest first: earliest arrival of their seeds. The
///   session releases copies only while its data writer would idle, and
///   drops each one the neighbour turns out not to need.
///
///   A one-part block always gets deal-3, whatever `direct_copies` says:
///   every neighbour that holds no part gets the source part, so the block
///   reaches every neighbour in one hop. The part is at most `S_MIN`.
pub fn seed_plan(
    coding: &Coding,
    local: NodeId,
    peers: &[NodeId],
    paths: &PeerPaths,
    direct_copies: bool,
    source_first_push: bool,
) -> SeedPlan {
    seed_plan_with_holders(
        coding,
        local,
        peers,
        paths,
        direct_copies,
        source_first_push,
        HolderPolicy::Legacy,
    )
}

/// The most pushed parts per stripe that one healthy holder takes before
/// `Spread` falls back to degraded holders.
const MAX_HEALTHY_HOLDER_CAP: u32 = 3;

/// `Spread`'s holders without the degraded peers ([`PeerPaths::is_degraded`])
/// when the healthy ones can push every stripe's `pushed_per_stripe` parts
/// at most [`MAX_HEALTHY_HOLDER_CAP`] each and number at least `k / 2`.
/// Otherwise all of `holders`. A degraded holder delays every peer it
/// pushes to and loses packets on the way (B6-2).
///
/// At most `max_degraded_ppm` of `holders` drop out. When more
/// are degraded, the worst drop out, by excess loss then by recent misses,
/// so no fault pattern collapses the pushes onto a few holders. Returns the
/// holders and the exclusion counts of the audit.
fn healthy_holders(
    paths: &PeerPaths,
    holders: Vec<NodeId>,
    pushed_per_stripe: u32,
    k: u32,
    max_degraded_ppm: u32,
) -> (Vec<NodeId>, SeedPlanAudit) {
    let mut degraded: Vec<NodeId> = holders
        .iter()
        .copied()
        .filter(|peer| paths.is_degraded(peer))
        .collect();
    // Widening usize to u64 and back is lossless: the result is at most
    // `holders.len()`.
    let limit =
        (holders.len() as u64 * u64::from(max_degraded_ppm.min(1_000_000)) / 1_000_000) as usize;
    let mut audit = SeedPlanAudit {
        eligible: holders.len(),
        median_peer_loss_ppm: paths.median_loss_ppm(),
        ..SeedPlanAudit::default()
    };
    if degraded.len() > limit {
        degraded.sort_by_cached_key(|peer| {
            (
                Reverse(paths.excess_loss_ppm(peer)),
                Reverse(paths.decayed_misses_milli(peer)),
                *peer.as_bytes(),
            )
        });
        audit.capped_exclusions = degraded.len() - limit;
        degraded.truncate(limit);
    }
    let excluded: HashSet<NodeId> = degraded.iter().copied().collect();
    let healthy: Vec<NodeId> = holders
        .iter()
        .copied()
        .filter(|peer| !excluded.contains(peer))
        .collect();
    // Widening usize to u64 is lossless on supported targets.
    let count = healthy.len() as u64;
    let covers = count.saturating_mul(u64::from(MAX_HEALTHY_HOLDER_CAP))
        >= u64::from(pushed_per_stripe)
        && count >= u64::from(k / 2).max(1);
    if !covers {
        return (holders, audit);
    }
    audit.excluded_total = excluded.len();
    audit.excluded_loss = degraded
        .iter()
        .filter(|peer| paths.is_loss_degraded(peer))
        .count();
    audit.excluded_miss = degraded
        .iter()
        .filter(|peer| paths.is_miss_degraded(peer))
        .count();
    (healthy, audit)
}

/// [`seed_plan`] under a holder policy. [`HolderPolicy::Spread`] admits
/// near, healthy holders first, one per pushed part, prices each holder's
/// fanout and path loss, deals the pushed parts slot by slot across the
/// stripes, and caps each holder at its even share of a stripe's pushed
/// parts.
pub(super) fn seed_plan_with_holders(
    coding: &Coding,
    local: NodeId,
    peers: &[NodeId],
    paths: &PeerPaths,
    direct_copies: bool,
    source_first_push: bool,
    holder_policy: HolderPolicy,
) -> SeedPlan {
    seed_plan_with_options(
        coding,
        local,
        peers,
        paths,
        direct_copies,
        source_first_push,
        holder_policy,
        SpreadOptions::default(),
    )
}

/// Options that only [`HolderPolicy::Spread`] reads.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) struct SpreadOptions {
    /// Extra parity relays per full and partial stripe in the cold experiment.
    pub parity_relays: (u32, u32),
    /// The most of the eligible holders that degraded-holder exclusion
    /// drops, in parts per million. When more are degraded, the
    /// worst drop out.
    pub max_degraded_holder_ppm: u32,
}

impl Default for SpreadOptions {
    fn default() -> Self {
        Self {
            parity_relays: (0, 0),
            max_degraded_holder_ppm: DEFAULT_MAX_DEGRADED_HOLDER_PPM,
        }
    }
}

/// [`seed_plan_with_holders`] with the [`SpreadOptions`].
#[allow(clippy::too_many_arguments)]
pub(super) fn seed_plan_with_options(
    coding: &Coding,
    local: NodeId,
    peers: &[NodeId],
    paths: &PeerPaths,
    direct_copies: bool,
    source_first_push: bool,
    holder_policy: HolderPolicy,
    spread_options: SpreadOptions,
) -> SeedPlan {
    if holder_policy == HolderPolicy::Spread && source_first_push && !direct_copies {
        if let Some(route) =
            super::relay::Route::configured(coding, local, zakura_rt::time::Instant::now())
        {
            let mut plan = SeedPlan {
                covering: route.seeds(coding),
                early_parity: true,
                ..SeedPlan::default()
            };
            for (peer, seeds) in by_peer(&plan.covering) {
                let bytes = seeds
                    .iter()
                    .filter_map(|seed| coding.wire_len(seed.index))
                    .map(u64::from)
                    .sum();
                plan.audit.max_pushed_per_block = plan.audit.max_pushed_per_block.max(seeds.len());
                plan.holders.push(HolderPlan {
                    peer,
                    pushed: seeds.len(),
                    other: 0,
                    push_rate: paths.push_rate(&peer),
                    finish: paths.seed_time(&peer, bytes),
                });
            }
            plan.audit.active_holders = plan.holders.len();
            plan.audit.eligible = plan.holders.len();
            tracing::info!(
                holders = plan.holders.len(),
                parts = plan.covering.len(),
                "tree_seed_plan"
            );
            return plan;
        }
    }
    let mut unique: Vec<NodeId> = Vec::with_capacity(peers.len());
    for &peer in peers {
        if peer != local && !unique.contains(&peer) {
            unique.push(peer);
        }
    }
    unique.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    let parts: Vec<u32> = (0..coding.total_parts().unwrap_or(0))
        .filter(|&index| !coding.is_padding(index))
        .collect();
    if unique.is_empty() || parts.is_empty() {
        return SeedPlan::default();
    }
    let body_bytes: u64 = parts
        .iter()
        .map(|&index| u64::from(coding.wire_len(index).unwrap_or(0)))
        .sum();
    // Widening usize to u64 is lossless on supported targets.
    let share_bytes = body_bytes.div_ceil(unique.len() as u64);
    let n = coding.n;
    let k = coding.k;
    let parity = n - k;
    let stripe_of = |index: u32| coding.split_index(index).map_or(0, |(s, _)| s);
    let slot_of = |index: u32| coding.split_index(index).map_or(0, |(_, slot)| slot);
    // deal-1's pushed set. With `source_first_push` it is the source parts,
    // and the parity goes out after them, unpushed.
    let (mut to_push, unpushed): (Vec<u32>, Vec<u32>) = parts
        .iter()
        .partition(|&&index| !source_first_push || slot_of(index) < k);
    let mut push_in: HashMap<u32, u32> = HashMap::new();
    for &index in &to_push {
        *push_in.entry(stripe_of(index)).or_insert(0) += 1;
    }
    let pushed_per_stripe = push_in.values().copied().max().unwrap_or(0);
    let spread = holder_policy == HolderPolicy::Spread;
    let mut audit = SeedPlanAudit {
        median_peer_loss_ppm: paths.median_loss_ppm(),
        ..SeedPlanAudit::default()
    };
    // Widening usize to u64 is lossless on supported targets.
    let recipients = unique.len().saturating_sub(1) as u64;
    let push_arrival = |peer: &NodeId, seed_bytes, pushed_bytes| match holder_policy {
        HolderPolicy::Spread => paths.push_arrival_homogeneous(
            peer,
            seed_bytes,
            pushed_bytes,
            recipients,
            HOLDER_EGRESS_BYTES_PER_SEC,
        ),
        HolderPolicy::Legacy => paths.push_arrival(peer, seed_bytes, pushed_bytes),
    };
    let eligible = if spread {
        // One holder per pushed part, so no holder pushes two parts, and
        // enough that each stripe's pushed parts fit the parity.
        let target = to_push
            .len()
            .max(pushed_per_stripe.div_ceil(parity.max(1)) as usize);
        let ordered = paths.spread_seed_peers(&unique, share_bytes, target);
        let (healthy, exclusion) = healthy_holders(
            paths,
            ordered,
            pushed_per_stripe,
            k,
            spread_options.max_degraded_holder_ppm,
        );
        audit = exclusion;
        healthy
    } else {
        paths.eligible_seed_peers(&unique, share_bytes)
    };
    let mut shares: Vec<Share> = eligible
        .iter()
        .map(|&peer| Share::new(coding, peer))
        .collect();
    if !spread {
        audit.eligible = eligible.len();
    }
    let mut plan = SeedPlan {
        audit,
        ..SeedPlan::default()
    };
    let bytes_of = |index: u32| u64::from(coding.wire_len(index).unwrap_or(0));
    let seed_arrival =
        |share: &Share, index: u32| paths.seed_time(&share.peer, share.bytes + bytes_of(index));
    // The earliest seed arrival of `index` among the shares `allowed` admits.
    let earliest = |shares: &[Share], index: u32, allowed: &dyn Fn(&Share) -> bool| {
        shares
            .iter()
            .enumerate()
            .filter(|(_, share)| allowed(share))
            .min_by_key(|(_, share)| (seed_arrival(share, index), *share.peer.as_bytes()))
            .map(|(at, _)| at)
    };

    // deal-1: every part once. The holder whose push finishes first pushes
    // each part of the pushed set, each holder within its even share of a
    // stripe. With `source_first_push` the pushed set is the source parts,
    // and the parity goes out after them, unpushed.
    if spread {
        // Slot by slot across the stripes, so every stripe's early slots go
        // to the holders whose pushes finish first and every stripe reaches
        // its full pushed quota before any holder hits `ceiling`.
        to_push.sort_by_key(|&index| (slot_of(index), stripe_of(index)));
    }
    // Past u32::MAX neighbours the share is one part either way.
    let eligible_count = u32::try_from(shares.len()).unwrap_or(u32::MAX);
    let caps: Vec<u32> = (0..coding.stripes)
        .map(|stripe| {
            parity.min(
                push_in
                    .get(&stripe)
                    .copied()
                    .unwrap_or(0)
                    .div_ceil(eligible_count),
            )
        })
        .collect();
    let total = u32::try_from(to_push.len()).unwrap_or(u32::MAX);
    let floor = total / eligible_count;
    let ceiling = total.div_ceil(eligible_count);
    let per_stripe = floor
        .div_ceil(u32::try_from(push_in.len()).unwrap_or(u32::MAX).max(1))
        .max(1);
    let mut counts = vec![0u32; shares.len()];
    // Each pushed part's holder, and the holder's pushed bytes through it.
    let mut pushed_by: HashMap<u32, (usize, u64)> = HashMap::new();
    // Each share's push arrival with one more part of the given size. Only
    // the share that takes a part changes, so the others keep theirs.
    let mut next_push: Vec<Option<(u64, Duration)>> = vec![None; shares.len()];
    for &index in &to_push {
        // Widening u32 to usize is lossless on supported targets.
        let stripe = stripe_of(index) as usize;
        let bytes = bytes_of(index);
        let mut holder: Option<((bool, Duration, [u8; 32]), usize)> = None;
        for (at, share) in shares.iter().enumerate() {
            if (spread && counts[at] >= ceiling) || share.pushed_in[stripe] >= caps[stripe] {
                continue;
            }
            let arrival = match next_push[at] {
                Some((cached, arrival)) if cached == bytes => arrival,
                _ => {
                    let arrival = push_arrival(
                        &share.peer,
                        share.bytes.saturating_add(bytes),
                        share.pushed_bytes.saturating_add(bytes),
                    );
                    next_push[at] = Some((bytes, arrival));
                    arrival
                }
            };
            let extra = spread && (counts[at] >= floor || share.pushed_in[stripe] >= per_stripe);
            let key = (extra, arrival, *share.peer.as_bytes());
            if holder.as_ref().is_none_or(|(best, _)| key < *best) {
                holder = Some((key, at));
            }
        }
        let holder = holder.map(|(_, at)| at);
        let (at, pushed) = match holder {
            Some(at) => (at, true),
            None => (
                earliest(&shares, index, &|_| true).expect("at least one neighbour is eligible"),
                false,
            ),
        };
        shares[at].give(coding, index, pushed);
        counts[at] += u32::from(pushed);
        next_push[at] = None;
        if direct_copies && pushed {
            pushed_by.insert(index, (at, shares[at].pushed_bytes));
        }
        plan.covering.push(PlannedSeed {
            peer: shares[at].peer,
            index,
            pushed,
            deal: SeedDeal::One,
        });
    }
    // The rest of deal-1 with `source_first_push`: each stripe's parity to
    // one neighbour, so few nodes hold parity before their last source part.
    for stripe in 0..coding.stripes {
        let parity_parts: Vec<u32> = unpushed
            .iter()
            .copied()
            .filter(|&index| stripe_of(index) == stripe)
            .collect();
        if parity_parts.is_empty() {
            continue;
        }
        let bytes: u64 = parity_parts.iter().map(|&index| bytes_of(index)).sum();
        let at = shares
            .iter()
            .enumerate()
            .min_by_key(|(_, share)| {
                (
                    // Widening u32 to usize is lossless on supported targets.
                    share.pushed_in[stripe as usize],
                    paths.seed_time(&share.peer, share.bytes.saturating_add(bytes)),
                    *share.peer.as_bytes(),
                )
            })
            .map(|(at, _)| at)
            .expect("at least one neighbour is eligible");
        for index in parity_parts {
            shares[at].give(coding, index, false);
            plan.covering.push(PlannedSeed {
                peer: shares[at].peer,
                index,
                pushed: false,
                deal: SeedDeal::One,
            });
        }
    }

    if spread && source_first_push && !direct_copies && spread_options.parity_relays.0 > 0 {
        promote_parity(coding, &mut plan, &eligible, spread_options.parity_relays);
        if plan.early_parity {
            // Rebuild the share totals before checking loss coverage and reporting the plan.
            let positions: HashMap<_, _> =
                eligible.iter().enumerate().map(|(i, &p)| (p, i)).collect();
            shares = eligible
                .iter()
                .map(|&peer| Share::new(coding, peer))
                .collect();
            for seed in &plan.covering {
                shares[positions[&seed.peer]].give(coding, seed.index, seed.pushed);
            }
        }
    }

    // Deal 1 gives each non-padding part to exactly one neighbour.
    // Losing that neighbour leaves k parts if it holds at most n - k.
    // Select all excess indices before giving copies to other shares.
    if shares.len() >= 2 {
        let mut copies = Vec::new();
        for stripe in 0..coding.stripes {
            for share in &shares {
                let excess = share.held_in[stripe as usize].saturating_sub(parity);
                if excess == 0 {
                    continue;
                }
                let indices = (0..n)
                    .filter_map(|slot| coding.wire_index(stripe, slot))
                    .filter(|index| share.held.contains(index))
                    .take(excess as usize);
                copies.extend(indices.map(|index| (share.peer, index)));
            }
        }
        for (lost, index) in copies {
            let at = earliest(&shares, index, &|share| share.peer != lost)
                .expect("deal-2 runs with at least two neighbours");
            shares[at].give(coding, index, false);
            plan.covering.push(PlannedSeed {
                peer: shares[at].peer,
                index,
                pushed: false,
                deal: SeedDeal::Two,
            });
        }
    }

    for share in &shares {
        let finish = if share.pushed_bytes == 0 {
            paths.seed_time(&share.peer, share.bytes)
        } else {
            push_arrival(&share.peer, share.bytes, share.pushed_bytes)
        };
        let pushed: u32 = share.pushed_in.iter().sum();
        let held: u32 = share.held_in.iter().sum();
        if pushed > 0 {
            plan.audit.active_holders += 1;
        }
        // Widening u32 to usize is lossless on supported targets.
        plan.audit.max_pushed_per_block = plan.audit.max_pushed_per_block.max(pushed as usize);
        let logged_push_rate = if spread {
            paths.holder_egress_rate(&share.peer, HOLDER_EGRESS_BYTES_PER_SEC)
        } else {
            paths.push_rate(&share.peer)
        };
        plan.holders.push(HolderPlan {
            peer: share.peer,
            // Widening u32 to usize is lossless on supported targets.
            pushed: pushed as usize,
            // Widening u32 to usize is lossless on supported targets.
            other: (held - pushed) as usize,
            push_rate: logged_push_rate,
            finish,
        });
    }

    if coding.stripes == 1 && k == 1 {
        // A body that fits one part is at most the profile's smallest part,
        // so a copy costs each neighbour about what its `HeaderMeta` costs.
        // Every neighbour that holds no part gets the source part in one hop
        // (decision-19), whatever `direct_copies` says.
        let source = parts[0];
        let source_bytes = bytes_of(source);
        let mut lacking: Vec<NodeId> = unique
            .iter()
            .copied()
            .filter(|peer| {
                !shares
                    .iter()
                    .any(|share| share.peer == *peer && !share.held.is_empty())
            })
            .collect();
        lacking.sort_by_key(|peer| (paths.seed_time(peer, source_bytes), *peer.as_bytes()));
        plan.direct
            .extend(lacking.into_iter().map(|peer| PlannedSeed {
                peer,
                index: source,
                pushed: false,
                deal: SeedDeal::Direct,
            }));
        return plan;
    }
    if !direct_copies {
        return plan;
    }

    // Each holder's push starts behind all its deal-1 and deal-2 seeds.
    let push_at: HashMap<u32, Duration> = pushed_by
        .iter()
        .map(|(&index, &(at, through))| {
            let share = &shares[at];
            (index, push_arrival(&share.peer, share.bytes, through))
        })
        .collect();
    // deal-3: direct copies of the parts each neighbour lacks, latest
    // holder push first. A part nobody pushes never arrives by push.
    let mut order = parts.clone();
    order.sort_by_key(|index| {
        (
            Reverse(push_at.get(index).copied().unwrap_or(Duration::MAX)),
            *index,
        )
    });
    let mut closest: Vec<usize> = (0..shares.len()).collect();
    closest.sort_by_key(|&at| {
        let share = &shares[at];
        (
            paths.seed_time(&share.peer, share.bytes),
            *share.peer.as_bytes(),
        )
    });
    for at in closest {
        for &index in &order {
            let share = &shares[at];
            // Widening u32 to usize is lossless on supported targets.
            if share.held.contains(&index) || share.held_in[stripe_of(index) as usize] >= k {
                continue;
            }
            shares[at].give(coding, index, false);
            plan.holders[at].other += 1;
            plan.direct.push(PlannedSeed {
                peer: shares[at].peer,
                index,
                pushed: false,
                deal: SeedDeal::Direct,
            });
        }
    }
    plan
}

/// Computes the canonical `body_identity = BLAKE3(u32_le(tx_count) || body_bytes)`
/// used to detect body changes versus header-only template updates (`opt-8`).
pub fn compute_body_identity(tx_count: u32, body_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&tx_count.to_le_bytes());
    hasher.update(body_bytes);
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod parity_trial {
    use super::super::{
        codec::encode_body,
        peer::{PeerConfig, PeerInput, PeerOutput, PeerState, Seed, Seeds},
        peer_tests::proposing,
        profile::Profile,
        test_support::node_id,
        wire::HaveFlags,
    };
    use super::*;
    use zakura_rt::time::Instant;

    fn check_plan(coding: &Coding, plan: &SeedPlan, count: usize, partial: usize) {
        let mut indices = HashSet::<u32>::default();
        for stripe in 0..coding.stripes {
            let mut held = HashMap::<NodeId, usize>::default();
            let mut relays = HashSet::<NodeId>::default();
            for seed in plan
                .covering
                .iter()
                .filter(|s| s.index / coding.n == stripe)
            {
                assert!(indices.insert(seed.index));
                assert!(!coding.is_padding(seed.index));
                *held.entry(seed.peer).or_insert(0usize) += 1;
                if seed.pushed {
                    assert!(relays.insert(seed.peer));
                }
            }
            assert_eq!(
                relays.len(),
                if stripe < 61 { 64 + count } else { 3 + partial }
            );
            // Removing even the largest holder leaves enough parts for decoding.
            assert!(*held.values().max().unwrap() <= (coding.n - coding.k) as usize);
        }
        assert_eq!(indices.len(), 3907 + 62 * 22);
    }

    #[test]
    fn parity_trial_plan_survives_one_holder_loss() {
        if block::MAX_BLOCK_BYTES != 256_000_000 {
            return;
        }
        let c = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
        let peers: Vec<_> = (1..=79).map(node_id).collect();
        let (count, partial) = cold_parity_count(&c);
        let make = |peers: &[NodeId]| {
            seed_plan_with_options(
                &c,
                node_id(0),
                peers,
                &PeerPaths::new(),
                false,
                true,
                HolderPolicy::Spread,
                SpreadOptions {
                    parity_relays: (count, partial),
                    ..SpreadOptions::default()
                },
            )
        };
        let plan = make(&peers);
        check_plan(&c, &plan, count as usize, partial as usize);
        assert_eq!(
            plan.holders.iter().map(|h| h.pushed).sum::<usize>(),
            (3907 + count * 61 + partial) as usize
        );
        let small = make(&peers[..19]);
        assert!(!small.early_parity);
        assert!(small
            .covering
            .iter()
            .all(|s| !s.pushed || s.index % c.n < c.k));
    }

    #[test]
    #[ignore = "reads the local Cold 11 seed assignments"]
    fn parity_trial_peer_output() {
        use std::io::Write;
        let dir = std::path::PathBuf::from(std::env::var_os("PARITY_TRIAL_DIR").unwrap());
        let mut original = SeedPlan::default();
        let mut hosts = HashMap::<NodeId, u8>::default();
        for line in std::fs::read_to_string(dir.join("assignments.txt"))
            .unwrap()
            .lines()
        {
            let mut row = line.split_whitespace();
            let index: u32 = row.next().unwrap().parse().unwrap();
            let host: u8 = row.next().unwrap().parse().unwrap();
            let peer = node_id(row.next().unwrap().parse().unwrap());
            hosts.insert(peer, host);
            original.covering.push(PlannedSeed {
                index,
                peer,
                pushed: index % 86 < 64,
                deal: SeedDeal::One,
            });
        }
        let peers: Vec<_> = hosts.keys().copied().collect();
        assert_eq!(peers.len(), 79);
        let encoded = encode_body(&Profile::W2, &vec![0x31; 255_991_610], 32_040).unwrap();
        let c = encoded.coding;
        let block_id = block::Hash([0x13; 32]);
        let now = Instant::now();
        for (count, partial) in [(0, 0), (4, 0), (8, 0), (4, 2), (8, 2), (10, 2)] {
            let mut plan = original.clone();
            promote_parity(&c, &mut plan, &peers, (count, partial));
            let suffix = if partial == 0 { "" } else { "+2" };
            let mut out =
                std::fs::File::create(dir.join(format!("wire-{count}{suffix}.txt"))).unwrap();
            let mut total = 0;
            let mut promoted = 0;
            for output in queue_seeds(block_id, &c, &plan, &encoded.parts, |_| Duration::ZERO) {
                let ProposerOutput::QueueSeeds {
                    peer,
                    seeds,
                    copies,
                    hold,
                    ..
                } = output
                else {
                    unreachable!()
                };
                let mut session = PeerState::new(PeerConfig::for_profile(Profile::W2), peer, 1);
                session.step(now, proposing(block_id, c));
                let seeds = seeds
                    .into_iter()
                    .map(|s| Seed {
                        part: s.part,
                        relay: s.relay,
                    })
                    .collect();
                let step = session.step(
                    now,
                    PeerInput::Seeds(Seeds {
                        block_id,
                        seeds,
                        copies,
                        hold,
                    }),
                );
                session.assert_invariants();
                let mut flags = HashMap::<u32, HaveFlags>::default();
                let mut saw_source = false;
                for item in step.outputs {
                    match item {
                        PeerOutput::SendHave {
                            flags: f, indices, ..
                        } => {
                            for i in indices {
                                assert!(flags.insert(i, f).is_none());
                            }
                        }
                        PeerOutput::SendSeedPart { part, .. } => {
                            let i = part.index();
                            let relay = flags.remove(&i).unwrap() == HaveFlags::Relay;
                            if i % c.n < c.k {
                                assert!(relay);
                                saw_source = true;
                            } else if relay {
                                assert!(!saw_source);
                                promoted += 1;
                            }
                            writeln!(out, "{} {i} {}", hosts[&peer], u8::from(relay)).unwrap();
                            total += 1;
                        }
                        _ => {}
                    }
                }
                assert!(flags.is_empty());
            }
            assert_eq!(total, 5260);
            assert_eq!(promoted, 61 * count + partial);
        }
    }
}

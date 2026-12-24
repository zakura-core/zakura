//! A header-chain [`Port`] over the real engine, with in-memory state.
//!
//! [`EnginePort`] follows the production adapter in `zakurad`
//! (`HeaderChainServicePort`) and the state service behind it
//! (`HeaderChainReader` and `HeaderChainRuntime::apply` in zakura-state), for
//! the state a simulation reaches. The engine runs in `Integrated` mode, as in
//! `zakurad`, so only full state can advance finality. A simulation commits no
//! block bodies, so finality stays at the fixture's anchor and every read is
//! above it. Above finality, production reads its database only to mirror the
//! engine, so this adapter reads the engine directly.
//!
//! Each operation runs when its future is first polled, atomically under the
//! engine and lease locks. [`super::controlled`] runs the same operations
//! when the run completes them instead. A VCT repair's context and its
//! apply-time checks follow production's, in [`repair`]. Retained paths
//! follow [`super::lease`].
//!
//! The port also holds full state, the committed blocks, and publishes a
//! `CommittedHeaderChainView` after every engine commit, as zakura-state
//! does. Its full-state operations, in [`full_state`], run zakura-state's
//! glue from [`crate::full_state`]. A run without block sync commits no
//! bodies, so full state stays at genesis and nothing changes for headers.

use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard,
    },
};

use sha2::{Digest, Sha256};
use zakura_chain::block;
use zakura_header_chain::{
    AlarmSet, AuxDelivery, BodySizeHint, BodyWorkOwner, CheckpointSet, CommittedHeaderChainView,
    CommittedStallReceipt, EngineConfig, EngineMetadata, EngineMode, EngineSnapshot, ErrorSubject,
    EvidenceId, FinalityEpoch, FrontierSet, FullStateEvidenceAuthority, HeaderBatchInput,
    HeaderChainDiskVersion, HeaderChainEngine, HeaderChainError, HeaderContextFact, HeaderFailure,
    HeaderGeneration, HeaderId, HeaderInsertionFacts, HeaderLocator, HeaderRule, HeaderRules,
    HeaderSyncWorkOwner, HeaderValidationCheck, HeaderValidationFacts, HeaderValidationSource,
    HeaderViolation, InsertHeaders, InvalidTransitionEvidence, MemHeaderStore, RuleId, SourceId,
    StateVersion, StoreError, TransitionContext, TransitionEffect, TransitionEvent,
    TransitionFailure, TransitionInput, TrustedAnchor, ValidationLease, VerifiedGeneration,
};
use zakura_node_services::header_chain::{
    AcquirePath, AcquirePathReply, AdapterKey, ApplyHeaderTargetOutcome, ApplyHeaderTargetReply,
    HeaderChainFuture, LocatorReadPermit, Port, PortError, PrepareHeaderTarget,
    PrepareHeaderTargetReply, PreparedHeaderTarget, ReadPath, ReadPathReply, RetainedHeaderPath,
    RetainedHeaderPathPage, SelectedChainMembership, TargetEntry, VctRepairContextReply,
};
use zakura_rt::{
    sync::{watch, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use crate::full_state::{
    hint_hashes, hint_updates, StateIssuedAuthority, VerifiedChain, ViewPublisher,
};

mod full_state;
pub use full_state::{Applied, Installed};
mod repair;

use super::{
    evidence::{LeaseFact, LeaseKey, ResultIdentity, SignalClass},
    fixture::{HeaderFixture, ScenarioClock},
    lease::{Capacity, Effects, Position, Registry, Spec, MAX_HEADER_SYNC_HEIGHT_RANGE},
    FromReply, HeaderReply, HeaderRequest, Release,
};

/// A header-chain port over one in-memory engine. A requester and a
/// publisher sharing one `Arc<EnginePort>` see the same committed state.
#[derive(Debug)]
pub struct EnginePort {
    key: AdapterKey,
    config: EngineConfig,
    engine: Mutex<HeaderChainEngine>,
    leases: Mutex<Registry>,
    /// The committed snapshot's watch, until shutdown closes it. Apply
    /// sends on it while it holds the engine lock, so no consumer may hold
    /// a borrow of this watch while it takes the engine lock, or the two
    /// would deadlock. A std lock, held only to clone or take the sender:
    /// sending and subscribing are scheduling points in a simulator run, so
    /// they use a clone after the lock is released.
    selected: StdMutex<Option<watch::Sender<Option<EngineSnapshot>>>>,
    /// Full state's committed blocks. A std lock, taken only under the engine
    /// lock and never held across a scheduling point, so full state and the
    /// engine change together.
    full_state: StdMutex<VerifiedChain>,
    /// The committed-view publisher, locked as `full_state` is. Its watch
    /// sends under the engine lock, as the selected watch does.
    views: StdMutex<ViewPublisher>,
    /// Whether a block service commits through this port, which ends
    /// [`Self::preload_blocks`]. Set once, and never across a run's
    /// scheduling points, so a plain atomic suffices.
    block_service: AtomicBool,
    /// The highest checkpoint's height, which no VCT repair passes, as
    /// zakura-state's `max_checkpoint_height`.
    checkpoint_ceiling: block::Height,
    /// Each snapshot sent on the selected-chain watch since the last
    /// [`Self::take_publications`], in order, for the simulator's
    /// publication rule. A std lock, held only to push or take.
    #[cfg(zakura_sim)]
    publications: StdMutex<Vec<EngineSnapshot>>,
}

impl EnginePort {
    /// A port whose engine holds only `fixture`'s anchor.
    ///
    /// # Panics
    ///
    /// If the fixture's anchor isn't a valid engine anchor, which the Regtest
    /// genesis block always is.
    pub fn new(fixture: &HeaderFixture) -> Self {
        let anchor = fixture.anchor();
        let header = fixture.genesis_header();
        let work = header
            .difficulty_threshold
            .to_work()
            .expect("the Regtest genesis target has valid work");
        let graph = MemHeaderStore::new(anchor, header.clone(), work, work.as_u256())
            .expect("the genesis anchor is coherent");
        let config = EngineConfig::new(
            EngineMode::Integrated,
            fixture.network().clone(),
            TrustedAnchor {
                frontier: anchor,
                header,
            },
            CheckpointSet::default(),
        )
        .expect("the Regtest genesis configuration is coherent");
        // Production initializes every version at 1, never 0.
        let metadata = EngineMetadata {
            disk_format: HeaderChainDiskVersion::CURRENT,
            mode: EngineMode::Integrated,
            network_id: config.network().kind(),
            network_policy_digest: config.network_policy_digest(),
            anchor_manifest_digest: config.trust_anchor_digest(),
            work_origin: anchor,
            state_version: StateVersion::new(1),
            header_generation: HeaderGeneration::new(1),
            verified_generation: VerifiedGeneration::new(1),
            finality_epoch: FinalityEpoch::new(0),
            headers_only_migration_epoch: None,
            frontiers: FrontierSet {
                finalized: anchor,
                header_best: anchor,
                verified_best: anchor,
            },
            header_best_score: graph
                .header_chain_score(anchor.hash)
                .expect("the anchor has a score"),
            oldest_retained_height: anchor.height,
            alarms: AlarmSet::default(),
            last_transition: None,
        };
        let engine =
            HeaderChainEngine::from_audited_state(graph, metadata, vec![anchor], vec![anchor], [])
                .expect("a one-node engine is coherent");
        // Production mirrors the current snapshot as soon as it attaches.
        let view = engine.committed_view();
        let (selected, _) = watch::channel(Some(view.snapshot.clone()));
        let views = ViewPublisher::new(view);
        EnginePort {
            key: AdapterKey::new(),
            config,
            engine: Mutex::new(engine),
            leases: Mutex::new(Registry::default()),
            selected: StdMutex::new(Some(selected)),
            full_state: StdMutex::new(VerifiedChain::new(fixture.genesis_block())),
            views: StdMutex::new(views),
            block_service: AtomicBool::new(false),
            // `zakurad` sets it to 0 on Regtest, so no repair resolves.
            checkpoint_ceiling: block::Height(0),
            #[cfg(zakura_sim)]
            publications: StdMutex::default(),
        }
    }

    /// Records that a block service commits through this port.
    ///
    /// # Panics
    ///
    /// If one already does: two services would hand out the same operation
    /// IDs and receipts.
    pub(crate) fn bind_block_service(&self) {
        assert!(
            !self.block_service.swap(true, Ordering::Relaxed),
            "one block service commits through a port"
        );
    }

    /// Whether a block service commits through this port.
    pub(crate) fn has_block_service(&self) -> bool {
        self.block_service.load(Ordering::Relaxed)
    }

    /// The port, planning each later transition with at most
    /// `max_non_finalized_nodes` non-finalized graph nodes, as a node
    /// configured with that limit plans its own. A protected path past the
    /// limit stalls the engine.
    pub fn with_max_non_finalized_nodes(mut self, max_non_finalized_nodes: NonZeroUsize) -> Self {
        self.config.limits.max_non_finalized_nodes = max_non_finalized_nodes;
        self
    }

    /// The port, resolving VCT repairs up to `ceiling`, as a node whose
    /// highest checkpoint is there does. A new port's ceiling is 0, as
    /// `zakurad` sets it on Regtest, so it resolves none.
    pub fn with_checkpoint_ceiling(mut self, ceiling: block::Height) -> Self {
        self.checkpoint_ceiling = ceiling;
        self
    }

    /// The key that seals this port's targets and path handles. The
    /// operation lifecycle checks requests against it.
    pub fn adapter_key(&self) -> &AdapterKey {
        &self.key
    }

    /// The latest committed snapshot.
    pub fn snapshot(&self) -> EngineSnapshot {
        self.engine().snapshot()
    }

    /// The engine's whole durable state, for the simulator to judge an
    /// execution against.
    #[cfg(zakura_sim)]
    pub fn durable_state(&self) -> zakura_header_chain::DurableState {
        self.engine().durable_state()
    }

    /// The selected chain, from the finalized anchor to the selected tip.
    pub fn selected_path(&self) -> Vec<zakura_header_chain::Frontier> {
        self.engine().selected_projection().to_vec()
    }

    /// Locks the engine. A panic while it was held can't leave it half
    /// changed, since installing a transition is its only mutation and
    /// leaves the engine unchanged on error.
    fn engine(&self) -> MutexGuard<'_, HeaderChainEngine> {
        self.engine.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Locks full state. Only a holder of the engine lock may take it.
    ///
    /// Bind the guard to a local declared after the engine guard, so it
    /// drops first. Left as a block's tail temporary, it outlives the engine
    /// guard, whose drop is a preemption point. A task the scheduler runs
    /// there takes the engine lock and blocks the run's only thread on this
    /// std lock. [`Self::views`] has the same rule.
    fn full_state(&self) -> StdMutexGuard<'_, VerifiedChain> {
        self.full_state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Locks the view publisher. Only a holder of the engine lock may take
    /// it.
    fn views(&self) -> StdMutexGuard<'_, ViewPublisher> {
        self.views
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Locks the lease registry, always after the engine when both are
    /// held. Each registry change completes under the lock.
    fn leases(&self) -> MutexGuard<'_, Registry> {
        self.leases.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The body size the engine's retained auxiliary deliveries advertise
    /// for `hash`, which block sync's missing-body query reads as the body's
    /// size estimate.
    pub fn advertised_body_size(&self, hash: block::Hash) -> Option<std::num::NonZeroU32> {
        AuxDelivery::advertised_body_size(self.engine().aux_deliveries(hash))
    }

    /// How many retained-path leases are live, and so hold serving capacity.
    pub fn live_leases(&self) -> usize {
        self.leases().live()
    }

    /// The peer of each consumed lease cached for continuation, in peer
    /// order. The cache holds no capacity and keeps at most
    /// [`MAX_RETAINED_PATH_LEASES`](super::lease::MAX_RETAINED_PATH_LEASES),
    /// and [`MAX_PEER_CONTINUATIONS`](super::lease::MAX_PEER_CONTINUATIONS)
    /// per peer.
    pub fn continued_peers(&self) -> Vec<SourceId> {
        self.leases().continued()
    }

    /// How many acquires continued from a cached cursor instead of walking
    /// the graph. A continuation's lease is the one a walk would build, so
    /// this count is the only place the difference shows. Production keeps
    /// no such count.
    pub fn continuation_hits(&self) -> u64 {
        self.leases().continuation_hits()
    }

    /// Leases the path toward `request`'s target, as
    /// `HeaderChainReader::acquire_retained_path` does above finality.
    /// Returns the reply, the registry's effects for the caller to fire once
    /// every lock is released, and for a `CapacityBusy` reply, which signal
    /// it handed out, read while the registry is still locked.
    fn acquire(
        &self,
        request: AcquirePath,
        txn: Option<u64>,
    ) -> (
        Result<AcquirePathReply, PortError>,
        Effects,
        Option<SignalClass>,
    ) {
        // Checked before the registry, so a bad request sweeps nothing.
        if request.locator_hashes.is_empty()
            || request.locator_hashes.len() > zakura_header_chain::MAX_HEADER_LOCATOR_HASHES
        {
            let error = unavailable(StoreError::Incoherent(
                "retained path locator count is outside protocol bounds",
            ));
            return (Err(error), Effects::default(), None);
        }
        let now = Instant::now();
        let peer = request.source;
        let engine = self.engine();
        let mut leases = self.leases();
        let reply = self.acquire_locked(&engine, &mut leases, request, now, txn);
        let refusal = match &reply {
            Ok(AcquirePathReply::CapacityBusy(signal)) => Some(
                leases
                    .signal_class(peer, signal)
                    .expect("a refusal hands out one of the registry's signals"),
            ),
            _ => None,
        };
        (reply, leases.take_effects(), refusal)
    }

    /// [`Self::acquire`] once its input check passed, under the engine and
    /// lease locks.
    fn acquire_locked(
        &self,
        engine: &HeaderChainEngine,
        leases: &mut Registry,
        request: AcquirePath,
        now: Instant,
        txn: Option<u64>,
    ) -> Result<AcquirePathReply, PortError> {
        let AcquirePath {
            source: peer,
            session_id,
            scope,
            target_tip_hash,
            locator_hashes,
        } = request;
        let capacity = match leases.admit(peer, now, Capacity::Bounded) {
            Ok(capacity) => capacity,
            Err(refusal) => return Ok(refusal),
        };
        let snapshot = engine.snapshot();
        if scope.branch.target_tip_hash != target_tip_hash
            || scope.header_generation > snapshot.header_generation
        {
            return Ok(AcquirePathReply::Busy);
        }
        let continuation = match leases.take_continuation(peer, |cursor| {
            cursor.session_id == session_id
                && cursor.target.hash == target_tip_hash
                && locator_hashes == [cursor.last_frontier.hash]
        }) {
            // A continuation can't extend the range its class permits.
            Some((key, cursor))
                if capacity == Capacity::General
                    || Capacity::for_range(cursor.last_frontier, cursor.target)
                        == Capacity::Bounded =>
            {
                Some((key, cursor))
            }
            Some((key, _)) => {
                leases.discard(key);
                None
            }
            None => None,
        };
        if let Some((key, cursor)) = continuation {
            leases.record_continuation();
            return Ok(self.commit_lease(
                engine,
                leases,
                peer,
                Spec {
                    session_id,
                    target: cursor.target,
                    common_ancestor: cursor.last_frontier,
                    scope,
                    position: cursor.position,
                    retained_path: cursor.retained_path,
                    capacity,
                    leased_txn: txn,
                    walked: 0,
                },
                now,
                Some(key),
            ));
        }
        let finalized = snapshot.frontiers.finalized;
        // At most 13 hashes, so a slice lookup is enough.
        let locators = locator_hashes.as_slice();
        let max_depth = (capacity == Capacity::Bounded).then_some(MAX_HEADER_SYNC_HEIGHT_RANGE);
        // Nothing below the genesis anchor exists, so a target the engine
        // doesn't retain isn't retained anywhere.
        let Some(target_node) = engine.graph().header_node(target_tip_hash) else {
            return Ok(AcquirePathReply::TargetNotRetained { walked: 0 });
        };
        let mut path = match ancestry(engine, target_node, finalized, locators, max_depth)? {
            Ancestry::Path(path) => path,
            Ancestry::NoLocator { walked } => {
                return Ok(AcquirePathReply::NoLocatorIntersection { walked })
            }
            Ancestry::Pruned { walked } => return Ok(AcquirePathReply::HistoryPruned { walked }),
            Ancestry::BeyondReserve => return Ok(leases.beyond_reserve()),
        };
        let target = path[0];
        let walked = walked(&path);
        path.reverse();
        let finalized_end = target.height.min(finalized.height);
        // The anchor is the only finalized header, so it's the only finalized
        // locator that can give the intersection.
        let common_ancestor = path
            .first()
            .copied()
            .filter(|frontier| locators.contains(&frontier.hash))
            .or_else(|| {
                (locators.contains(&finalized.hash) && finalized.height <= finalized_end)
                    .then_some(finalized)
            });
        let Some(common_ancestor) = common_ancestor else {
            return Ok(AcquirePathReply::NoLocatorIntersection { walked });
        };
        if capacity == Capacity::Bounded
            && Capacity::for_range(common_ancestor, target) != Capacity::Bounded
        {
            return Ok(leases.beyond_reserve());
        }
        let retained_path: Arc<[block::Hash]> = path
            .iter()
            .filter(|frontier| {
                frontier.height > common_ancestor.height && frontier.height > finalized_end
            })
            .map(|frontier| frontier.hash)
            .collect();
        let position = if common_ancestor == target {
            Position::Complete
        } else {
            Position::Retained { next: 0 }
        };
        Ok(self.commit_lease(
            engine,
            leases,
            peer,
            Spec {
                session_id,
                target,
                common_ancestor,
                scope,
                position,
                retained_path,
                capacity,
                leased_txn: txn,
                walked,
            },
            now,
            None,
        ))
    }

    /// Installs a lease for `spec` once its target is still retained, as
    /// `commit_path_lease` does, and seals its handle with this port's key.
    /// `continued_from` is the cached lease `spec` continues, whose path is
    /// discarded if no lease is installed.
    fn commit_lease(
        &self,
        engine: &HeaderChainEngine,
        leases: &mut Registry,
        peer: SourceId,
        spec: Spec,
        now: Instant,
        continued_from: Option<LeaseKey>,
    ) -> AcquirePathReply {
        let retained = engine
            .graph()
            .header_node(spec.target.hash)
            .map(|node| zakura_header_chain::Frontier::new(node.height, node.hash));
        if retained != Some(spec.target) {
            if let Some(continuation) = continued_from {
                leases.discard(continuation);
            }
            return AcquirePathReply::TargetNotRetained {
                walked: spec.walked,
            };
        }
        let (session_id, common_ancestor, target, scope, walked) = (
            spec.session_id,
            spec.common_ancestor,
            spec.target,
            spec.scope,
            spec.walked,
        );
        match leases.commit(peer, spec, now, continued_from) {
            Some(lease_id) => {
                AcquirePathReply::Acquired(Box::new(RetainedHeaderPath::from_adapter(
                    &self.key,
                    lease_id,
                    peer,
                    session_id,
                    common_ancestor,
                    target,
                    scope,
                    walked,
                )))
            }
            None => AcquirePathReply::Busy,
        }
    }

    /// Reads one page of a leased path, as `HeaderChainReader::read_retained_path`
    /// and the production adapter do. A served page consumes the lease. A
    /// simulation commits no block bodies and nothing below the anchor, so
    /// every body size and finalized tree root is unknown. Returns the reply
    /// and the registry's effects, as [`Self::acquire`] does.
    fn read(
        &self,
        path: RetainedHeaderPath,
        request: ReadPath,
    ) -> (Result<ReadPathReply, PortError>, Effects) {
        let Some((lease_id, peer, session_id)) = path.adapter_identity(&self.key) else {
            return (
                Err(PortError::Unavailable { source: None }),
                Effects::default(),
            );
        };
        let max_count = request.max_header_count;
        // Checked before the registry, so a bad request sweeps nothing.
        if max_count == 0 || max_count > MAX_HEADER_SYNC_HEIGHT_RANGE {
            let error = unavailable(StoreError::Incoherent(
                "retained path page count is outside protocol bounds",
            ));
            return (Err(error), Effects::default());
        }
        let now = Instant::now();
        let engine = self.engine();
        let mut leases = self.leases();
        let reply = self.read_locked(
            &engine,
            &mut leases,
            Lease {
                id: lease_id,
                peer,
                session_id,
            },
            &path,
            request,
            now,
        );
        (reply, leases.take_effects())
    }

    /// The page of [`Self::read`] once its input checks passed, under the
    /// engine and lease locks.
    fn read_locked(
        &self,
        engine: &HeaderChainEngine,
        leases: &mut Registry,
        lease: Lease,
        path: &RetainedHeaderPath,
        request: ReadPath,
        now: Instant,
    ) -> Result<ReadPathReply, PortError> {
        let Lease {
            id: lease_id,
            peer,
            session_id,
        } = lease;
        let max_count = request.max_header_count;
        let Some(cursor) = leases.get(peer, session_id, lease_id, now) else {
            return Ok(ReadPathReply::Unavailable);
        };
        if cursor.scope != path.scope || request.after_hash != cursor.last_frontier.hash {
            return Ok(ReadPathReply::Unavailable);
        }
        // Widening u32 to usize is lossless on supported targets.
        let count = max_count as usize;
        let mut headers = Vec::new();
        let mut aux_deliveries = Vec::new();
        let mut previous = cursor.last_frontier;
        let mut position = cursor.position;
        while headers.len() < count {
            let Position::Retained { next } = position else {
                break;
            };
            let hash = *cursor.retained_path.get(next).ok_or_else(|| {
                unavailable(StoreError::Incoherent(
                    "retained header cursor exceeded its immutable suffix",
                ))
            })?;
            // Retention may have retired a leased losing branch.
            let Some(node) = engine.graph().header_node(hash) else {
                return Ok(ReadPathReply::Unavailable);
            };
            let frontier = zakura_header_chain::Frontier::new(node.height, node.hash);
            if previous.height.next().ok() != Some(frontier.height)
                || node.header.previous_block_hash != previous.hash
            {
                return Err(unavailable(StoreError::Incoherent(
                    "header cursor has a non-contiguous item",
                )));
            }
            position = if next.saturating_add(1) == cursor.retained_path.len() {
                Position::Complete
            } else {
                Position::Retained {
                    next: next.saturating_add(1),
                }
            };
            previous = frontier;
            headers.push(node.header.clone());
            aux_deliveries.push(engine.aux_deliveries(hash).to_vec());
        }
        let complete = position == Position::Complete;
        if complete && previous != cursor.target {
            return Err(unavailable(StoreError::Incoherent(
                "header cursor completed before its exact target",
            )));
        }
        if !leases.finish_page(
            peer,
            session_id,
            lease_id,
            cursor.last_frontier,
            position,
            previous,
            now,
        ) {
            return Ok(ReadPathReply::Unavailable);
        }
        let count = headers.len();
        Ok(ReadPathReply::Page(Box::new(RetainedHeaderPathPage {
            common_ancestor: cursor.last_frontier,
            target: cursor.target,
            scope: cursor.scope,
            headers,
            aux_deliveries,
            finalized_tree_aux: vec![None; count],
            finalized_body_sizes: vec![None; count],
            complete,
        })))
    }

    /// Ends a leased path, as `HeaderChainReader::release_retained_path`
    /// does. A repeat, or a lease that already ended, does nothing. Returns
    /// the reply and the registry's effects, as [`Self::acquire`] does.
    fn release(&self, path: RetainedHeaderPath) -> (Result<(), PortError>, Effects) {
        let Some((lease_id, peer, session_id)) = path.adapter_identity(&self.key) else {
            return (
                Err(PortError::Unavailable { source: None }),
                Effects::default(),
            );
        };
        let mut leases = self.leases();
        leases.release(
            peer,
            session_id,
            lease_id,
            path.scope,
            Release::LeaseReleased,
        );
        (Ok(()), leases.take_effects())
    }

    /// The selected-path locator, as `HeaderChainReader::committed_selected_locator`
    /// reads it.
    fn locator(
        &self,
    ) -> Result<
        (
            HeaderLocator,
            HeaderGeneration,
            zakura_header_chain::Frontier,
        ),
        PortError,
    > {
        let engine = self.engine();
        let snapshot = engine.snapshot();
        let locator = HeaderLocator::for_selected_path(&snapshot, |height| {
            let projection = engine.selected_projection();
            let index = projection
                .binary_search_by_key(&height, |frontier| frontier.height)
                .map_err(|_| StoreError::Incoherent("committed selected projection has a gap"))?;
            Ok(Some(projection[index].hash))
        })
        .map_err(unavailable)?;
        Ok((
            locator,
            snapshot.header_generation,
            snapshot.frontiers.finalized,
        ))
    }

    /// The validation lease for `parent_hash`, as `HeaderChainStore::validation_context`
    /// builds it, or `None` if the engine doesn't retain the parent. Every
    /// predecessor should be retained, since finality never leaves the genesis
    /// anchor, so a missing one is an incoherence, as in production.
    fn validation_lease(
        &self,
        engine: &HeaderChainEngine,
        parent_hash: block::Hash,
    ) -> Result<Option<ValidationLease>, StoreError> {
        let Some(parent) = engine.graph().header_node(parent_hash) else {
            return Ok(None);
        };
        let parent = zakura_header_chain::Frontier::new(parent.height, parent.hash);
        // Widening u32 to usize is lossless on supported targets.
        let required = (parent.height.0 as usize)
            .saturating_add(1)
            .min(zakura_header_chain::MAX_POW_ADJUSTMENT_BLOCK_SPAN);
        let mut predecessors = Vec::with_capacity(required);
        let mut hash = parent.hash;
        while predecessors.len() < required {
            let node = engine
                .graph()
                .header_node(hash)
                .ok_or(StoreError::Incoherent(
                    "a validation predecessor is missing from the retained graph",
                ))?;
            predecessors.push(HeaderContextFact {
                frontier: zakura_header_chain::Frontier::new(node.height, node.hash),
                header: node.header.clone(),
            });
            hash = node.parent_hash;
        }
        Ok(Some(ValidationLease::new(
            parent,
            predecessors,
            self.config.network().clone(),
            self.config.trust_anchor_digest(),
        )))
    }

    /// Prepares and seals `request`, as the production adapter's
    /// `prepare_header_target` does, with the scenario clock and on the
    /// caller's thread.
    fn prepare(&self, request: PrepareHeaderTarget) -> PrepareHeaderTargetReply {
        let PrepareHeaderTarget {
            source,
            owner,
            common_ancestor,
            target,
            entries,
            completion,
        } = request;
        let entries = entries.into_vec();
        let branch = ErrorSubject::Branch(owner.header_authority().branch);
        let lease = {
            let engine = self.engine();
            self.validation_lease(&engine, common_ancestor.hash)
        };
        // A failed lease read is the adapter's local resource failure.
        let lease = match lease {
            Ok(Some(lease)) if lease.parent() == common_ancestor => lease,
            Ok(_) => return Err(Arc::new(HeaderChainError::stale_target(branch))),
            Err(error) => {
                return Err(Arc::new(HeaderChainError::local_resource(
                    branch,
                    Some(Box::new(error)),
                )))
            }
        };
        let rules = HeaderRules::for_validation_lease(&lease).map_err(|error| {
            Arc::new(HeaderChainError::unknown_anchor(
                branch,
                Some(Box::new(error)),
            ))
        })?;
        let headers: Vec<_> = entries.iter().map(|entry| entry.header.clone()).collect();
        let batch = zakura_header_chain::prepare_headers(
            HeaderBatchInput::new(&headers),
            common_ancestor,
            &rules,
            &ScenarioClock,
        )
        .map_err(|error| Arc::new(classify_preparation_failure(error, &entries, source, owner)))?;
        let mut aux = Vec::with_capacity(entries.len());
        for (entry, prepared) in entries.iter().zip(batch.headers()) {
            let body_size = BodySizeHint::new(entry.body_size).map_err(|error| {
                Arc::new(HeaderChainError::malformed_protocol(
                    ErrorSubject::Header(HeaderId::new(prepared.hash)),
                    RuleId::new("LC-WIRE-13"),
                    source,
                    Some(Box::new(error)),
                ))
            })?;
            aux.push(AuxDelivery::new(
                aux_delivery_id(source, owner, prepared.hash),
                prepared.hash,
                source,
                owner,
                body_size,
                entry.tree_aux,
            ));
        }
        Ok(PreparedHeaderTarget::from_insert(
            &self.key,
            Box::new(InsertHeaders {
                owner,
                source,
                parent_hash: common_ancestor.hash,
                target_tip_hash: target.hash,
                completion,
                batch,
                aux,
            }),
        ))
    }

    /// Applies `target`, as the production adapter and
    /// `HeaderChainRuntime::apply` do for a header insertion, and publishes
    /// the snapshot after a commit.
    fn apply(&self, target: PreparedHeaderTarget) -> ApplyHeaderTargetReply {
        let owner = target.owner();
        let branch = owner.header_authority().branch;
        let stale = || Arc::new(HeaderChainError::stale_target(ErrorSubject::Branch(branch)));
        let insert = target.into_insert(&self.key).map_err(|_| stale())?;
        let (source, target_tip_hash) = (insert.source, insert.target_tip_hash);
        let mut engine = self.engine();
        match repair::check_insert(&engine, self.config.limits, &insert) {
            Ok(()) => {}
            Err(repair::Refusal::Stale) => return Err(stale()),
            Err(repair::Refusal::Failure(failure)) => {
                return Err(classify_apply_failure(
                    failure,
                    source,
                    owner,
                    target_tip_hash,
                ))
            }
            Err(repair::Refusal::Store(error)) => {
                return Err(local_resource(owner, Some(Box::new(error))))
            }
        }
        let before = engine.snapshot();
        let mut parents = vec![insert.parent_hash];
        if branch.anchor_hash != before.frontiers.finalized.hash
            && insert.parent_hash != before.frontiers.finalized.hash
        {
            parents.push(before.frontiers.finalized.hash);
        }
        let mut validation_leases = Vec::new();
        for parent in parents {
            match self.validation_lease(&engine, parent) {
                Ok(lease) => validation_leases.extend(lease),
                Err(error) => return Err(local_resource(owner, Some(Box::new(error)))),
            }
        }
        validation_leases.dedup_by_key(|lease| lease.parent());
        let completion = CompletionAuthority(insert.as_ref().clone());
        // Full state's chain tips protect their branches, as zakura-state's
        // active retention references do.
        let tips = self.full_state().tips();
        let authority = StateIssuedAuthority {
            inner: Some(&completion),
            validation_leases: &validation_leases,
            active_retention_references: &tips,
            full_state_authorization_version: Some(before.state_version),
        };
        let context = TransitionContext {
            config: &self.config,
            clock: &ScenarioClock,
            full_state_authority: Some(&authority),
            retention_references: &tips,
        };
        let input = TransitionInput::InsertHeaders {
            event: insert,
            facts: HeaderInsertionFacts {
                validation: HeaderValidationFacts {
                    validation_leases: validation_leases.clone(),
                },
                // Finality never moves, so no insertion needs rebasing.
                finality_rebase_history: Vec::new(),
            },
        };
        let transition = match engine.plan_transition(input, &context) {
            Ok(transition) => transition,
            Err(TransitionFailure::Stale { .. }) => return Err(stale()),
            Err(failure) => {
                return Err(classify_apply_failure(
                    failure,
                    source,
                    owner,
                    target_tip_hash,
                ))
            }
        };
        let effect = transition.effect();
        let stalled = effect.is_resource_stalled().then(|| CommittedStallReceipt {
            state_version: transition.change_set().metadata.state_version,
            alarm_changed: transition.snapshot_before_commit().alarms.resource_stalled
                != transition.change_set().metadata.alarms.resource_stalled,
            attempted_branch: Some(branch),
        });
        if transition.is_no_change() {
            return Ok(match stalled {
                Some(receipt) => ApplyHeaderTargetOutcome::ResourceStalled(receipt),
                None => ApplyHeaderTargetOutcome::Applied,
            });
        }
        // A stalled transition publishes no hint changes.
        let hints = if stalled.is_none() {
            hint_hashes(&engine, transition.change_set())
        } else {
            Vec::new()
        };
        engine
            .install_committed_transition(transition)
            .map_err(|error| local_resource(owner, Some(Box::new(error))))?;
        let updates = hint_updates(&engine, hints);
        self.publish_locked(engine.committed_view(), effect, updates);
        drop(engine);
        Ok(match stalled {
            Some(receipt) => ApplyHeaderTargetOutcome::ResourceStalled(receipt),
            None => ApplyHeaderTargetOutcome::Applied,
        })
    }

    /// Where `hash` sits relative to the selected chain, as
    /// `HeaderChainReader::selected_chain_membership` answers above finality.
    /// Nothing exists below the genesis anchor, so a header the engine
    /// doesn't retain is `NotRetained`.
    fn membership(&self, hash: block::Hash) -> Result<SelectedChainMembership, PortError> {
        let engine = self.engine();
        let finalized = engine.snapshot().frontiers.finalized;
        let Some(node) = engine.graph().header_node(hash) else {
            return Ok(SelectedChainMembership::NotRetained);
        };
        let frontier = zakura_header_chain::Frontier::new(node.height, node.hash);
        if frontier.height < finalized.height {
            return Ok(SelectedChainMembership::NotSelected);
        }
        let projection = engine.selected_projection();
        if projection.first() != Some(&finalized) {
            return Err(unavailable(StoreError::Incoherent(
                "selected projection disagrees with its published bounds",
            )));
        }
        // Widening u32 to usize is lossless on supported targets.
        let offset = (frontier.height.0 - finalized.height.0) as usize;
        Ok(if projection.get(offset) == Some(&frontier) {
            SelectedChainMembership::Selected(frontier)
        } else {
            SelectedChainMembership::NotSelected
        })
    }
}

impl EnginePort {
    /// The repair context for `owner` at `height`, as zakura-state resolves
    /// it ([`repair::context`]). An incoherent engine is unavailable, as
    /// production's read error is.
    fn repair_context(
        &self,
        owner: BodyWorkOwner,
        height: block::Height,
    ) -> Result<VctRepairContextReply, PortError> {
        // A repair past the ceiling, or at genesis, which is always
        // finalized, is stale whatever the engine holds, so it answers
        // without the lock, whose taking is a scheduling point in a run, and
        // a port at the default ceiling schedules as before.
        if height > self.checkpoint_ceiling || height == block::Height(0) {
            return Ok(VctRepairContextReply::Stale);
        }
        let engine = self.engine();
        match repair::context(
            &engine,
            self.config.limits,
            owner,
            height,
            self.checkpoint_ceiling,
        ) {
            Ok(Some(context)) => Ok(VctRepairContextReply::Resolved(context)),
            Ok(None) => Ok(VctRepairContextReply::Stale),
            Err(error) => Err(unavailable(error)),
        }
    }

    /// Runs `request` against the engine now and returns its reply, the
    /// lease registry's effects for the caller to fire once it holds no
    /// lock, and the reply's typed identity. Both this port and
    /// [`ControlledPort`](super::controlled::ControlledPort) run every
    /// operation through here. `txn` is the controlled transaction the
    /// operation runs in, which a lease it creates records.
    pub(crate) fn execute(&self, request: HeaderRequest, txn: Option<u64>) -> Executed {
        let (mut effects, mut locator_read, mut refusal) = (Effects::default(), None, None);
        let reply = match request {
            HeaderRequest::ContinuationLocator => HeaderReply::ContinuationLocator(
                self.locator().map(|(locator, generation, finalized)| {
                    locator_read = Some((generation, finalized));
                    Some(locator)
                }),
            ),
            HeaderRequest::VctRepairContext { owner, height } => {
                HeaderReply::VctRepairContext(self.repair_context(owner, height))
            }
            HeaderRequest::AcquireHeaderPath(request) => {
                let reply;
                (reply, effects, refusal) = self.acquire(request, txn);
                HeaderReply::AcquireHeaderPath(reply)
            }
            HeaderRequest::ReadHeaderPath { path, request } => {
                let reply;
                (reply, effects) = self.read(path, request);
                HeaderReply::ReadHeaderPath(reply)
            }
            HeaderRequest::ReleaseHeaderPath { path } => {
                let reply;
                (reply, effects) = self.release(path);
                HeaderReply::ReleaseHeaderPath(reply)
            }
            HeaderRequest::PrepareHeaderTarget(request) => {
                HeaderReply::PrepareHeaderTarget(self.prepare(request))
            }
            HeaderRequest::ApplyHeaderTarget { target } => {
                HeaderReply::ApplyHeaderTarget(self.apply(target))
            }
            HeaderRequest::SelectedChainContains { hash } => {
                HeaderReply::SelectedChainContains(self.membership(hash))
            }
        };
        let result = ResultIdentity::of(&reply, &self.key, locator_read, refusal);
        Executed {
            reply,
            effects,
            result,
        }
    }

    /// A future that runs `request` when first polled. Nothing reads this
    /// port's lease ends, so they're dropped.
    fn run_on_poll<T: FromReply>(&self, request: HeaderRequest) -> HeaderChainFuture<'_, T> {
        Box::pin(async move {
            let executed = self.execute(request, None);
            executed.effects.fire();
            T::from_reply(executed.reply)
        })
    }

    /// Ends the lease `path` names, if it's still live, because nobody
    /// received the `Acquired` reply that carried it, and returns the
    /// effects to fire once no lock is held. A path another adapter issued
    /// names nothing here. Calls `record` with the lease facts before
    /// releasing the lease lock, so nothing can see the lease gone before
    /// its record, and returns what `record` returns. `record` must not
    /// reach a scheduling point.
    pub(crate) fn abandon<R>(
        &self,
        path: &RetainedHeaderPath,
        record: impl FnOnce(&[LeaseFact]) -> R,
    ) -> (R, Effects) {
        let mut leases = self.leases();
        if let Some((lease_id, peer, session_id)) = path.adapter_identity(&self.key) {
            leases.release(
                peer,
                session_id,
                lease_id,
                path.scope,
                Release::LeaseAbandonedAcquire,
            );
        }
        let effects = leases.take_effects();
        (record(effects.facts()), effects)
    }

    /// Ends every lease, as service shutdown does, and returns the effects
    /// to fire.
    pub(crate) fn shut_down_leases(&self) -> Effects {
        let mut leases = self.leases();
        leases.shut_down();
        leases.take_effects()
    }

    /// Runs `read` with the lease registry locked. The caller may take the
    /// port's bookkeeping lock inside it, never the other way round.
    pub(super) fn with_registry<R>(&self, read: impl FnOnce(&Registry) -> R) -> R {
        read(&self.leases())
    }

    /// Publishes a committed `snapshot` on the selected-chain watch, and its
    /// view on the view watch, as `Publisher::publish_with_hint_changes`
    /// does, and returns the view. `effect` is its transition's effect and
    /// `updates` its size-hint changes.
    ///
    /// Call after the install, so a receiver never sees an uncommitted
    /// snapshot, and still under the engine lock, as production publishes
    /// under its writer lock. Dropping the lock first would let a later
    /// commit publish before this one, leaving the watches behind the engine
    /// for good. Publishing is a scheduling point under a lock a controlled
    /// service's run takes, which is safe only because that run commits
    /// outside any task, where points do nothing. Tasks may commit through
    /// this port directly only when no controlled service drives it, so they
    /// meet only each other here, and park.
    fn publish_locked(
        &self,
        view: CommittedHeaderChainView,
        effect: TransitionEffect,
        updates: Vec<(block::Height, block::Hash, BodySizeHint)>,
    ) -> CommittedHeaderChainView {
        let (view, views) = {
            let mut publisher = self.views();
            (publisher.next(view, effect, updates), publisher.sender())
        };
        if let Some(selected) = self.selected_sender() {
            selected.send_replace(Some(self.published(view.snapshot.clone())));
        }
        if let Some(views) = views {
            views.send_replace(Some(view.clone()));
        }
        view
    }

    /// Hands back `snapshot`, which the caller sends on the selected-chain
    /// watch, and in a simulator build records it for `take_publications`
    /// first. The record is the sent value
    /// itself, so a send that's skipped or sends something else can't leave
    /// a record that says otherwise. Reading the watch back would add a
    /// scheduling point.
    fn published(&self, snapshot: EngineSnapshot) -> EngineSnapshot {
        #[cfg(zakura_sim)]
        self.publications
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(snapshot.clone());
        snapshot
    }

    /// Every snapshot this port sent on its selected-chain watch since the
    /// last call, oldest first: what each committed transition published,
    /// as the simulator's publication rule judges it. A shut-down watch
    /// sends nothing, so it records nothing.
    #[cfg(zakura_sim)]
    pub fn take_publications(&self) -> Vec<EngineSnapshot> {
        std::mem::take(
            &mut *self
                .publications
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// A clone of the selected-chain watch's sender, or `None` once
    /// shutdown closed it.
    fn selected_sender(&self) -> Option<watch::Sender<Option<EngineSnapshot>>> {
        self.selected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Closes the selected-chain watch, as service shutdown does: every
    /// receiver sees it closed once no clone of the sender is left.
    pub(crate) fn close_selected_chain(&self) {
        let selected = self
            .selected
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        // Dropped after the lock, since the last sender's drop is a
        // scheduling point.
        drop(selected);
    }

    /// A digest of the committed snapshot, the live leases and the
    /// continuation cache. Equal histories give equal digests, in any
    /// process.
    pub fn state_digest(&self) -> [u8; 32] {
        let engine = self.engine();
        let leases = self.leases();
        let mut hasher = Sha256::new();
        hasher.update(b"zakura-storage-header-state-v1");
        // Every snapshot field is a plain value, so its `Debug` text is a
        // complete encoding.
        hasher.update(format!("{:?}", engine.snapshot()).as_bytes());
        leases.digest_into(&mut |bytes| hasher.update(bytes));
        hasher.finalize().into()
    }
}

impl Port for EnginePort {
    fn continuation_locator(
        &self,
        permit: LocatorReadPermit,
    ) -> HeaderChainFuture<'_, Result<Option<HeaderLocator>, PortError>> {
        Box::pin(async move {
            let executed = self.execute(HeaderRequest::ContinuationLocator, None);
            // The permit is held until the read finishes.
            drop(permit);
            executed.effects.fire();
            FromReply::from_reply(executed.reply)
        })
    }

    fn vct_repair_context(
        &self,
        owner: BodyWorkOwner,
        height: block::Height,
    ) -> HeaderChainFuture<'_, Result<VctRepairContextReply, PortError>> {
        self.run_on_poll(HeaderRequest::VctRepairContext { owner, height })
    }

    fn acquire_header_path(
        &self,
        request: AcquirePath,
    ) -> HeaderChainFuture<'_, Result<AcquirePathReply, PortError>> {
        self.run_on_poll(HeaderRequest::AcquireHeaderPath(request))
    }

    fn read_header_path(
        &self,
        path: RetainedHeaderPath,
        request: ReadPath,
    ) -> HeaderChainFuture<'_, Result<ReadPathReply, PortError>> {
        self.run_on_poll(HeaderRequest::ReadHeaderPath { path, request })
    }

    fn release_header_path(
        &self,
        path: RetainedHeaderPath,
    ) -> HeaderChainFuture<'_, Result<(), PortError>> {
        self.run_on_poll(HeaderRequest::ReleaseHeaderPath { path })
    }

    fn prepare_header_target(
        &self,
        request: PrepareHeaderTarget,
    ) -> HeaderChainFuture<'_, PrepareHeaderTargetReply> {
        self.run_on_poll(HeaderRequest::PrepareHeaderTarget(request))
    }

    fn apply_header_target(
        &self,
        target: PreparedHeaderTarget,
    ) -> HeaderChainFuture<'_, ApplyHeaderTargetReply> {
        self.run_on_poll(HeaderRequest::ApplyHeaderTarget { target })
    }

    /// The committed snapshot's watch, or after shutdown a closed one.
    fn selected_chain(&self) -> watch::Receiver<Option<EngineSnapshot>> {
        match self.selected_sender() {
            Some(selected) => selected.subscribe(),
            None => watch::channel(None).1,
        }
    }

    fn selected_chain_contains(
        &self,
        hash: block::Hash,
    ) -> HeaderChainFuture<'_, Result<SelectedChainMembership, PortError>> {
        self.run_on_poll(HeaderRequest::SelectedChainContains { hash })
    }

    fn header_validation_lease(
        &self,
        parent_hash: block::Hash,
    ) -> HeaderChainFuture<'_, Result<Option<ValidationLease>, PortError>> {
        Box::pin(async move {
            let engine = self.engine();
            self.validation_lease(&engine, parent_hash)
                .map_err(unavailable)
        })
    }

    fn admit_exact_header(
        &self,
        header: Arc<block::Header>,
        source: SourceId,
        session_id: u64,
        request_id: std::num::NonZeroU64,
    ) -> HeaderChainFuture<
        '_,
        Result<zakura_node_services::header_chain::ExactHeaderAdmission, PortError>,
    > {
        Box::pin(async move {
            use zakura_node_services::header_chain::ExactHeaderAdmission;

            let hash = header.hash();
            // Coalesce by hash with header sync: already-retained headers (selected
            // chain OR retained fork) succeed without re-validating.
            let (parent_frontier, snapshot) = {
                let engine = self.engine();
                if let Some(node) = engine.graph().header_node(hash) {
                    return Ok(ExactHeaderAdmission::Admitted {
                        height: node.height,
                        already_known: true,
                    });
                }
                let Some(parent) = engine.graph().header_node(header.previous_block_hash) else {
                    return Ok(ExactHeaderAdmission::MissingParent {
                        parent_hash: header.previous_block_hash,
                    });
                };
                (
                    zakura_header_chain::Frontier::new(parent.height, parent.hash),
                    engine.snapshot(),
                )
            };

            let request = match PrepareHeaderTarget::exact_header(
                header,
                parent_frontier,
                &snapshot,
                source,
                session_id,
                request_id,
            ) {
                Ok(request) => request,
                Err(admission) => return Ok(admission),
            };
            let height = request.target.height;
            let prepared = match self.prepare(request) {
                Ok(prepared) => prepared,
                Err(error) => return Ok(ExactHeaderAdmission::target_failure(&error)),
            };

            match self.apply(prepared) {
                Ok(outcome) => Ok(ExactHeaderAdmission::applied(outcome, height)),
                Err(error) => match ExactHeaderAdmission::target_failure(&error) {
                    // Re-check whether a concurrent admission retained `hash`.
                    ExactHeaderAdmission::LocalError => {
                        let engine = self.engine();
                        if let Some(node) = engine.graph().header_node(hash) {
                            Ok(ExactHeaderAdmission::Admitted {
                                height: node.height,
                                already_known: true,
                            })
                        } else {
                            Ok(ExactHeaderAdmission::LocalError)
                        }
                    }
                    admission => Ok(admission),
                },
            }
        })
    }
}

/// What [`EnginePort::execute`] did.
pub(crate) struct Executed {
    /// The reply.
    pub(crate) reply: HeaderReply,
    /// The registry's effects, to fire once no lock is held.
    pub(crate) effects: Effects,
    /// The reply's typed identity.
    pub(crate) result: ResultIdentity,
}

/// The result of a target-first ancestry walk.
enum Ancestry {
    /// Target first, down to the nearest locator or the finalized anchor.
    Path(Vec<zakura_header_chain::Frontier>),
    /// No locator is on the target's ancestry.
    NoLocator {
        /// Parents the walk read before it passed the lowest locator it holds.
        walked: u32,
    },
    /// An ancestor is missing from the retained graph.
    Pruned {
        /// Parents the walk read before it found the gap.
        walked: u32,
    },
    /// The walk passed a bounded lease's range first.
    BeyondReserve,
}

/// Walks from `target` toward `finalized` until it meets a locator, as
/// `retained_ancestry_to_nearest_locator` does, over the retained graph. The
/// walk reads no parent below the lowest locator the graph holds. Nothing
/// below the anchor exists, so the graph holds every locator this port could
/// intersect. `max_depth` bounds the walk for a reserve-slot lease.
fn ancestry(
    engine: &HeaderChainEngine,
    target: &zakura_header_chain::HeaderNode,
    finalized: zakura_header_chain::Frontier,
    locators: &[block::Hash],
    max_depth: Option<u32>,
) -> Result<Ancestry, PortError> {
    let target_height = target.height;
    let floor = locators
        .iter()
        .filter_map(|hash| engine.graph().header_node(*hash))
        .map(|node| node.height)
        .filter(|height| *height >= finalized.height)
        .fold(target_height, block::Height::min);
    let mut path = vec![zakura_header_chain::Frontier::new(
        target.height,
        target.hash,
    )];
    let mut current = target;
    while current.height > floor && !locators.contains(&current.hash) {
        if max_depth.is_some_and(|max| target_height.0.saturating_sub(current.height.0) >= max) {
            return Ok(Ancestry::BeyondReserve);
        }
        let Some(parent) = engine.graph().header_node(current.parent_hash) else {
            return Ok(Ancestry::Pruned {
                walked: walked(&path),
            });
        };
        if parent.height.next().ok() != Some(current.height) {
            return Err(unavailable(StoreError::Incoherent(
                "retained target path has non-contiguous heights",
            )));
        }
        path.push(zakura_header_chain::Frontier::new(
            parent.height,
            parent.hash,
        ));
        current = parent;
    }
    if locators.contains(&current.hash) || path.last().copied() == Some(finalized) {
        return Ok(Ancestry::Path(path));
    }
    // The walk stopped at `floor` above the anchor. A walk to the anchor would
    // meet no locator below `floor`, and it would pass the reserve if the
    // anchor is deeper.
    if current.height > finalized.height {
        if max_depth.is_some_and(|max| target_height.0.saturating_sub(finalized.height.0) > max) {
            return Ok(Ancestry::BeyondReserve);
        }
        return Ok(Ancestry::NoLocator {
            walked: walked(&path),
        });
    }
    Ok(Ancestry::Pruned {
        walked: walked(&path),
    })
}

/// The parents a target-first `path` holds, as `serving_snapshot::walked`
/// counts them.
fn walked(path: &[zakura_header_chain::Frontier]) -> u32 {
    u32::try_from(path.len().saturating_sub(1)).unwrap_or(u32::MAX)
}

/// Authorizes exactly one header completion, as zakura-state's
/// `PreparedHeaderCompletionAuthority` does.
struct CompletionAuthority(InsertHeaders);

impl FullStateEvidenceAuthority for CompletionAuthority {
    fn authorizes_full_state(&self, _event: &TransitionEvent) -> bool {
        false
    }

    fn authorizes_header_completion(&self, insert: &InsertHeaders) -> bool {
        *insert == self.0
    }
}

/// `PortError::Unavailable` with `error` as its source, as the production
/// adapter maps a failed state read.
fn unavailable(error: StoreError) -> PortError {
    PortError::Unavailable {
        source: Some(Arc::new(error)),
    }
}

/// A local resource failure on `owner`'s branch.
fn local_resource(
    owner: HeaderSyncWorkOwner,
    source: Option<zakura_chain::BoxError>,
) -> Arc<HeaderChainError> {
    Arc::new(HeaderChainError::local_resource(
        ErrorSubject::Branch(owner.header_authority().branch),
        source,
    ))
}

/// The production adapter's delivery ID for one header from `source` and
/// `owner`, `header_aux_delivery_id` in `zakurad`.
fn aux_delivery_id(source: SourceId, owner: HeaderSyncWorkOwner, hash: block::Hash) -> EvidenceId {
    let mut hasher = Sha256::new();
    hasher.update(b"zakura-header-aux-delivery-v1");
    hasher.update(source.digest());
    hasher.update(owner.session_id().to_le_bytes());
    hasher.update(owner.request_id().get().to_le_bytes());
    hasher.update(hash.0);
    EvidenceId::from_digest(hasher.finalize().into())
}

/// The production adapter's evidence ID for a header that failed `rule`,
/// `header_failure_evidence` in `zakurad`.
fn failure_evidence(
    source: SourceId,
    owner: HeaderSyncWorkOwner,
    hash: block::Hash,
    rule: RuleId,
) -> EvidenceId {
    let mut hasher = Sha256::new();
    hasher.update(b"zakura-header-validation-failure-v1");
    hasher.update(source.digest());
    hasher.update(owner.session_id().to_le_bytes());
    hasher.update(owner.request_id().get().to_le_bytes());
    hasher.update(hash.0);
    hasher.update(rule.as_str().as_bytes());
    EvidenceId::from_digest(hasher.finalize().into())
}

/// Classifies a preparation failure as `classify_header_preparation_failure`
/// in `zakurad` does.
fn classify_preparation_failure(
    error: HeaderFailure,
    entries: &[TargetEntry],
    source: SourceId,
    owner: HeaderSyncWorkOwner,
) -> HeaderChainError {
    match error {
        HeaderFailure::Invalid {
            offset,
            rule,
            reason,
        } => {
            let hash = entries
                .get(offset)
                .expect("the failure offset comes from this exact batch")
                .header
                .hash();
            let rule_id = rule
                .rule_ids()
                .first()
                .copied()
                .expect("every validation stage owns a normative rule");
            HeaderChainError::invalid_header(
                ErrorSubject::Header(HeaderId::new(hash)),
                rule_id,
                failure_evidence(source, owner, hash, rule_id),
                source,
                Some(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    reason,
                ))),
            )
        }
        HeaderFailure::Empty | HeaderFailure::Oversized { .. } => {
            HeaderChainError::malformed_protocol(
                ErrorSubject::Request {
                    source,
                    request_id: owner.request_id(),
                },
                RuleId::new("LC-WIRE-08"),
                source,
                None,
            )
        }
        HeaderFailure::InvalidLease => {
            HeaderChainError::stale_target(ErrorSubject::Branch(owner.header_authority().branch))
        }
        HeaderFailure::ClockRange => HeaderChainError::local_resource(
            ErrorSubject::Branch(owner.header_authority().branch),
            Some(Box::new(HeaderFailure::ClockRange)),
        ),
    }
}

/// Classifies a planner refusal as `classify_header_apply_failure` in
/// `zakurad` does. Only a contextual difficulty or time failure is the
/// supplier's. Every other refusal is local.
fn classify_apply_failure(
    failure: TransitionFailure,
    source: SourceId,
    owner: HeaderSyncWorkOwner,
    target_tip_hash: block::Hash,
) -> Arc<HeaderChainError> {
    match failure {
        TransitionFailure::AuxiliaryLimitExceeded => Arc::new(
            HeaderChainError::auxiliary_capacity(Some(Box::new(failure))),
        ),
        TransitionFailure::InvalidEvidence(InvalidTransitionEvidence::Header(
            HeaderViolation::Validation {
                source: HeaderValidationSource::Prepared,
                check: HeaderValidationCheck::ContextualValidation,
            },
        )) => {
            let rule = HeaderRule::ContextualDifficultyAndTime.rule_ids()[0];
            Arc::new(HeaderChainError::invalid_header(
                ErrorSubject::Branch(owner.header_authority().branch),
                rule,
                failure_evidence(source, owner, target_tip_hash, rule),
                source,
                Some(Box::new(failure)),
            ))
        }
        failure => local_resource(owner, Some(Box::new(failure))),
    }
}

/// A lease a path handle names: its ID, holder and session.
#[derive(Copy, Clone)]
struct Lease {
    id: u64,
    peer: SourceId,
    session_id: u64,
}

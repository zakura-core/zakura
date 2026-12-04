use std::collections::VecDeque;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use futures::{FutureExt, StreamExt};
use tokio::sync::Notify;
use zakura_header_chain::SourceId;
use zakura_node_services::header_chain as port;

use super::super::dispatch::StorageDispatch;
use super::super::repair::vct_send_retry_attribution;
use super::*;
use crate::zakura::header_sync::scheduler::repair::MAX_TARGET_REFUSALS_PER_SUPPLIER;
use crate::zakura::{
    header_sync::scheduler::peer_work::HEADER_CHUNK_BUDGET_CAPACITY_V1, testkit::TraceCapture,
};
use tokio::time;

#[derive(Debug)]
struct PendingVctLocalPort {
    prepare_calls: Arc<AtomicUsize>,
    apply_calls: Arc<AtomicUsize>,
    prepare_release: Arc<Notify>,
    apply_release: Arc<Notify>,
    prepare_delay: Option<std::time::Duration>,
    apply_delay: Option<std::time::Duration>,
    /// When set, a continuation locator read finishes after this delay.
    locator_delay: Option<std::time::Duration>,
    /// When set, the apply finishes once this time passes, without waking
    /// its waker, like a result the shared ready queue hasn't shown yet.
    apply_silent_until: Option<Instant>,
    /// When set, the apply finishes once this flag is raised, without waking
    /// its waker.
    apply_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// When set, the prepare succeeds at once with this target.
    prepared: std::sync::Mutex<Option<port::PreparedHeaderTarget>>,
    apply_succeeds: bool,
}

impl PendingVctLocalPort {
    fn new(apply_succeeds: bool) -> Self {
        Self {
            prepare_calls: Arc::new(AtomicUsize::new(0)),
            apply_calls: Arc::new(AtomicUsize::new(0)),
            prepare_release: Arc::new(Notify::new()),
            apply_release: Arc::new(Notify::new()),
            prepare_delay: None,
            apply_delay: None,
            locator_delay: None,
            apply_silent_until: None,
            apply_flag: None,
            prepared: std::sync::Mutex::new(None),
            apply_succeeds,
        }
    }

    fn pending(apply_succeeds: bool) -> Arc<Self> {
        Arc::new(Self::new(apply_succeeds))
    }

    fn with_apply_delay(delay: std::time::Duration) -> Arc<Self> {
        let mut port = Self::new(true);
        port.apply_delay = Some(delay);
        Arc::new(port)
    }

    fn with_silent_apply(until: Instant) -> Arc<Self> {
        let mut port = Self::new(true);
        port.apply_silent_until = Some(until);
        Arc::new(port)
    }

    fn with_flagged_apply(flag: Arc<std::sync::atomic::AtomicBool>) -> Arc<Self> {
        let mut port = Self::new(true);
        port.apply_flag = Some(flag);
        Arc::new(port)
    }

    fn total_calls(&self) -> usize {
        self.prepare_calls.load(Ordering::SeqCst) + self.apply_calls.load(Ordering::SeqCst)
    }
}

impl port::Port for PendingVctLocalPort {
    fn continuation_locator(
        &self,
        _permit: zakura_node_services::header_chain::LocatorReadPermit,
    ) -> port::HeaderChainFuture<
        '_,
        Result<Option<zakura_header_chain::HeaderLocator>, port::PortError>,
    > {
        let delay = self.locator_delay;
        Box::pin(async move {
            if let Some(delay) = delay {
                time::sleep(delay).await;
            }
            Ok(None)
        })
    }

    fn vct_repair_context(
        &self,
        _owner: zakura_header_chain::BodyWorkOwner,
        _height: block::Height,
    ) -> port::HeaderChainFuture<'_, Result<port::VctRepairContextReply, port::PortError>> {
        Box::pin(async { Err(port::PortError::Unavailable { source: None }) })
    }

    fn acquire_header_path(
        &self,
        _request: port::AcquirePath,
    ) -> port::HeaderChainFuture<'_, Result<port::AcquirePathReply, port::PortError>> {
        Box::pin(async { Ok(port::AcquirePathReply::TargetNotRetained { walked: 0 }) })
    }

    fn read_header_path(
        &self,
        _path: port::RetainedHeaderPath,
        _request: port::ReadPath,
    ) -> port::HeaderChainFuture<'_, Result<port::ReadPathReply, port::PortError>> {
        Box::pin(async { Ok(port::ReadPathReply::Unavailable) })
    }

    fn release_header_path(
        &self,
        _path: port::RetainedHeaderPath,
    ) -> port::HeaderChainFuture<'_, Result<(), port::PortError>> {
        Box::pin(async { Ok(()) })
    }

    fn prepare_header_target(
        &self,
        request: port::PrepareHeaderTarget,
    ) -> port::HeaderChainFuture<'_, port::PrepareHeaderTargetReply> {
        let calls = self.prepare_calls.clone();
        let release = self.prepare_release.clone();
        let delay = self.prepare_delay;
        let prepared = self
            .prepared
            .lock()
            .expect("no test panics while holding it")
            .take();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            if let Some(prepared) = prepared {
                return Ok(prepared);
            }
            match delay {
                Some(delay) => time::sleep(delay).await,
                None => release.notified().await,
            }
            Err(Arc::new(
                zakura_header_chain::HeaderChainError::local_resource(
                    zakura_header_chain::ErrorSubject::Branch(
                        request.owner.header_authority().branch,
                    ),
                    None,
                ),
            ))
        })
    }

    fn apply_header_target(
        &self,
        target: port::PreparedHeaderTarget,
    ) -> port::HeaderChainFuture<'_, port::ApplyHeaderTargetReply> {
        let calls = self.apply_calls.clone();
        let release = self.apply_release.clone();
        let delay = self.apply_delay;
        let silent_until = self.apply_silent_until;
        let flag = self.apply_flag.clone();
        let self_flagged = flag.is_some();
        let succeeds = self.apply_succeeds;
        let owner = target.owner();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            if let Some(flag) = flag {
                std::future::poll_fn(|_| {
                    if flag.load(Ordering::SeqCst) {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                })
                .await;
            }
            match (silent_until, delay) {
                _ if self_flagged => {}
                (Some(until), _) => {
                    std::future::poll_fn(|_| {
                        if Instant::now() >= until {
                            std::task::Poll::Ready(())
                        } else {
                            std::task::Poll::Pending
                        }
                    })
                    .await
                }
                (None, Some(delay)) => time::sleep(delay).await,
                (None, None) => release.notified().await,
            }
            if succeeds {
                Ok(port::ApplyHeaderTargetOutcome::Applied)
            } else {
                Err(Arc::new(
                    zakura_header_chain::HeaderChainError::local_resource(
                        zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
                        None,
                    ),
                ))
            }
        })
    }

    fn selected_chain_contains(
        &self,
        _hash: block::Hash,
    ) -> port::HeaderChainFuture<'_, Result<port::SelectedChainMembership, port::PortError>> {
        Box::pin(async { Ok(port::SelectedChainMembership::NotRetained) })
    }
}

pub(super) fn seed_vct_active_request(
    reactor: &mut HeaderSyncReactor,
    snapshot: &zakura_header_chain::EngineSnapshot,
    peer: ZakuraPeerId,
    session_id: u64,
    phase: HeaderTargetPhase,
) -> (
    zakura_header_chain::SourceId,
    zakura_header_chain::HeaderSyncWorkOwner,
    zakura_header_chain::VctRepairContext,
) {
    let (source, header_owner, _) =
        seed_applying_request(reactor, snapshot, peer.clone(), session_id);
    let owner = zakura_header_chain::BodyWorkAuthority::for_snapshot(snapshot)
        .bind(header_owner.session_id(), header_owner.request_id());
    let active = reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has one active request");
    active.owner = owner.into();
    let target = zakura_header_chain::Frontier::new(
        active.target.status.selected_tip_height,
        active.target.status.selected_tip_hash,
    );
    active.entries[0].tree_aux = Some(TreeAuxRecordV1 {
        height: target.height,
        sapling_root: Default::default(),
        orchard_root: Default::default(),
        ironwood_root: Default::default(),
        sapling_tx_count: 0,
        orchard_tx_count: 0,
        ironwood_tx_count: 0,
        auth_data_root: zakura_chain::block::merkle::AuthDataRoot::from([0; 32]),
    });
    active.tree_aux_schema = AuxSchema::V1;
    let context = zakura_header_chain::VctRepairContext::unconstrained(
        target,
        zakura_header_chain::HeaderLocator::for_continuation(snapshot.frontiers.finalized),
        None,
    );
    active.purpose = HeaderTargetPurpose::SelectedAuxiliaryRepair {
        selected_target: target,
        repair_generation: 11,
    };
    active.phase = phase;
    let advertised = active.target.status.clone();
    reactor
        .peer_work_queue
        .bind_repair_episode_for_test(owner.into(), context.episode);
    let mut task = RepairRequirement::new(owner, target.height, 11);
    task.state = RepairPolicyState::Assigned {
        context: context.clone(),
        advertised,
    };
    reactor.state.vct_repair.insert(task);
    (source, owner.into(), context)
}

fn direct_vct_reactor(
    port: Arc<dyn port::Port>,
) -> (HeaderSyncReactor, zakura_header_chain::EngineSnapshot) {
    let (_handle, reactor, snapshot, _fatal_events) = direct_vct_reactor_with_fatal_events(port);
    (reactor, snapshot)
}

fn direct_vct_reactor_with_fatal_events(
    port: Arc<dyn port::Port>,
) -> (
    HeaderSyncHandle,
    HeaderSyncReactor,
    zakura_header_chain::EngineSnapshot,
    mpsc::UnboundedReceiver<HeaderSyncFatalEvent>,
) {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    startup.header_chain_port = port;
    startup.use_direct_port();
    let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
    startup.fatal_events = Some(fatal_tx);
    let (handle, _, reactor) =
        build_header_sync_reactor(startup).expect("the direct VCT fixture builds");
    (handle, reactor, snapshot, fatal_rx)
}

pub(super) fn prepared_vct_target(
    reactor: &HeaderSyncReactor,
    snapshot: &zakura_header_chain::EngineSnapshot,
    peer: &ZakuraPeerId,
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    context: &zakura_header_chain::VctRepairContext,
) -> port::PreparedHeaderTarget {
    let active = reactor
        .peer_work_queue
        .active(peer)
        .expect("the fixture has one active repair");
    let header = active
        .entries
        .first()
        .expect("the exact repair has one header")
        .header
        .clone();
    let anchor = snapshot.frontiers.finalized;
    let lease = zakura_header_chain::ValidationLease::new(
        anchor,
        vec![zakura_header_chain::HeaderContextFact {
            frontier: anchor,
            header: zakura_chain::block::genesis::regtest_genesis_block()
                .header
                .clone(),
        }],
        reactor.startup.network.clone(),
        [9; 32],
    );
    let rules = zakura_header_chain::HeaderRules::for_validation_lease(&lease)
        .expect("the fixture validation lease produces rules");
    let batch = zakura_header_chain::prepare_headers(
        zakura_header_chain::HeaderBatchInput::new(std::slice::from_ref(&header)),
        anchor,
        &rules,
        &zakura_header_chain::SystemClock,
    )
    .expect("the fixture repair header prepares");
    let delivery = zakura_header_chain::AuxDelivery::new(
        zakura_header_chain::EvidenceId::from_digest([0x44; 32]),
        header.hash(),
        source,
        owner,
        zakura_header_chain::BodySizeHint::Unknown,
        active.entries[0].tree_aux,
    );
    let adapter_key = port::AdapterKey::new();
    port::PreparedHeaderTarget::from_insert(
        &adapter_key,
        Box::new(zakura_header_chain::InsertHeaders {
            owner,
            source,
            parent_hash: anchor.hash,
            target_tip_hash: context.target.hash,
            completion: zakura_header_chain::TargetCompletion::SelectedAuxiliaryRepair {
                common_ancestor: anchor,
                selected_target: context.target,
                episode: context.episode,
            },
            batch,
            aux: vec![delivery],
        }),
    )
}

struct VctLocalFixture {
    _handle: HeaderSyncHandle,
    port: Arc<PendingVctLocalPort>,
    reactor: HeaderSyncReactor,
    snapshot: zakura_header_chain::EngineSnapshot,
    fatal_events: mpsc::UnboundedReceiver<HeaderSyncFatalEvent>,
    peer: ZakuraPeerId,
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    context: zakura_header_chain::VctRepairContext,
    phase: HeaderTargetPhase,
}

impl VctLocalFixture {
    fn new(port: Arc<PendingVctLocalPort>, phase: HeaderTargetPhase) -> Self {
        let (handle, mut reactor, snapshot, fatal_events) =
            direct_vct_reactor_with_fatal_events(port.clone());
        let peer = peer();
        let (source, owner, context) =
            seed_vct_active_request(&mut reactor, &snapshot, peer.clone(), 7, phase);
        Self {
            _handle: handle,
            port,
            reactor,
            snapshot,
            fatal_events,
            peer,
            source,
            owner,
            context,
            phase,
        }
    }

    fn operation(&self) -> HeaderPortOperation {
        let active = self
            .reactor
            .peer_work_queue
            .active(&self.peer)
            .expect("the fixture has one active repair");
        match self.phase {
            HeaderTargetPhase::Preparing => HeaderPortOperation::PrepareHeaderTarget {
                purpose: active.purpose.clone(),
                peer: self.peer.clone(),
                source: self.source,
                owner: self.owner,
                common_ancestor: self.snapshot.frontiers.finalized,
                target: self.context.target,
                completion: zakura_header_chain::TargetCompletion::SelectedAuxiliaryRepair {
                    common_ancestor: self.snapshot.frontiers.finalized,
                    selected_target: self.context.target,
                    episode: self.context.episode,
                },
                entries: active.entries.clone(),
            },
            HeaderTargetPhase::Applying => HeaderPortOperation::ApplyHeaderTarget {
                purpose: active.purpose.clone(),
                peer: self.peer.clone(),
                source: self.source,
                owner: self.owner,
                target: prepared_vct_target(
                    &self.reactor,
                    &self.snapshot,
                    &self.peer,
                    self.source,
                    self.owner,
                    &self.context,
                ),
            },
            HeaderTargetPhase::Receiving => {
                unreachable!("the fixture covers local operation phases")
            }
        }
    }

    fn dispatch(&mut self) {
        let operation = self.operation();
        assert!(matches!(
            self.reactor.dispatch_action(operation),
            StorageDispatch::Started(_)
        ));
    }

    fn assert_single_operation_through_timeouts(&mut self) {
        let mut deadline = Instant::now();
        self.reactor
            .state
            .request_deadlines
            .insert(self.peer.clone(), deadline);
        for _ in 0..3 {
            self.reactor.retire_timed_out_requests(deadline);
            poll_pending_operation(&mut self.reactor);
            assert_eq!(self.reactor.pending_port_operations.len(), 1);
            assert_eq!(
                self.port.prepare_calls.load(Ordering::SeqCst),
                usize::from(self.phase == HeaderTargetPhase::Preparing)
            );
            assert_eq!(
                self.port.apply_calls.load(Ordering::SeqCst),
                usize::from(self.phase == HeaderTargetPhase::Applying)
            );
            assert_eq!(
                self.reactor
                    .peer_work_queue
                    .active(&self.peer)
                    .map(|active| active.phase),
                Some(self.phase)
            );
            deadline = self.reactor.state.request_deadlines[&self.peer];
        }
    }

    async fn release_and_complete(&mut self) {
        match self.phase {
            HeaderTargetPhase::Preparing => self.port.prepare_release.notify_one(),
            HeaderTargetPhase::Applying => self.port.apply_release.notify_one(),
            HeaderTargetPhase::Receiving => unreachable!("receiving is not a local operation"),
        }
        let completion = self
            .reactor
            .pending_port_operations
            .next()
            .await
            .expect("the owned local operation completes");
        self.reactor.handle_port_completion(completion);
    }
}

fn phase_label(phase: HeaderTargetPhase) -> &'static str {
    match phase {
        HeaderTargetPhase::Preparing => "prepare",
        HeaderTargetPhase::Applying => "apply",
        HeaderTargetPhase::Receiving => unreachable!("receiving is not a local operation"),
    }
}

struct ReadyVctRepairFixture {
    _handle: HeaderSyncHandle,
    reactor: HeaderSyncReactor,
    snapshot: zakura_header_chain::EngineSnapshot,
    anchor: zakura_header_chain::Frontier,
    target: zakura_header_chain::Frontier,
    owner: zakura_header_chain::BodyWorkOwner,
    context: zakura_header_chain::VctRepairContext,
    /// Bumps the advertised suffix work, so later statuses differ from earlier ones.
    status_revision: u8,
}

impl ReadyVctRepairFixture {
    fn new() -> Self {
        Self::with_trace(None)
    }

    fn with_two_header_range() -> Self {
        let mut fixture = Self::new();
        fixture.context = fixture
            .context
            .extend_empty_selected_range(&[fixture.snapshot.frontiers.header_best], None)
            .expect("the fixture has two contiguous selected headers");
        fixture
    }

    fn with_trace(trace: Option<crate::zakura::ZakuraTrace>) -> Self {
        Self::with_selected_tip(
            trace,
            zakura_header_chain::Frontier::new(block::Height(2), block::Hash([0x42; 32])),
        )
    }

    fn with_selected_tip(
        trace: Option<crate::zakura::ZakuraTrace>,
        selected_tip: zakura_header_chain::Frontier,
    ) -> Self {
        let mut startup = startup(CancellationToken::new());
        if let Some(trace) = trace {
            startup.trace = trace;
        }
        let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
        let mut snapshot = committed_snapshot(anchor);
        let target = zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x41; 32]));
        snapshot.frontiers.header_best = selected_tip;
        let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
        startup.committed_snapshots = Some(snapshots_rx);
        let (handle, _actions, reactor) =
            build_header_sync_reactor(startup).expect("the VCT repair fixture builds");
        let owner = zakura_header_chain::BodyWorkAuthority::for_snapshot(&snapshot).bind(
            INTERNAL_VCT_REPAIR_SESSION_ID,
            std::num::NonZeroU64::new(1).expect("one is nonzero"),
        );
        let context = zakura_header_chain::VctRepairContext::unconstrained(
            target,
            zakura_header_chain::HeaderLocator::for_continuation(anchor),
            None,
        );
        Self {
            _handle: handle,
            reactor,
            snapshot,
            anchor,
            target,
            owner,
            context,
            status_revision: 0,
        }
    }

    fn schedule(&mut self) {
        let mut repair = RepairRequirement::new(self.owner, self.target.height, 11);
        repair.state = RepairPolicyState::Ready {
            context: self.context.clone(),
        };
        self.reactor.state.vct_repair.insert(repair);
    }

    fn status(&self) -> Status {
        Status {
            work_anchor_height: self.anchor.height,
            work_anchor_hash: self.anchor.hash,
            selected_tip_height: self.snapshot.frontiers.header_best.height,
            selected_tip_hash: self.snapshot.frontiers.header_best.hash,
            suffix_cumulative_work: zakura_chain::work::difficulty::U256::from(
                2_u8 + self.status_revision,
            ),
            oldest_retained_height: self.anchor.height,
            max_headers_per_response: u32::try_from(self.context.selected_header_count())
                .expect("the fixture repair range fits u32"),
            max_subscriptions: 1,
            max_message_bytes: 2_000_000,
            tree_aux_schema_mask: AuxSchema::V1.mask_bit(),
        }
    }

    fn connect(
        &mut self,
        markers: &[u8],
        first_session_id: u64,
    ) -> (Vec<ZakuraPeerId>, Vec<crate::zakura::FramedRecv>) {
        let peers: Vec<_> = markers
            .iter()
            .map(|marker| {
                ZakuraPeerId::new(vec![*marker; 32]).expect("the peer ID has the required length")
            })
            .collect();
        let outbounds = peers
            .iter()
            .enumerate()
            .map(|(index, peer)| {
                let session_id =
                    first_session_id + u64::try_from(index).expect("the peer index fits in u64");
                let (send, outbound) = framed_channel(8);
                self.reactor
                    .handle_peer_connected(PeerSession::from_parts_with_session_id(
                        peer.clone(),
                        session_id,
                        send,
                        CancellationToken::new(),
                    ));
                outbound
            })
            .collect();
        (peers, outbounds)
    }

    /// Make later advertisements differ from every earlier one.
    fn change_status(&mut self) {
        self.status_revision += 1;
    }

    fn advertise(&mut self, peers: &[ZakuraPeerId], first_session_id: u64) {
        let status = self.status();
        for (index, peer) in peers.iter().enumerate() {
            self.reactor.handle_status(
                peer.clone(),
                first_session_id + u64::try_from(index).expect("the peer index fits in u64"),
                status.clone(),
            );
        }
    }

    /// Answer `peer`'s active repair with `TargetNotSelected`.
    fn reply_not_selected(&mut self, peer: &ZakuraPeerId) {
        let active = self
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("the supplier owns an active repair")
            .clone();
        assert!(matches!(
            active.purpose,
            HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
        ));
        self.reactor.deliver_outcome(
            peer.clone(),
            active.owner.session_id(),
            HeadersOutcome {
                subscription_id: active.request_id.get(),
                initial_target_tip_hash: active.target.status.selected_tip_hash,
                outcome: HeadersOutcomeCode::TargetNotSelected,
            },
        );
    }
}

fn poll_pending_operation(reactor: &mut HeaderSyncReactor) {
    assert!(
        reactor
            .pending_port_operations
            .next()
            .now_or_never()
            .is_none(),
        "the local operation remains pending"
    );
}

#[tokio::test(start_paused = true)]
async fn pending_vct_prepare_and_apply_emit_one_fatal_event_at_thirty_minutes() {
    for phase in [HeaderTargetPhase::Preparing, HeaderTargetPhase::Applying] {
        let mut fixture = VctLocalFixture::new(PendingVctLocalPort::pending(true), phase);
        fixture.dispatch();
        poll_pending_operation(&mut fixture.reactor);
        fixture.reactor.state.request_deadlines.insert(
            fixture.peer.clone(),
            Instant::now() + fixture.reactor.startup.request_timeout,
        );

        for diagnostic in 1..60 {
            time::advance(fixture.reactor.startup.request_timeout).await;
            let now = Instant::now();
            fixture.reactor.retire_timed_out_requests(now);
            assert!(!fixture.reactor.report_fatal_vct_local_operation(now));
            assert!(matches!(
                fixture.fatal_events.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(fixture.reactor.pending_port_operations.len(), 1);
            assert_eq!(
                fixture.port.total_calls(),
                1,
                "diagnostic {diagnostic} must not duplicate the state operation",
            );
        }

        time::advance(fixture.reactor.startup.request_timeout).await;
        let now = Instant::now();
        fixture.reactor.retire_timed_out_requests(now);
        assert!(fixture.reactor.report_fatal_vct_local_operation(now));
        let fatal = fixture
            .fatal_events
            .try_recv()
            .expect("the hard deadline emits one fatal event");
        assert_eq!(fatal.phase, phase_label(phase));
        assert_eq!(fatal.owner, fixture.owner);
        assert_eq!(fatal.repair_generation, 11);
        assert_eq!(fatal.target, fixture.context.target);
        assert_eq!(fatal.elapsed, VCT_LOCAL_OPERATION_FATAL_AFTER);
        assert_eq!(fixture.reactor.pending_port_operations.len(), 1);
        assert!(fixture.reactor.report_fatal_vct_local_operation(now));
        assert!(matches!(
            fixture.fatal_events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

/// Once a local operation is fatal, maintenance still prunes and republishes
/// an ending cooldown, so its past end doesn't keep the loop's deadline due.
#[tokio::test(start_paused = true)]
async fn a_cooldown_still_ends_after_a_fatal_local_operation() {
    let mut fixture = VctLocalFixture::new(
        PendingVctLocalPort::pending(true),
        HeaderTargetPhase::Applying,
    );
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    assert!(fixture
        .reactor
        .report_fatal_vct_local_operation(Instant::now()));

    let limit = fixture.reactor.admitted_peer_limit();
    let cooldown = std::time::Duration::from_secs(15);
    fixture.reactor.state.start_readmission_cooldown(
        &fixture.peer,
        Instant::now(),
        cooldown,
        limit,
    );
    fixture.reactor.publish_peer_state();
    assert!(!fixture
        .reactor
        .candidates
        .borrow()
        .backed_off_node_ids
        .is_empty());

    time::advance(cooldown).await;
    fixture.reactor.refresh_statuses();
    assert!(fixture
        .reactor
        .candidates
        .borrow()
        .backed_off_node_ids
        .is_empty());
    assert!(
        fixture.reactor.next_maintenance_deadline() > Instant::now(),
        "an ended cooldown doesn't keep maintenance due"
    );
}

#[tokio::test(start_paused = true)]
async fn reactor_run_wakes_for_each_vct_local_operation_hard_deadline() {
    for phase in [HeaderTargetPhase::Preparing, HeaderTargetPhase::Applying] {
        let mut fixture = VctLocalFixture::new(PendingVctLocalPort::pending(true), phase);
        fixture.dispatch();
        let shutdown = fixture.reactor.startup.shutdown.clone();
        let owner = fixture.owner;
        let port = fixture.port.clone();
        let mut fatal_events = fixture.fatal_events;
        let task = tokio::spawn(fixture.reactor.run());
        tokio::task::yield_now().await;
        assert_eq!(port.total_calls(), 1);

        time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER - std::time::Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(matches!(
            fatal_events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(!task.is_finished());

        time::advance(std::time::Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        let fatal = fatal_events
            .try_recv()
            .expect("the running reactor emits the deadline event");
        assert_eq!(fatal.owner, owner);
        assert_eq!(fatal.phase, phase_label(phase));
        assert_eq!(port.total_calls(), 1);
        assert!(!task.is_finished(), "the pending operation remains owned");

        shutdown.cancel();
        task.await
            .expect("the fatal reactor stops through normal shutdown");
    }
}

#[tokio::test(start_paused = true)]
async fn vct_apply_completion_wins_at_the_hard_deadline() {
    let port = PendingVctLocalPort::with_apply_delay(VCT_LOCAL_OPERATION_FATAL_AFTER);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Applying);
    fixture.dispatch();
    let shutdown = fixture.reactor.startup.shutdown.clone();
    let mut fatal_events = fixture.fatal_events;
    let task = tokio::spawn(fixture.reactor.run());
    tokio::task::yield_now().await;
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);

    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    tokio::task::yield_now().await;

    let fatal_result = fatal_events.try_recv();
    assert!(
        matches!(fatal_result, Err(mpsc::error::TryRecvError::Empty)),
        "completion at the deadline emitted an unexpected event: {fatal_result:?}",
    );
    assert!(
        !task.is_finished(),
        "completion must not terminate the reactor"
    );
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);
    shutdown.cancel();
    task.await
        .expect("the reactor stops through normal shutdown");
}

/// A newly published snapshot cannot run deadline enforcement ahead of a ready completion.
#[tokio::test(start_paused = true)]
async fn ready_vct_completion_precedes_unseen_snapshot_at_deadline() {
    ready_vct_completion_precedes_unseen_snapshot(false).await;
}

/// A spent cooperative budget doesn't hide a ready completion from the
/// top-of-turn drain, so the snapshot probe can't fire the apply's deadline.
/// The simulator has no Tokio budget, so only this native test guards it.
#[tokio::test(start_paused = true)]
async fn a_spent_budget_hides_no_ready_completion() {
    ready_vct_completion_precedes_unseen_snapshot(true).await;
}

/// A spent cooperative budget doesn't hide a ready shared storage completion
/// from a turn's settle either. The locator read waits on a Tokio timer, which
/// a spent budget would otherwise report as pending.
#[tokio::test(start_paused = true)]
async fn a_spent_budget_hides_no_ready_shared_completion() {
    let delay = std::time::Duration::from_secs(1);
    let mut port = PendingVctLocalPort::new(true);
    port.locator_delay = Some(delay);
    let mut fixture = VctLocalFixture::new(Arc::new(port), HeaderTargetPhase::Applying);
    let other = ZakuraPeerId::new(vec![0x72; 32]).expect("the peer ID has the required length");
    assert!(matches!(
        fixture
            .reactor
            .dispatch_action(HeaderPortOperation::QueryHeaderLocator {
                peer: other,
                session_id: 8,
                target_tip_hash: fixture.context.target.hash,
                scope: fixture.owner.header_authority(),
            }),
        StorageDispatch::Started(_)
    ));
    poll_pending_operation(&mut fixture.reactor);
    time::advance(delay).await;

    while zakura_rt::task::coop::has_budget_remaining() {
        tokio::task::consume_budget().await;
    }
    fixture.reactor.settle_ready_inputs(&mut None, &mut None);

    assert!(
        fixture.reactor.pending_port_operations.is_empty(),
        "the settle handles the ready locator read"
    );
}

/// Counts the reactor's watch reads.
#[derive(Debug, Default)]
struct WatchReads(AtomicUsize);

impl observe::HeaderSyncObserver for WatchReads {
    /// Counts each `WatchObserved`.
    fn observe(&self, event: observe::ReactorEvent) {
        if matches!(event, observe::ReactorEvent::WatchObserved { .. }) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Starts the reactor with an apply that completes at its hard deadline and a
/// snapshot published at that deadline, after spending the task's coop budget
/// when `spend_budget` is set. Once the reactor reads the snapshot, checks no
/// deadline event fired.
async fn ready_vct_completion_precedes_unseen_snapshot(spend_budget: bool) {
    let port = PendingVctLocalPort::with_apply_delay(VCT_LOCAL_OPERATION_FATAL_AFTER);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Applying);
    fixture.dispatch();
    assert!(fixture
        .reactor
        .pending_port_operations
        .next()
        .now_or_never()
        .is_none());
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);
    let mut snapshot = fixture.reactor.committed_snapshot.clone().unwrap();
    let (updates, snapshots) = watch::channel(Some(snapshot.clone()));
    fixture.reactor.startup.committed_snapshots = Some(snapshots);
    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    updates.send(Some(snapshot)).unwrap();
    let reads = Arc::new(WatchReads::default());
    fixture.reactor.startup.observer.0 = Some(reads.clone());
    let shutdown = fixture.reactor.startup.shutdown.clone();
    let mut fatal_events = fixture.fatal_events;
    let reactor = fixture.reactor;
    let task = tokio::spawn(async move {
        if spend_budget {
            while zakura_rt::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
        }
        reactor.run().await;
    });
    for _ in 0..1_000 {
        if reads.0.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        reads.0.load(Ordering::SeqCst) > 0,
        "the reactor reads the published snapshot"
    );
    assert!(
        matches!(
            fatal_events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ),
        "the completed operation must be retired before snapshot-triggered maintenance"
    );
    assert!(!task.is_finished());
    shutdown.cancel();
    task.await.unwrap();
}

/// An unrelated completion handled first cannot fire the fatal for a VCT
/// apply that finished at its hard deadline.
///
/// The apply publishes its snapshot before it completes, and the unrelated
/// locator read sits ahead of it in the ready queue. Handling the read observes
/// that snapshot while the apply still looks like it's running.
#[tokio::test(start_paused = true)]
async fn an_earlier_completion_cannot_fire_the_fatal_for_a_finished_vct_apply() {
    let port = PendingVctLocalPort::with_apply_delay(VCT_LOCAL_OPERATION_FATAL_AFTER);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Applying);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);
    let mut snapshot = fixture.reactor.committed_snapshot.clone().unwrap();
    let (updates, snapshots) = watch::channel(Some(snapshot.clone()));
    fixture.reactor.startup.committed_snapshots = Some(snapshots);
    // A new future is queued as ready when it's pushed, so the read comes
    // before the apply's wake-up at the deadline.
    let other = ZakuraPeerId::new(vec![0x72; 32]).expect("the peer ID has the required length");
    assert!(matches!(
        fixture
            .reactor
            .dispatch_action(HeaderPortOperation::QueryHeaderLocator {
                peer: other,
                session_id: 8,
                target_tip_hash: fixture.context.target.hash,
                scope: fixture.owner.header_authority(),
            }),
        StorageDispatch::Started(_)
    ));
    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    snapshot.state_version = snapshot.state_version.checked_next().unwrap();
    updates.send(Some(snapshot)).unwrap();

    let shutdown = fixture.reactor.startup.shutdown.clone();
    let mut fatal_events = fixture.fatal_events;
    let task = tokio::spawn(fixture.reactor.run());
    tokio::task::yield_now().await;
    let fatal = fatal_events.try_recv();
    assert!(
        matches!(fatal, Err(mpsc::error::TryRecvError::Empty)),
        "a finished apply must not fire the fatal: {fatal:?}"
    );
    assert!(!task.is_finished());
    shutdown.cancel();
    task.await.unwrap();
}

/// A turn's settle polls the VCT local operation directly, so a finished
/// apply whose wake the shared ready queue hasn't shown can't fire the fatal
/// in the due maintenance after it.
#[tokio::test(start_paused = true)]
async fn an_unannounced_finished_apply_cannot_fire_the_fatal() {
    let port =
        PendingVctLocalPort::with_silent_apply(Instant::now() + VCT_LOCAL_OPERATION_FATAL_AFTER);
    let mut fixture = VctLocalFixture::new(port, HeaderTargetPhase::Applying);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;

    fixture.reactor.settle_ready_inputs(&mut None, &mut None);
    fixture
        .reactor
        .run_due_maintenance(&mut None, Instant::now());

    let fatal = fixture.fatal_events.try_recv();
    assert!(
        matches!(fatal, Err(mpsc::error::TryRecvError::Empty)),
        "a finished apply must not fire the fatal: {fatal:?}"
    );
    assert!(fixture.reactor.state.vct_local_operation.is_none());
    assert!(fixture.reactor.pending_port_operations.is_empty());
}

/// A turn reads a ready repair status before its due maintenance enforces
/// the supplier's deadline, so a repair that ended charges its supplier
/// nothing.
#[tokio::test(start_paused = true)]
async fn due_maintenance_reads_a_ready_repair_status_first() {
    let mut fixture = ReadyVctRepairFixture::new();
    fixture
        .reactor
        .startup
        .config
        .max_unproductive_header_requests = 1;
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    assert!(fixture.reactor.state.request_deadlines.contains_key(peer));
    let session = fixture.reactor.sessions[peer].session.clone();
    let (repairs_tx, repairs_rx) = watch::channel(fixture.reactor.vct_repair_status);
    let mut repairs = Some(repairs_rx);
    repairs_tx
        .send(zakura_header_chain::VctRootRepairStatus {
            state: zakura_header_chain::VctRootRepairState::Idle,
            generation: 99,
        })
        .expect("the test holds the receiver");
    time::advance(fixture.reactor.startup.request_timeout).await;

    fixture
        .reactor
        .run_due_maintenance(&mut repairs, Instant::now());

    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
    assert!(
        !session.cancel_token().is_cancelled(),
        "the supplier of an ended repair is not charged"
    );
}

/// Wakes the reactor's capacity-release arm at the end of every turn, so
/// that arm is ready whenever the reactor polls its `select!`.
#[derive(Debug)]
struct ReleaseEveryTurn(watch::Sender<u64>);

impl observe::HeaderSyncObserver for ReleaseEveryTurn {
    /// Bumps the release watch as each turn's closing pass starts.
    fn observe(&self, event: ReactorEvent) {
        if matches!(
            event,
            ReactorEvent::CauseSet {
                cause: ReactorCause::Pass
            }
        ) {
            self.0
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
    }
}

/// An input that wins the biased `select!` on every turn can't starve a due
/// fatal deadline, since each turn runs due maintenance before its `select!`.
#[tokio::test(start_paused = true)]
async fn inputs_ready_every_turn_cannot_starve_the_fatal_deadline() {
    let mut fixture = VctLocalFixture::new(
        PendingVctLocalPort::pending(true),
        HeaderTargetPhase::Applying,
    );
    fixture.dispatch();
    let releases = fixture
        .reactor
        .peer_work_queue
        .capacity_release_sender_for_test();
    let first_release = releases.clone();
    fixture.reactor.startup.observer =
        observe::ObserverSlot(Some(Arc::new(ReleaseEveryTurn(releases))));
    let shutdown = fixture.reactor.startup.shutdown.clone();
    let mut fatal_events = fixture.fatal_events;
    let reactor = tokio::spawn(fixture.reactor.run());
    tokio::task::yield_now().await;
    // One release starts the cycle: from then on each turn's closing pass
    // makes the next `select!` take the release arm.
    first_release.send_modify(|revision| *revision = revision.wrapping_add(1));

    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    let mut fatal = None;
    for _ in 0..64 {
        tokio::task::yield_now().await;
        if let Ok(event) = fatal_events.try_recv() {
            fatal = Some(event);
            break;
        }
    }

    assert!(
        fatal.is_some(),
        "the due fatal deadline runs despite a ready input"
    );
    shutdown.cancel();
    reactor.await.unwrap();
}

/// A VCT prepare's handler can start an apply that finishes on its first
/// poll. That apply can't take the drain turn of an older ready completion,
/// which would leave the older one for a due deadline to charge.
#[tokio::test(start_paused = true)]
async fn a_vct_successor_cannot_take_an_older_completions_drain_turn() {
    let port = PendingVctLocalPort::with_silent_apply(Instant::now());
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Preparing);
    *port.prepared.lock().unwrap() = Some(prepared_vct_target(
        &fixture.reactor,
        &fixture.snapshot,
        &fixture.peer,
        fixture.source,
        fixture.owner,
        &fixture.context,
    ));
    fixture.dispatch();
    let other = ZakuraPeerId::new(vec![0x72; 32]).expect("the peer ID has the required length");
    assert!(matches!(
        fixture
            .reactor
            .dispatch_action(HeaderPortOperation::QueryHeaderLocator {
                peer: other,
                session_id: 8,
                target_tip_hash: fixture.context.target.hash,
                scope: fixture.owner.header_authority(),
            }),
        StorageDispatch::Started(_)
    ));

    fixture.reactor.settle_ready_inputs(&mut None, &mut None);

    assert_eq!(
        port.apply_calls.load(Ordering::SeqCst),
        1,
        "the prepare's handler started the apply"
    );
    assert!(
        fixture.reactor.pending_port_operations.is_empty(),
        "the prepare, its apply and the older locator read are all handled"
    );
}

/// Finishes the flagged apply while the reactor takes a wire event at the
/// start of a turn.
#[derive(Debug)]
struct FinishDuringEvents(Arc<std::sync::atomic::AtomicBool>);

impl observe::HeaderSyncObserver for FinishDuringEvents {
    /// Raises the flag when a turn takes a wire event.
    fn observe(&self, event: ReactorEvent) {
        if matches!(
            event,
            ReactorEvent::EventTaken {
                queue: observe::EventQueue::Wire,
                point: observe::TakePoint::TurnStart,
                ..
            }
        ) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
}

/// A VCT apply that finishes while the turn handles its events, after the
/// turn's first settle, still wins over its due fatal deadline.
#[tokio::test(start_paused = true)]
async fn an_apply_that_finishes_during_the_turns_events_cannot_fire_the_fatal() {
    let flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let port = PendingVctLocalPort::with_flagged_apply(flag.clone());
    let mut fixture = VctLocalFixture::new(port, HeaderTargetPhase::Applying);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    fixture.reactor.startup.observer =
        observe::ObserverSlot(Some(Arc::new(FinishDuringEvents(flag))));
    time::advance(VCT_LOCAL_OPERATION_FATAL_AFTER).await;
    let other = ZakuraPeerId::new(vec![0x72; 32]).expect("the peer ID has the required length");
    fixture
        ._handle
        .send(Event::PeerDisconnected {
            peer: other,
            session_id: 1,
            reason: "test",
        })
        .await
        .expect("the reactor holds the event queue");

    let shutdown = fixture.reactor.startup.shutdown.clone();
    let mut fatal_events = fixture.fatal_events;
    let task = tokio::spawn(fixture.reactor.run());
    tokio::task::yield_now().await;
    let fatal = fatal_events.try_recv();
    assert!(
        matches!(fatal, Err(mpsc::error::TryRecvError::Empty)),
        "a finished apply must not fire the fatal: {fatal:?}"
    );
    assert!(!task.is_finished());
    shutdown.cancel();
    task.await.unwrap();
}

#[test]
fn normal_header_operations_have_no_vct_fatal_deadline() {
    let port = PendingVctLocalPort::pending(true);
    let (mut reactor, snapshot) = direct_vct_reactor(port);
    let peer = peer();
    let (source, owner, context) = seed_vct_active_request(
        &mut reactor,
        &snapshot,
        peer.clone(),
        7,
        HeaderTargetPhase::Preparing,
    );
    let active = reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has one preparing target");
    active.purpose = HeaderTargetPurpose::Normal;
    let action = HeaderPortOperation::PrepareHeaderTarget {
        purpose: HeaderTargetPurpose::Normal,
        peer,
        source,
        owner,
        common_ancestor: snapshot.frontiers.finalized,
        target: context.target,
        completion: zakura_header_chain::TargetCompletion::TargetComplete {
            common_ancestor: snapshot.frontiers.finalized,
        },
        entries: active.entries.clone(),
    };

    assert!(matches!(
        reactor.dispatch_action(action),
        StorageDispatch::Started(_)
    ));
    assert!(reactor.state.vct_local_operation.is_none());
}

#[test]
fn request_timeout_retires_owned_work_and_wakes_maintenance() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, mut actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the timeout fixture builds");
    let peer = peer();
    seed_applying_request(&mut reactor, &snapshot, peer.clone(), 7);
    let deadline = Instant::now();
    reactor
        .state
        .request_deadlines
        .insert(peer.clone(), deadline);

    assert!(reactor.next_maintenance_deadline() <= deadline);
    reactor.retire_timed_out_requests(deadline);

    assert!(reactor.peer_work_queue.active(&peer).is_none());
    assert!(!reactor.state.request_deadlines.contains_key(&peer));
    assert!(actions.try_recv().is_err());
}

#[test]
fn vct_request_timeout_keeps_required_work_and_charges_a_disconnected_supplier() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the timeout fixture builds");
    let peer = peer();
    let (source, owner, _) = seed_applying_request(&mut reactor, &snapshot, peer.clone(), 7);
    let owner = zakura_header_chain::BodyWorkAuthority::for_snapshot(&snapshot)
        .bind(owner.session_id(), owner.request_id());
    reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has one applying request")
        .owner = owner.into();
    let repair_status = &reactor
        .peer_work_queue
        .active(&peer)
        .expect("the fixture has one applying request")
        .target
        .status;
    let target = zakura_header_chain::Frontier::new(
        repair_status.selected_tip_height,
        repair_status.selected_tip_hash,
    );
    let advertised = repair_status.clone();
    let mut task = RepairRequirement::new(owner, target.height, 11);
    let deadline = Instant::now();
    let context = zakura_header_chain::VctRepairContext::unconstrained(
        target,
        zakura_header_chain::HeaderLocator::for_continuation(anchor),
        None,
    );
    task.state = RepairPolicyState::Assigned {
        context: context.clone(),
        advertised,
    };
    reactor.state.vct_repair.insert(task);
    reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has one applying request")
        .purpose = HeaderTargetPurpose::SelectedAuxiliaryRepair {
        selected_target: target,
        repair_generation: 11,
    };
    reactor
        .peer_work_queue
        .bind_repair_episode_for_test(owner.into(), context.episode);
    reactor
        .peer_work_queue
        .active_mut(&peer)
        .expect("the fixture has one repair request")
        .phase = HeaderTargetPhase::Receiving;
    reactor.state.request_deadlines.insert(peer, deadline);

    assert!(reactor.next_maintenance_deadline() <= deadline);
    reactor.retire_timed_out_requests(deadline);

    let task = reactor
        .state
        .vct_repair
        .current()
        .expect("a timeout cannot discard a current repair requirement");
    assert!(matches!(
        &task.state,
        RepairPolicyState::Ready { context: retained } if retained == &context
    ));
    assert_eq!(task.attempts, 1);
    assert!(
        task.tried_sources.contains(&source),
        "a departed supplier's timeout holds for one cooldown"
    );
    assert!(task.next_deadline().is_none());
}

#[test]
fn vct_local_phase_deadlines_preserve_operation_ownership() {
    for phase in [HeaderTargetPhase::Preparing, HeaderTargetPhase::Applying] {
        let mut startup = startup(CancellationToken::new());
        let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
        let snapshot = committed_snapshot(anchor);
        let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
        startup.committed_snapshots = Some(snapshots_rx);
        let (_handle, _actions, mut reactor) =
            build_header_sync_reactor(startup).expect("the local timeout fixture builds");
        let peer = peer();
        let (source, _owner, context) =
            seed_vct_active_request(&mut reactor, &snapshot, peer.clone(), 7, phase);
        let prior = zakura_header_chain::SourceId::from_digest([0x22; 32]);
        let task = reactor
            .state
            .vct_repair
            .current_mut()
            .expect("the fixture has one repair task");
        task.tried_sources.insert(prior);
        task.attempts = 1;
        let deadline = Instant::now();
        reactor
            .state
            .request_deadlines
            .insert(peer.clone(), deadline);

        reactor.retire_timed_out_requests(deadline);

        let task = reactor
            .state
            .vct_repair
            .current()
            .expect("a local operation deadline keeps the current repair");
        assert!(matches!(
            &task.state,
            RepairPolicyState::Assigned { context: assigned, .. } if assigned == &context
        ));
        assert_eq!(task.tried_sources, [prior].into_iter().collect());
        assert!(!task.tried_sources.contains(&source));
        assert_eq!(task.attempts, 1);
        assert_eq!(
            reactor
                .peer_work_queue
                .active(&peer)
                .map(|active| active.phase),
            Some(phase)
        );
        assert!(reactor.state.request_deadlines[&peer] > deadline);
        assert_eq!(
            reactor
                .state
                .vct_repair_stall
                .expect("the local operation starts the generation stall clock")
                .outcome,
            VctRepairStallOutcome::LocalOperationPending
        );
    }
}

#[tokio::test]
async fn pending_vct_prepare_remains_single_until_its_failure_completes() {
    let port = PendingVctLocalPort::pending(false);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Preparing);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    assert_eq!(port.prepare_calls.load(Ordering::SeqCst), 1);
    fixture.assert_single_operation_through_timeouts();
    fixture.release_and_complete().await;

    assert!(fixture.reactor.pending_port_operations.is_empty());
    assert!(fixture
        .reactor
        .peer_work_queue
        .active(&fixture.peer)
        .is_none());
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the attributed local failure keeps the repair");
    assert!(matches!(
        &task.state,
        RepairPolicyState::LocalBackoff {
            context: retained,
            ..
        } if retained == &fixture.context
    ));
    assert_eq!(task.attempts, 1);
}

#[tokio::test]
async fn pending_vct_apply_remains_single_until_success() {
    let port = PendingVctLocalPort::pending(true);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Applying);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);
    fixture.assert_single_operation_through_timeouts();
    fixture.release_and_complete().await;

    assert!(fixture.reactor.pending_port_operations.is_empty());
    assert!(fixture
        .reactor
        .peer_work_queue
        .active(&fixture.peer)
        .is_none());
    assert!(!fixture
        .reactor
        .state
        .request_deadlines
        .contains_key(&fixture.peer));
    assert_eq!(
        fixture
            .reactor
            .state
            .vct_repair
            .current()
            .map(|task| &task.state),
        Some(&RepairPolicyState::Completed)
    );
}

#[tokio::test]
async fn obsolete_vct_generation_retires_ownership_and_ignores_late_apply() {
    let port = PendingVctLocalPort::pending(true);
    let mut fixture = VctLocalFixture::new(port.clone(), HeaderTargetPhase::Applying);
    fixture.dispatch();
    poll_pending_operation(&mut fixture.reactor);
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);

    let mut changed = fixture.snapshot.clone();
    changed.header_generation = changed
        .header_generation
        .checked_next()
        .expect("the fixture generation advances");
    fixture.reactor.observe_latest_committed_snapshot(changed);
    assert!(fixture
        .reactor
        .peer_work_queue
        .active(&fixture.peer)
        .is_none());
    assert!(fixture.reactor.state.vct_repair.current().is_none());
    assert_eq!(fixture.reactor.pending_port_operations.len(), 1);

    port.apply_release.notify_one();
    let completion = fixture
        .reactor
        .pending_port_operations
        .next()
        .await
        .expect("the obsolete application eventually completes");
    fixture.reactor.handle_port_completion(completion);

    assert!(fixture.reactor.pending_port_operations.is_empty());
    assert!(fixture
        .reactor
        .peer_work_queue
        .active(&fixture.peer)
        .is_none());
    assert!(fixture.reactor.state.vct_repair.current().is_none());
    assert_eq!(port.apply_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn vct_admission_failures_preserve_retry_policy_state() {
    for supplier_attributed in [false, true] {
        let mut startup = startup(CancellationToken::new());
        let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
        let snapshot = committed_snapshot(anchor);
        let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
        startup.committed_snapshots = Some(snapshots_rx);
        let (_handle, _actions, mut reactor) =
            build_header_sync_reactor(startup).expect("the admission failure fixture builds");
        let peer = peer();
        let (source, owner, context) = seed_vct_active_request(
            &mut reactor,
            &snapshot,
            peer.clone(),
            7,
            HeaderTargetPhase::Applying,
        );
        let prior = zakura_header_chain::SourceId::from_digest([0x22; 32]);
        let task = reactor
            .state
            .vct_repair
            .current_mut()
            .expect("the fixture has one repair task");
        task.tried_sources.insert(prior);
        task.attempts = 1;
        let error = if supplier_attributed {
            invalid_header_failure(source, owner)
        } else {
            local_failure(owner)
        };

        reactor.handle_header_target_admission_ready(
            peer,
            source,
            owner,
            HeaderTargetAdmissionResult::Failed(error),
        );

        let task = reactor
            .state
            .vct_repair
            .current()
            .expect("an admission failure cannot recreate the repair task");
        assert_eq!(task.attempts, 2);
        if supplier_attributed {
            // Departed suppliers' charges hold for one cooldown.
            assert!(task.tried_sources.contains(&prior));
            assert!(task.tried_sources.contains(&source));
            assert!(matches!(
                &task.state,
                RepairPolicyState::Ready { context: retained } if retained == &context
            ));
            assert_eq!(
                reactor
                    .state
                    .vct_repair_stall
                    .expect("the supplier failure keeps generation evidence")
                    .outcome,
                VctRepairStallOutcome::NoEligibleSupplier
            );
        } else {
            assert!(task.tried_sources.contains(&prior));
            assert!(!task.tried_sources.contains(&source));
            assert!(matches!(
                &task.state,
                RepairPolicyState::LocalBackoff {
                    context: retained,
                    ..
                } if retained == &context
            ));
            assert_eq!(
                reactor
                    .state
                    .vct_repair_stall
                    .expect("the local failure keeps generation evidence")
                    .outcome,
                VctRepairStallOutcome::LocalFailure
            );
        }
    }
}

#[test]
fn vct_resource_refusal_waits_for_a_newer_committed_state() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the resource refusal fixture builds");
    let peer = peer();
    let (source, owner, context) = seed_vct_active_request(
        &mut reactor,
        &snapshot,
        peer.clone(),
        7,
        HeaderTargetPhase::Applying,
    );
    reactor.handle_header_target_admission_ready(
        peer.clone(),
        source,
        owner,
        HeaderTargetAdmissionResult::ResourceStalled(zakura_header_chain::CommittedStallReceipt {
            state_version: snapshot.state_version,
            alarm_changed: true,
            attempted_branch: Some(owner.header_authority().branch),
        }),
    );

    let task = reactor
        .state
        .vct_repair
        .current()
        .expect("the committed refusal keeps the repair requirement");
    assert_eq!(
        task.state,
        RepairPolicyState::StateBlocked {
            context,
            state_version: snapshot.state_version,
        }
    );
    assert_eq!(task.attempts, 1);
    assert!(task.tried_sources.is_empty());
    assert!(task.next_deadline().is_none());
    assert!(reactor.peer_work_queue.active(&peer).is_none());

    reactor.try_assign_vct_repair();
    assert!(reactor.peer_work_queue.active(&peer).is_none());
}

#[test]
fn vct_auxiliary_capacity_refusal_waits_without_timed_replay() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, mut actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the capacity refusal fixture builds");
    let peer = peer();
    let (source, owner, context) = seed_vct_active_request(
        &mut reactor,
        &snapshot,
        peer.clone(),
        7,
        HeaderTargetPhase::Applying,
    );
    let repair_height = context.target.height;

    reactor.handle_header_target_admission_ready(
        peer.clone(),
        source,
        owner,
        HeaderTargetAdmissionResult::Failed(std::sync::Arc::new(
            zakura_header_chain::HeaderChainError::auxiliary_capacity(None),
        )),
    );

    let task = reactor
        .state
        .vct_repair
        .current()
        .expect("the capacity refusal keeps the repair requirement");
    assert_eq!(
        task.state,
        RepairPolicyState::StateBlocked {
            context,
            state_version: snapshot.state_version,
        }
    );
    assert_eq!(task.attempts, 1);
    assert!(task.tried_sources.is_empty());
    assert!(task.next_deadline().is_none());
    assert!(reactor.peer_work_queue.active(&peer).is_none());

    reactor.vct_repair_status = zakura_header_chain::VctRootRepairStatus {
        state: zakura_header_chain::VctRootRepairState::Unavailable {
            height: repair_height,
        },
        generation: 11,
    };
    let mut advanced = snapshot;
    advanced.state_version = advanced
        .state_version
        .checked_next()
        .expect("the committed state version advances");
    advanced.frontiers.header_best = zakura_header_chain::Frontier::new(
        repair_height,
        owner.header_authority().branch.target_tip_hash,
    );
    reactor.observe_latest_committed_snapshot(advanced);
    let actions: Vec<_> = std::iter::from_fn(|| actions.try_recv().ok()).collect();
    assert!(
        actions.iter().any(|action| matches!(
            action,
            HeaderPortOperation::QueryVctRepairContext {
                owner: query_owner,
                ..
            } if *query_owner == owner.body_owner().expect("the repair owner is a body owner")
        )),
        "new committed state must query the blocked repair context: {actions:?}; task: {:?}",
        reactor.state.vct_repair.current()
    );
}

#[tokio::test]
async fn a_failed_repair_send_still_tries_the_remaining_candidates() {
    let mut capture =
        TraceCapture::for_test("a_failed_repair_send_still_tries_the_remaining_candidates")
            .expect("trace capture starts");
    let mut fixture = ReadyVctRepairFixture::with_trace(Some(crate::zakura::ZakuraTrace::new(
        capture.tracer(),
        "vct-repair-test",
    )));
    let (peers, outbounds) = fixture.connect(&[1, 2, 3, 4], 7);
    fixture.advertise(&peers, 7);
    // Every candidate's outbound stream refuses the request, so the round can only end in a
    // local backoff. A peer that stops reading its stream must not end the round before the
    // remaining candidates get their turn.
    drop(outbounds);
    fixture.schedule();

    fixture.reactor.try_assign_vct_repair();

    assert!(matches!(
        fixture
            .reactor
            .state
            .vct_repair
            .current()
            .expect("the repair remains")
            .state,
        RepairPolicyState::LocalBackoff { .. }
    ));
    capture.flush().await;
    let reader = capture.reader().expect("the trace reloads");
    let attempted = reader
        .table(QUEUE_SEND_TABLE.table())
        .rows()
        .iter()
        .filter(|row| {
            row.get(qs_trace::EVENT).and_then(serde_json::Value::as_str)
                == Some(qs_trace::QUEUE_SEND_FAILED)
                && row
                    .get(qs_trace::MESSAGE)
                    .and_then(serde_json::Value::as_str)
                    == Some("SubscribeHeaders")
        })
        .count();
    assert_eq!(
        attempted,
        peers.len(),
        "one refused send must not consume the whole scheduling round"
    );
    let _ = capture.finish().await.expect("trace capture finishes");
}

#[test]
fn vct_send_failures_have_explicit_attribution() {
    assert_eq!(
        vct_send_retry_attribution(&OrderedSendError::Full),
        VctRepairRetryAttribution::Local
    );
    assert_eq!(
        vct_send_retry_attribution(&OrderedSendError::Closed),
        VctRepairRetryAttribution::Local
    );
    assert_eq!(
        vct_send_retry_attribution(&OrderedSendError::Encode("fixture failure".into())),
        VctRepairRetryAttribution::Local
    );
}

#[test]
fn stale_vct_episode_discards_the_claim_and_reads_current_state() {
    let (mut reactor, mut snapshot) = direct_vct_reactor(PendingVctLocalPort::pending(true));
    let peer = peer();
    let (source, owner, context) = seed_vct_active_request(
        &mut reactor,
        &snapshot,
        peer,
        7,
        HeaderTargetPhase::Applying,
    );
    let owner = owner
        .body_owner()
        .expect("the seeded auxiliary repair has body authority");
    snapshot.frontiers.header_best = context.target;
    snapshot.header_best_score = zakura_header_chain::ChainScore::new(
        zakura_header_chain::SuffixWork::new(zakura_chain::work::difficulty::U256::from(1_u8)),
        context.target.hash,
    );
    reactor.committed_snapshot = Some(snapshot);
    reactor.vct_repair_status = zakura_header_chain::VctRootRepairStatus {
        state: zakura_header_chain::VctRootRepairState::Unavailable {
            height: context.target.height,
        },
        generation: 11,
    };

    reactor.retry_vct_repair(owner, VctRepairRetry::stale(source));

    let replacement = reactor
        .state
        .vct_repair
        .current()
        .expect("the unchanged durable need schedules a fresh context read");
    assert_eq!(replacement.repair_generation, 11);
    assert_eq!(replacement.height, context.target.height);
    assert!(matches!(
        replacement.state,
        RepairPolicyState::QueryingContext { .. }
    ));
}

#[test]
fn resource_stall_has_an_exact_terminal_label() {
    assert_eq!(
        HeaderRequestTerminal::ResourceStalled.label(),
        "resource_stalled"
    );
}

#[test]
fn generation_stall_escalation_owns_a_maintenance_deadline() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let mut snapshot = committed_snapshot(anchor);
    let repair_target =
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x41; 32]));
    snapshot.frontiers.header_best =
        zakura_header_chain::Frontier::new(block::Height(2), block::Hash([0x42; 32]));
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the escalation fixture builds");
    let owner = zakura_header_chain::BodyWorkAuthority::for_snapshot(&snapshot).bind(
        INTERNAL_VCT_REPAIR_SESSION_ID,
        std::num::NonZeroU64::new(1).expect("one is nonzero"),
    );
    let context = zakura_header_chain::VctRepairContext::unconstrained(
        repair_target,
        zakura_header_chain::HeaderLocator::for_continuation(anchor),
        None,
    );
    let mut task = RepairRequirement::new(owner, repair_target.height, 11);
    task.state = RepairPolicyState::LocalBackoff {
        context,
        retry_at: Instant::now() + std::time::Duration::from_secs(120),
    };
    reactor.state.vct_repair.insert(task.clone());
    let now = Instant::now();

    reactor.note_vct_repair_stall(
        task.repair_generation,
        anchor,
        VctSupplierRejections::default(),
        VctRepairStallOutcome::LocalFailure,
        now,
    );

    let stall = reactor
        .state
        .vct_repair_stall
        .expect("the failed generation owns escalation state");
    assert_eq!(stall.last_trace, Some(now));
    assert_eq!(
        reactor.next_maintenance_deadline(),
        now + VCT_REPAIR_STALL_TRACE_INTERVAL
    );
    let report_at = now + VCT_REPAIR_STALL_REPORT_AFTER;
    reactor.refresh_vct_repair_stall(report_at);
    let stall = reactor
        .state
        .vct_repair_stall
        .expect("reporting keeps sampled generation state");
    assert!(stall.reported);
    assert_eq!(stall.outcome, VctRepairStallOutcome::LocalFailure);
}

#[test]
fn initial_vct_wire_assignment_arms_the_request_deadline() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    let before = Instant::now();
    fixture.advertise(&peers, 7);

    assert!(matches!(
        fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .map(|active| &active.purpose),
        Some(HeaderTargetPurpose::SelectedAuxiliaryRepair { .. })
    ));
    let deadline = fixture
        .reactor
        .state
        .request_deadlines
        .get(peer)
        .copied()
        .expect("the exact repair wire request owns a deadline");
    assert!(deadline >= before + fixture.reactor.startup.request_timeout);
}

/// A carried replacement budget caps a VCT repair request's timeout, like an
/// ordinary request's, and is used up.
#[test]
fn a_repair_request_uses_a_carried_budget() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    let carried = std::time::Duration::from_secs(1);
    fixture
        .reactor
        .state
        .carry_replaced_request_budget(peer, carried);
    fixture.schedule();
    let before = Instant::now();
    fixture.advertise(&peers, 7);
    let after = Instant::now();

    assert!(matches!(
        fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .map(|active| &active.purpose),
        Some(HeaderTargetPurpose::SelectedAuxiliaryRepair { .. })
    ));
    let deadline = fixture.reactor.state.request_deadlines[peer];
    assert!(deadline >= before + carried && deadline <= after + carried);
    assert!(fixture.reactor.state.request_deadline_is_carried(peer));
    assert_eq!(
        fixture.reactor.state.peers[peer].replaced_request_budget,
        None
    );
}

/// A sole repair supplier that never answers can't replace its session just
/// before each timeout forever. Each cycle, a fresh session gets the repair
/// with a full timeout, and the session replacing it just before that timeout
/// gets the carried second. That timeout costs a strike and requeues the
/// repair without excluding the supplier, so the strike limit drops the peer.
#[tokio::test(start_paused = true)]
async fn a_sole_repair_supplier_cannot_replace_its_way_past_the_timeout() {
    let mut fixture = ReadyVctRepairFixture::new();
    let timeout = fixture.reactor.startup.request_timeout;
    let limit = fixture
        .reactor
        .startup
        .config
        .max_unproductive_header_requests;
    let left = std::time::Duration::from_secs(1);
    let (peers, mut outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    let mut session_id = 7;
    for strike in 1..=limit {
        for full in [true, false] {
            if !full {
                time::advance(timeout - left).await;
            }
            session_id += 1;
            let (replacement, outbound) = fixture.connect(&[0x71], session_id);
            outbounds.extend(outbound);
            fixture.advertise(&replacement, session_id);
            assert_eq!(
                fixture
                    .reactor
                    .peer_work_queue
                    .active(peer)
                    .map(|active| active.owner.session_id()),
                Some(session_id),
                "session {session_id} holds the repair before strike {strike}"
            );
        }
        time::advance(left).await;
        fixture.reactor.retire_timed_out_requests(Instant::now());

        if strike < limit {
            assert_eq!(
                fixture.reactor.state.peers[peer].unproductive_requests,
                strike
            );
            let task = fixture
                .reactor
                .state
                .vct_repair
                .current()
                .expect("the timeout keeps the repair scheduled");
            assert!(
                task.tried_sources.is_empty(),
                "a carried timeout doesn't exclude the supplier"
            );
        } else {
            assert!(
                !fixture.reactor.sessions.contains_key(peer),
                "the strike limit drops the supplier"
            );
            assert!(fixture
                .reactor
                .state
                .unproductive_peer_cooldowns
                .contains_key(peer));
        }
    }
}

/// A repair that times out under a full timeout still excludes its supplier
/// for the episode, as before carried budgets.
#[tokio::test(start_paused = true)]
async fn a_full_repair_timeout_still_excludes_the_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    assert!(!fixture.reactor.state.request_deadline_is_carried(peer));

    time::advance(fixture.reactor.startup.request_timeout).await;
    fixture.reactor.retire_timed_out_requests(Instant::now());

    assert!(
        !fixture.reactor.sessions.contains_key(peer),
        "one full timeout is a stall, which drops the supplier"
    );
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the timeout keeps the repair scheduled");
    assert!(task.tried_sources.contains(&source_id_from_peer(peer)));
}

#[tokio::test(start_paused = true)]
async fn unselected_supplier_waits_for_status_without_a_retry_deadline() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    let first = fixture
        .reactor
        .peer_work_queue
        .active(peer)
        .expect("the sole supplier receives the repair request")
        .clone();

    fixture.reactor.deliver_outcome(
        peer.clone(),
        first.owner.session_id(),
        HeadersOutcome {
            subscription_id: first.request_id.get(),
            initial_target_tip_hash: fixture.target.hash,
            outcome: HeadersOutcomeCode::TargetNotSelected,
        },
    );
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());

    assert_eq!(
        fixture
            .reactor
            .state
            .vct_repair
            .current()
            .unwrap()
            .next_deadline(),
        None
    );
    time::advance(std::time::Duration::from_secs(300)).await;
    fixture.reactor.refresh_statuses();
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());

    fixture.advertise(&peers, 7);
    assert!(
        fixture.reactor.peer_work_queue.active(peer).is_none(),
        "the status the supplier refused under cannot release it"
    );

    fixture.change_status();
    fixture.advertise(&peers, 7);
    let retry = fixture
        .reactor
        .peer_work_queue
        .active(peer)
        .expect("a changed status makes the sole supplier eligible again");
    assert_eq!(retry.owner.session_id(), first.owner.session_id());
    assert_ne!(retry.request_id, first.request_id);
    assert!(matches!(
        retry.purpose,
        HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn unselected_supplier_retries_on_a_changed_status_until_its_refusal_cap() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);

    for _ in 1..MAX_TARGET_REFUSALS_PER_SUPPLIER {
        let first = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .unwrap()
            .clone();
        fixture.reply_not_selected(peer);
        fixture.reactor.refresh_statuses();
        assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
        fixture.advertise(&peers, 7);
        assert!(fixture.reactor.peer_work_queue.active(peer).is_none());

        fixture.change_status();
        fixture.advertise(&peers, 7);
        let retry = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("each later status permits another attempt without advancing time");
        assert_eq!(retry.owner.session_id(), first.owner.session_id());
        assert_ne!(retry.request_id, first.request_id);
    }

    fixture.reply_not_selected(peer);
    fixture.change_status();
    fixture.advertise(&peers, 7);
    assert!(
        fixture.reactor.peer_work_queue.active(peer).is_none(),
        "a supplier at its refusal cap draws no more requests in this episode"
    );
    let task = fixture.reactor.state.vct_repair.current().unwrap();
    assert!(task.tried_sources.contains(&source_id_from_peer(peer)));
}

#[test]
fn status_releases_only_the_sending_unselected_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71, 0x72], 7);
    fixture.schedule();
    fixture.advertise(&peers, 7);
    fixture.reply_not_selected(&peers[0]);
    fixture.reply_not_selected(&peers[1]);
    assert!(peers
        .iter()
        .all(|peer| fixture.reactor.peer_work_queue.active(peer).is_none()));

    fixture.change_status();
    fixture.advertise(&peers[1..], 8);
    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_none());
    assert!(fixture.reactor.peer_work_queue.active(&peers[1]).is_some());
    fixture.reply_not_selected(&peers[1]);
    assert!(peers
        .iter()
        .all(|peer| fixture.reactor.peer_work_queue.active(peer).is_none()));

    fixture.advertise(&peers[..1], 7);
    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_some());
    assert!(fixture.reactor.peer_work_queue.active(&peers[1]).is_none());
}

/// A supplier keeps its failure history across a disconnect for one readmission
/// cooldown, so reopening its header stream cannot clear a refusal or failure.
/// A reconnect after the cooldown starts clean.
#[tokio::test(start_paused = true)]
async fn vct_supplier_history_holds_across_a_reconnect_until_the_cooldown_ends() {
    for outcome in [
        HeadersOutcomeCode::TargetNotSelected,
        HeadersOutcomeCode::TargetNotRetained,
    ] {
        let mut fixture = ReadyVctRepairFixture::new();
        let cooldown = fixture.reactor.startup.config.unproductive_peer_cooldown;
        let (peers, _old_outbounds) = fixture.connect(&[0x71], 7);
        let peer = &peers[0];
        fixture.schedule();
        fixture.advertise(&peers, 7);
        let first = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .unwrap()
            .clone();
        fixture.reactor.deliver_outcome(
            peer.clone(),
            7,
            HeadersOutcome {
                subscription_id: first.request_id.get(),
                initial_target_tip_hash: fixture.target.hash,
                outcome,
            },
        );

        time::advance(std::time::Duration::from_millis(1)).await;
        fixture
            .reactor
            .handle_peer_disconnected(peer, 7, "test disconnect");
        let (reconnected, _new_outbounds) = fixture.connect(&[0x71], 8);
        assert_eq!(reconnected, peers);
        fixture.advertise(&reconnected, 8);
        assert!(
            fixture.reactor.peer_work_queue.active(peer).is_none(),
            "{outcome:?}: a reconnect inside the cooldown resumes the supplier's history"
        );

        fixture
            .reactor
            .handle_peer_disconnected(peer, 8, "test disconnect");
        time::advance(cooldown).await;
        let (reconnected, _later_outbounds) = fixture.connect(&[0x71], 9);
        fixture.advertise(&reconnected, 9);
        let retry = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("a reconnect after the cooldown starts clean");
        assert_eq!(retry.owner.session_id(), 9);
        assert!(matches!(
            retry.purpose,
            HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn stale_events_preserve_reconnected_supplier_status_wait() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _old_outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture
        .reactor
        .handle_peer_disconnected(peer, 7, "test disconnect");
    let (reconnected, _new_outbounds) = fixture.connect(&[0x71], 8);
    fixture.schedule();
    fixture.advertise(&reconnected, 8);
    let active = fixture
        .reactor
        .peer_work_queue
        .active(peer)
        .unwrap()
        .clone();
    fixture.reactor.deliver_outcome(
        peer.clone(),
        8,
        HeadersOutcome {
            subscription_id: active.request_id.get(),
            initial_target_tip_hash: fixture.target.hash,
            outcome: HeadersOutcomeCode::TargetNotSelected,
        },
    );
    let before = fixture.reactor.state.vct_repair.current().unwrap().clone();

    fixture
        .reactor
        .handle_peer_disconnected(peer, 7, "late old session disconnect");
    assert_eq!(fixture.reactor.sessions[peer].session.session_id(), 8);
    assert_eq!(fixture.reactor.state.vct_repair.current(), Some(&before));
    fixture.advertise(&reconnected, 7);
    assert_eq!(fixture.reactor.state.vct_repair.current(), Some(&before));
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());

    time::advance(std::time::Duration::from_secs(300)).await;
    fixture.reactor.refresh_statuses();
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
    fixture.advertise(&reconnected, 8);
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
    fixture.change_status();
    fixture.advertise(&reconnected, 8);
    assert_eq!(
        fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("only the new session's status releases its wait")
            .owner
            .session_id(),
        8
    );
}

#[test]
fn retained_old_session_repair_failure_charges_the_connected_supplier() {
    for phase in [HeaderTargetPhase::Preparing, HeaderTargetPhase::Applying] {
        for disconnect_first in [false, true] {
            let mut fixture = ReadyVctRepairFixture::new();
            let (peers, _old_outbounds) = fixture.connect(&[0x71], 7);
            let peer = &peers[0];
            fixture.schedule();
            fixture.advertise(&peers, 7);
            let old = fixture
                .reactor
                .peer_work_queue
                .active(peer)
                .unwrap()
                .clone();
            fixture
                .reactor
                .peer_work_queue
                .active_mut(peer)
                .unwrap()
                .phase = phase;

            if disconnect_first {
                fixture
                    .reactor
                    .handle_peer_disconnected(peer, 7, "test disconnect");
            }
            let (reconnected, _new_outbounds) = fixture.connect(&[0x71], 8);
            fixture.advertise(&reconnected, 8);
            assert_eq!(
                fixture.reactor.peer_work_queue.active(peer).unwrap().owner,
                old.owner
            );

            let error = invalid_header_failure(old.source, old.owner);
            match phase {
                HeaderTargetPhase::Preparing => fixture.reactor.handle_header_target_prepared(
                    peer.clone(),
                    old.source,
                    old.owner,
                    HeaderTargetPreparationResult::Failed(error),
                ),
                HeaderTargetPhase::Applying => {
                    fixture.reactor.handle_header_target_admission_ready(
                        peer.clone(),
                        old.source,
                        old.owner,
                        HeaderTargetAdmissionResult::Failed(error),
                    )
                }
                _ => unreachable!("the fixture only retains local repair phases"),
            }

            // The old session sent invalid headers, and the same identity is connected again.
            assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
            assert!(fixture
                .reactor
                .state
                .vct_repair
                .current()
                .unwrap()
                .tried_sources
                .contains(&old.source));
            fixture
                .reactor
                .handle_peer_disconnected(peer, 8, "test disconnect");
            assert!(
                fixture
                    .reactor
                    .state
                    .vct_repair
                    .current()
                    .unwrap()
                    .tried_sources
                    .contains(&old.source),
                "the charge holds after the supplier disconnects"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unselected_vct_supplier_rotates_without_delaying_another_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[1, 2], 7);
    fixture.schedule();
    fixture.advertise(&peers, 7);
    let first = fixture
        .reactor
        .peer_work_queue
        .active(&peers[0])
        .expect("the first supplier owns the request")
        .clone();
    fixture.reactor.deliver_outcome(
        peers[0].clone(),
        first.owner.session_id(),
        HeadersOutcome {
            subscription_id: first.request_id.get(),
            initial_target_tip_hash: fixture.target.hash,
            outcome: HeadersOutcomeCode::TargetNotSelected,
        },
    );
    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_none());
    assert!(fixture.reactor.peer_work_queue.active(&peers[1]).is_some());
    assert!(fixture
        .reactor
        .state
        .vct_repair
        .current()
        .unwrap()
        .tried_sources
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn unselected_suppliers_give_a_smaller_repair_supplier_its_turn() {
    let mut fixture = ReadyVctRepairFixture::with_two_header_range();
    let (peers, _outbounds) = fixture.connect(&[1, 2, 3, 4], 7);
    fixture.schedule();
    fixture.advertise(&peers[..3], 7);
    let mut status = fixture.status();
    status.selected_tip_height = fixture.target.height;
    status.selected_tip_hash = fixture.target.hash;
    fixture.reactor.handle_status(peers[3].clone(), 10, status);

    for peer in &peers[..3] {
        let active = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("each larger supplier gets one turn")
            .clone();
        assert_eq!(active.max_header_count, 2);
        // Waiting suppliers keep their turn even across slow refusals and fresh statuses.
        time::advance(std::time::Duration::from_secs(16)).await;
        fixture.reactor.refresh_statuses();
        assert_eq!(
            fixture.reactor.peer_work_queue.active(peer).unwrap().owner,
            active.owner,
            "the refusal arrives before the request timeout"
        );
        fixture.reply_not_selected(peer);
        let session_id = fixture.reactor.sessions[peer].session.session_id();
        for _ in 0..3 {
            fixture.advertise(std::slice::from_ref(peer), session_id);
        }
    }

    let active = fixture
        .reactor
        .peer_work_queue
        .active(&peers[3])
        .expect("the smaller supplier gets a turn before any unselected supplier repeats");
    assert!(matches!(
        active.purpose,
        HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
    ));
    assert_eq!(active.max_header_count, 1);
    assert_eq!(active.target.status.selected_tip_hash, fixture.target.hash);
    assert_eq!(
        fixture.reactor.state.vct_repair.current().unwrap().attempts,
        3
    );
    assert!(fixture
        .reactor
        .state
        .peers
        .values()
        .all(|peer| peer.unproductive_requests == 0));
}

#[test]
fn successful_supplier_gives_the_next_repair_to_a_waiting_supplier() {
    let selected = [
        zakura_header_chain::Frontier::new(block::Height(1), block::Hash([0x41; 32])),
        zakura_header_chain::Frontier::new(block::Height(2), block::Hash([0x42; 32])),
        zakura_header_chain::Frontier::new(block::Height(3), block::Hash([0x43; 32])),
    ];
    let mut fixture = ReadyVctRepairFixture::with_selected_tip(None, selected[2]);
    fixture.context = fixture
        .context
        .extend_empty_selected_range(&selected[1..], None)
        .expect("the first repair covers all three headers");
    let (peers, _outbounds) = fixture.connect(&[0x71, 0x72], 7);
    fixture.schedule();
    let mut small_status = fixture.status();
    small_status.max_headers_per_response = 1;
    fixture
        .reactor
        .handle_status(peers[0].clone(), 7, small_status);
    fixture.advertise(&peers[1..], 8);

    let first = fixture
        .reactor
        .peer_work_queue
        .active(&peers[0])
        .expect("the first supplier receives its one-header request")
        .clone();
    assert_eq!(first.max_header_count, 1);
    fixture
        .reactor
        .peer_work_queue
        .active_mut(&peers[0])
        .unwrap()
        .phase = HeaderTargetPhase::Applying;
    fixture.reactor.handle_header_target_admission_ready(
        peers[0].clone(),
        first.source,
        first.owner,
        HeaderTargetAdmissionResult::Applied,
    );
    assert!(matches!(
        fixture.reactor.state.vct_repair.current().unwrap().state,
        RepairPolicyState::Completed
    ));

    fixture.target = selected[1];
    fixture.context = zakura_header_chain::VctRepairContext::unconstrained(
        fixture.target,
        zakura_header_chain::HeaderLocator::for_continuation(selected[0]),
        Some(selected[2].hash),
    )
    .extend_empty_selected_range(&selected[2..], None)
    .expect("the next repair covers the remaining two headers");
    fixture.schedule();
    fixture.reactor.try_assign_vct_repair();

    let next = fixture
        .reactor
        .peer_work_queue
        .active(&peers[1])
        .expect("the waiting supplier gets the next repair after the first succeeds");
    assert_eq!(next.max_header_count, 2);
    assert_eq!(next.target.status.selected_tip_hash, selected[2].hash);
    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_none());
}

#[tokio::test(start_paused = true)]
async fn reconnecting_suppliers_give_a_waiting_repair_supplier_its_turn() {
    for fresh_identity in [false, true] {
        let mut fixture = ReadyVctRepairFixture::with_two_header_range();
        let (peers, mut outbounds) = fixture.connect(&[1, 2, 3, 4], 7);
        fixture.schedule();
        fixture.advertise(&peers[..3], 7);
        let mut status = fixture.status();
        status.selected_tip_height = fixture.target.height;
        status.selected_tip_hash = fixture.target.hash;
        fixture.reactor.handle_status(peers[3].clone(), 10, status);

        for (index, peer) in peers[..3].iter().enumerate() {
            let session_id = 7 + u64::try_from(index).unwrap();
            assert_eq!(
                fixture
                    .reactor
                    .peer_work_queue
                    .active(peer)
                    .unwrap()
                    .owner
                    .session_id(),
                session_id
            );
            fixture.reply_not_selected(peer);
            fixture
                .reactor
                .handle_peer_disconnected(peer, session_id, "test reconnect");
            let marker = u8::try_from(index).unwrap() + if fresh_identity { 11 } else { 1 };
            let (returning, new_outbounds) = fixture.connect(&[marker], session_id + 100);
            outbounds.extend(new_outbounds);
            fixture.advertise(&returning, session_id + 100);
            time::advance(std::time::Duration::from_millis(1)).await;
        }

        let active = fixture
            .reactor
            .peer_work_queue
            .active(&peers[3])
            .expect("returning suppliers cannot jump ahead of a waiting supplier");
        assert!(matches!(
            active.purpose,
            HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
        ));
        assert_eq!(active.max_header_count, 1);
        assert_eq!(
            fixture.reactor.state.vct_repair.current().unwrap().attempts,
            3
        );
        assert_eq!(fixture.reactor.sessions.len(), 4);
    }
}

#[test]
fn local_capacity_backoff_starts_the_generation_stall_clock() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    fixture.schedule();
    let capacity_owner = ZakuraPeerId::new(vec![0x55; 32]).expect("the peer ID is bounded");
    fixture.reactor.peer_work_queue.set_capacity_for_test(
        &capacity_owner,
        HEADER_CHUNK_BUDGET_CAPACITY_V1,
        0,
    );
    fixture.advertise(&peers, 7);

    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("local capacity backoff keeps the repair");
    assert!(matches!(
        &task.state,
        RepairPolicyState::LocalBackoff {
            context: retained,
            ..
        } if retained == &fixture.context
    ));
    assert_eq!(task.attempts, 1);
    assert!(task.tried_sources.is_empty());
    assert_eq!(
        fixture
            .reactor
            .state
            .vct_repair_stall
            .expect("local capacity starts the generation stall clock")
            .outcome,
        VctRepairStallOutcome::LocalCapacityUnavailable
    );
}

#[test]
fn retained_rooted_supplier_is_skipped_for_an_untried_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[1, 2], 7);
    let retained_source = source_id_from_peer(&peers[0]);
    let retained = zakura_header_chain::AuxDelivery::new(
        zakura_header_chain::EvidenceId::from_digest([0x51; 32]),
        fixture.target.hash,
        retained_source,
        fixture.owner.into(),
        zakura_header_chain::BodySizeHint::Unknown,
        Some(zakura_header_chain::TreeAuxRecordV1 {
            height: fixture.target.height,
            sapling_root: Default::default(),
            orchard_root: Default::default(),
            ironwood_root: Default::default(),
            sapling_tx_count: 1,
            orchard_tx_count: 2,
            ironwood_tx_count: 3,
            auth_data_root: zakura_chain::block::merkle::AuthDataRoot::from([0x52; 32]),
        }),
    );
    fixture.context = zakura_header_chain::VctRepairContext::from_durable_rows(
        fixture.target,
        zakura_header_chain::HeaderLocator::for_continuation(fixture.anchor),
        fixture.snapshot.state_version,
        None,
        true,
        &[zakura_header_chain::UntrustedAuxDeliveryRow::new(
            retained,
            0,
            [None, None],
            None,
        )],
    )
    .expect("the retained rooted payload produces a repair context");
    fixture.schedule();
    fixture.advertise(&peers, 7);

    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_none());
    assert!(fixture.reactor.peer_work_queue.active(&peers[1]).is_some());
}

#[test]
fn supplier_failures_rotate_to_an_untried_fourth_supplier_without_repeating() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[1, 2, 3, 4], 7);
    fixture.schedule();
    fixture.advertise(&peers, 7);

    for peer in &peers[..3] {
        let active = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("the next round-robin supplier owns the repair")
            .clone();
        assert!(matches!(
            active.purpose,
            HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
        ));
        fixture.reactor.deliver_outcome(
            peer.clone(),
            active.owner.session_id(),
            HeadersOutcome {
                subscription_id: active.request_id.get(),
                initial_target_tip_hash: fixture.target.hash,
                outcome: HeadersOutcomeCode::TargetNotRetained,
            },
        );
    }

    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the fourth supplier keeps the repair requirement");
    assert_eq!(task.tried_sources.len(), 3);
    assert_eq!(
        fixture.reactor.state.vct_supplier_order,
        [
            peers[3].clone(),
            peers[0].clone(),
            peers[1].clone(),
            peers[2].clone(),
        ]
        .into_iter()
        .collect::<VecDeque<_>>()
    );
    let stall = fixture
        .reactor
        .state
        .vct_repair_stall
        .expect("a complete failed cycle starts the generation stall clock");

    let active = fixture
        .reactor
        .peer_work_queue
        .active(&peers[3])
        .expect("the next untried supplier owns the same episode");
    assert!(matches!(
        active.purpose,
        HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
    ));
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the fourth supplier owns the current repair");
    assert_eq!(task.tried_sources.len(), 3);
    assert_eq!(
        fixture.reactor.state.vct_supplier_order.front(),
        Some(&peers[3])
    );
    assert_eq!(
        fixture
            .reactor
            .state
            .vct_repair_stall
            .expect("assignment preserves the generation stall clock")
            .since,
        stall.since
    );
}

#[test]
fn established_supplier_precedes_new_identities_after_adversarial_churn() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (established, mut _outbounds) = fixture.connect(&[1, 2, 3, 200], 10);
    fixture.schedule();
    fixture.advertise(&established, 10);
    for peer in &established[..3] {
        let active = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("the next established supplier owns the repair")
            .clone();
        fixture.reactor.deliver_outcome(
            peer.clone(),
            active.owner.session_id(),
            HeadersOutcome {
                subscription_id: active.request_id.get(),
                initial_target_tip_hash: fixture.target.hash,
                outcome: HeadersOutcomeCode::TargetNotRetained,
            },
        );
    }
    for (index, peer) in established[..3].iter().enumerate() {
        fixture.reactor.handle_peer_disconnected(
            peer,
            10 + u64::try_from(index).expect("the peer index fits in u64"),
            "test churn",
        );
    }

    let (churn, churn_outbounds) = fixture.connect(&[4, 5, 6], 20);
    fixture.advertise(&churn, 20);
    _outbounds.extend(churn_outbounds);

    assert_eq!(
        fixture.reactor.state.vct_supplier_order.front(),
        Some(&established[3])
    );
    assert_eq!(
        fixture.reactor.state.vct_supplier_order.len(),
        fixture.reactor.sessions.len()
    );
    assert!(fixture
        .reactor
        .peer_work_queue
        .active(&established[3])
        .is_some());
    assert!(churn
        .iter()
        .all(|peer| fixture.reactor.peer_work_queue.active(peer).is_none()));
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the established supplier keeps the repair requirement");
    assert!(
        established[..3]
            .iter()
            .all(|peer| task.tried_sources.contains(&source_id_from_peer(peer))),
        "departed suppliers' failures hold for one cooldown"
    );
}

#[test]
fn disconnected_supplier_history_cannot_block_a_new_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    let source = source_id_from_peer(peer);
    fixture.schedule();
    {
        let task = fixture
            .reactor
            .state
            .vct_repair
            .current_mut()
            .expect("the repair requirement is scheduled");
        let previous_default_capacity = crate::zakura::DEFAULT_SERVICE_MAX_PEERS * 2;
        for index in 0..previous_default_capacity {
            let bytes = u64::try_from(index)
                .expect("the fixture index fits in u64")
                .to_le_bytes()
                .repeat(4)
                .try_into()
                .expect("four u64 values fill one source digest");
            task.tried_sources.insert(SourceId::from_digest(bytes));
        }
        assert_eq!(task.tried_sources.len(), previous_default_capacity);
        assert!(!task.tried_sources.contains(&source));
    }

    // Pruning runs when membership changes, not on every subsequent status.
    let (departing, _output) = fixture.connect(&[0x72], 8);
    fixture
        .reactor
        .handle_peer_disconnected(&departing[0], 8, "test disconnect");
    fixture.advertise(&peers, 7);

    assert!(fixture.reactor.peer_work_queue.active(peer).is_some());
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the new supplier owns the repair requirement");
    let limits = fixture.reactor.startup.config.peer_limits;
    assert!(
        task.tried_sources.len() <= limits.max_inbound_peers + limits.max_outbound_peers,
        "the admitted peer limits bound departed suppliers' history"
    );
    assert!(!task.tried_sources.contains(&source));
}

#[test]
fn replacement_session_retries_the_interrupted_repair() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _first_outbound) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    assert!(fixture.reactor.peer_work_queue.active(peer).is_some());

    let (replacement_send, _replacement_outbound) = framed_channel(8);
    fixture
        .reactor
        .handle_peer_connected(PeerSession::from_parts_with_session_id(
            peer.clone(),
            8,
            replacement_send,
            CancellationToken::new(),
        ));

    assert_eq!(fixture.reactor.sessions.len(), 1);
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the replacement keeps the repair scheduled");
    assert!(task.tried_sources.is_empty());
    assert_eq!(
        fixture.reactor.state.vct_supplier_order,
        [peer.clone()].into_iter().collect::<VecDeque<_>>()
    );
    assert!(matches!(task.state, RepairPolicyState::Ready { .. }));
    let status = fixture.status();
    fixture.reactor.handle_status(peer.clone(), 8, status);
    assert_eq!(
        fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .unwrap()
            .owner
            .session_id(),
        8
    );
}

#[tokio::test(start_paused = true)]
async fn replacement_session_keeps_busy_history_until_a_changed_status() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _old_outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    fixture.reply_not_selected(peer);
    let (replacement, _new_outbounds) = fixture.connect(&[0x71], 8);
    fixture.advertise(&replacement, 8);
    assert!(
        fixture.reactor.peer_work_queue.active(peer).is_none(),
        "a replacement's unchanged status cannot release the wait"
    );

    fixture.change_status();
    fixture.advertise(&replacement, 8);
    assert_eq!(
        fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("the replacement's changed status makes it eligible")
            .owner
            .session_id(),
        8
    );
    fixture.reply_not_selected(peer);
    let before = fixture.reactor.state.vct_repair.current().unwrap().clone();
    assert_eq!(before.next_deadline(), None);
    fixture
        .reactor
        .handle_peer_disconnected(peer, 7, "late replaced session");
    assert_eq!(fixture.reactor.state.vct_repair.current(), Some(&before));
    assert_eq!(fixture.reactor.sessions[peer].session.session_id(), 8);
    fixture.change_status();
    fixture.advertise(&replacement, 7);
    assert_eq!(fixture.reactor.state.vct_repair.current(), Some(&before));
    assert!(fixture.reactor.peer_work_queue.active(peer).is_none());
    fixture.advertise(&replacement, 8);
    assert!(fixture.reactor.peer_work_queue.active(peer).is_some());
}

#[test]
fn a_supplier_failure_holds_across_replacement_and_disconnect() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _old_outbounds) = fixture.connect(&[0x71], 7);
    let peer = &peers[0];
    fixture.schedule();
    fixture.advertise(&peers, 7);
    let first = fixture
        .reactor
        .peer_work_queue
        .active(peer)
        .unwrap()
        .clone();
    fixture.reactor.deliver_outcome(
        peer.clone(),
        7,
        HeadersOutcome {
            subscription_id: first.request_id.get(),
            initial_target_tip_hash: fixture.target.hash,
            outcome: HeadersOutcomeCode::TargetNotRetained,
        },
    );
    let tried = |fixture: &ReadyVctRepairFixture| {
        fixture
            .reactor
            .state
            .vct_repair
            .current()
            .unwrap()
            .tried_sources
            .contains(&first.source)
    };
    assert!(tried(&fixture));

    let (replacement, _new_outbounds) = fixture.connect(&[0x71], 8);
    fixture.change_status();
    fixture.advertise(&replacement, 8);
    assert!(
        fixture.reactor.peer_work_queue.active(peer).is_none(),
        "a replacement session does not clear the supplier's failure"
    );
    assert!(tried(&fixture));

    fixture
        .reactor
        .handle_peer_disconnected(peer, 8, "test disconnect");
    assert!(
        tried(&fixture),
        "reopening the header stream cannot clear the failure"
    );
}

#[test]
fn replacement_session_joins_behind_a_waiting_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _old_outbounds) = fixture.connect(&[0x71, 0x72], 7);
    fixture.advertise(&peers, 7);
    let (replacement, _new_outbounds) = fixture.connect(&[0x71], 9);
    fixture.schedule();
    fixture.advertise(&replacement, 9);
    assert!(fixture.reactor.peer_work_queue.active(&peers[0]).is_none());
    assert_eq!(
        fixture
            .reactor
            .peer_work_queue
            .active(&peers[1])
            .expect("the waiting supplier precedes a replacement connection")
            .owner
            .session_id(),
        8
    );
}

#[test]
fn replacement_and_disconnect_retain_owned_vct_local_operation() {
    let mut startup = startup(CancellationToken::new());
    let anchor = zakura_header_chain::Frontier::new(startup.anchor.0, startup.anchor.1);
    let snapshot = committed_snapshot(anchor);
    let (_snapshots_tx, snapshots_rx) = watch::channel(Some(snapshot.clone()));
    startup.committed_snapshots = Some(snapshots_rx);
    let (_handle, _actions, mut reactor) =
        build_header_sync_reactor(startup).expect("the local lifecycle fixture builds");
    let peer = peer();
    let (first_send, _first_outbound) = framed_channel(8);
    reactor.handle_peer_connected(PeerSession::from_parts_with_session_id(
        peer.clone(),
        7,
        first_send,
        CancellationToken::new(),
    ));
    let (_source, owner, context) = seed_vct_active_request(
        &mut reactor,
        &snapshot,
        peer.clone(),
        7,
        HeaderTargetPhase::Applying,
    );
    let deadline = Instant::now() + reactor.startup.request_timeout;
    reactor
        .state
        .request_deadlines
        .insert(peer.clone(), deadline);

    let (replacement_send, _replacement_outbound) = framed_channel(8);
    reactor.handle_peer_connected(PeerSession::from_parts_with_session_id(
        peer.clone(),
        8,
        replacement_send,
        CancellationToken::new(),
    ));
    reactor.handle_peer_disconnected(&peer, 7, "stale replaced session");

    assert_eq!(
        reactor
            .peer_work_queue
            .active(&peer)
            .map(|active| (active.owner, active.phase)),
        Some((owner, HeaderTargetPhase::Applying))
    );
    assert_eq!(reactor.state.request_deadlines.get(&peer), Some(&deadline));
    assert!(matches!(
        reactor.state.vct_repair.current().map(|task| &task.state),
        Some(RepairPolicyState::Assigned { context: assigned, .. }) if assigned == &context
    ));

    reactor.handle_peer_disconnected(&peer, 8, "replacement disconnected");

    assert!(!reactor.sessions.contains_key(&peer));
    assert!(reactor.state.vct_supplier_order.is_empty());
    assert_eq!(
        reactor
            .peer_work_queue
            .active(&peer)
            .map(|active| (active.owner, active.phase)),
        Some((owner, HeaderTargetPhase::Applying))
    );
    assert_eq!(reactor.state.request_deadlines.get(&peer), Some(&deadline));
    assert!(matches!(
        reactor.state.vct_repair.current().map(|task| &task.state),
        Some(RepairPolicyState::Assigned { context: assigned, .. }) if assigned == &context
    ));
}

#[test]
fn local_send_failures_back_off_without_consuming_a_supplier() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, outbounds) = fixture.connect(&[1, 2, 3, 4], 7);
    fixture.advertise(&peers, 7);
    drop(outbounds);
    fixture.schedule();

    fixture.reactor.try_assign_vct_repair();

    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the repair remains");
    assert!(matches!(task.state, RepairPolicyState::LocalBackoff { .. }));
    assert!(task.tried_sources.is_empty());
    assert_eq!(task.attempts, 1);
    assert_eq!(
        fixture.reactor.state.vct_supplier_order,
        [
            peers[0].clone(),
            peers[1].clone(),
            peers[2].clone(),
            peers[3].clone(),
        ]
        .into_iter()
        .collect::<VecDeque<_>>()
    );
    let stall = fixture
        .reactor
        .state
        .vct_repair_stall
        .expect("the local send failure starts the stall clock");

    fixture
        .reactor
        .state
        .vct_repair
        .current_mut()
        .expect("the repair remains")
        .resume_retry(Instant::now() + std::time::Duration::from_secs(1));
    fixture.reactor.try_assign_vct_repair();

    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the repair remains");
    assert!(matches!(task.state, RepairPolicyState::LocalBackoff { .. }));
    assert!(task.tried_sources.is_empty());
    assert_eq!(task.attempts, 2);
    assert_eq!(
        fixture.reactor.state.vct_supplier_order,
        [
            peers[0].clone(),
            peers[1].clone(),
            peers[2].clone(),
            peers[3].clone(),
        ]
        .into_iter()
        .collect::<VecDeque<_>>()
    );
    assert_eq!(
        fixture
            .reactor
            .state
            .vct_repair_stall
            .expect("the bounded retry preserves the stall clock")
            .since,
        stall.since
    );
}

#[tokio::test]
async fn disconnected_preparation_retains_capacity_until_completion() {
    let port = PendingVctLocalPort::pending(false);
    let (_handle, mut reactor, snapshot, _fatal_events) =
        direct_vct_reactor_with_fatal_events(port.clone());
    let peer = peer();
    let (send, _outbound) = framed_channel(8);
    reactor.handle_peer_connected(PeerSession::from_parts_with_session_id(
        peer.clone(),
        7,
        send,
        CancellationToken::new(),
    ));
    let (source, owner, _) = seed_applying_request(&mut reactor, &snapshot, peer.clone(), 7);
    reactor.peer_work_queue.set_capacity_for_test(&peer, 401, 0);
    let active = reactor.peer_work_queue.active_mut(&peer).unwrap();
    active.phase = HeaderTargetPhase::Preparing;
    active.entries.resize(401, active.entries[0].clone());
    let operation = HeaderPortOperation::PrepareHeaderTarget {
        purpose: HeaderTargetPurpose::Normal,
        peer: peer.clone(),
        source,
        owner,
        common_ancestor: snapshot.frontiers.finalized,
        target: active.staged_tip().unwrap(),
        completion: zakura_header_chain::TargetCompletion::TargetPrefix {
            common_ancestor: snapshot.frontiers.finalized,
        },
        entries: std::mem::take(&mut active.entries),
    };
    assert!(matches!(
        reactor.dispatch_action(operation),
        StorageDispatch::Started(_)
    ));
    assert!(reactor
        .pending_port_operations
        .next()
        .now_or_never()
        .is_none());
    assert_eq!(port.prepare_calls.load(Ordering::SeqCst), 1);
    reactor.handle_peer_disconnected(&peer, 7, "test disconnect");
    assert!(reactor.peer_work_queue.active(&peer).is_none());
    assert_eq!(reactor.peer_work_queue.claimed_header_count(), 401);

    port.prepare_release.notify_one();
    let completion = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        reactor.pending_port_operations.next(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(reactor.peer_work_queue.claimed_header_count(), 401);
    reactor.handle_port_completion(completion);
    assert_eq!(reactor.peer_work_queue.claimed_header_count(), 0);
}

/// Repair ignores a peer's ordinary `HistoryPruned` fallback: each supplier's
/// repair still asks for schema 1, and `HistoryPruned` rotates the repair to
/// the next supplier without touching the ordinary fallback.
#[test]
fn repair_keeps_schema_one_and_rotates_after_history_pruned() {
    let mut fixture = ReadyVctRepairFixture::new();
    let (peers, _outbounds) = fixture.connect(&[1, 2], 7);
    let fallback = PrunedBackoff::after(None, Instant::now());
    for peer in &peers {
        fixture.reactor.state.pruned_peers.insert(
            peer.clone(),
            PrunedPeer {
                aux_fallback: Some(fallback),
                pruned_pause: None,
            },
        );
    }
    fixture.schedule();
    fixture.advertise(&peers, 7);

    for peer in &peers {
        let active = fixture
            .reactor
            .peer_work_queue
            .active(peer)
            .expect("the next round-robin supplier owns the repair")
            .clone();
        assert!(matches!(
            active.purpose,
            HeaderTargetPurpose::SelectedAuxiliaryRepair { .. }
        ));
        assert_eq!(
            active.tree_aux_schema,
            AuxSchema::V1,
            "repair needs every record whatever the ordinary fallback"
        );
        fixture.reactor.deliver_outcome(
            peer.clone(),
            active.owner.session_id(),
            HeadersOutcome {
                subscription_id: active.request_id.get(),
                initial_target_tip_hash: fixture.target.hash,
                outcome: HeadersOutcomeCode::HistoryPruned,
            },
        );
        let pruned = fixture.reactor.state.pruned_peers[peer];
        assert_eq!(pruned.aux_fallback, Some(fallback));
        assert!(pruned.pruned_pause.is_none());
        assert_eq!(fixture.reactor.state.peers[peer].unproductive_requests, 0);
    }
    let task = fixture
        .reactor
        .state
        .vct_repair
        .current()
        .expect("the repair requirement remains");
    assert_eq!(task.tried_sources.len(), 2, "each supplier had its turn");
}

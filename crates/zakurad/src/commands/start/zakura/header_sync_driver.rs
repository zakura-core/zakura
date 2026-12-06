use std::{future::Future, num::NonZeroU32, sync::Arc};

use eyre::{eyre, Report};
use sha2::{Digest, Sha256};
use tower::{Service, ServiceExt};

use zakura_chain::block::{self};
use zakura_chain::parallel::commitment_aux::BlockCommitmentRoots;
#[cfg(test)]
use zakura_network::zakura::ZakuraPeerId;
use zakura_network::zakura::{FullStateFrontiers, ZakuraHeaderSyncDriverStartup};
use zakura_node_services::header_chain::{self as port, HeaderChainFuture, Port, PortError};

use super::{verified_block_tip_from_state, ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT};

pub(crate) async fn zakura_header_sync_driver_startup<State>(
    state: State,
    read_state: zakura_state::ReadStateService,
    header_chain_authority: zakura_state::HeaderChainBodyEvidenceAuthority,
    network: &zakura_chain::parameters::Network,
    coordinator: &std::sync::Arc<super::SyncCoordinator>,
    announcement_claims: zakura_consensus::AnnouncementClaims,
) -> Result<ZakuraHeaderSyncDriverStartup, Report>
where
    State: Service<
            zakura_state::Request,
            Response = zakura_state::Response,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
    State::Future: Send + 'static,
{
    let best_header_tip = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::BestHeaderTip),
    )
    .await
    .map_err(|_| eyre!("timed out reading BestHeaderTip"))?
    .map_err(|error| eyre!("{error}"))?
    {
        zakura_state::ReadResponse::BestHeaderTip(tip) => tip,
        response => Err(eyre!("unexpected BestHeaderTip response: {response:?}"))?,
    };

    let finalized_tip = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::FinalizedTip),
    )
    .await
    .map_err(|_| eyre!("timed out reading FinalizedTip"))?
    .map_err(|error| eyre!("{error}"))?
    {
        zakura_state::ReadResponse::FinalizedTip(tip) => tip,
        response => Err(eyre!("unexpected FinalizedTip response: {response:?}"))?,
    };

    let verified_block_tip = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.clone().oneshot(zakura_state::ReadRequest::Tip),
    )
    .await
    .map_err(|_| eyre!("timed out reading Tip"))?
    .map_err(|error| eyre!("{error}"))?
    {
        zakura_state::ReadResponse::Tip(tip) => tip,
        response => Err(eyre!("unexpected Tip response: {response:?}"))?,
    };

    let empty_state_tip = (block::Height(0), network.genesis_hash());
    let finalized_height = finalized_tip.map_or(block::Height(0), |(height, _)| height);
    let verified_block_tip =
        verified_block_tip_from_state(finalized_tip, verified_block_tip, empty_state_tip);
    let committed_snapshots = read_state.subscribe_header_chain_snapshots();
    let committed_views = read_state.subscribe_header_chain_views();
    let mut header_runtime_status = read_state.subscribe_header_runtime_status();
    wait_for_header_runtime(&mut header_runtime_status).await?;
    coordinator
        .observe_header_runtime(&header_runtime_status.borrow())
        .map_err(|error| eyre!("coordinator rejected header runtime status: {error}"))?;
    if header_runtime_status.borrow().is_ready() && committed_snapshots.borrow().is_none() {
        return Err(eyre!(
            "header runtime reported ready before publishing its committed snapshot"
        ));
    }
    let vct_root_repairs = read_state.subscribe_vct_root_repairs();
    let best_header_tip = committed_snapshots
        .borrow()
        .as_ref()
        .map(|snapshot| {
            (
                snapshot.frontiers.header_best.height,
                snapshot.frontiers.header_best.hash,
            )
        })
        .or(best_header_tip)
        .unwrap_or(empty_state_tip);

    let backend_chains = zakura_state::constants::MAX_NON_FINALIZED_CHAIN_FORKS
        .checked_add(zakura_state::constants::MAX_INVALIDATED_BLOCKS)
        .and_then(|count| u64::try_from(count).ok())
        .ok_or_else(|| eyre!("backend retained-chain allowance overflow"))?;
    let decoded_backend_blocks = backend_chains
        .checked_mul(u64::from(zakura_state::constants::MAX_BLOCK_REORG_HEIGHT) + 1)
        .ok_or_else(|| eyre!("backend retained-block allowance overflow"))?;
    Ok(ZakuraHeaderSyncDriverStartup {
        decoded_backend_blocks,
        block_range_source: Arc::new(super::block_range_source::StateBlockRangeSource::new(
            read_state.clone(),
        )),
        frontiers: FullStateFrontiers {
            finalized_height,
            verified_block_tip: verified_block_tip.0,
            verified_block_hash: verified_block_tip.1,
        },
        best_header_tip: Some(best_header_tip),
        verified_block_tip_hash: verified_block_tip.1,
        committed_snapshots: committed_snapshots.clone(),
        committed_views,
        retained_block_height: read_state.subscribe_retained_block_height(),
        service_demand: coordinator.subscribe_service_demand(),
        vct_root_repairs: Some(vct_root_repairs),
        header_chain_port: Arc::new(HeaderChainServicePort::new(
            state,
            read_state,
            header_chain_authority,
            network.clone(),
            committed_snapshots,
            announcement_claims,
        )),
        body_claims: None,
    })
}

async fn wait_for_header_runtime(
    status: &mut tokio::sync::watch::Receiver<
        zakura_node_services::sync_lifecycle::HeaderRuntimeStatus,
    >,
) -> Result<(), Report> {
    use zakura_node_services::sync_lifecycle::HeaderRuntimeStatus;

    const RECONSTRUCTION_DIAGNOSTIC_INTERVAL: std::time::Duration =
        std::time::Duration::from_secs(30);

    let mut latest_progress = None;
    let mut last_progress_at = tokio::time::Instant::now();
    let mut attachment_pending_since = None;
    loop {
        let current = status.borrow().clone();
        match current {
            HeaderRuntimeStatus::Detached {
                reason:
                    zakura_node_services::sync_lifecycle::HeaderRuntimeDetachedReason::AwaitingSemanticHandoff,
                ..
            }
            | HeaderRuntimeStatus::Ready { .. } => return Ok(()),
            HeaderRuntimeStatus::Detached {
                epoch,
                reason:
                    zakura_node_services::sync_lifecycle::HeaderRuntimeDetachedReason::AttachmentPending,
                ..
            } => {
                let pending_since = attachment_pending_since.get_or_insert_with(tokio::time::Instant::now);
                match tokio::time::timeout(
                    RECONSTRUCTION_DIAGNOSTIC_INTERVAL,
                    status.changed(),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        return Err(eyre!(
                            "header-runtime lifecycle publisher closed before attachment started"
                        ))
                    }
                    Err(_) => tracing::warn!(
                        header_runtime_epoch = epoch.get(),
                        attachment_pending_for = ?pending_since.elapsed(),
                        "header runtime attachment is still pending"
                    ),
                }
            }
            HeaderRuntimeStatus::Failed { error, .. } => {
                return Err(eyre!("header runtime attachment failed: {error}"))
            }
            HeaderRuntimeStatus::Reconstructing { epoch, progress } => {
                attachment_pending_since = None;
                if latest_progress != Some((epoch, progress)) {
                    latest_progress = Some((epoch, progress));
                    last_progress_at = tokio::time::Instant::now();
                }
                match tokio::time::timeout(
                    RECONSTRUCTION_DIAGNOSTIC_INTERVAL,
                    status.changed(),
                )
                .await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => {
                        return Err(eyre!(
                            "header-runtime lifecycle publisher closed during startup"
                        ))
                    }
                    Err(_) => tracing::warn!(
                        header_runtime_epoch = epoch.get(),
                        ?progress,
                        progress_stale_for = ?last_progress_at.elapsed(),
                        "header runtime reconstruction is still active"
                    ),
                }
            }
        }
    }
}

#[cfg(test)]
async fn root_covered_best_header_tip_or_verified<ReadState>(
    read_state: ReadState,
    best_header_tip: (block::Height, block::Hash),
    verified_block_tip: (block::Height, block::Hash),
) -> Result<(block::Height, block::Hash), Report>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    if best_header_tip.0 <= verified_block_tip.0 {
        return Ok(best_header_tip);
    }

    let Ok(start_height) = verified_block_tip.0.next() else {
        return Ok(verified_block_tip);
    };
    let best_header_height = best_header_tip.0;
    let verified_block_height = verified_block_tip.0;
    let count = best_header_height
        .0
        .checked_sub(verified_block_height.0)
        .ok_or_else(|| eyre!("best header tip is unexpectedly below verified block tip"))?;
    let roots = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::BlockRoots {
            start_height,
            count,
        }),
    )
    .await
    .map_err(|_| eyre!("timed out reading BlockRoots"))?
    .map_err(|error| eyre!("{error}"))?
    {
        zakura_state::ReadResponse::BlockRoots(roots) => roots,
        response => Err(eyre!("unexpected BlockRoots response: {response:?}"))?,
    };

    if block_roots_cover_range(start_height, count, &roots) {
        Ok(best_header_tip)
    } else {
        Ok(verified_block_tip)
    }
}

#[cfg(test)]
pub(crate) async fn root_covered_query_best_header_tip<ReadState>(
    read_state: ReadState,
    best_header_tip: (block::Height, block::Hash),
) -> Result<(block::Height, block::Hash), Report>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
    ReadState::Future: Send + 'static,
{
    let verified_block_tip = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.clone().oneshot(zakura_state::ReadRequest::Tip),
    )
    .await
    .map_err(|_| eyre!("timed out reading Tip"))?
    .map_err(|error| eyre!("{error}"))?
    {
        zakura_state::ReadResponse::Tip(Some(tip)) => tip,
        zakura_state::ReadResponse::Tip(None) => return Ok(best_header_tip),
        response => Err(eyre!("unexpected Tip response: {response:?}"))?,
    };

    root_covered_best_header_tip_or_verified(read_state, best_header_tip, verified_block_tip).await
}

pub(crate) fn block_roots_cover_range(
    start_height: block::Height,
    count: u32,
    roots: &[BlockCommitmentRoots],
) -> bool {
    if roots.len() != usize::try_from(count).unwrap_or(usize::MAX) {
        return false;
    }

    roots.iter().enumerate().all(|(offset, roots)| {
        let Ok(offset) = u32::try_from(offset) else {
            return false;
        };
        start_height
            .0
            .checked_add(offset)
            .is_some_and(|height| roots.height == block::Height(height))
    })
}

/// Cache a lease only for the committed selected header and finality boundary.
#[derive(Clone, Debug)]
struct ExactTipLease {
    generation: zakura_header_chain::HeaderGeneration,
    finalized: zakura_header_chain::Frontier,
    lease: zakura_header_chain::ValidationLease,
}

impl ExactTipLease {
    fn matches(&self, snapshot: &zakura_header_chain::EngineSnapshot, hash: block::Hash) -> bool {
        self.generation == snapshot.header_generation
            && self.finalized == snapshot.frontiers.finalized
            && snapshot.frontiers.header_best == self.lease.parent()
            && self.lease.parent().hash == hash
    }

    fn remember(
        cache: &std::sync::Mutex<Option<Self>>,
        selected: &tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
        before: Option<&zakura_header_chain::EngineSnapshot>,
        lease: &zakura_header_chain::ValidationLease,
    ) {
        let Some(before) = before else { return };
        let candidate = Self {
            generation: before.header_generation,
            finalized: before.frontiers.finalized,
            lease: lease.clone(),
        };
        if let Ok(mut cache) = cache.lock() {
            if selected
                .borrow()
                .as_ref()
                .is_some_and(|current| candidate.matches(current, lease.parent().hash))
            {
                *cache = Some(candidate);
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HeaderChainServicePort<State, ReadState> {
    state: State,
    read_state: ReadState,
    exact_tip_lease: Arc<std::sync::Mutex<Option<ExactTipLease>>>,
    authority: zakura_state::HeaderChainBodyEvidenceAuthority,
    network: zakura_chain::parameters::Network,
    adapter_key: port::AdapterKey,
    selected_chain: tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
    announcement_claims: zakura_consensus::AnnouncementClaims,
}

impl<State, ReadState> HeaderChainServicePort<State, ReadState> {
    /// Build the port over the state services. `selected_chain` is state's
    /// committed snapshot watch, which [`Port::selected_chain`] hands out. `announcement_claims`
    /// receives a claim for each valid header applied just above the verified tip, unless its
    /// table is full.
    pub(crate) fn new(
        state: State,
        read_state: ReadState,
        authority: zakura_state::HeaderChainBodyEvidenceAuthority,
        network: zakura_chain::parameters::Network,
        selected_chain: tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
        announcement_claims: zakura_consensus::AnnouncementClaims,
    ) -> Self {
        Self {
            state,
            read_state,
            authority,
            network,
            adapter_key: port::AdapterKey::new(),
            exact_tip_lease: Arc::new(std::sync::Mutex::new(None)),
            selected_chain,
            announcement_claims,
        }
    }
}

impl<State, ReadState> Port for HeaderChainServicePort<State, ReadState>
where
    State: Service<
            zakura_state::Request,
            Response = zakura_state::Response,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
    State::Future: Send + 'static,
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + Sync
        + 'static,
    ReadState::Future: Send + 'static,
{
    fn continuation_locator(
        &self,
        permit: port::LocatorReadPermit,
    ) -> HeaderChainFuture<'_, Result<Option<zakura_header_chain::HeaderLocator>, PortError>> {
        let read_state = self.read_state.clone();
        Box::pin(async move {
            match tokio::time::timeout(
                ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
                read_state.oneshot(zakura_state::ReadRequest::HeaderLocator { permit }),
            )
            .await
            {
                Ok(Ok(zakura_state::ReadResponse::HeaderLocator(locator))) => Ok(locator),
                Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
                Ok(Err(error)) => Err(PortError::Unavailable {
                    source: Some(Arc::from(error)),
                }),
                Err(_) => Err(PortError::Timeout),
            }
        })
    }

    fn vct_repair_context(
        &self,
        owner: zakura_header_chain::BodyWorkOwner,
        height: block::Height,
    ) -> HeaderChainFuture<'_, Result<port::VctRepairContextReply, PortError>> {
        let read_state = self.read_state.clone();
        Box::pin(async move {
            match tokio::time::timeout(
                ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
                read_state.oneshot(zakura_state::ReadRequest::VctRepairContext { owner, height }),
            )
            .await
            {
                Ok(Ok(zakura_state::ReadResponse::VctRepairContext(Some(context)))) => {
                    Ok(port::VctRepairContextReply::Resolved(context))
                }
                Ok(Ok(zakura_state::ReadResponse::VctRepairContext(None))) => {
                    Ok(port::VctRepairContextReply::Stale)
                }
                Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
                Ok(Err(error)) => Err(PortError::Unavailable {
                    source: Some(Arc::from(error)),
                }),
                Err(_) => Err(PortError::Timeout),
            }
        })
    }

    fn acquire_header_path(
        &self,
        request: port::AcquirePath,
    ) -> HeaderChainFuture<'_, Result<port::AcquirePathReply, PortError>> {
        let read_state = self.read_state.clone();
        let adapter_key = self.adapter_key.clone();
        Box::pin(async move { acquire_header_path(read_state, adapter_key, request).await })
    }

    fn read_header_path(
        &self,
        path: port::RetainedHeaderPath,
        request: port::ReadPath,
    ) -> HeaderChainFuture<'_, Result<port::ReadPathReply, PortError>> {
        let read_state = self.read_state.clone();
        let adapter_key = self.adapter_key.clone();
        let network = self.network.clone();
        Box::pin(
            async move { read_header_path(read_state, adapter_key, network, path, request).await },
        )
    }

    fn release_header_path(
        &self,
        path: port::RetainedHeaderPath,
    ) -> HeaderChainFuture<'_, Result<(), PortError>> {
        let read_state = self.read_state.clone();
        let adapter_key = self.adapter_key.clone();
        Box::pin(async move { release_header_path(read_state, adapter_key, path).await })
    }

    fn prepare_header_target(
        &self,
        request: port::PrepareHeaderTarget,
    ) -> HeaderChainFuture<'_, port::PrepareHeaderTargetReply> {
        let read_state = self.read_state.clone();
        let adapter_key = self.adapter_key.clone();
        Box::pin(async move { prepare_header_target(read_state, adapter_key, request).await })
    }

    fn apply_header_target(
        &self,
        target: port::PreparedHeaderTarget,
    ) -> HeaderChainFuture<'_, port::ApplyHeaderTargetReply> {
        let state = self.state.clone();
        let authority = self.authority.clone();
        let adapter_key = self.adapter_key.clone();
        let announcement_claims = self.announcement_claims.clone();
        let selected_chain = self.selected_chain.clone();
        Box::pin(async move {
            apply_header_target(
                state,
                authority,
                adapter_key,
                announcement_claims,
                selected_chain,
                target,
            )
            .await
        })
    }

    fn selected_chain(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>> {
        self.selected_chain.clone()
    }

    fn selected_chain_contains(
        &self,
        hash: block::Hash,
    ) -> HeaderChainFuture<'_, Result<port::SelectedChainMembership, PortError>> {
        let read_state = self.read_state.clone();
        Box::pin(async move { selected_chain_contains(read_state, hash).await })
    }

    fn header_validation_lease(
        &self,
        parent_hash: block::Hash,
    ) -> HeaderChainFuture<'_, Result<Option<zakura_header_chain::ValidationLease>, PortError>>
    {
        let read_state = self.read_state.clone();
        Box::pin(async move {
            read_validation_lease(read_state, parent_hash)
                .await
                .map_err(|failure| {
                    tracing::debug!(%parent_hash, %failure, "header validation lease read failed");
                    PortError::Unavailable { source: None }
                })
        })
    }

    fn admit_exact_header(
        &self,
        header: Arc<block::Header>,
        source: zakura_header_chain::SourceId,
        session_id: u64,
        request_id: std::num::NonZeroU64,
    ) -> HeaderChainFuture<'_, Result<port::ExactHeaderAdmission, PortError>> {
        let state = self.state.clone();
        let read_state = self.read_state.clone();
        let authority = self.authority.clone();
        let adapter_key = self.adapter_key.clone();
        let announcement_claims = self.announcement_claims.clone();
        let selected_chain = self.selected_chain.clone();
        let exact_tip_lease = Arc::clone(&self.exact_tip_lease);
        Box::pin(async move {
            let hash = header.hash();
            let started = tokio::time::Instant::now();
            // Coalesce by hash with header sync: a header already retained on
            // the selected chain or a retained fork is admitted as known.
            if let Ok(Some(frontier)) = read_retained_frontier(read_state.clone(), hash).await {
                return Ok(already_known(frontier));
            }
            let known_read_at = tokio::time::Instant::now();

            let parent_hash = header.previous_block_hash;
            let snapshot_at_lookup = selected_chain.borrow().clone();
            let cached = exact_tip_lease.lock().ok().and_then(|cache| {
                let snapshot = snapshot_at_lookup.as_ref()?;
                cache
                    .as_ref()
                    .filter(|entry| entry.matches(snapshot, parent_hash))
                    .map(|entry| entry.lease.clone())
            });
            let parent_result = match cached {
                Some(lease) => Ok(Some(lease)),
                None => read_validation_lease(read_state.clone(), parent_hash).await,
            };
            let parent_lease = match parent_result {
                Ok(Some(lease)) => lease,
                Ok(None) => {
                    return Ok(port::ExactHeaderAdmission::MissingParent { parent_hash });
                }
                Err(failure) => {
                    tracing::debug!(target: "bpv1_stage", block_id = %hash, %parent_hash,
                        ?failure, "exact_header_parent_read_failed");
                    return Ok(port::ExactHeaderAdmission::LocalError);
                }
            };
            ExactTipLease::remember(
                &exact_tip_lease,
                &selected_chain,
                snapshot_at_lookup.as_ref(),
                &parent_lease,
            );
            let parent_frontier = parent_lease.parent();
            let parent_read_at = tokio::time::Instant::now();

            let request = {
                let selected = selected_chain.borrow();
                let Some(snapshot) = selected.as_ref() else {
                    tracing::debug!(target: "bpv1_stage", block_id = %hash,
                        "exact_header_snapshot_missing");
                    return Ok(port::ExactHeaderAdmission::LocalError);
                };
                port::PrepareHeaderTarget::exact_header(
                    header,
                    parent_frontier,
                    snapshot,
                    source,
                    session_id,
                    request_id,
                )
            };
            let request = match request {
                Ok(request) => request,
                Err(admission) => {
                    tracing::debug!(target: "bpv1_stage", block_id = %hash, ?admission,
                        "exact_header_target_rejected");
                    return Ok(admission);
                }
            };
            let height = request.target.height;
            let prepared =
                match prepare_header_target_with_lease(adapter_key.clone(), request, parent_lease)
                    .await
                {
                    Ok(prepared) => prepared,
                    Err(error) => {
                        tracing::debug!(target: "bpv1_stage", block_id = %hash, ?error,
                        "exact_header_prepare_failed");
                        return Ok(port::ExactHeaderAdmission::target_failure(&error));
                    }
                };
            let prepared_at = tokio::time::Instant::now();

            match apply_header_target(
                state,
                authority,
                adapter_key,
                announcement_claims,
                selected_chain.clone(),
                prepared,
            )
            .await
            {
                Ok(outcome) => {
                    if let port::ApplyHeaderTargetOutcome::ResourceStalled(receipt) = &outcome {
                        tracing::debug!(target: "bpv1_stage", block_id = %hash, ?receipt,
                            "exact_header_apply_stalled");
                    }
                    // Each stage's wall time, so a slow admission names its stage.
                    tracing::debug!(target: "bpv1_stage", block_id = %hash,
                        known_read = ?known_read_at.duration_since(started),
                        parent_read = ?parent_read_at.duration_since(known_read_at),
                        prepare = ?prepared_at.duration_since(parent_read_at),
                        apply = ?prepared_at.elapsed(),
                        "exact_header_stages");
                    let tip = selected_chain.borrow().clone();
                    if tip
                        .as_ref()
                        .is_some_and(|view| view.frontiers.header_best.hash == hash)
                    {
                        drop(tokio::spawn(async move {
                            if let Ok(Some(lease)) = read_validation_lease(read_state, hash).await {
                                ExactTipLease::remember(
                                    &exact_tip_lease,
                                    &selected_chain,
                                    tip.as_ref(),
                                    &lease,
                                );
                            }
                        }));
                    }
                    Ok(port::ExactHeaderAdmission::applied(outcome, height))
                }
                Err(error) => match port::ExactHeaderAdmission::target_failure(&error) {
                    // Re-check whether a concurrent admission retained `hash`.
                    port::ExactHeaderAdmission::LocalError => {
                        tracing::debug!(target: "bpv1_stage", block_id = %hash, ?error,
                            "exact_header_apply_failed");
                        match read_retained_frontier(read_state, hash).await {
                            Ok(Some(frontier)) => Ok(already_known(frontier)),
                            _ => Ok(port::ExactHeaderAdmission::LocalError),
                        }
                    }
                    admission => Ok(admission),
                },
            }
        })
    }
}

fn header_failure_evidence(
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    hash: block::Hash,
    rule: zakura_header_chain::RuleId,
) -> zakura_header_chain::EvidenceId {
    let mut hasher = Sha256::new();
    hasher.update(b"zakura-header-validation-failure-v1");
    hasher.update(source.digest());
    hasher.update(owner.session_id().to_le_bytes());
    hasher.update(owner.request_id().get().to_le_bytes());
    hasher.update(hash.0);
    hasher.update(rule.as_str().as_bytes());
    zakura_header_chain::EvidenceId::from_digest(hasher.finalize().into())
}

/// Returns a deterministic, domain-separated delivery ID for the source, owner, and header.
fn header_aux_delivery_id(
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    hash: block::Hash,
) -> zakura_header_chain::EvidenceId {
    let mut hasher = Sha256::new();
    hasher.update(b"zakura-header-aux-delivery-v1");
    hasher.update(source.digest());
    hasher.update(owner.session_id().to_le_bytes());
    hasher.update(owner.request_id().get().to_le_bytes());
    hasher.update(hash.0);
    zakura_header_chain::EvidenceId::from_digest(hasher.finalize().into())
}

fn classify_header_preparation_failure(
    error: zakura_header_chain::HeaderFailure,
    entries: &[port::TargetEntry],
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
) -> zakura_header_chain::HeaderChainError {
    match error {
        zakura_header_chain::HeaderFailure::Invalid {
            offset,
            rule,
            reason,
        } => {
            let hash = entries
                .get(offset)
                .expect("the validation failure offset comes from this exact header batch")
                .header
                .hash();
            let rule_id = rule
                .rule_ids()
                .first()
                .copied()
                .expect("every validation stage has normative rule ownership");
            zakura_header_chain::HeaderChainError::invalid_header(
                zakura_header_chain::ErrorSubject::Header(zakura_header_chain::HeaderId::new(hash)),
                rule_id,
                header_failure_evidence(source, owner, hash, rule_id),
                source,
                Some(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    reason,
                ))),
            )
        }
        zakura_header_chain::HeaderFailure::Empty
        | zakura_header_chain::HeaderFailure::Oversized { .. } => {
            zakura_header_chain::HeaderChainError::malformed_protocol(
                zakura_header_chain::ErrorSubject::Request {
                    source,
                    request_id: owner.request_id(),
                },
                zakura_header_chain::RuleId::new("LC-WIRE-08"),
                source,
                None,
            )
        }
        zakura_header_chain::HeaderFailure::InvalidLease => {
            zakura_header_chain::HeaderChainError::stale_target(
                zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
            )
        }
        zakura_header_chain::HeaderFailure::ClockRange => {
            zakura_header_chain::HeaderChainError::local_resource(
                zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
                Some(Box::new(zakura_header_chain::HeaderFailure::ClockRange)),
            )
        }
    }
}

fn classify_body_size_hint_failure(
    error: zakura_header_chain::TransitionTypeError,
    hash: block::Hash,
    source: zakura_header_chain::SourceId,
) -> zakura_header_chain::HeaderChainError {
    zakura_header_chain::HeaderChainError::malformed_protocol(
        zakura_header_chain::ErrorSubject::Header(zakura_header_chain::HeaderId::new(hash)),
        zakura_header_chain::RuleId::new("LC-WIRE-13"),
        source,
        Some(Box::new(error)),
    )
}

/// Reads the validation lease anchored at `hash`, within the driver timeout.
/// `Err` describes a failed or timed-out read.
async fn read_validation_lease<ReadState>(
    read_state: ReadState,
    hash: block::Hash,
) -> Result<Option<zakura_header_chain::ValidationLease>, String>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::HeaderValidationLease { parent_hash: hash }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::HeaderValidationLease(lease))) => Ok(lease),
        failure => Err(format!("{failure:?}")),
    }
}

async fn read_retained_frontier<ReadState>(
    read_state: ReadState,
    hash: block::Hash,
) -> Result<Option<zakura_header_chain::Frontier>, PortError>
where
    ReadState: Service<
        zakura_state::ReadRequest,
        Response = zakura_state::ReadResponse,
        Error = zakura_state::BoxError,
    >,
{
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::RetainedHeaderFrontier { hash }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::RetainedHeaderFrontier(frontier))) => Ok(frontier),
        Ok(Err(error)) => Err(PortError::Unavailable {
            source: Some(Arc::from(error)),
        }),
        Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
        Err(_) => Err(PortError::Timeout),
    }
}

/// An exact header that state already retains.
fn already_known(frontier: zakura_header_chain::Frontier) -> port::ExactHeaderAdmission {
    port::ExactHeaderAdmission::Admitted {
        height: frontier.height,
        already_known: true,
    }
}

#[allow(clippy::too_many_arguments)]
async fn prepare_header_target<ReadState>(
    read_state: ReadState,
    adapter_key: port::AdapterKey,
    request: port::PrepareHeaderTarget,
) -> port::PrepareHeaderTargetReply
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    let lease = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::HeaderValidationLease {
            parent_hash: request.common_ancestor.hash,
        }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::HeaderValidationLease(Some(lease)))) => lease,
        Ok(Ok(zakura_state::ReadResponse::HeaderValidationLease(None))) => {
            return Err(Arc::new(
                zakura_header_chain::HeaderChainError::stale_target(
                    zakura_header_chain::ErrorSubject::Branch(
                        request.owner.header_authority().branch,
                    ),
                ),
            ));
        }
        Ok(Ok(_)) => {
            return Err(Arc::new(
                zakura_header_chain::HeaderChainError::local_resource(
                    zakura_header_chain::ErrorSubject::Branch(
                        request.owner.header_authority().branch,
                    ),
                    None,
                ),
            ));
        }
        Ok(Err(error)) => {
            return Err(Arc::new(
                zakura_header_chain::HeaderChainError::local_resource(
                    zakura_header_chain::ErrorSubject::Branch(
                        request.owner.header_authority().branch,
                    ),
                    Some(error),
                ),
            ));
        }
        Err(_) => {
            return Err(Arc::new(
                zakura_header_chain::HeaderChainError::local_resource(
                    zakura_header_chain::ErrorSubject::Branch(
                        request.owner.header_authority().branch,
                    ),
                    None,
                ),
            ));
        }
    };

    prepare_header_target_with_lease(adapter_key, request, lease).await
}

async fn prepare_header_target_with_lease(
    adapter_key: port::AdapterKey,
    request: port::PrepareHeaderTarget,
    lease: zakura_header_chain::ValidationLease,
) -> port::PrepareHeaderTargetReply {
    let port::PrepareHeaderTarget {
        source,
        owner,
        common_ancestor,
        target,
        entries,
        completion,
    } = request;
    if lease.parent() != common_ancestor {
        return Err(Arc::new(
            zakura_header_chain::HeaderChainError::stale_target(
                zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
            ),
        ));
    }
    let entries = entries.into_vec();

    let prepared = tokio::task::spawn_blocking(move || {
        let rules =
            zakura_header_chain::HeaderRules::for_validation_lease(&lease).map_err(|error| {
                Arc::new(zakura_header_chain::HeaderChainError::unknown_anchor(
                    zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
                    Some(Box::new(error)),
                ))
            })?;
        let headers: Vec<_> = entries.iter().map(|entry| entry.header.clone()).collect();
        let batch = zakura_header_chain::prepare_headers(
            zakura_header_chain::HeaderBatchInput::new(&headers),
            common_ancestor,
            &rules,
            &zakura_header_chain::SystemClock,
        )
        .map_err(|error| {
            Arc::new(classify_header_preparation_failure(
                error, &entries, source, owner,
            ))
        })?;
        let mut aux = Vec::with_capacity(entries.len());
        for (entry, prepared) in entries.iter().zip(batch.headers()) {
            let body_size =
                zakura_header_chain::BodySizeHint::new(entry.body_size).map_err(|error| {
                    Arc::new(classify_body_size_hint_failure(
                        error,
                        prepared.hash,
                        source,
                    ))
                })?;
            aux.push(zakura_header_chain::AuxDelivery::new(
                header_aux_delivery_id(source, owner, prepared.hash),
                prepared.hash,
                source,
                owner,
                body_size,
                entry.tree_aux,
            ));
        }
        Ok::<_, Arc<zakura_header_chain::HeaderChainError>>((batch, aux))
    })
    .await;
    let (batch, aux) = match prepared {
        Ok(Ok(prepared)) => prepared,
        Ok(Err(error)) => return Err(error),
        Err(error) => {
            return Err(Arc::new(
                zakura_header_chain::HeaderChainError::local_resource(
                    zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
                    Some(Box::new(error)),
                ),
            ));
        }
    };

    Ok(port::PreparedHeaderTarget::from_insert(
        &adapter_key,
        Box::new(zakura_header_chain::InsertHeaders {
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

/// Applies a prepared header target to state's header chain.
///
/// Headers that state accepts just above the verified tip get a claim in `announcement_claims`, so
/// their blocks keep the place in receipt order they had when this apply started.
async fn apply_header_target<State>(
    state: State,
    authority: zakura_state::HeaderChainBodyEvidenceAuthority,
    adapter_key: port::AdapterKey,
    announcement_claims: zakura_consensus::AnnouncementClaims,
    selected_chain: tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
    target: port::PreparedHeaderTarget,
) -> port::ApplyHeaderTargetReply
where
    State: Service<
            zakura_state::Request,
            Response = zakura_state::Response,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    State::Future: Send + 'static,
{
    let owner = target.owner();
    let insert = target.into_insert(&adapter_key).map_err(|_| {
        Arc::new(zakura_header_chain::HeaderChainError::stale_target(
            zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
        ))
    })?;
    let (owner, source, target_tip_hash) = (insert.owner, insert.source, insert.target_tip_hash);
    // Reserved before the wait on the state writer, so a body that reaches the verifier during
    // that wait, the block's own or a rival's, is ranked by when this header arrived. Only the
    // lab checks this ordering end to end; the claim API tests cover the reservation itself.
    let claims = begin_announcement_claims(&announcement_claims, &selected_chain, &insert.batch);
    let prepared = authority.from_registered_header_attempt(insert);
    match wait_for_header_target_apply(
        owner,
        state.oneshot(zakura_state::Request::ApplyHeaderChainInsert { prepared }),
    )
    .await
    {
        Ok(zakura_state::Response::HeaderChainInsertApplied(
            zakura_header_chain::ApplyResult::Committed
            | zakura_header_chain::ApplyResult::NoChange(_),
        )) => {
            // State has now checked the contextual difficulty and time rules, the last header
            // rules, so the claims are kept. NoChange includes a header the chain evicted at
            // once, whose claim then holds a table slot until the tip passes it. Any other
            // outcome removes the claims.
            if let Some(claims) = claims {
                claims.commit();
            }
            Ok(port::ApplyHeaderTargetOutcome::Applied)
        }
        Ok(zakura_state::Response::HeaderChainInsertApplied(
            zakura_header_chain::ApplyResult::ResourceStalled(receipt),
        )) => Ok(port::ApplyHeaderTargetOutcome::ResourceStalled(receipt)),
        Ok(zakura_state::Response::HeaderChainInsertApplied(
            zakura_header_chain::ApplyResult::Stale(_),
        )) => Err(Arc::new(
            zakura_header_chain::HeaderChainError::stale_target(
                zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
            ),
        )),
        Ok(response) => Err(header_target_apply_failure(
            owner,
            "unexpected_response",
            Some(Box::new(std::io::Error::other(format!(
                "unexpected state response: {response:?}"
            )))),
        )),
        Err(error) => Err(classify_header_apply_failure(
            error,
            source,
            owner,
            target_tip_hash,
        )),
    }
}

/// Reserves a place in receipt order for each header of `batch` that is valid now and just
/// above the verified tip.
///
/// Returns `None` until state has published a header-chain snapshot, because the verified tip
/// is unknown before that.
fn begin_announcement_claims(
    announcement_claims: &zakura_consensus::AnnouncementClaims,
    selected_chain: &tokio::sync::watch::Receiver<Option<zakura_header_chain::EngineSnapshot>>,
    batch: &zakura_header_chain::PreparedHeaderBatch,
) -> Option<zakura_consensus::PendingClaims> {
    let verified_tip = selected_chain
        .borrow()
        .as_ref()?
        .frontiers
        .verified_best
        .height;
    // A header deferred for its future timestamp is not valid yet, so it gets no claim.
    let valid_now = batch
        .headers()
        .iter()
        .filter(|header| header.validation == zakura_header_chain::HeaderValidationState::Valid)
        .map(|header| (header.hash, header.height));
    Some(announcement_claims.begin(valid_now, verified_tip))
}

/// Classify state's refusal of a prepared header target.
///
/// Only a contextual difficulty or time failure is the supplying peer's. The
/// session reader and `prepare_headers` already checked everything else that
/// the peer's headers control, so any other refusal, such as a pruned parent
/// or a stale preparation, is local.
fn classify_header_apply_failure(
    error: zakura_state::BoxError,
    source: zakura_header_chain::SourceId,
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    target_tip_hash: block::Hash,
) -> Arc<zakura_header_chain::HeaderChainError> {
    use zakura_header_chain::{
        HeaderValidationCheck, HeaderValidationSource, HeaderViolation, InvalidTransitionEvidence,
        TransitionFailure,
    };

    match transition_failure(error.as_ref()) {
        Some(TransitionFailure::AuxiliaryLimitExceeded) => Arc::new(
            zakura_header_chain::HeaderChainError::auxiliary_capacity(Some(error)),
        ),
        Some(TransitionFailure::InvalidEvidence(InvalidTransitionEvidence::Header(
            HeaderViolation::Validation {
                source: HeaderValidationSource::Prepared,
                check: HeaderValidationCheck::ContextualValidation,
            },
        ))) => {
            let rule = zakura_header_chain::HeaderRule::ContextualDifficultyAndTime.rule_ids()[0];
            Arc::new(zakura_header_chain::HeaderChainError::invalid_header(
                zakura_header_chain::ErrorSubject::Branch(owner.header_authority().branch),
                rule,
                header_failure_evidence(source, owner, target_tip_hash, rule),
                source,
                Some(error),
            ))
        }
        _ => header_target_apply_failure(owner, "state_error", Some(error)),
    }
}

/// Return the planner failure in `error`'s source chain, if state's
/// transition planner refused the request.
fn transition_failure<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a zakura_header_chain::TransitionFailure> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(failure) = error.downcast_ref() {
            return Some(failure);
        }
        current = error.source();
    }
    None
}

async fn wait_for_header_target_apply<F>(
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    apply: F,
) -> Result<zakura_state::Response, zakura_state::BoxError>
where
    F: Future<Output = Result<zakura_state::Response, zakura_state::BoxError>>,
{
    let started = tokio::time::Instant::now();
    tokio::pin!(apply);
    loop {
        match tokio::time::timeout(ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT, &mut apply).await {
            Ok(result) => return result,
            Err(_) => {
                let header_owner = owner.header_authority();
                metrics::counter!(
                    "sync.header.port.stall.total",
                    "operation" => "apply_target",
                )
                .increment(1);
                tracing::warn!(
                    operation = "apply_target",
                    session_id = owner.session_id(),
                    request_id = owner.request_id().get(),
                    header_generation = header_owner.header_generation.get(),
                    branch = ?header_owner.branch,
                    elapsed = ?started.elapsed(),
                    "header target apply remains pending after a diagnostic interval"
                );
            }
        }
    }
}

fn header_target_apply_failure(
    owner: zakura_header_chain::HeaderSyncWorkOwner,
    reason: &'static str,
    source: Option<zakura_state::BoxError>,
) -> Arc<zakura_header_chain::HeaderChainError> {
    let branch = owner.header_authority().branch;
    metrics::counter!(
        "sync.header.port.failure.total",
        "operation" => "apply_target",
        "reason" => reason,
    )
    .increment(1);
    tracing::warn!(
        reason,
        ?branch,
        error = ?source.as_deref(),
        "failed to apply a prepared header target through state"
    );
    Arc::new(zakura_header_chain::HeaderChainError::local_resource(
        zakura_header_chain::ErrorSubject::Branch(branch),
        source,
    ))
}

async fn acquire_header_path<ReadState>(
    read_state: ReadState,
    adapter_key: port::AdapterKey,
    request: port::AcquirePath,
) -> Result<port::AcquirePathReply, PortError>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    let port::AcquirePath {
        source,
        session_id,
        scope,
        target_tip_hash,
        locator_hashes,
    } = request;
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::AcquireRetainedHeaderPath {
            peer: source,
            session_id,
            target_tip_hash,
            scope,
            locator_hashes,
        }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::RetainedHeaderPathLease(outcome))) => match outcome {
            zakura_state::RetainedPathLeaseOutcome::Acquired(lease) => Ok(
                port::AcquirePathReply::Acquired(Box::new(port::RetainedHeaderPath::from_adapter(
                    &adapter_key,
                    lease.lease_id,
                    source,
                    session_id,
                    lease.common_ancestor,
                    lease.target,
                    lease.scope,
                    lease.walked,
                ))),
            ),
            zakura_state::RetainedPathLeaseOutcome::TargetNotRetained { walked } => {
                Ok(port::AcquirePathReply::TargetNotRetained { walked })
            }
            zakura_state::RetainedPathLeaseOutcome::NoLocatorIntersection { walked } => {
                Ok(port::AcquirePathReply::NoLocatorIntersection { walked })
            }
            zakura_state::RetainedPathLeaseOutcome::HistoryPruned { walked } => {
                Ok(port::AcquirePathReply::HistoryPruned { walked })
            }
            zakura_state::RetainedPathLeaseOutcome::Busy => Ok(port::AcquirePathReply::Busy),
            zakura_state::RetainedPathLeaseOutcome::CapacityBusy(signal) => {
                Ok(port::AcquirePathReply::CapacityBusy(signal))
            }
        },
        Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => Err(PortError::Unavailable {
            source: Some(Arc::from(error)),
        }),
        Err(_) => Err(PortError::Timeout),
    }
}

async fn read_header_path<ReadState>(
    read_state: ReadState,
    adapter_key: port::AdapterKey,
    network: zakura_chain::parameters::Network,
    path: port::RetainedHeaderPath,
    request: port::ReadPath,
) -> Result<port::ReadPathReply, PortError>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    let Some((lease_id, source, session_id)) = path.adapter_identity(&adapter_key) else {
        return Err(PortError::Unavailable { source: None });
    };
    let port::ReadPath {
        after_hash,
        max_header_count,
        want_tree_aux,
    } = request;
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::ReadRetainedHeaderPath {
                peer: source,
                session_id,
                lease_id,
                scope: path.scope,
                after_hash,
                max_count: max_header_count,
            }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::RetainedHeaderPathPage(
            zakura_state::RetainedPathReadOutcome::Page(page),
        ))) => {
            let finalized_body_sizes =
                finalized_body_sizes_for_page(read_state.clone(), &page.headers).await;
            let finalized_tree_aux = if want_tree_aux {
                finalized_tree_aux_for_page(
                    read_state,
                    &network,
                    page.common_ancestor,
                    &page.headers,
                )
                .await?
            } else {
                vec![None; page.headers.len()]
            };
            Ok(port::ReadPathReply::Page(Box::new(
                port::RetainedHeaderPathPage {
                    common_ancestor: page.common_ancestor,
                    target: page.target,
                    scope: page.scope,
                    headers: page.headers,
                    aux_deliveries: page.aux_deliveries,
                    finalized_tree_aux,
                    finalized_body_sizes,
                    complete: page.complete,
                },
            )))
        }
        Ok(Ok(zakura_state::ReadResponse::RetainedHeaderPathPage(
            zakura_state::RetainedPathReadOutcome::Unavailable,
        ))) => Ok(port::ReadPathReply::Unavailable),
        Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => Err(PortError::Unavailable {
            source: Some(Arc::from(error)),
        }),
        Err(_) => Err(PortError::Timeout),
    }
}

/// Committed serialized sizes for a retained page's headers, looked up by header hash
/// through [`zakura_state::ReadRequest::BlockSizesByHash`], parallel to `headers`. Zero
/// sizes are treated as unknown so the wire keeps its "0 = unknown" meaning. A failed or
/// misaligned read degrades to unknown sizes: the sizes are scheduling advice and must never
/// make a servable page unavailable.
async fn finalized_body_sizes_for_page<ReadState>(
    read_state: ReadState,
    headers: &[Arc<block::Header>],
) -> Vec<Option<NonZeroU32>>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    if headers.is_empty() {
        return Vec::new();
    }
    let hashes: Vec<block::Hash> = headers.iter().map(|header| header.hash()).collect();
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::BlockSizesByHash { hashes }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::BlockSizesByHash(sizes)))
            if sizes.len() == headers.len() =>
        {
            sizes
                .into_iter()
                .map(|size| size.and_then(NonZeroU32::new))
                .collect()
        }
        Ok(Ok(zakura_state::ReadResponse::BlockSizesByHash(sizes))) => {
            let error_or_reason = format!(
                "state returned {} body sizes for {} headers",
                sizes.len(),
                headers.len()
            );
            tracing::debug!(
                ?error_or_reason,
                "finalized body sizes unavailable; serving unknown sizes"
            );
            vec![None; headers.len()]
        }
        Ok(Ok(response)) => {
            let error_or_reason = format!("unexpected state response: {response:?}");
            tracing::debug!(
                ?error_or_reason,
                "finalized body sizes unavailable; serving unknown sizes"
            );
            vec![None; headers.len()]
        }
        Ok(Err(error)) => {
            let error_or_reason = error;
            tracing::debug!(
                ?error_or_reason,
                "finalized body sizes unavailable; serving unknown sizes"
            );
            vec![None; headers.len()]
        }
        Err(error) => {
            let error_or_reason = error;
            tracing::debug!(
                ?error_or_reason,
                "finalized body sizes unavailable; serving unknown sizes"
            );
            vec![None; headers.len()]
        }
    }
}

async fn finalized_tree_aux_for_page<ReadState>(
    read_state: ReadState,
    network: &zakura_chain::parameters::Network,
    common_ancestor: zakura_header_chain::Frontier,
    headers: &[Arc<block::Header>],
) -> Result<Vec<Option<zakura_header_chain::TreeAuxRecordV1>>, PortError>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Clone
        + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    let header_count = headers.len();
    let empty = || vec![None; header_count];
    let Ok(count) = u32::try_from(header_count) else {
        return Ok(empty());
    };
    if count == 0 {
        return Ok(Vec::new());
    }
    let Ok(start_height) = common_ancestor.height.next() else {
        return Ok(empty());
    };
    let finalized_height = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::FinalizedTip),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::FinalizedTip(Some((height, _))))) => height,
        Ok(Ok(zakura_state::ReadResponse::FinalizedTip(None))) => return Ok(empty()),
        Ok(Ok(_)) => return Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => {
            return Err(PortError::Unavailable {
                source: Some(Arc::from(error)),
            })
        }
        Err(_) => return Err(PortError::Timeout),
    };
    let Some(finalized_count) = finalized_height
        .0
        .checked_sub(start_height.0)
        .and_then(|distance| distance.checked_add(1))
        .map(|available| available.min(count))
    else {
        return Ok(empty());
    };

    // A lease can outlive a branch change. Match the last finalized header in
    // this linked page before attaching canonical roots looked up by height.
    let last_index =
        usize::try_from(finalized_count - 1).expect("a page count fits usize on supported targets");
    let last_height = block::Height(
        start_height
            .0
            .checked_add(finalized_count - 1)
            .expect("the finalized prefix ends at or below the finalized height"),
    );
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state
            .clone()
            .oneshot(zakura_state::ReadRequest::BestChainBlockHash(last_height)),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::BlockHash(Some(hash))))
            if hash == headers[last_index].hash() => {}
        Ok(Ok(zakura_state::ReadResponse::BlockHash(_))) => return Ok(empty()),
        Ok(Ok(_)) => return Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => {
            return Err(PortError::Unavailable {
                source: Some(Arc::from(error)),
            })
        }
        Err(_) => return Err(PortError::Timeout),
    }

    let roots = match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::BlockRoots {
            start_height,
            count: finalized_count,
        }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::BlockRoots(roots))) => roots,
        Ok(Ok(_)) => return Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => {
            return Err(PortError::Unavailable {
                source: Some(Arc::from(error)),
            })
        }
        Err(_) => return Err(PortError::Timeout),
    };
    if !block_roots_cover_range(start_height, finalized_count, &roots) {
        return Ok(empty());
    }

    let mut records: Vec<_> = roots
        .into_iter()
        .map(|roots| Some(finalized_tree_aux_record(roots, network)))
        .collect();
    records.resize(header_count, None);
    Ok(records)
}

fn finalized_tree_aux_record(
    roots: BlockCommitmentRoots,
    network: &zakura_chain::parameters::Network,
) -> zakura_header_chain::TreeAuxRecordV1 {
    use zakura_chain::parameters::NetworkUpgrade;

    let nu5_active = NetworkUpgrade::Nu5
        .activation_height(network)
        .is_some_and(|height| roots.height >= height);
    let nu6_3_active = NetworkUpgrade::Nu6_3
        .activation_height(network)
        .is_some_and(|height| roots.height >= height);

    zakura_header_chain::TreeAuxRecordV1 {
        height: roots.height,
        sapling_root: roots.sapling_root,
        orchard_root: if nu5_active {
            roots.orchard_root
        } else {
            zakura_chain::orchard::tree::NoteCommitmentTree::default().root()
        },
        ironwood_root: if nu6_3_active {
            roots.ironwood_root
        } else {
            zakura_chain::ironwood::tree::NoteCommitmentTree::default().root()
        },
        sapling_tx_count: roots.sapling_tx,
        orchard_tx_count: if nu5_active { roots.orchard_tx } else { 0 },
        ironwood_tx_count: if nu6_3_active { roots.ironwood_tx } else { 0 },
        auth_data_root: if nu5_active {
            roots.auth_data_root
        } else {
            [0; 32].into()
        },
    }
}

async fn release_header_path<ReadState>(
    read_state: ReadState,
    adapter_key: port::AdapterKey,
    path: port::RetainedHeaderPath,
) -> Result<(), PortError>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    let Some((lease_id, source, session_id)) = path.adapter_identity(&adapter_key) else {
        return Err(PortError::Unavailable { source: None });
    };
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::ReleaseRetainedHeaderPath {
            peer: source,
            session_id,
            lease_id,
            scope: path.scope,
        }),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(PortError::Unavailable {
            source: Some(Arc::from(error)),
        }),
        Err(_) => Err(PortError::Timeout),
    }
}

/// Ask state whether its selected header chain contains `hash`, within the
/// driver deadline.
async fn selected_chain_contains<ReadState>(
    read_state: ReadState,
    hash: block::Hash,
) -> Result<port::SelectedChainMembership, PortError>
where
    ReadState: Service<
            zakura_state::ReadRequest,
            Response = zakura_state::ReadResponse,
            Error = zakura_state::BoxError,
        > + Send
        + 'static,
    ReadState::Future: Send + 'static,
{
    match tokio::time::timeout(
        ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT,
        read_state.oneshot(zakura_state::ReadRequest::SelectedChainMembership { hash }),
    )
    .await
    {
        Ok(Ok(zakura_state::ReadResponse::SelectedChainMembership(membership))) => Ok(membership),
        Ok(Ok(_)) => Err(PortError::Unavailable { source: None }),
        Ok(Err(error)) => Err(PortError::Unavailable {
            source: Some(Arc::from(error)),
        }),
        Err(_) => Err(PortError::Timeout),
    }
}

#[cfg(test)]
fn source_id(peer: &ZakuraPeerId) -> zakura_header_chain::SourceId {
    zakura_header_chain::SourceId::from_digest(peer.digest())
}

#[cfg(test)]
pub(crate) mod engine_comparison;

#[cfg(test)]
mod tests {
    use std::{future::pending, num::NonZeroU64};

    use zakura_chain::block::genesis::regtest_genesis_block;

    use super::*;

    fn owner() -> zakura_header_chain::HeaderSyncWorkOwner {
        zakura_header_chain::HeaderWorkAuthority {
            header_generation: zakura_header_chain::HeaderGeneration::new(2),
            branch: zakura_header_chain::BranchId::new(block::Hash([1; 32]), block::Hash([2; 32])),
        }
        .bind(
            3,
            NonZeroU64::new(4).expect("the fixture request ID is nonzero"),
        )
        .into()
    }

    fn pending_read_state() -> tower::util::BoxCloneService<
        zakura_state::ReadRequest,
        zakura_state::ReadResponse,
        zakura_state::BoxError,
    > {
        tower::service_fn(|_: zakura_state::ReadRequest| async {
            pending::<Result<zakura_state::ReadResponse, zakura_state::BoxError>>().await
        })
        .boxed_clone()
    }

    #[tokio::test]
    async fn runtime_wait_uses_explicit_attachment_state_without_height_inference() {
        use zakura_node_services::sync_lifecycle::{
            HeaderRuntimeDetachedReason, HeaderRuntimeStatus, LifecycleEpoch,
        };

        let (_detached_tx, mut detached) =
            tokio::sync::watch::channel(HeaderRuntimeStatus::Detached {
                epoch: LifecycleEpoch::INITIAL,
                reason: HeaderRuntimeDetachedReason::AwaitingSemanticHandoff,
            });
        wait_for_header_runtime(&mut detached)
            .await
            .expect("detached checkpoint bootstrap starts without waiting");

        let (pending_tx, mut pending) =
            tokio::sync::watch::channel(HeaderRuntimeStatus::Detached {
                epoch: LifecycleEpoch::INITIAL,
                reason: HeaderRuntimeDetachedReason::AttachmentPending,
            });
        let pending_wait = wait_for_header_runtime(&mut pending);
        tokio::pin!(pending_wait);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut pending_wait)
                .await
                .is_err(),
            "a durable restart must not pass startup while attachment remains pending",
        );
        pending_tx
            .send(HeaderRuntimeStatus::Ready {
                epoch: LifecycleEpoch::new(1),
            })
            .expect("the pending runtime status receiver remains live");
        pending_wait
            .await
            .expect("the durable restart proceeds after explicit readiness");

        let (_failed_tx, mut failed) = tokio::sync::watch::channel(HeaderRuntimeStatus::Failed {
            epoch: LifecycleEpoch::new(1),
            error: "fixture reconstruction failed".into(),
        });
        assert!(wait_for_header_runtime(&mut failed).await.is_err());

        let (_ready_tx, mut ready) = tokio::sync::watch::channel(HeaderRuntimeStatus::Ready {
            epoch: LifecycleEpoch::new(1),
        });
        wait_for_header_runtime(&mut ready)
            .await
            .expect("an already-ready restart never waits");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn durable_snapshot_startup_wait_outlives_driver_request_deadline() {
        let (_status_sender, mut status) = tokio::sync::watch::channel(
            zakura_node_services::sync_lifecycle::HeaderRuntimeStatus::Reconstructing {
                epoch: zakura_node_services::sync_lifecycle::LifecycleEpoch::new(1),
                progress:
                    zakura_node_services::sync_lifecycle::HeaderReconstructionProgress::STARTING,
            },
        );

        let early_result = tokio::time::timeout(
            ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT + std::time::Duration::from_secs(1),
            wait_for_header_runtime(&mut status),
        )
        .await;

        assert!(
            early_result.is_err(),
            "full-state reconstruction must not inherit the ordinary driver request deadline"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn attachment_pending_has_no_completion_deadline() {
        use zakura_node_services::sync_lifecycle::{
            HeaderRuntimeDetachedReason, HeaderRuntimeStatus, LifecycleEpoch,
        };

        let (status_sender, mut status) =
            tokio::sync::watch::channel(HeaderRuntimeStatus::Detached {
                epoch: LifecycleEpoch::new(1),
                reason: HeaderRuntimeDetachedReason::AttachmentPending,
            });
        let waiter = tokio::spawn(async move { wait_for_header_runtime(&mut status).await });

        tokio::task::yield_now().await;
        tokio::time::advance(std::time::Duration::from_secs(2 * 30 + 1)).await;
        assert!(
            !waiter.is_finished(),
            "periodic attachment diagnostics must not turn the startup wait into a failure"
        );
        status_sender
            .send(HeaderRuntimeStatus::Ready {
                epoch: LifecycleEpoch::new(1),
            })
            .expect("the attachment waiter remains subscribed");
        waiter
            .await
            .expect("the waiter task remains live")
            .expect("readiness completes the unbounded attachment wait");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn reconstruction_has_no_completion_deadline() {
        use zakura_node_services::sync_lifecycle::{HeaderRuntimeStatus, LifecycleEpoch};

        let (status_sender, mut status) =
            tokio::sync::watch::channel(HeaderRuntimeStatus::Reconstructing {
                epoch: LifecycleEpoch::new(1),
                progress:
                    zakura_node_services::sync_lifecycle::HeaderReconstructionProgress::STARTING,
            });
        let waiter = tokio::spawn(async move { wait_for_header_runtime(&mut status).await });

        tokio::time::advance(std::time::Duration::from_secs(16 * 60)).await;
        assert!(
            !waiter.is_finished(),
            "diagnostics must never abort reconstruction"
        );
        status_sender
            .send(HeaderRuntimeStatus::Ready {
                epoch: LifecycleEpoch::new(1),
            })
            .expect("the reconstruction waiter remains subscribed");
        waiter
            .await
            .expect("the waiter task remains live")
            .expect("readiness completes the unbounded wait");
    }

    fn two_page_headers() -> [Arc<block::Header>; 2] {
        let mut first = *regtest_genesis_block().header;
        first.previous_block_hash = block::Hash([0; 32]);
        let first = Arc::new(first);
        let mut second = *first;
        second.previous_block_hash = first.hash();
        [first, Arc::new(second)]
    }

    #[tokio::test]
    async fn finalized_pages_load_contiguous_tree_aux_from_state() {
        let roots = |height| BlockCommitmentRoots {
            height,
            sapling_root: Default::default(),
            orchard_root: Default::default(),
            ironwood_root: Default::default(),
            sapling_tx: u64::from(height.0),
            orchard_tx: 0,
            ironwood_tx: 0,
            auth_data_root: [9; 32].into(),
        };
        let headers = two_page_headers();
        let hashes = headers.each_ref().map(|header| header.hash());
        let read_state = tower::service_fn(move |request| async move {
            Ok::<_, zakura_state::BoxError>(match request {
                zakura_state::ReadRequest::FinalizedTip => {
                    zakura_state::ReadResponse::FinalizedTip(Some((
                        block::Height(2),
                        block::Hash([2; 32]),
                    )))
                }
                zakura_state::ReadRequest::BestChainBlockHash(height) => {
                    let index = usize::try_from(height.0 - 1).expect("fixture heights fit usize");
                    zakura_state::ReadResponse::BlockHash(Some(hashes[index]))
                }
                zakura_state::ReadRequest::BlockRoots {
                    start_height,
                    count,
                } => {
                    assert_eq!(start_height, block::Height(1));
                    assert_eq!(count, 2);
                    zakura_state::ReadResponse::BlockRoots(vec![
                        roots(block::Height(1)),
                        roots(block::Height(2)),
                    ])
                }
                request => panic!("unexpected finalized-page state request: {request:?}"),
            })
        });

        let records = finalized_tree_aux_for_page(
            read_state,
            &zakura_chain::parameters::Network::Mainnet,
            zakura_header_chain::Frontier::new(block::Height(0), block::Hash([0; 32])),
            &headers,
        )
        .await
        .expect("the finalized roots are available");

        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0]
                .expect("height one has a finalized root record")
                .height,
            block::Height(1)
        );
        assert_eq!(
            records[1]
                .expect("height two has a finalized root record")
                .sapling_tx_count,
            2
        );
    }

    #[tokio::test]
    async fn mixed_pages_load_tree_aux_for_the_finalized_prefix() {
        let headers = two_page_headers();
        let hashes = headers.each_ref().map(|header| header.hash());
        let read_state = tower::service_fn(move |request| async move {
            Ok::<_, zakura_state::BoxError>(match request {
                zakura_state::ReadRequest::FinalizedTip => {
                    zakura_state::ReadResponse::FinalizedTip(Some((
                        block::Height(1),
                        block::Hash([1; 32]),
                    )))
                }
                zakura_state::ReadRequest::BestChainBlockHash(height) => {
                    let index = usize::try_from(height.0 - 1).expect("fixture heights fit usize");
                    zakura_state::ReadResponse::BlockHash(Some(hashes[index]))
                }
                zakura_state::ReadRequest::BlockRoots {
                    start_height,
                    count,
                } => {
                    assert_eq!(start_height, block::Height(1));
                    assert_eq!(count, 1);
                    zakura_state::ReadResponse::BlockRoots(vec![BlockCommitmentRoots {
                        height: block::Height(1),
                        sapling_root: Default::default(),
                        orchard_root: Default::default(),
                        ironwood_root: Default::default(),
                        sapling_tx: 1,
                        orchard_tx: 0,
                        ironwood_tx: 0,
                        auth_data_root: [9; 32].into(),
                    }])
                }
                request => panic!("unexpected mixed-page state request: {request:?}"),
            })
        });

        let records = finalized_tree_aux_for_page(
            read_state,
            &zakura_chain::parameters::Network::Mainnet,
            zakura_header_chain::Frontier::new(block::Height(0), block::Hash([0; 32])),
            &headers,
        )
        .await
        .expect("the finalized prefix roots are available");

        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0]
                .expect("height one has a finalized root record")
                .height,
            block::Height(1)
        );
        assert_eq!(records[1], None);
    }

    #[tokio::test]
    async fn finalized_metadata_is_not_attached_to_a_losing_path() {
        let headers = two_page_headers();
        let read_state = tower::service_fn(move |request| async move {
            Ok::<_, zakura_state::BoxError>(match request {
                zakura_state::ReadRequest::FinalizedTip => {
                    zakura_state::ReadResponse::FinalizedTip(Some((
                        block::Height(2),
                        block::Hash([0x99; 32]),
                    )))
                }
                zakura_state::ReadRequest::BestChainBlockHash(height) => {
                    assert_eq!(height, block::Height(2));
                    zakura_state::ReadResponse::BlockHash(Some(block::Hash([0x99; 32])))
                }
                request => panic!("a losing path must not request canonical roots: {request:?}"),
            })
        });
        let records = finalized_tree_aux_for_page(
            read_state,
            &zakura_chain::parameters::Network::Mainnet,
            zakura_header_chain::Frontier::new(block::Height(0), block::Hash([0; 32])),
            &headers,
        )
        .await
        .expect("a different finalized branch is a normal absence of metadata");
        assert_eq!(records, vec![None, None]);
    }

    #[test]
    fn finalized_tree_aux_uses_empty_tree_roots_before_activation() {
        let orchard_root = zakura_chain::orchard::tree::NoteCommitmentTree::default().root();
        let ironwood_root = zakura_chain::ironwood::tree::NoteCommitmentTree::default().root();
        assert_ne!(orchard_root, Default::default());
        assert_ne!(ironwood_root, Default::default());

        let record = finalized_tree_aux_record(
            BlockCommitmentRoots {
                height: block::Height(1),
                sapling_root: Default::default(),
                orchard_root,
                ironwood_root,
                sapling_tx: 3,
                orchard_tx: 4,
                ironwood_tx: 5,
                auth_data_root: [9; 32].into(),
            },
            &zakura_chain::parameters::Network::Mainnet,
        );

        assert_eq!(record.sapling_tx_count, 3);
        assert_eq!(record.orchard_root, orchard_root);
        assert_eq!(record.orchard_tx_count, 0);
        assert_eq!(record.ironwood_root, ironwood_root);
        assert_eq!(record.ironwood_tx_count, 0);
        assert_eq!(record.auth_data_root, [0; 32].into());
        zakura_chain::parallel::commitment_aux_verify::verify_supplied_orchard_root_below_nu5(
            &zakura_chain::parameters::Network::Mainnet,
            record.height,
            &record.orchard_root,
        )
        .expect("the served pre-NU5 Orchard root passes native VCT verification");
        zakura_chain::parallel::commitment_aux_verify::verify_supplied_ironwood_root_below_nu6_3(
            &zakura_chain::parameters::Network::Mainnet,
            record.height,
            &record.ironwood_root,
        )
        .expect("the served pre-NU6.3 Ironwood root passes native VCT verification");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn wedged_state_read_returns_busy_at_the_driver_deadline() {
        let owner = owner();
        let peer = ZakuraPeerId::new(vec![7; 32]).expect("the peer identity has canonical width");
        let request = port::AcquirePath {
            source: source_id(&peer),
            session_id: owner.session_id(),
            scope: owner.header_authority(),
            target_tip_hash: owner.header_authority().branch.target_tip_hash,
            locator_hashes: vec![owner.header_authority().branch.anchor_hash],
        };
        let started = tokio::time::Instant::now();

        let result =
            acquire_header_path(pending_read_state(), port::AdapterKey::new(), request).await;

        assert!(matches!(result, Err(PortError::Timeout)));
        assert_eq!(
            tokio::time::Instant::now().duration_since(started),
            ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT
        );
    }

    #[tokio::test]
    async fn retained_path_capability_authenticates_the_state_lease_id() {
        let lease_id = 42;
        let owner = owner();
        let source = zakura_header_chain::SourceId::from_digest([7; 32]);
        let target = zakura_header_chain::Frontier::new(
            block::Height(2),
            owner.header_authority().branch.target_tip_hash,
        );
        let common_ancestor = zakura_header_chain::Frontier::new(
            block::Height(1),
            owner.header_authority().branch.anchor_hash,
        );
        let acquire_request = port::AcquirePath {
            source,
            session_id: owner.session_id(),
            scope: owner.header_authority(),
            target_tip_hash: target.hash,
            locator_hashes: vec![common_ancestor.hash],
        };
        let adapter_key = port::AdapterKey::new();
        let acquired = acquire_header_path(
            tower::service_fn(move |request| {
                assert!(matches!(
                    request,
                    zakura_state::ReadRequest::AcquireRetainedHeaderPath { .. }
                ));
                let lease = zakura_state::RetainedPathLease {
                    lease_id,
                    peer: source,
                    session_id: owner.session_id(),
                    target,
                    common_ancestor,
                    scope: owner.header_authority(),
                    idle_deadline: tokio::time::Instant::now(),
                    walked: 0,
                };
                async move {
                    Ok::<_, zakura_state::BoxError>(
                        zakura_state::ReadResponse::RetainedHeaderPathLease(
                            zakura_state::RetainedPathLeaseOutcome::Acquired(Box::new(lease)),
                        ),
                    )
                }
            }),
            adapter_key.clone(),
            acquire_request,
        )
        .await
        .expect("the fixture state service acquires a retained path");
        let port::AcquirePathReply::Acquired(path) = acquired else {
            panic!("the fixture state service grants the retained path");
        };
        assert_eq!(
            path.adapter_identity(&adapter_key),
            Some((lease_id, source, owner.session_id()))
        );

        let foreign_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = foreign_calls.clone();
        let foreign_read = read_header_path(
            tower::service_fn(move |_: zakura_state::ReadRequest| {
                calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                async move {
                    Ok::<_, zakura_state::BoxError>(zakura_state::ReadResponse::HeaderLocator(None))
                }
            }),
            port::AdapterKey::new(),
            zakura_chain::parameters::Network::Mainnet,
            (*path).clone(),
            port::ReadPath {
                after_hash: common_ancestor.hash,
                max_header_count: 1,
                want_tree_aux: true,
            },
        )
        .await;
        assert!(matches!(
            foreign_read,
            Err(PortError::Unavailable { source: None })
        ));
        assert_eq!(
            foreign_calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "a foreign retained-path capability is rejected before a state read"
        );

        let read_path = (*path).clone();
        let read = read_header_path(
            tower::service_fn(move |request| {
                let zakura_state::ReadRequest::ReadRetainedHeaderPath {
                    lease_id: requested_lease_id,
                    ..
                } = request
                else {
                    panic!("the adapter reads through the retained-path request");
                };
                assert_eq!(requested_lease_id, lease_id);
                async move {
                    Ok::<_, zakura_state::BoxError>(
                        zakura_state::ReadResponse::RetainedHeaderPathPage(
                            zakura_state::RetainedPathReadOutcome::Unavailable,
                        ),
                    )
                }
            }),
            adapter_key.clone(),
            zakura_chain::parameters::Network::Mainnet,
            read_path,
            port::ReadPath {
                after_hash: common_ancestor.hash,
                max_header_count: 1,
                want_tree_aux: true,
            },
        )
        .await
        .expect("the fixture state service reads through the retained path");
        assert!(matches!(read, port::ReadPathReply::Unavailable));

        release_header_path(
            tower::service_fn(move |request| {
                let zakura_state::ReadRequest::ReleaseRetainedHeaderPath {
                    lease_id: released_lease_id,
                    ..
                } = request
                else {
                    panic!("the adapter releases through the retained-path request");
                };
                assert_eq!(released_lease_id, lease_id);
                async move {
                    Ok::<_, zakura_state::BoxError>(zakura_state::ReadResponse::HeaderLocator(None))
                }
            }),
            adapter_key,
            *path,
        )
        .await
        .expect("the fixture state service releases the retained path");
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn header_target_apply_waits_past_diagnostic_intervals_for_terminal_result() {
        let started = tokio::time::Instant::now();
        let response = wait_for_header_target_apply(owner(), async {
            tokio::time::sleep(
                ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT * 2 + std::time::Duration::from_secs(1),
            )
            .await;
            Ok(zakura_state::Response::HeaderChainInsertApplied(
                zakura_header_chain::ApplyResult::Committed,
            ))
        })
        .await
        .expect("the accepted apply returns its terminal result after two stall intervals");

        assert!(matches!(
            response,
            zakura_state::Response::HeaderChainInsertApplied(
                zakura_header_chain::ApplyResult::Committed
            )
        ));
        assert_eq!(
            tokio::time::Instant::now().duration_since(started),
            ZAKURA_HEADER_SYNC_DRIVER_TIMEOUT * 2 + std::time::Duration::from_secs(1)
        );
    }

    #[test]
    fn header_target_apply_failure_preserves_a_state_service_error() {
        let error = header_target_apply_failure(
            owner(),
            "state_error",
            Some("fixture state apply failure".into()),
        );

        assert_eq!(
            error.category,
            zakura_header_chain::ErrorCategory::LocalResourceOrStorage
        );
        assert_eq!(
            error
                .source
                .as_ref()
                .expect("the state source is retained")
                .to_string(),
            "fixture state apply failure"
        );
    }

    /// Only a contextual failure of the peer's headers is the peer's. Every
    /// other refusal stays local, and each is found through a wrapping error.
    #[test]
    fn driver_attributes_only_contextual_apply_failures_to_the_header_peer() {
        use zakura_header_chain::{
            ErrorCategory, HeaderValidationCheck, InvalidTransitionEvidence, TransitionFailure,
        };

        #[derive(Debug)]
        struct Wrapped(zakura_header_chain::TransitionFailure);

        impl std::fmt::Display for Wrapped {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(formatter, "wrapped state error")
            }
        }

        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let source = zakura_header_chain::SourceId::from_digest([5; 32]);
        let classify = |error: zakura_state::BoxError| {
            classify_header_apply_failure(error, source, owner(), block::Hash([2; 32]))
        };

        let contextual = classify(Box::new(Wrapped(
            InvalidTransitionEvidence::prepared_header(HeaderValidationCheck::ContextualValidation)
                .into(),
        )));
        assert_eq!(contextual.category, ErrorCategory::InvalidHeader);
        assert_eq!(
            contextual.attribution,
            zakura_header_chain::Attribution::HeaderPeer(source)
        );
        assert!(
            classify(Box::new(Wrapped(TransitionFailure::AuxiliaryLimitExceeded)))
                .is_auxiliary_capacity_refusal()
        );

        for local in [
            // A parent that local retention pruned.
            TransitionFailure::Graph(zakura_header_chain::GraphError::UnknownParent {
                header: block::Hash([2; 32]),
                parent: block::Hash([1; 32]),
            }),
            TransitionFailure::StalePreparation,
            TransitionFailure::MissingDurableFacts("retained predecessor context is incomplete"),
            InvalidTransitionEvidence::prepared_header(
                HeaderValidationCheck::IncompleteDifficultyContext,
            )
            .into(),
        ] {
            let error = classify(Box::new(Wrapped(local)));
            assert_eq!(error.category, ErrorCategory::LocalResourceOrStorage);
            assert!(!error.is_automatic_header_peer_fault());
        }
        let restart = classify("header-chain writer exited".into());
        assert!(!restart.is_automatic_header_peer_fault());
    }

    /// The headers a peer serves on the Regtest genesis block, and the port that admits them
    /// over real state, whose verified tip is genesis.
    async fn claiming_port() -> (
        engine_comparison::ProductionState,
        Arc<dyn Port>,
        zakura_storage::header::fixture::HeaderFixture,
    ) {
        let state = engine_comparison::ProductionState::start().await;
        let port = state.port();
        (
            state,
            port,
            zakura_storage::header::fixture::HeaderFixture::regtest(),
        )
    }

    #[tokio::test]
    async fn applied_headers_just_above_the_verified_tip_are_claimed() {
        let (state, port, fixture) = claiming_port().await;
        let anchor = fixture.anchor();

        // A batch that reaches past the tip, as catch-up delivers.
        let near = engine_comparison::admit(&*port, anchor, &fixture.extend(anchor, 5, 0), 1).await;
        let claimed: Vec<_> = near
            .iter()
            .filter(|header| state.announcement_claims.is_claimed(header.hash))
            .map(|header| header.height)
            .collect();
        assert_eq!(claimed, [block::Height(1), block::Height(2)]);

        // A batch that starts far above the tip gets no claim at all.
        let far =
            engine_comparison::admit(&*port, near[4], &fixture.extend(near[4], 3, 0), 2).await;
        assert!(far
            .iter()
            .all(|header| !state.announcement_claims.is_claimed(header.hash)));
    }

    #[tokio::test]
    async fn a_header_that_state_refuses_at_apply_is_not_claimed() {
        let (state, port, fixture) = claiming_port().await;
        let anchor = fixture.anchor();

        // The header passes every context-free rule, but its time is not after the median time
        // of its ancestors, which only state can check.
        let mut header = *fixture.extend(anchor, 1, 0)[0];
        header.time = fixture.genesis_header().time - chrono::Duration::seconds(1);
        let header = Arc::new(header);
        let request = fixture.target_request(
            &engine_comparison::snapshot(&*port),
            anchor,
            std::slice::from_ref(&header),
            1,
        );
        let prepared = port
            .prepare_header_target(request)
            .await
            .expect("the header passes context-free validation");
        let refused = port
            .apply_header_target(prepared)
            .await
            .expect_err("state refuses a header that fails contextual validation");

        assert_eq!(
            refused.category,
            zakura_header_chain::ErrorCategory::InvalidHeader
        );
        assert!(!state.announcement_claims.is_claimed(header.hash()));
    }

    #[tokio::test]
    async fn a_header_deferred_for_its_future_timestamp_is_not_claimed() {
        let (state, port, fixture) = claiming_port().await;
        let anchor = fixture.anchor();

        let mut header = *fixture.extend(anchor, 1, 0)[0];
        header.time = chrono::Utc::now() + chrono::Duration::hours(3);
        let header = Arc::new(header);
        let request = fixture.target_request(
            &engine_comparison::snapshot(&*port),
            anchor,
            std::slice::from_ref(&header),
            1,
        );
        let prepared = port
            .prepare_header_target(request)
            .await
            .expect("a future header passes context-free validation");
        port.apply_header_target(prepared)
            .await
            .expect("state admits a future header as deferred");

        assert!(!state.announcement_claims.is_claimed(header.hash()));
    }

    #[test]
    fn driver_preserves_every_header_preparation_failure_category() {
        let source = zakura_header_chain::SourceId::from_digest([5; 32]);
        let owner = owner();
        let header = regtest_genesis_block().header.clone();
        let entries = [port::TargetEntry {
            header: header.clone(),
            body_size: 0,
            tree_aux: None,
        }];

        let invalid = classify_header_preparation_failure(
            zakura_header_chain::HeaderFailure::Invalid {
                offset: 0,
                rule: zakura_header_chain::HeaderRule::ParentLink,
                reason: "wrong parent".to_owned(),
            },
            &entries,
            source,
            owner,
        );
        assert_eq!(
            invalid.category,
            zakura_header_chain::ErrorCategory::InvalidHeader
        );
        assert_eq!(
            invalid.subject,
            zakura_header_chain::ErrorSubject::Header(zakura_header_chain::HeaderId::new(
                header.hash()
            ))
        );
        assert_eq!(
            invalid.rule,
            Some(zakura_header_chain::RuleId::new("LC-VAL-03"))
        );
        assert!(invalid.evidence.is_some());
        assert_eq!(
            invalid.attribution,
            zakura_header_chain::Attribution::HeaderPeer(source)
        );

        for (failure, expected_category, expected_attribution) in [
            (
                zakura_header_chain::HeaderFailure::Empty,
                zakura_header_chain::ErrorCategory::MalformedProtocol,
                zakura_header_chain::Attribution::HeaderPeer(source),
            ),
            (
                zakura_header_chain::HeaderFailure::InvalidLease,
                zakura_header_chain::ErrorCategory::StaleTargetOrGeneration,
                zakura_header_chain::Attribution::None,
            ),
            (
                zakura_header_chain::HeaderFailure::ClockRange,
                zakura_header_chain::ErrorCategory::LocalResourceOrStorage,
                zakura_header_chain::Attribution::None,
            ),
        ] {
            let error = classify_header_preparation_failure(failure, &entries, source, owner);
            assert_eq!(error.category, expected_category);
            assert_eq!(error.attribution, expected_attribution);
        }
    }

    #[test]
    fn oversized_body_hint_is_malformed_metadata_not_an_invalid_header() {
        let source = zakura_header_chain::SourceId::from_digest([6; 32]);
        let hash = block::Hash([7; 32]);
        let error = classify_body_size_hint_failure(
            zakura_header_chain::BodySizeHint::new(2_000_001)
                .expect_err("the fixture exceeds the canonical body-size hint limit"),
            hash,
            source,
        );

        assert_eq!(
            error.category,
            zakura_header_chain::ErrorCategory::MalformedProtocol
        );
        assert_ne!(
            error.category,
            zakura_header_chain::ErrorCategory::InvalidHeader
        );
        assert_eq!(
            error.subject,
            zakura_header_chain::ErrorSubject::Header(zakura_header_chain::HeaderId::new(hash))
        );
        assert_eq!(
            error.rule,
            Some(zakura_header_chain::RuleId::new("LC-WIRE-13"))
        );
        assert_eq!(
            error.attribution,
            zakura_header_chain::Attribution::HeaderPeer(source)
        );
    }

    #[tokio::test]
    async fn finalized_body_sizes_follow_the_state_reply_and_drop_zero_sizes() {
        let genesis = regtest_genesis_block().header.clone();
        let mut sibling = *genesis;
        sibling.nonce.0[0] = sibling.nonce.0[0].wrapping_add(1);
        let headers: Vec<Arc<block::Header>> = vec![genesis, Arc::new(sibling)];
        let expected_hashes: Vec<block::Hash> =
            headers.iter().map(|header| header.hash()).collect();
        let read_state = tower::service_fn(move |request| {
            let expected_hashes = expected_hashes.clone();
            async move {
                Ok::<_, zakura_state::BoxError>(match request {
                    zakura_state::ReadRequest::BlockSizesByHash { hashes } => {
                        assert_eq!(hashes, expected_hashes);
                        zakura_state::ReadResponse::BlockSizesByHash(vec![Some(1_500), Some(0)])
                    }
                    request => panic!("unexpected body-size state request: {request:?}"),
                })
            }
        });

        let sizes = finalized_body_sizes_for_page(read_state, &headers).await;

        assert_eq!(sizes, vec![NonZeroU32::new(1_500), None]);
    }

    #[tokio::test]
    async fn finalized_body_sizes_degrade_to_unknown_on_a_misaligned_state_reply() {
        let headers = vec![regtest_genesis_block().header.clone()];
        let read_state = tower::service_fn(move |_: zakura_state::ReadRequest| async move {
            Ok::<_, zakura_state::BoxError>(
                zakura_state::ReadResponse::BlockSizesByHash(Vec::new()),
            )
        });

        let sizes = finalized_body_sizes_for_page(read_state, &headers).await;

        assert_eq!(sizes, vec![None]);
    }

    #[tokio::test]
    async fn finalized_body_sizes_degrade_to_unknown_when_the_state_errors() {
        let headers = vec![regtest_genesis_block().header.clone()];
        let read_state = tower::service_fn(move |_: zakura_state::ReadRequest| async move {
            Err::<zakura_state::ReadResponse, zakura_state::BoxError>("state unavailable".into())
        });

        let sizes = finalized_body_sizes_for_page(read_state, &headers).await;

        assert_eq!(sizes, vec![None]);
    }

    #[tokio::test]
    async fn finalized_body_sizes_skip_the_state_for_an_empty_page() {
        // A one-element reply would be a length mismatch (an error) if the state were
        // queried, so an `Ok(empty)` result proves the early return.
        let read_state = tower::service_fn(move |_: zakura_state::ReadRequest| async move {
            Ok::<_, zakura_state::BoxError>(zakura_state::ReadResponse::BlockSizesByHash(vec![
                Some(1),
            ]))
        });

        let sizes = finalized_body_sizes_for_page(read_state, &[]).await;

        assert!(sizes.is_empty());
    }

    #[tokio::test]
    async fn selected_chain_membership_follows_the_state_reply() {
        let hash = block::Hash([3; 32]);
        let selected = zakura_header_chain::Frontier::new(block::Height(3), hash);
        let read_state = tower::service_fn(move |request| async move {
            Ok::<_, zakura_state::BoxError>(match request {
                zakura_state::ReadRequest::SelectedChainMembership { hash: asked } => {
                    assert_eq!(asked, hash);
                    zakura_state::ReadResponse::SelectedChainMembership(
                        port::SelectedChainMembership::Selected(selected),
                    )
                }
                request => panic!("unexpected membership state request: {request:?}"),
            })
        });
        assert_eq!(
            selected_chain_contains(read_state, hash).await.unwrap(),
            port::SelectedChainMembership::Selected(selected)
        );

        let wrong_reply = tower::service_fn(move |_: zakura_state::ReadRequest| async move {
            Ok::<_, zakura_state::BoxError>(zakura_state::ReadResponse::BestHeaderTip(None))
        });
        assert!(matches!(
            selected_chain_contains(wrong_reply, hash).await,
            Err(PortError::Unavailable { source: None })
        ));
    }

    #[tokio::test]
    async fn admit_exact_header_reuses_the_parent_lease_until_generation_changes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use zakura_header_chain::{
            ChainScore, EngineMode, EngineSnapshot, Frontier, FrontierSet, HeaderContextFact,
            HeaderGeneration, SourceId, StateVersion, SuffixWork, ValidationLease,
            VerifiedGeneration,
        };

        let network = zakura_chain::parameters::Network::new_regtest(Default::default());
        let genesis = regtest_genesis_block().header.clone();
        let parent = Frontier::new(block::Height(0), genesis.hash());
        let parent_lease = ValidationLease::new(
            parent,
            vec![HeaderContextFact {
                frontier: parent,
                header: genesis.clone(),
            }],
            network.clone(),
            [0u8; 32],
        );

        let mut child = *genesis;
        child.previous_block_hash = parent.hash;
        child.nonce.0[0] = child.nonce.0[0].wrapping_add(1);
        let child = Arc::new(child);
        let child_hash = child.hash();

        let snapshot = EngineSnapshot {
            mode: EngineMode::Integrated,
            state_version: StateVersion::new(1),
            header_generation: HeaderGeneration::new(1),
            verified_generation: VerifiedGeneration::new(1),
            frontiers: FrontierSet {
                finalized: parent,
                header_best: parent,
                verified_best: parent,
            },
            header_best_score: ChainScore::new(SuffixWork::zero(), parent.hash),
            oldest_retained_height: parent.height,
            alarms: Default::default(),
        };
        let (selected_tx, selected_rx) = tokio::sync::watch::channel(Some(snapshot.clone()));

        let parent_reads = Arc::new(AtomicUsize::new(0));
        let parent_reads_clone = Arc::clone(&parent_reads);
        let lease_for_read = parent_lease.clone();
        let read_state = tower::service_fn(move |request| {
            let parent_reads = Arc::clone(&parent_reads_clone);
            let lease = lease_for_read.clone();
            async move {
                Ok::<_, zakura_state::BoxError>(match request {
                    zakura_state::ReadRequest::RetainedHeaderFrontier { hash }
                        if hash == child_hash =>
                    {
                        zakura_state::ReadResponse::RetainedHeaderFrontier(None)
                    }
                    zakura_state::ReadRequest::HeaderValidationLease { parent_hash }
                        if parent_hash == parent.hash =>
                    {
                        parent_reads.fetch_add(1, Ordering::SeqCst);
                        zakura_state::ReadResponse::HeaderValidationLease(Some(lease))
                    }
                    request => panic!("unexpected exact-header read request: {request:?}"),
                })
            }
        });
        let state = tower::service_fn(move |_: zakura_state::Request| async move {
            Err::<zakura_state::Response, zakura_state::BoxError>("unexpected apply".into())
        });

        let port = HeaderChainServicePort::new(
            state,
            read_state,
            zakura_state::HeaderChainBodyEvidenceAuthority::new_test(),
            network,
            selected_rx,
            zakura_consensus::AnnouncementClaims::default(),
        );

        let admit = || {
            port.admit_exact_header(
                child.clone(),
                SourceId::from_digest([0x5a; 32]),
                1,
                std::num::NonZeroU64::MIN,
            )
        };
        for _ in 0..2 {
            admit()
                .await
                .expect("exact-header admission returns a structured outcome");
        }
        assert_eq!(parent_reads.load(Ordering::SeqCst), 1);

        let mut replacement = snapshot;
        replacement.header_generation = HeaderGeneration::new(2);
        selected_tx.send_replace(Some(replacement));
        admit()
            .await
            .expect("exact-header admission returns a structured outcome");
        assert_eq!(parent_reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn prepare_header_target_with_lease_rejects_a_mismatched_parent_frontier() {
        use zakura_header_chain::{
            ChainScore, EngineMode, EngineSnapshot, ErrorCategory, Frontier, FrontierSet,
            HeaderContextFact, HeaderGeneration, SourceId, StateVersion, SuffixWork,
            ValidationLease, VerifiedGeneration,
        };

        let network = zakura_chain::parameters::Network::new_regtest(Default::default());
        let genesis = regtest_genesis_block().header.clone();
        let parent = Frontier::new(block::Height(0), genesis.hash());
        let stale_parent = Frontier::new(block::Height(1), block::Hash([0x99; 32]));
        let stale_lease = ValidationLease::new(
            stale_parent,
            vec![HeaderContextFact {
                frontier: stale_parent,
                header: genesis.clone(),
            }],
            network,
            [0u8; 32],
        );

        let snapshot = EngineSnapshot {
            mode: EngineMode::Integrated,
            state_version: StateVersion::new(1),
            header_generation: HeaderGeneration::new(1),
            verified_generation: VerifiedGeneration::new(1),
            frontiers: FrontierSet {
                finalized: parent,
                header_best: parent,
                verified_best: parent,
            },
            header_best_score: ChainScore::new(SuffixWork::zero(), parent.hash),
            oldest_retained_height: parent.height,
            alarms: Default::default(),
        };
        let mut child = *genesis;
        child.previous_block_hash = parent.hash;
        let request = port::PrepareHeaderTarget::exact_header(
            Arc::new(child),
            parent,
            &snapshot,
            SourceId::from_digest([0x5a; 32]),
            1,
            std::num::NonZeroU64::MIN,
        )
        .expect("exact-header request builds");

        let error = prepare_header_target_with_lease(port::AdapterKey::new(), request, stale_lease)
            .await
            .expect_err("a lease whose parent differs from common_ancestor must be rejected");
        assert_eq!(error.category, ErrorCategory::StaleTargetOrGeneration);
    }
}

//! Set up every required persistent stream before admitting a service session.
//!
//! Each member has independent queues and workers. The session shares a wire
//! identifier, admission reservation, message budget, and cancellation scope.
//! Single-stream sessions retain their existing prelude without a wire identifier.

use super::*;
use crate::zakura::{transport::SessionLayout, SessionStep};
use zakura_node_services::task::erased;
use zakura_rt::sync::Barrier;

mod state;
pub(super) use state::{
    may_open_ordered_stream, ConnectionRoles, DemandChange, DemandWait, RemoteCompletion,
    RemoteDemand, ServiceSessionState, SessionExit,
};
#[cfg(any(test, feature = "p2p-fuzz"))]
pub use state::{replay_service_session_bytes, ServiceSessionReplaySummary};
use state::{MemberArrival, MemberReservation, PendingState};

/// Own both directions of one QUIC stream until setup hands them to a new owner.
///
/// While the handles are present, dropping this guard resets sending and stops
/// receiving. This also cleans up failed or cancelled setup, including a partly
/// written prelude (the header identifying the stream's role and version).
/// `take` transfers ownership and leaves `None`, disabling this guard's cleanup.
pub(super) struct SetupIo(Option<(SendStream, RecvStream)>);

impl SetupIo {
    pub(super) fn new(send: SendStream, recv: RecvStream) -> Self {
        Self(Some((send, recv)))
    }

    /// Borrow the handles for setup I/O while retaining responsibility for cleanup.
    pub(super) fn streams(&mut self) -> (&mut SendStream, &mut RecvStream) {
        let (send, recv) = self
            .0
            .as_mut()
            .expect("setup owns both stream halves until handoff");
        (send, recv)
    }

    /// Hand both handles to the caller, which becomes responsible for their lifetime.
    pub(super) fn take(mut self) -> (SendStream, RecvStream) {
        self.0
            .take()
            .expect("setup owns both stream halves until handoff")
    }
}

impl Drop for SetupIo {
    fn drop(&mut self) {
        if let Some((send, recv)) = &mut self.0 {
            let _ = send.reset(VarInt::from_u32(ZAKURA_CLOSE_RESOURCE));
            let _ = recv.stop(VarInt::from_u32(ZAKURA_CLOSE_RESOURCE));
        }
    }
}

/// One stream's I/O, setup metadata, and resources, before its worker starts.
///
/// Retaining this value keeps its transport stream permit and any service
/// reservation charged, including while it waits for the remaining members. Dropping
/// it stops the stream through `SetupIo` and releases its resource ownership.
pub(super) struct PreparedStream {
    io: SetupIo,
    stream: Stream,
    prelude: StreamPrelude,
    context: StreamWorkerContext,
}

impl PreparedStream {
    /// Attach the session's shared service reservation before starting its workers.
    pub(super) fn set_session_resources(
        &mut self,
        resources: Option<Arc<dyn crate::zakura::SessionResources>>,
    ) {
        self.context.session_resources = resources;
    }

    pub(super) fn new(
        send: SendStream,
        recv: RecvStream,
        stream: Stream,
        prelude: StreamPrelude,
        context: StreamWorkerContext,
    ) -> Self {
        Self {
            io: SetupIo(Some((send, recv))),
            stream,
            prelude,
            context,
        }
    }

    /// Give the QUIC stream its declared send priority and write-ahead. A
    /// stream that already closed has no queued data to order, so a refusal
    /// is ignored.
    fn apply_send_settings(&mut self) {
        let (send, _) = self.io.streams();
        if send.priority() != self.stream.priority {
            let _ = send.set_priority(self.stream.priority);
        }
        send.set_write_ahead(self.stream.write_ahead_bytes);
    }
}

#[cfg(any(test, zakura_sim))]
impl PreparedStream {
    /// Attach a stream tap to the reader and service, and report `Admitted`
    /// with the depths its worker installs, when the connection has a
    /// transport observer.
    fn observe_admission(&self, session_id: u64, inbound_depth: usize, outbound_depth: usize) {
        let (Some(conn), Some((send, _))) = (self.context.close_cause.tap(), self.io.0.as_ref())
        else {
            return;
        };
        let quic_stream = send.id();
        self.context
            .precheck
            .observe_with(Arc::new(crate::zakura::StreamTap::new(
                conn.clone(),
                quic_stream,
            )));
        conn.emit(crate::zakura::TransportEvent::Admitted {
            conn_id: conn.conn_id(),
            quic_stream,
            kind: self.stream.kind,
            version: self.stream.version,
            session_id,
            negotiated_limits: self.context.limits,
            inbound_depth,
            outbound_depth,
            priority: send.priority(),
        });
    }
}

/// The streams of incomplete inbound service sessions, held under the
/// decisions of their [`PendingState`].
///
/// Each offer's arrived members stay here, keeping their stream permits and
/// shared reservation, until the state completes or drops the offer.
#[derive(Default)]
pub(super) struct PendingSessions {
    state: PendingState,
    streams: HashMap<u16, Vec<PreparedStream>>,
}

impl PendingSessions {
    /// Charge the service once, then share its reservation across all members.
    pub(super) fn reserve_or_share(
        &self,
        layout: &SessionLayout,
        registry: &ServiceRegistry,
        direction: ServicePeerDirection,
    ) -> Result<Option<Arc<dyn crate::zakura::SessionResources>>, crate::zakura::SessionFull> {
        let kind = layout.primary().kind;
        match self.state.reservation(kind, Instant::now()) {
            MemberReservation::Deferred => Err(crate::zakura::SessionFull),
            MemberReservation::Share => Ok(self
                .streams
                .get(&kind)
                .and_then(|arrived| arrived.first())
                .expect("an incomplete offer retains its first member")
                .context
                .session_resources
                .clone()),
            MemberReservation::Reserve => registry
                .service_for_kind(kind)
                .expect("a selected session has an owning service")
                .reserve_session(direction),
        }
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.state.deadline()
    }

    /// Expiry releases every arrived member and briefly defers another offer.
    pub(super) fn expire(&mut self, now: Instant) {
        for (kind, wire_id) in self.state.expire(now) {
            let arrived = self.streams.remove(&kind);
            if let Some(member) = arrived.as_ref().and_then(|arrived| arrived.first()) {
                trace_session_step(
                    &member.context.conn,
                    &member.context.close_cause,
                    kind,
                    SessionStep::OfferExpired { wire_id },
                );
            }
        }
    }

    /// Admit the complete layout in kind order, regardless of arrival order.
    pub(super) fn insert(
        &mut self,
        layout: &SessionLayout,
        id: u64,
        incoming: PreparedStream,
    ) -> Result<Option<Vec<PreparedStream>>, ZakuraHandlerError> {
        let kind = layout.primary().kind;
        trace_session_step(
            &incoming.context.conn,
            &incoming.context.close_cause,
            kind,
            SessionStep::MemberArrived {
                wire_id: id,
                member: incoming.stream.kind,
            },
        );
        // Every outcome except `Waiting` drops the arrived members.
        let mut arrived = self.streams.remove(&kind).unwrap_or_default();
        let arrival = self.state.arrive(
            layout,
            id,
            incoming.stream,
            incoming.context.limits.prelude_timeout,
            Instant::now(),
        )?;
        match arrival {
            MemberArrival::Conflict => Ok(None),
            MemberArrival::Waiting => {
                arrived.push(incoming);
                self.streams.insert(kind, arrived);
                Ok(None)
            }
            MemberArrival::Complete => {
                arrived.push(incoming);
                arrived.sort_unstable_by_key(|s| s.stream.kind);
                Ok(Some(arrived))
            }
        }
    }
}

/// Record one lifecycle step under the identity that names it.
pub(super) fn trace_session_step(
    conn: &ZakuraConnTrace,
    close_cause: &CloseCause,
    kind: u16,
    step: SessionStep,
) {
    conn.trace_stream(step.label(), step.identity(), Some(stream_kind_label(kind)));
    debug!(stream_kind = kind, ?step, "Zakura service session step");
    #[cfg(any(test, zakura_sim))]
    if let Some(tap) = close_cause.tap() {
        tap.emit(crate::zakura::TransportEvent::SessionLifecycle {
            conn_id: tap.conn_id(),
            kind,
            step,
        });
    }
    #[cfg(not(any(test, zakura_sim)))]
    let _ = close_cause;
}

/// Run all members independently and report exit only after every worker finishes.
pub(super) fn spawn_service_session(
    workers: &mut JoinSet<()>,
    streams: impl IntoIterator<Item = PreparedStream, IntoIter: ExactSizeIterator>,
    queue_depth: usize,
    opened_locally: bool,
    exits: mpsc::UnboundedSender<SessionExit>,
) -> AdmittedSession {
    let mut streams = streams.into_iter().peekable();
    let members = streams.len();
    let primary = streams
        .peek()
        .expect("a validated session has at least one stream");
    if let Some(resources) = &primary.context.session_resources {
        resources.admitted();
    }
    let cancel = primary.context.connection_token.child_token();
    let failure_cause = OrderedStreamFailureCause::default();
    let mut admitted = AdmittedSession {
        kind: primary.stream.kind,
        session_id: primary.context.stream_id,
        cancel_token: cancel.clone(),
        streams: Vec::with_capacity(members),
        #[cfg(any(test, zakura_sim))]
        quic_stream: primary.io.0.as_ref().map(|(send, _)| send.id()),
        #[cfg(any(test, zakura_sim))]
        origin: None,
    };
    let exit = SessionExit {
        stream: primary.stream,
        session_id: admitted.session_id,
        opened_locally,
    };
    let mut running = futures::stream::FuturesUnordered::new();
    let application_drain = Arc::new(Barrier::new(members));
    for mut prepared in streams {
        prepared.context.stream_token = cancel.clone();
        let (inbound_depth, outbound_depth) =
            bounded_stream_queue_depths(queue_depth, prepared.context.queue_depths);
        prepared
            .context
            .resources
            .owner
            .advance(OwnerPhase::Installed);
        let (inbound_tx, inbound_rx) = mpsc::channel(inbound_depth);
        let (sender, outbound_rx) = worker_framed_channel(outbound_depth);
        if prepared.context.messages.is_some() {
            prepared.context.precheck.pause();
        }
        prepared.apply_send_settings();
        #[cfg(any(test, zakura_sim))]
        prepared.observe_admission(admitted.session_id, inbound_depth, outbound_depth);
        admitted.streams.push(ServiceStreamRole {
            kind: prepared.stream.kind,
            version: prepared.stream.version,
            recv: FramedRecv::admitted(inbound_rx)
                .with_failure_cause(failure_cause.clone())
                .with_precheck(prepared.context.precheck.clone()),
            send: sender
                .with_session_resources(prepared.context.session_resources.clone())
                .with_output_gate(prepared.context.resources.output.clone()),
        });
        let failure_cause = failure_cause.clone();
        let application_drain = application_drain.clone();
        running.push(async move {
            let (send, recv) = prepared.io.take();
            persistent_stream_worker_with_policy(
                send,
                recv,
                prepared.prelude,
                prepared.context,
                inbound_tx,
                outbound_rx,
                inbound_depth,
                Some(failure_cause),
                Some(application_drain),
            )
            .await;
        });
    }
    workers.spawn_named(
        "service_session",
        erased(async move {
            let _cancel_on_exit = cancel.clone().drop_guard();
            while running.next().await.is_some() {
                cancel.cancel();
            }
            let _ = exits.send(exit);
        }),
    );
    admitted
}

/// One locally opened stream whose prelude is written, before the service
/// reserves a session for it.
///
/// Retaining this value keeps its transport stream permit charged. Dropping it
/// stops the stream through `SetupIo` and releases its resource ownership.
pub(super) struct OpenedStream {
    io: SetupIo,
    stream: Stream,
    prelude: StreamPrelude,
    stream_id: u64,
    permit: OwnedSemaphorePermit,
    resources: StreamResources,
}

impl ZakuraProtocolHandler {
    /// Open one outbound stream and write its prelude, without reserving its
    /// service or starting its worker.
    ///
    /// Reserve a transport stream slot, open a bidirectional stream, and write its
    /// prelude under bounded waits. For a multi-stream session, the caller supplies the same
    /// nonzero `session_id` for every member. The peer paces both waits through
    /// stream credit, so the caller runs this beside the connection reactor.
    pub(super) async fn open_ordered_stream(
        &self,
        connection: &Connection,
        stream: Stream,
        session_id: Option<u64>,
        stream_sem: &Arc<Semaphore>,
        resources: &ConnectionResources,
        limits: ZakuraConnectionLimits,
    ) -> Result<OpenedStream, ZakuraHandlerError> {
        let stream_id = self.next_stream_id.fetch_add(1, Ordering::Relaxed);
        let permit = stream_sem
            .clone()
            .try_acquire_owned()
            .map_err(|_| ZakuraHandlerError::ResourceLimit("ordered stream permit"))?;
        let stream_resources = resources.stream(stream.kind, resources.owner()).ok_or(
            ZakuraHandlerError::ResourceLimit("ordered stream kind gates"),
        )?;
        let io = timeout(OUTBOUND_STREAM_WRITE_TIMEOUT, connection.open_bi())
            .await
            .map_err(|_| ZakuraHandlerError::Timeout("open ordered service stream"))??;
        let mut io = SetupIo(Some(io));
        let prelude = StreamPrelude {
            magic: STREAM_PRELUDE_MAGIC,
            stream_kind: stream.kind,
            stream_version: stream.version,
            request_id: None,
            max_frame_bytes: inbound_frame_cap_for_stream(&limits, stream),
        };
        let mut bytes = prelude.encode()?;
        // The session ID follows the ordinary prelude. It matches persistent roles;
        // it is separate from the prelude's per-request `request_id` field.
        if let Some(id) = session_id {
            bytes.extend_from_slice(&id.to_le_bytes());
        }
        timeout(
            OUTBOUND_STREAM_WRITE_TIMEOUT,
            io.0.as_mut()
                .expect("setup retains its stream halves")
                .0
                .write_all(&bytes),
        )
        .await
        .map_err(|_| ZakuraHandlerError::Timeout("ordered stream prelude write"))??;
        Ok(OpenedStream {
            io,
            stream,
            prelude,
            stream_id,
            permit,
            resources: stream_resources,
        })
    }

    /// Complete local setup of one opened stream without starting its worker.
    /// The returned value retains the stream slot until handoff or drop.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_opened_stream(
        &self,
        opened: OpenedStream,
        message_buckets: &mut MessageRateBuckets,
        limits: ZakuraConnectionLimits,
        connection_token: CancellationToken,
        close_cause: CloseCause,
        freshness_tx: watch::Sender<Instant>,
        output_stall: OutputStallReporter,
        conn: ZakuraConnTrace,
        peer_id: ZakuraPeerId,
    ) -> PreparedStream {
        let OpenedStream {
            io,
            stream,
            prelude,
            stream_id,
            permit,
            resources,
        } = opened;
        // All members spend the same message-rate budget, so splitting a service
        // across several streams does not double its allowance.
        let bucket_kind = self
            .registry
            .session_layout(stream)
            .map_or(stream.kind, |layout| layout.primary().kind);
        let message_bucket = message_bucket_for(
            message_buckets,
            bucket_kind,
            limits.message_rate_per_second,
            RealClock,
        );
        let cadence = cadence_scope(message_buckets, stream, bucket_kind);
        let context = StreamWorkerContext {
            conn: conn.clone(),
            peer_id,
            stream_id,
            _permit: permit,
            limits,
            inbound_frame_cap: prelude.max_frame_bytes,
            messages: stream.messages,
            queue_depths: stream.queue_depths,
            write_policy: stream.write_policy,
            session_resources: None,
            outbound_frame_cap: application_frame_cap(&limits, stream),
            message_bucket,
            cadence,
            precheck: PrecheckSlot::default(),
            resources,
            stream_token: connection_token.child_token(),
            connection_token,
            close_cause,
            freshness_tx,
            output_stall: output_stall
                .for_stream(self.registry.close_connection_on_output_stall(stream.kind)),
            kind_version: (stream.kind, stream.version),
        };
        metrics::counter!("zakura.p2p.stream.accepted", "stream_kind" => stream_kind_label(stream.kind)).increment(1);
        conn.trace_stream("accepted", stream_id, Some(stream_kind_label(stream.kind)));
        PreparedStream {
            io,
            stream,
            prelude,
            context,
        }
    }
}

#[cfg(all(test, not(zakura_sim)))]
mod tests;

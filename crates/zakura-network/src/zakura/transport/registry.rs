//! Registry for Zakura protocol services and their declared streams.

use std::sync::Arc;

use thiserror::Error;
use zakura_rt::collections::{HashMap, HashSet};

use super::{
    CloseRow, Frame, LayoutError, Peer, Service, SessionDemand, SessionPolicy, SinkReject, Stream,
    StreamMode,
};
use crate::zakura::{ServicePeerDirection, ZakuraConnId, ZakuraPeerId};

/// Errors returned while building a [`ServiceRegistry`].
#[derive(Debug, Error)]
pub enum RegistryError {
    /// A service declared incompatible persistent session layouts.
    #[error("service {service} declared an invalid service session for kind {kind}")]
    InvalidSessionLayout {
        /// Service declaring the session.
        service: &'static str,
        /// Stream with an inconsistent session declaration.
        kind: u16,
    },
    /// A service declared a layout whose message tables break a rule.
    #[error("service {service} declared invalid message tables: {error}")]
    InvalidMessageTable {
        /// Service declaring the layout.
        service: &'static str,
        /// The broken rule.
        error: LayoutError,
    },
    /// Two services declared the same stream kind.
    #[error(
        "duplicate Zakura stream kind {kind} declared by {first_service} and {second_service}"
    )]
    DuplicateKind {
        /// Duplicated stream kind.
        kind: u16,
        /// Service that declared the kind first.
        first_service: &'static str,
        /// Service that declared the kind again.
        second_service: &'static str,
    },

    /// One service declared the same stream kind and version twice.
    #[error("service {service} declared duplicate Zakura stream kind {kind} version {version}")]
    DuplicateStream {
        /// Service containing the duplicate declaration.
        service: &'static str,
        /// Duplicated stream kind.
        kind: u16,
        /// Duplicated stream version.
        version: u16,
    },

    /// A service declared a stream whose capability is not exactly one bit.
    ///
    /// Each [`Stream`] maps to a single capability bit so
    /// that `supported_capabilities()` (an OR of every declared bit) stays
    /// consistent with per-bit `services_for_capability()` lookups and the P1
    /// add-peer fan-out. A zero or multi-bit capability would make those two
    /// views disagree, so it is rejected at registry-build time.
    #[error(
        "service {service} declared stream kind {kind} with capability {capability:#x}, \
         which must be a single non-zero bit"
    )]
    InvalidCapability {
        /// Service that declared the stream.
        service: &'static str,
        /// Stream kind carrying the invalid capability.
        kind: u16,
        /// The invalid capability value.
        capability: u64,
    },
}

/// A validated set of persistent streams admitted as one service session.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionLayout {
    streams: Arc<[Stream]>,
}

impl SessionLayout {
    /// A layout of `streams`, which the caller has validated and ordered by kind.
    pub(crate) fn from_validated(streams: Arc<[Stream]>) -> Self {
        Self { streams }
    }

    /// The session's streams, ordered by kind.
    pub fn streams(&self) -> &[Stream] {
        &self.streams
    }

    /// The lowest stream kind supplies the session identity and layout version.
    pub fn primary(&self) -> Stream {
        self.streams[0]
    }

    pub(crate) fn is_multi_stream(&self) -> bool {
        self.streams.len() > 1
    }
}

/// Registry of Zakura protocol services.
#[derive(Clone, Debug, Default)]
pub struct ServiceRegistry {
    services: Vec<Arc<dyn Service>>,
    by_kind: HashMap<u16, usize>,
    by_capability: HashMap<u64, Vec<usize>>,
    supported_capabilities: u64,
    session_layouts: HashMap<(u16, u16), SessionLayout>,
}

impl ServiceRegistry {
    /// Build a registry from protocol services.
    pub fn new(services: Vec<Arc<dyn Service>>) -> Result<Self, RegistryError> {
        let mut by_kind: HashMap<u16, usize> = HashMap::new();
        let mut by_capability: HashMap<u64, Vec<usize>> = HashMap::new();
        let mut supported_capabilities = 0;
        let mut session_layouts = HashMap::new();

        for (index, service) in services.iter().enumerate() {
            let mut service_capabilities = HashSet::new();
            let mut service_streams = HashSet::new();

            for stream in service.streams() {
                // Each stream must map to exactly one capability bit, otherwise
                // `supported_capabilities` (the OR below) and per-bit
                // `services_for_capability` lookups disagree.
                if stream.capability == 0 || !stream.capability.is_power_of_two() {
                    return Err(RegistryError::InvalidCapability {
                        service: service.name(),
                        kind: stream.kind,
                        capability: stream.capability,
                    });
                }

                if !service_streams.insert((stream.kind, stream.version)) {
                    return Err(RegistryError::DuplicateStream {
                        service: service.name(),
                        kind: stream.kind,
                        version: stream.version,
                    });
                }

                if let Some(first_index) = by_kind.get(&stream.kind).copied() {
                    if first_index != index {
                        return Err(RegistryError::DuplicateKind {
                            kind: stream.kind,
                            first_service: services[first_index].name(),
                            second_service: service.name(),
                        });
                    }
                } else {
                    by_kind.insert(stream.kind, index);
                }

                supported_capabilities |= stream.capability;
                service_capabilities.insert(stream.capability);
            }

            let mut layouts: HashMap<u64, Vec<Stream>> = HashMap::new();
            for stream in service.streams() {
                match stream.mode {
                    StreamMode::Persistent => {
                        layouts.entry(stream.capability).or_default().push(*stream);
                    }
                    StreamMode::RequestResponse => {
                        Stream::check_layout(&[*stream]).map_err(|error| {
                            RegistryError::InvalidMessageTable {
                                service: service.name(),
                                error,
                            }
                        })?
                    }
                }
            }
            let mut primary_kind = None;
            for mut streams in layouts.into_values() {
                streams.sort_unstable_by_key(|stream| stream.kind);
                let primary = streams[0];
                let invalid = primary_kind.is_some_and(|kind| kind != primary.kind)
                    || streams
                        .windows(2)
                        .any(|roles| roles[0].kind == roles[1].kind);
                if invalid {
                    return Err(RegistryError::InvalidSessionLayout {
                        service: service.name(),
                        kind: primary.kind,
                    });
                }
                Stream::check_layout(&streams).map_err(|error| {
                    RegistryError::InvalidMessageTable {
                        service: service.name(),
                        error,
                    }
                })?;
                primary_kind = Some(primary.kind);
                let layout = SessionLayout::from_validated(streams.into());
                for stream in layout.streams.iter() {
                    session_layouts.insert((stream.kind, stream.version), layout.clone());
                }
            }

            for capability in service_capabilities {
                by_capability.entry(capability).or_default().push(index);
            }
        }

        Ok(Self {
            services,
            by_kind,
            by_capability,
            supported_capabilities,
            session_layouts,
        })
    }

    /// Return every registered service in insertion order.
    pub fn services(&self) -> &[Arc<dyn Service>] {
        &self.services
    }

    /// Lookup the service that owns `kind`.
    pub fn service_for_kind(&self, kind: u16) -> Option<Arc<dyn Service>> {
        self.by_kind
            .get(&kind)
            .map(|index| Arc::clone(&self.services[*index]))
    }

    /// Lookup the declared stream for `kind`.
    pub fn stream_for_kind(&self, kind: u16) -> Option<Stream> {
        let service = self.service_for_kind(kind)?;
        service
            .streams()
            .iter()
            .find(|stream| stream.kind == kind)
            .copied()
    }

    /// Lookup the single capability bit for `kind` and `version`.
    pub fn capability_for_stream(&self, kind: u16, version: u16) -> Option<u64> {
        self.stream(kind, version).map(|stream| stream.capability)
    }

    /// Lookup a declared stream by kind and version.
    ///
    /// One service may declare several versions of the same kind, so this searches every
    /// declaration rather than filtering [`Self::stream_for_kind`], which only reports the
    /// first version declared for the kind.
    pub fn stream(&self, kind: u16, version: u16) -> Option<Stream> {
        let service = self.service_for_kind(kind)?;
        service
            .streams()
            .iter()
            .find(|stream| stream.kind == kind && stream.version == version)
            .copied()
    }

    /// Returns true when a registered service owns `kind` at `version`.
    pub fn is_supported_stream(&self, kind: u16, version: u16) -> bool {
        self.capability_for_stream(kind, version).is_some()
    }

    /// Lookup services that declared `capability`.
    pub fn services_for_capability(&self, capability: u64) -> Vec<Arc<dyn Service>> {
        self.by_capability
            .get(&capability)
            .into_iter()
            .flat_map(|indexes| indexes.iter())
            .map(|index| Arc::clone(&self.services[*index]))
            .collect()
    }

    /// Lookup services that declared any capability bit in `negotiated`.
    ///
    /// Each service is returned once, in registration order, even if multiple of
    /// its declared streams match the negotiated capability mask.
    pub fn services_for_negotiated(&self, negotiated: u64) -> Vec<Arc<dyn Service>> {
        let mut matched_indexes = HashSet::new();
        let mut remaining = negotiated & self.supported_capabilities;

        while remaining != 0 {
            let capability = 1_u64 << remaining.trailing_zeros();
            remaining &= !capability;

            if let Some(indexes) = self.by_capability.get(&capability) {
                matched_indexes.extend(indexes.iter().copied());
            }
        }

        self.services
            .iter()
            .enumerate()
            .filter(|(index, _service)| matched_indexes.contains(index))
            .map(|(_index, service)| Arc::clone(service))
            .collect()
    }

    /// OR of every stream capability declared by registered services.
    pub fn supported_capabilities(&self) -> u64 {
        self.supported_capabilities
    }

    /// Return the complete persistent layout containing this exact stream.
    pub(crate) fn session_layout(&self, stream: Stream) -> Option<SessionLayout> {
        self.session_layouts
            .get(&(stream.kind, stream.version))
            .filter(|layout| layout.streams.contains(&stream))
            .cloned()
    }

    /// Each tabled persistent session layout once, ordered by primary stream
    /// kind, then by version.
    ///
    /// Layouts without message tables never appear: legacy gossip's kind 2
    /// and the header-sync passthrough stream declare none. Request/response
    /// streams, such as legacy gossip's kind 3, never form a session layout.
    /// The connection's control stream belongs to no service.
    ///
    /// This lists every alternative a service registers. A session negotiates
    /// at most one of them per service from its capability mask.
    pub fn session_layouts(&self) -> impl Iterator<Item = &SessionLayout> {
        // Every member stream keys its layout, so keep only the primary's entry.
        let mut layouts: Vec<&SessionLayout> = self
            .session_layouts
            .iter()
            .filter(|((kind, version), layout)| {
                let primary = layout.primary();
                (primary.kind, primary.version) == (*kind, *version) && primary.messages.is_some()
            })
            .map(|(_, layout)| layout)
            .collect();
        layouts.sort_unstable_by_key(|layout| {
            let primary = layout.primary();
            (primary.kind, primary.version)
        });
        layouts.into_iter()
    }

    fn selected_session_streams(&self, service: &dyn Service, negotiated: u64) -> Vec<Stream> {
        service
            .streams()
            .iter()
            .filter(|stream| {
                stream.mode == StreamMode::Persistent && negotiated & stream.capability != 0
            })
            .filter_map(|stream| self.session_layout(*stream))
            .max_by_key(|layout| layout.primary().version)
            .map_or_else(Vec::new, |layout| layout.streams.to_vec())
    }

    /// Persistent streams negotiated with a peer, in registry service order.
    pub fn persistent_streams_for_negotiated(&self, negotiated: u64) -> Vec<Stream> {
        let mut streams = Vec::new();

        for service in self.services_for_negotiated(negotiated) {
            streams.extend(self.selected_session_streams(service.as_ref(), negotiated));
        }

        streams
    }

    /// Persistent streams that should be lazily escalated for this peer now.
    ///
    /// The connection loop applies its per-kind opening policy to each returned
    /// stream. This demand check narrows the negotiated capabilities to services
    /// that currently have local interest and room; the owning reactor still
    /// makes the final admission decision after the typed session arrives.
    pub fn persistent_streams_for_escalation(
        &self,
        negotiated: u64,
        peer_id: &ZakuraPeerId,
        direction: ServicePeerDirection,
    ) -> Vec<Stream> {
        let mut streams = Vec::new();

        for service in self.services_for_negotiated(negotiated) {
            if !service.wants_peer(peer_id, negotiated, direction) {
                continue;
            }

            streams.extend(self.selected_session_streams(service.as_ref(), negotiated));
        }

        streams
    }

    /// Return true when the service owning `kind` still wants this peer.
    #[cfg(test)]
    pub fn wants_session(
        &self,
        kind: u16,
        negotiated: u64,
        peer_id: &ZakuraPeerId,
        direction: ServicePeerDirection,
    ) -> bool {
        let Some(service) = self.service_for_kind(kind) else {
            return false;
        };

        service.wants_peer(peer_id, negotiated, direction)
    }

    /// Return the owning service's static ordered-stream policy.
    pub fn session_policy(&self, kind: u16) -> SessionPolicy {
        self.service_for_kind(kind)
            .map(|service| service.session_policy())
            .unwrap_or_default()
    }

    /// Return whether repeated outbound write timeouts on `kind` escalate to
    /// closing the shared connection.
    pub fn close_connection_on_output_stall(&self, kind: u16) -> bool {
        self.service_for_kind(kind)
            .is_none_or(|service| service.close_connection_on_output_stall())
    }

    /// Return the owning service's current demand for an absent ordered session.
    pub fn session_demand(
        &self,
        kind: u16,
        conn_id: ZakuraConnId,
        negotiated: u64,
        peer_id: &ZakuraPeerId,
        direction: ServicePeerDirection,
    ) -> SessionDemand {
        let Some(service) = self.service_for_kind(kind) else {
            return SessionDemand::Retire;
        };

        service.session_demand(conn_id, peer_id, negotiated, direction)
    }

    /// Recheck demand after a complete session has reserved its service capacity.
    pub(crate) fn reserved_session_demand(
        &self,
        kind: u16,
        conn_id: ZakuraConnId,
        negotiated: u64,
        peer_id: &ZakuraPeerId,
        direction: ServicePeerDirection,
    ) -> SessionDemand {
        let Some(service) = self.service_for_kind(kind) else {
            return SessionDemand::Retire;
        };
        service.reserved_session_demand(conn_id, peer_id, negotiated, direction)
    }

    /// Request/response streams negotiated with a peer, in registry service order.
    pub fn request_response_streams_for_negotiated(&self, negotiated: u64) -> Vec<Stream> {
        let mut streams = Vec::new();

        for service in self.services_for_negotiated(negotiated) {
            streams.extend(selected_streams(
                service.as_ref(),
                negotiated,
                StreamMode::RequestResponse,
            ));
        }

        streams
    }

    /// Dispatch one test/recorder frame to the service that owns `kind`.
    pub fn deliver(
        &self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        frame: Frame,
    ) -> Result<(), SinkReject> {
        let Some(service) = self.service_for_kind(stream_kind) else {
            return Ok(());
        };

        service.deliver_frame(peer_id, stream_kind, frame)
    }

    /// Dispatch one request-response frame to the service that owns `kind`.
    pub async fn request(
        &self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        request_id: u64,
        max_frame_bytes: u32,
        max_message_bytes: u32,
        frame: Frame,
    ) -> Result<Vec<Frame>, SinkReject> {
        let Some(service) = self.service_for_kind(stream_kind) else {
            return Err(SinkReject::protocol(
                CloseRow::CONN_CLOSE_23,
                "request stream kind is not registered",
            ));
        };
        let Some(handler) = service.as_request_response() else {
            return Err(SinkReject::protocol(
                CloseRow::CONN_CLOSE_23,
                "service does not accept request frames",
            ));
        };

        handler
            .request_frame(
                peer_id,
                stream_kind,
                request_id,
                max_frame_bytes,
                max_message_bytes,
                frame,
            )
            .await
    }

    /// The protocol checks [`request`](Self::request) would run on `frame`,
    /// without the service's work.
    pub fn check_request(&self, stream_kind: u16, frame: &Frame) -> Result<(), SinkReject> {
        let Some(service) = self.service_for_kind(stream_kind) else {
            return Err(SinkReject::protocol(
                CloseRow::CONN_CLOSE_23,
                "request stream kind is not registered",
            ));
        };
        let Some(handler) = service.as_request_response() else {
            return Err(SinkReject::protocol(
                CloseRow::CONN_CLOSE_23,
                "service does not accept request frames",
            ));
        };
        handler.check_request(stream_kind, frame)
    }

    /// Fan a newly connected peer out to every service enabled by its negotiated capabilities.
    pub fn add_peer(&self, peer: Peer) {
        let load = peer.load().cloned();
        let (
            peer_id,
            conn_id,
            remote_ip,
            negotiated,
            direction,
            mut streams,
            cancel_token,
            close_cause,
        ) = peer.into_parts();

        for service in self.services_for_negotiated(negotiated) {
            let service_streams: HashMap<_, _> = service
                .streams()
                .iter()
                .filter_map(|stream| {
                    streams
                        .remove(&stream.kind)
                        .map(|handles| (stream.kind, handles))
                })
                .collect();
            let service_cancel_token = service_streams
                .values()
                .next()
                .map(|stream| stream.cancel_token.clone())
                .unwrap_or_else(|| cancel_token.child_token());

            let mut service_peer = Peer::new_with_service_cancel_token(
                conn_id,
                peer_id.clone(),
                remote_ip,
                negotiated,
                direction,
                service_streams,
                cancel_token.clone(),
                service_cancel_token,
                close_cause.clone(),
            );
            if let Some(load) = &load {
                service_peer = service_peer.with_load(load.clone());
            }
            service.add_peer(service_peer);
        }
    }

    /// Fan a lazily escalated peer out only to services with opened streams.
    ///
    /// Returns the capability mask for services that received a peer session, so
    /// disconnect fanout can be limited to reactors that were actually reached.
    pub fn add_escalated_peer(&self, peer: Peer) -> u64 {
        let load = peer.load().cloned();
        let rtt = peer.rtt_reader();
        let credit = peer.connection_credit();
        let (
            peer_id,
            conn_id,
            remote_ip,
            negotiated,
            direction,
            mut streams,
            cancel_token,
            close_cause,
        ) = peer.into_parts();
        let mut admitted_capabilities = 0;

        for service in self.services_for_negotiated(negotiated) {
            let service_streams: HashMap<_, _> = service
                .streams()
                .iter()
                .filter_map(|stream| {
                    streams.remove(&stream.kind).map(|handles| {
                        admitted_capabilities |= stream.capability;
                        (stream.kind, handles)
                    })
                })
                .collect();

            if service_streams.is_empty() {
                continue;
            }

            let service_cancel_token = service_streams
                .values()
                .next()
                .map(|stream| stream.cancel_token.clone())
                .unwrap_or_else(|| cancel_token.child_token());

            let mut service_peer = Peer::new_with_service_cancel_token(
                conn_id,
                peer_id.clone(),
                remote_ip,
                negotiated,
                direction,
                service_streams,
                cancel_token.clone(),
                service_cancel_token,
                close_cause.clone(),
            )
            .with_rtt_reader(rtt.clone())
            .with_connection_credit(credit.clone());
            if let Some(load) = &load {
                service_peer = service_peer.with_load(load.clone());
            }
            service.add_peer(service_peer);
        }

        admitted_capabilities
    }

    /// Fan a disconnected peer out to every service enabled by `negotiated`.
    pub fn remove_peer(&self, peer_id: &ZakuraPeerId, conn_id: ZakuraConnId, negotiated: u64) {
        for service in self.services_for_negotiated(negotiated) {
            service.remove_peer(peer_id, conn_id);
        }
    }
}

/// Select exactly one mutually negotiated version of each stream kind.
///
/// Each capability bit declares one version alternative.
/// Select the highest matching version before opening the prelude.
/// The stream selection scopes decoding and preserves existing streams for older peers.
fn selected_streams(service: &dyn Service, negotiated: u64, mode: StreamMode) -> Vec<Stream> {
    let mut selected = Vec::<Stream>::new();
    for stream in service
        .streams()
        .iter()
        .copied()
        .filter(|stream| stream.mode == mode && negotiated & stream.capability != 0)
    {
        if let Some(existing) = selected
            .iter_mut()
            .find(|existing| existing.kind == stream.kind)
        {
            if stream.version > existing.version {
                *existing = stream;
            }
        } else {
            selected.push(stream);
        }
    }
    selected
}

#[cfg(all(test, not(zakura_sim)))]
mod tests {
    use std::sync::Mutex;

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::zakura::{framed_channel, Peer, Stream, StreamMode, ZakuraPeerId};

    #[derive(Debug)]
    struct TestService {
        name: &'static str,
        streams: Vec<Stream>,
        wants: Mutex<bool>,
        added: Mutex<Vec<ZakuraPeerId>>,
        added_streams: Mutex<Vec<Vec<u16>>>,
        removed: Mutex<Vec<ZakuraPeerId>>,
    }

    impl TestService {
        fn new(name: &'static str, streams: Vec<Stream>) -> Arc<Self> {
            Arc::new(Self {
                name,
                streams,
                wants: Mutex::new(true),
                added: Mutex::new(Vec::new()),
                added_streams: Mutex::new(Vec::new()),
                removed: Mutex::new(Vec::new()),
            })
        }

        fn set_wants(&self, wants: bool) {
            *self
                .wants
                .lock()
                .expect("test service demand flag should not be poisoned") = wants;
        }
    }

    impl Service for TestService {
        fn name(&self) -> &'static str {
            self.name
        }

        fn streams(&self) -> &[Stream] {
            &self.streams
        }

        fn wants_peer(
            &self,
            _peer: &ZakuraPeerId,
            _negotiated: u64,
            _direction: ServicePeerDirection,
        ) -> bool {
            *self
                .wants
                .lock()
                .expect("test service demand flag should not be poisoned")
        }

        fn add_peer(&self, peer: Peer) {
            let (
                peer_id,
                _conn_id,
                _remote_ip,
                _negotiated,
                _direction,
                streams,
                _cancel_token,
                _cause,
            ) = peer.into_parts();
            self.added
                .lock()
                .expect("test service added list should not be poisoned")
                .push(peer_id);
            let mut stream_kinds: Vec<_> = streams.keys().copied().collect();
            stream_kinds.sort_unstable();
            self.added_streams
                .lock()
                .expect("test service stream list should not be poisoned")
                .push(stream_kinds);
        }

        fn remove_peer(&self, peer: &ZakuraPeerId, _conn_id: ZakuraConnId) {
            self.removed
                .lock()
                .expect("test service removed list should not be poisoned")
                .push(peer.clone());
        }

        fn deliver_frame(
            &self,
            peer_id: ZakuraPeerId,
            _stream_kind: u16,
            _frame: Frame,
        ) -> Result<(), SinkReject> {
            self.added
                .lock()
                .map_err(|_| SinkReject::local("test service added list should not be poisoned"))?
                .push(peer_id);
            Ok(())
        }
    }

    fn stream(kind: u16, capability: u64) -> Stream {
        Stream {
            kind,
            version: 1,
            frame_cap: 1024,
            capability,
            ..Stream::PERSISTENT
        }
    }

    fn versioned_stream(kind: u16, version: u16, capability: u64) -> Stream {
        Stream {
            version,
            ..stream(kind, capability)
        }
    }

    #[test]
    fn one_service_can_declare_version_alternatives_for_one_kind() {
        let header = TestService::new(
            "header",
            vec![
                versioned_stream(5, 8, 0b0010),
                versioned_stream(5, 7, 0b0001),
            ],
        );
        let registry =
            ServiceRegistry::new(vec![header]).expect("one service owns both negotiated versions");

        assert!(registry.is_supported_stream(5, 7));
        assert!(registry.is_supported_stream(5, 8));
        assert_eq!(
            registry.persistent_streams_for_negotiated(0b0001),
            vec![versioned_stream(5, 7, 0b0001)]
        );
        assert_eq!(
            registry.persistent_streams_for_negotiated(0b0011),
            vec![versioned_stream(5, 8, 0b0010)]
        );
    }

    #[test]
    fn session_versions_are_selected_as_complete_layouts() {
        let legacy = versioned_stream(6, 1, 1);
        let older = [versioned_stream(6, 2, 2), versioned_stream(7, 4, 2)];
        let newer = [
            versioned_stream(6, 3, 4),
            versioned_stream(7, 1, 4),
            versioned_stream(8, 1, 4),
        ];
        let service = TestService::new(
            "session",
            [vec![legacy], older.to_vec(), newer.to_vec()].concat(),
        );
        let registry = ServiceRegistry::new(vec![service]).unwrap();
        assert_eq!(registry.persistent_streams_for_negotiated(1), vec![legacy]);
        assert_eq!(registry.persistent_streams_for_negotiated(3), older);
        // Per-kind selection would incorrectly choose stream 7 version 4.
        assert_eq!(registry.persistent_streams_for_negotiated(7), newer);
    }

    #[test]
    fn session_layouts_match_negotiated() {
        use crate::zakura::{MessageRole, MessageRule, PayloadLen};

        const REQUEST: MessageRule = MessageRule {
            name: "request",
            message_type: 2,
            payload: PayloadLen::exact(8),
            role: MessageRole::Request {
                max_in_flight: 1,
                cadence: None,
            },
        };
        const ENDING: MessageRule = MessageRule {
            name: "ending",
            message_type: 3,
            payload: PayloadLen::exact(8),
            role: MessageRole::Response {
                request: REQUEST.message_type,
                ends_exchange: true,
            },
        };
        let tabled = |kind, version, capability, rows: &'static [MessageRule]| Stream {
            messages: Some(rows),
            ..versioned_stream(kind, version, capability)
        };
        let legacy = versioned_stream(6, 1, 1);
        let pair = [tabled(6, 2, 2, &[ENDING]), tabled(7, 4, 2, &[REQUEST])];
        let single = tabled(6, 3, 4, &[REQUEST, ENDING]);
        let lookup = Stream {
            mode: StreamMode::RequestResponse,
            ..tabled(9, 1, 8, &[REQUEST, ENDING])
        };
        let other = tabled(5, 1, 16, &[REQUEST, ENDING]);
        let registry = ServiceRegistry::new(vec![
            TestService::new(
                "session",
                [vec![legacy], pair.to_vec(), vec![single]].concat(),
            ),
            TestService::new("lookup", vec![lookup]),
            TestService::new("other", vec![other]),
        ])
        .unwrap();

        let layouts: Vec<Vec<Stream>> = registry
            .session_layouts()
            .map(|layout| layout.streams().to_vec())
            .collect();
        // The pair appears once, though both of its streams key it. The
        // untabled layout and the request/response stream do not appear.
        assert_eq!(layouts, [vec![other], pair.to_vec(), vec![single]]);
        let negotiated: Vec<Vec<Stream>> = [16, 2, 4]
            .map(|capability| registry.persistent_streams_for_negotiated(capability))
            .into();
        assert_eq!(layouts, negotiated);
        // Every mask negotiates at most one complete layout per service,
        // preferring the highest primary version.
        for mask in 0..32 {
            let mut expected = if mask & 4 != 0 {
                vec![single]
            } else if mask & 2 != 0 {
                pair.to_vec()
            } else if mask & 1 != 0 {
                vec![legacy]
            } else {
                vec![]
            };
            if mask & 16 != 0 {
                expected.push(other);
            }
            assert_eq!(
                registry.persistent_streams_for_negotiated(mask),
                expected,
                "mask {mask}"
            );
        }
    }

    #[test]
    fn registration_rejects_layouts_whose_message_tables_break_a_rule() {
        use crate::zakura::{LayoutError, MessageRole, MessageRule, PayloadLen};

        const REQUEST: MessageRule = MessageRule {
            name: "request",
            message_type: 2,
            payload: PayloadLen::exact(8),
            role: MessageRole::Request {
                max_in_flight: 1,
                cadence: None,
            },
        };
        const ENDING: MessageRule = MessageRule {
            name: "ending",
            message_type: 3,
            payload: PayloadLen::exact(8),
            role: MessageRole::Response {
                request: REQUEST.message_type,
                ends_exchange: true,
            },
        };
        let data = Stream {
            messages: Some(&[ENDING]),
            ..versioned_stream(6, 1, 1)
        };
        let requests = Stream {
            messages: Some(&[REQUEST]),
            ..versioned_stream(7, 1, 1)
        };

        // The pair is valid only as a whole: the ending's request sits on the
        // request stream.
        ServiceRegistry::new(vec![TestService::new("pair", vec![data, requests])])
            .expect("a complete pair registers");
        for (streams, expected) in [
            (
                vec![data],
                LayoutError::ResponseWithoutRequest { message_type: 3 },
            ),
            (
                vec![Stream {
                    mode: StreamMode::RequestResponse,
                    ..requests
                }],
                LayoutError::RequestWithoutEnding { message_type: 2 },
            ),
        ] {
            assert!(matches!(
                ServiceRegistry::new(vec![TestService::new("invalid", streams)]),
                Err(RegistryError::InvalidMessageTable {
                    service: "invalid",
                    error,
                }) if error == expected
            ));
        }
    }

    #[test]
    fn session_layouts_require_one_version_per_kind_and_a_stable_primary_kind() {
        for streams in [
            vec![versioned_stream(6, 1, 1), versioned_stream(6, 2, 1)],
            vec![versioned_stream(6, 1, 1), versioned_stream(7, 1, 2)],
        ] {
            assert!(matches!(
                ServiceRegistry::new(vec![TestService::new("invalid", streams)]),
                Err(RegistryError::InvalidSessionLayout { .. })
            ));
        }
    }

    #[test]
    fn duplicate_kind_and_version_in_one_service_is_rejected() {
        let header = TestService::new(
            "header",
            vec![
                versioned_stream(5, 8, 0b0010),
                versioned_stream(5, 8, 0b0010),
            ],
        );

        assert!(matches!(
            ServiceRegistry::new(vec![header]),
            Err(RegistryError::DuplicateStream {
                service: "header",
                kind: 5,
                version: 8,
            })
        ));
    }

    #[test]
    fn registry_builds_kind_and_capability_lookups() {
        let header = TestService::new(
            "header",
            vec![stream(5, 0b0001), versioned_stream(5, 2, 0b0010)],
        );
        let gossip = TestService::new("gossip", vec![stream(2, 0b0100)]);

        let registry = ServiceRegistry::new(vec![header.clone(), gossip.clone()])
            .expect("test services declare unique stream kinds");

        assert_eq!(registry.services().len(), 2);
        assert_eq!(
            registry
                .service_for_kind(5)
                .expect("kind 5 is registered")
                .name(),
            "header"
        );
        assert_eq!(
            registry
                .service_for_kind(2)
                .expect("kind 2 is registered")
                .name(),
            "gossip"
        );
        assert!(registry.service_for_kind(99).is_none());
        assert_eq!(registry.services_for_capability(0b0010)[0].name(), "header");
        assert_eq!(registry.services_for_capability(0b0100)[0].name(), "gossip");
        assert!(registry.services_for_capability(0b1000).is_empty());
    }

    #[test]
    fn registry_rejects_duplicate_kinds() {
        let first = TestService::new("first", vec![stream(5, 0b0001)]);
        let second = TestService::new("second", vec![stream(5, 0b0010)]);

        let error = ServiceRegistry::new(vec![first, second])
            .expect_err("duplicate stream kinds must be rejected");

        assert!(matches!(
            error,
            RegistryError::DuplicateKind {
                kind: 5,
                first_service: "first",
                second_service: "second"
            }
        ));
    }

    #[test]
    fn registry_rejects_zero_capability() {
        let service = TestService::new("zero", vec![stream(5, 0)]);

        let error =
            ServiceRegistry::new(vec![service]).expect_err("a zero capability must be rejected");

        assert!(matches!(
            error,
            RegistryError::InvalidCapability {
                service: "zero",
                kind: 5,
                capability: 0
            }
        ));
    }

    #[test]
    fn registry_rejects_multi_bit_capability() {
        let service = TestService::new("multi", vec![stream(5, 0b0011)]);

        let error = ServiceRegistry::new(vec![service])
            .expect_err("a multi-bit capability must be rejected");

        assert!(matches!(
            error,
            RegistryError::InvalidCapability {
                service: "multi",
                kind: 5,
                capability: 0b0011
            }
        ));
    }

    #[test]
    fn supported_capabilities_are_or_of_declared_streams() {
        let header = TestService::new(
            "header",
            vec![stream(5, 0b0001), versioned_stream(5, 2, 0b0010)],
        );
        let gossip = TestService::new("gossip", vec![stream(2, 0b0100)]);

        let registry = ServiceRegistry::new(vec![header, gossip])
            .expect("test services declare unique stream kinds");

        assert_eq!(registry.supported_capabilities(), 0b0111);
    }

    #[test]
    fn services_for_negotiated_matches_any_bit_once_in_registration_order() {
        let header = TestService::new(
            "header",
            vec![stream(5, 0b0001), versioned_stream(5, 2, 0b0010)],
        );
        let gossip = TestService::new("gossip", vec![stream(2, 0b0100)]);
        let discovery = TestService::new("discovery", vec![stream(4, 0b1000)]);

        let registry = ServiceRegistry::new(vec![header, gossip, discovery])
            .expect("test services declare unique stream kinds");

        let services = registry.services_for_negotiated(0b1011);
        let service_names: Vec<_> = services.iter().map(|service| service.name()).collect();

        assert_eq!(service_names, ["header", "discovery"]);
    }

    #[test]
    fn stream_selection_filters_each_stream_by_negotiated_capability() {
        let mut request_response_one = stream(7, 0b0001);
        request_response_one.mode = StreamMode::RequestResponse;
        let mut request_response_two = stream(8, 0b0010);
        request_response_two.mode = StreamMode::RequestResponse;
        let service = TestService::new(
            "multi-capability",
            vec![
                stream(5, 0b0001),
                versioned_stream(5, 2, 0b0010),
                request_response_one,
                request_response_two,
            ],
        );
        let registry =
            ServiceRegistry::new(vec![service]).expect("stream kinds and capabilities are valid");
        let peer = ZakuraPeerId::new(vec![8; 32]).expect("32-byte test peer id is valid");

        let ordered_kinds: Vec<_> = registry
            .persistent_streams_for_negotiated(0b0001)
            .iter()
            .map(|stream| stream.kind)
            .collect();
        let escalated_kinds: Vec<_> = registry
            .persistent_streams_for_escalation(0b0001, &peer, ServicePeerDirection::Outbound)
            .iter()
            .map(|stream| stream.kind)
            .collect();
        let request_response_kinds: Vec<_> = registry
            .request_response_streams_for_negotiated(0b0001)
            .iter()
            .map(|stream| stream.kind)
            .collect();

        assert_eq!(ordered_kinds, [5]);
        assert_eq!(escalated_kinds, [5]);
        assert_eq!(request_response_kinds, [7]);
    }

    #[test]
    fn add_peer_only_fires_for_negotiated_services_and_remove_frees_state() {
        let header = TestService::new("header", vec![stream(5, 0b0001)]);
        let gossip = TestService::new("gossip", vec![stream(2, 0b0010)]);
        let discovery = TestService::new("discovery", vec![stream(4, 0b0100)]);
        let registry =
            ServiceRegistry::new(vec![header.clone(), gossip.clone(), discovery.clone()])
                .expect("test services declare unique stream kinds");
        let peer = ZakuraPeerId::new(vec![9; 32]).expect("32-byte test peer id is valid");

        registry.add_peer(Peer::new(
            peer.clone(),
            None,
            0b0011,
            HashMap::new(),
            CancellationToken::new(),
        ));
        registry.remove_peer(&peer, 0, 0b0011);

        assert_eq!(
            header
                .added
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            std::slice::from_ref(&peer)
        );
        assert_eq!(
            gossip
                .added
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            std::slice::from_ref(&peer)
        );
        assert!(discovery
            .added
            .lock()
            .expect("test mutex should not be poisoned")
            .is_empty());
        assert_eq!(
            header
                .removed
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            std::slice::from_ref(&peer)
        );
        assert_eq!(
            gossip
                .removed
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            &[peer]
        );
        assert!(discovery
            .removed
            .lock()
            .expect("test mutex should not be poisoned")
            .is_empty());
    }

    #[test]
    fn add_peer_fans_multi_stream_service_once_with_all_streams() {
        let header = TestService::new("header", vec![stream(5, 0b0001), stream(6, 0b0001)]);
        let registry = ServiceRegistry::new(vec![header.clone()]).expect("stream kinds are unique");
        let peer = ZakuraPeerId::new(vec![10; 32]).expect("32-byte test peer id is valid");
        let (send_5, recv_5) = framed_channel(1);
        let (send_6, recv_6) = framed_channel(1);
        let streams = HashMap::from([(5, (recv_5, send_5)), (6, (recv_6, send_6))]);

        registry.add_peer(Peer::new(
            peer.clone(),
            None,
            0b0001,
            streams,
            CancellationToken::new(),
        ));
        registry.remove_peer(&peer, 0, 0b0001);

        assert_eq!(
            header
                .added
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            std::slice::from_ref(&peer)
        );
        assert_eq!(
            header
                .added_streams
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            &[vec![5, 6]]
        );
        assert_eq!(
            header
                .removed
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            &[peer]
        );
    }

    #[test]
    fn persistent_streams_for_escalation_filters_services_without_demand() {
        let header = TestService::new("header", vec![stream(5, 0b0001)]);
        let discovery = TestService::new("discovery", vec![stream(4, 0b0010)]);
        let registry = ServiceRegistry::new(vec![header.clone(), discovery.clone()])
            .expect("test services declare unique stream kinds");
        let peer = ZakuraPeerId::new(vec![11; 32]).expect("32-byte test peer id is valid");

        header.set_wants(false);

        let streams = registry.persistent_streams_for_escalation(
            0b0011,
            &peer,
            ServicePeerDirection::Outbound,
        );
        let stream_kinds: Vec<_> = streams.iter().map(|stream| stream.kind).collect();

        assert_eq!(stream_kinds, [4]);
    }

    #[test]
    fn add_escalated_peer_fans_out_only_opened_streams_and_returns_remove_mask() {
        let header = TestService::new("header", vec![stream(5, 0b0001)]);
        let discovery = TestService::new("discovery", vec![stream(4, 0b0010)]);
        let registry = ServiceRegistry::new(vec![header.clone(), discovery.clone()])
            .expect("test services declare unique stream kinds");
        let peer = ZakuraPeerId::new(vec![12; 32]).expect("32-byte test peer id is valid");
        let (send_4, recv_4) = framed_channel(1);
        let streams = HashMap::from([(4, (recv_4, send_4))]);

        let remove_mask = registry.add_escalated_peer(Peer::new(
            peer.clone(),
            None,
            0b0010,
            streams,
            CancellationToken::new(),
        ));
        registry.remove_peer(&peer, 0, remove_mask);

        assert!(header
            .added
            .lock()
            .expect("test mutex should not be poisoned")
            .is_empty());
        assert_eq!(
            discovery
                .added_streams
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            &[vec![4]]
        );
        assert_eq!(remove_mask, 0b0010);
        assert!(header
            .removed
            .lock()
            .expect("test mutex should not be poisoned")
            .is_empty());
        assert_eq!(
            discovery
                .removed
                .lock()
                .expect("test mutex should not be poisoned")
                .as_slice(),
            &[peer]
        );
    }
}

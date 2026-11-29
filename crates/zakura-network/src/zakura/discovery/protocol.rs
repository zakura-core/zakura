//! Native Zakura discovery wire messages and signed node records.

use std::{
    cmp::Reverse,
    fmt,
    io::{self, Cursor, Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use byteorder::{LittleEndian, ReadBytesExt, WriteBytesExt};
use rand_10::seq::SliceRandom;
use thiserror::Error;
use zakura_chain::{block, miner_mesh::GatewayId};
use zakura_quic::{NodeAddr, NodeId, NodeKeyList, NodeSecretKey, ML_DSA_65_KEY_TAG};
use zakura_rt::{
    collections::{hash_map, HashMap, HashSet},
    sync::{watch, AsyncMutex},
    time::utc_now,
};

use super::record_signature::{
    self, RecordSignatureError, RECORD_EXTENSION_HEADER_BYTES, RECORD_ML_DSA_65_EXTENSION_BYTES,
};
use super::sequence_file::AuthoredSequenceFile;
use super::state::{DiscoverySessionKey, DiscoveryState, LocalRecordState, SessionRecordError};
use super::verified::VerifiedRecord;
use super::wire::{record_len, write_record_body, NODE_ID_BYTES, SIGNATURE_BYTES};
use crate::zakura::{
    canonical_ip,
    regulation::{SlotBudget, SlotPermit},
    BlockSyncStatus, GatewayMatch, HeldPlaces, ServiceAdmissionDecision, ServicePeerDirection,
    ServicePeerLimits, ServicePeerSnapshot, ZakuraConnId, ZakuraNetworkId, ZakuraPeerId,
    MAX_BS_BLOCKS_PER_REQUEST, MAX_BS_RESPONSE_BYTES, ZAKURA_ALPN_MISMATCH_BACKOFF,
};

mod eviction;
mod gateway_index;

use eviction::EvictionIndex;
use gateway_index::GatewayIndex;

/// Native discovery stream kind.
pub const ZAKURA_STREAM_DISCOVERY: u16 = 4;
/// Native discovery stream version.
///
/// Version 2 carries the discriminator in the frame header and bounds every
/// message by the limits below. Version 1 is retired.
pub const ZAKURA_DISCOVERY_STREAM_VERSION: u16 = 2;

/// Discovery hello message carrying the sender's signed record.
pub const MSG_DISCOVERY_HELLO: u8 = 1;
/// Discovery peer sample request.
pub const MSG_DISCOVERY_GET_PEERS: u8 = 2;
/// Discovery peer sample response.
pub const MSG_DISCOVERY_PEERS: u8 = 3;
/// First-party live service summary request.
pub const MSG_DISCOVERY_GET_SERVICES: u8 = 4;
/// First-party live service summary response.
pub const MSG_DISCOVERY_SERVICES: u8 = 5;

/// The largest fields of a node record body: the longest key list, the
/// protocol range, network, chain, sequence and expiry, and
/// [`MAX_DIRECT_ADDRS_PER_RECORD`] IPv6 addresses and
/// [`MAX_SERVICES_PER_RECORD`] maximal service ids.
///
/// The key list is 1,089 of these bytes: a record carries all 32 entries a
/// node's list may hold (zakura-quic ID-8), so a reader can derive the
/// author's node ID. The wire module asserts the sum.
pub const MAX_NODE_RECORD_FIELDS_BYTES: usize = 1_637;

/// An ML-DSA-87 public key and signature (FIPS 204, table 2), the largest
/// of the three ML-DSA parameter sets.
const ML_DSA_87_KEY_BYTES: usize = 2_592;
const ML_DSA_87_SIGNATURE_BYTES: usize = 4_627;

/// An SLH-DSA-128s public key and signature (FIPS 205, table 2), the
/// parameter sets with the smallest SLH-DSA signature.
const SLH_DSA_128S_KEY_BYTES: usize = 32;
const SLH_DSA_128S_SIGNATURE_BYTES: usize = 7_856;

/// Room in a record's extension area for record signatures: two extensions,
/// one whose value is a public key and one whose value is its signature,
/// sized for SLH-DSA-128s. An ML-DSA-87 key and signature fit in the same
/// room.
///
/// This release uses 5,269 bytes of the room: every record carries its
/// author's ML-DSA-65 key and signature there
/// ([`RECORD_ML_DSA_65_EXTENSION_BYTES`]), beside the Ed25519 signature, and
/// a reader refuses a record without them. The rest, 2,627 bytes beside the
/// largest fields, stays free for extensions a later release defines. A node
/// of this release keeps those byte for byte, checks both signatures over
/// them, and relays the record unchanged.
///
/// The room was sized before records carried a signature in it, and can't
/// grow later: a node refuses a record body above
/// [`MAX_NODE_RECORD_BODY_BYTES`], so a release that needed a larger body
/// would have every node of this release drop its records.
///
/// Why the key as well: a record's key list holds every key but the Ed25519
/// one as a 32-byte fingerprint, and a reader has to verify a relayed record
/// without asking its author for anything. A signature it can't check
/// against a full key would protect nothing, so the room holds both.
///
/// Why this size:
/// - It fits ML-DSA at every level. An ML-DSA-87 key and signature take
///   7,227 bytes with their headers, and the ML-DSA-65 pair that matches the
///   handshake's key takes 5,269.
/// - It fits SLH-DSA-128s, which takes 7,896 bytes and sets the size.
///   SLH-DSA rests on hash functions alone. The likeliest reason to replace
///   a record signature is a break of the lattice schemes, and room that fit
///   only ML-DSA would not cover it. This costs 669 bytes over ML-DSA-87.
/// - It does not fit the larger SLH-DSA parameter sets. Their smallest
///   signature after 128s is 16,224 bytes, which would double the room.
///
/// What the room does not fit is a second key and signature beside the
/// ML-DSA-65 pair. A release that replaces ML-DSA-65 has to carry both pairs
/// while nodes of this release still require the old one: 12,496 bytes with
/// ML-DSA-87 and 13,165 with SLH-DSA-128s. Neither fits in 7,896, so that
/// replacement is a hard break (zakura-quic COMPAT-13).
///
/// What it costs: any node may fill the area in its own records, so every
/// bound that scales with a record uses the largest record: 9,601 bytes, and
/// 307,234 for a full `Peers` answer. The row for this limit in
/// `docs/changelog/params.md` lists the memory bounds that follow.
pub const RECORD_SIGNATURE_EXTENSION_BYTES: usize =
    2 * RECORD_EXTENSION_HEADER_BYTES + SLH_DSA_128S_KEY_BYTES + SLH_DSA_128S_SIGNATURE_BYTES;

const _: () = assert!(
    2 * RECORD_EXTENSION_HEADER_BYTES + ML_DSA_87_KEY_BYTES + ML_DSA_87_SIGNATURE_BYTES
        <= RECORD_SIGNATURE_EXTENSION_BYTES
);

// A record with the largest fields has room for the ML-DSA-65 key and
// signature every record carries.
const _: () = assert!(RECORD_ML_DSA_65_EXTENSION_BYTES <= RECORD_SIGNATURE_EXTENSION_BYTES);

/// Maximum bytes in an encoded node record body, its extension area included:
/// the largest fields and the room of [`RECORD_SIGNATURE_EXTENSION_BYTES`].
///
/// The bound is on the whole body. A record with shorter fields may use the
/// difference for other extensions.
pub const MAX_NODE_RECORD_BODY_BYTES: usize =
    MAX_NODE_RECORD_FIELDS_BYTES + RECORD_SIGNATURE_EXTENSION_BYTES;
/// Maximum bytes in an encoded node record: its length, body, and signature.
pub const MAX_NODE_RECORD_BYTES: usize = 4 + MAX_NODE_RECORD_BODY_BYTES + SIGNATURE_BYTES;
/// Maximum direct addresses in a node record.
pub const MAX_DIRECT_ADDRS_PER_RECORD: usize = 8;
/// Maximum services in a node record.
pub const MAX_SERVICES_PER_RECORD: usize = 8;
/// Maximum wanted services in a `GetPeers` query.
pub const MAX_GET_PEERS_WANTED_SERVICES: usize = 8;
/// Maximum services requested in a first-party live-service query.
pub const MAX_GET_SERVICES_WANTED: usize = 32;
/// Maximum first-party live summaries in a service response.
pub const MAX_SERVICE_SUMMARIES_PER_RESPONSE: usize = 8;
/// Maximum bytes in one length-delimited live summary payload.
pub const MAX_SERVICE_SUMMARY_BYTES: usize = 256;
/// Maximum records in a discovery response.
pub const MAX_DISCOVERY_RECORDS_PER_RESPONSE: usize = 32;
/// Maximum excluded node ids in a discovery query.
pub const MAX_DISCOVERY_EXCLUDED_NODE_IDS: usize = 256;
/// Maximum bytes in a service id.
pub const MAX_ZAKURA_SERVICE_ID_BYTES: usize = 32;
/// Default lifetime for locally authored discovery records.
pub const DEFAULT_DISCOVERY_RECORD_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Default minimum interval between active discovery refreshes.
pub const DEFAULT_DISCOVERY_REFRESH_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// Default peer sample size requested by active discovery.
pub const DEFAULT_DISCOVERY_PEER_SAMPLE_LIMIT: usize = 32;
/// Peer query interval while the ordinary connection target and spare reserve are met.
pub(super) const HEALTHY_PEER_QUERY_INTERVAL: Duration = Duration::from_secs(60);
/// Minimum distinct unconnected, dial-ready peers needed to slow peer queries.
const MIN_SPARE_DIAL_CANDIDATES: usize = 2;

/// Default maximum accepted future TTL on imported records.
pub const DEFAULT_DISCOVERY_MAX_RECORD_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Default expiry clock-skew tolerance for imported records.
pub const DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE: Duration = Duration::from_secs(5 * 60);
/// Default base backoff for discovery dials.
pub const DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE: Duration = Duration::from_secs(60);
/// Default maximum backoff for discovery dials.
pub const DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX: Duration = Duration::from_secs(60 * 60);
/// Default concurrent native discovery dial cap.
pub const DEFAULT_MAX_CONCURRENT_DISCOVERY_DIALS: usize = 4;
/// Default connection slots kept out of discovery dialing.
pub const DEFAULT_DISCOVERY_CONNECTION_HEADROOM: usize = 4;
/// Default Zakura connection cap used by standalone discovery-state tests.
pub const DEFAULT_DISCOVERY_ZAKURA_MAX_CONNECTIONS: usize = 32;
/// Default lifetime for first-party live service summaries.
pub const DEFAULT_LIVE_SERVICE_SUMMARY_TTL: Duration = Duration::from_secs(30);
/// Epoch length for per-requester peer-sample windows.
///
/// Fixed rather than configurable: it is a disclosure-policy bound, not a tuning knob, and a
/// per-node override would only weaken the property for that node's peers.
pub const DISCOVERY_DISCLOSURE_EPOCH: Duration = Duration::from_secs(10 * 60);

/// Native peer discovery service id.
pub const SERVICE_ID_DISCOVERY: &str = "zakura.discovery.v1";
/// Native header-sync service id.
///
/// Generation `v2` is the request-id correlated header-sync service. Generation `v1`
/// is retired, so a peer advertising only `v1` is not a header-sync candidate.
pub const SERVICE_ID_HEADER_SYNC: &str = "zakura.header_sync.v2";
/// Retired header-sync service id, kept only to keep a pre-upgrade peer's summaries
/// wire-valid. Never advertised, never selected on by itself.
pub const SERVICE_ID_HEADER_SYNC_RETIRED: &str = "zakura.header_sync.v1";
/// Native block-sync service id.
pub const SERVICE_ID_BLOCK_SYNC: &str = "zakura.block_sync.v1";
/// Native legacy gossip service id.
pub const SERVICE_ID_LEGACY_GOSSIP: &str = "zakura.legacy_gossip.v1";
/// Native legacy requests service id.
pub const SERVICE_ID_LEGACY_REQUESTS: &str = "zakura.legacy_requests.v1";
/// Native service discovery service id.
pub const SERVICE_ID_SERVICE_DISCOVERY: &str = "zakura.service_discovery.v1";
/// Retired header-sync summary tag, bound to [`SERVICE_ID_HEADER_SYNC_RETIRED`].
///
/// A pre-upgrade peer still sends this tag with the retired service id. Keeping the
/// binding lets its `Services` messages validate, so retiring header-sync v6 does not
/// tear down discovery with peers that have not upgraded. We never emit it, and the
/// summary is advisory only when the peer independently advertises the current
/// header-sync service.
pub const SUMMARY_TAG_HEADER_SYNC_RETIRED: u16 = 1;
/// Summary tag for [`DiscoveryServiceSummary`].
pub const SUMMARY_TAG_DISCOVERY_V1: u16 = 2;
/// Summary tag for [`BlockSyncServiceSummary`].
pub const SUMMARY_TAG_BLOCK_SYNC_V1: u16 = 3;
/// Summary tag for [`HeaderSyncServiceSummary`].
///
/// A distinct tag rather than a reuse of [`SUMMARY_TAG_HEADER_SYNC_RETIRED`]: peers
/// that predate it fall through to the unknown-tag path and ignore the summary,
/// instead of rejecting it as a service/tag mismatch.
pub const SUMMARY_TAG_HEADER_SYNC: u16 = 4;

const ZAKURA_NODE_RECORD_SIG_DOMAIN: &[u8] = b"zakura-node-record-v1";
/// Node record encoding version, bound into the signature pre-image.
///
/// Records are relayed third-party data, so this version is not negotiated per hop.
/// Version 2 added [`ZakuraNodeRecordBody::extensions`]. Future soft changes go in that
/// extension area and keep this version; only a change to the fixed fields bumps it.
const ZAKURA_NODE_RECORD_FORMAT_VERSION: u16 = 3;

/// A bounded ASCII Zakura service identifier.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ZakuraServiceId(String);

impl ZakuraServiceId {
    /// Creates a bounded ASCII service id.
    pub fn new(value: impl Into<String>) -> Result<Self, DiscoveryWireError> {
        let value = value.into();
        validate_service_id(value.as_bytes())?;
        Ok(Self(value))
    }

    /// Returns the service id as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the native peer discovery service id.
    pub fn discovery() -> Self {
        Self::new(SERVICE_ID_DISCOVERY)
            .expect("built-in Zakura discovery service id is non-empty bounded ASCII")
    }

    /// Returns the native header-sync service id.
    pub fn header_sync() -> Self {
        Self::new(SERVICE_ID_HEADER_SYNC)
            .expect("built-in Zakura header-sync service id is non-empty bounded ASCII")
    }

    /// Returns the retired header-sync service id.
    ///
    /// Only used to validate a pre-upgrade peer's summaries; never advertised.
    pub fn header_sync_retired() -> Self {
        Self::new(SERVICE_ID_HEADER_SYNC_RETIRED)
            .expect("built-in retired Zakura header-sync service id is non-empty bounded ASCII")
    }

    /// Returns the native block-sync service id.
    pub fn block_sync() -> Self {
        Self::new(SERVICE_ID_BLOCK_SYNC)
            .expect("built-in Zakura block-sync service id is non-empty bounded ASCII")
    }

    /// Returns the native legacy gossip service id.
    pub fn legacy_gossip() -> Self {
        Self::new(SERVICE_ID_LEGACY_GOSSIP)
            .expect("built-in Zakura legacy gossip service id is non-empty bounded ASCII")
    }

    /// Returns the native legacy requests service id.
    pub fn legacy_requests() -> Self {
        Self::new(SERVICE_ID_LEGACY_REQUESTS)
            .expect("built-in Zakura legacy requests service id is non-empty bounded ASCII")
    }

    /// Returns the native service discovery service id.
    pub fn service_discovery() -> Self {
        Self::new(SERVICE_ID_SERVICE_DISCOVERY)
            .expect("built-in Zakura service discovery id is non-empty bounded ASCII")
    }
}

impl fmt::Display for ZakuraServiceId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl TryFrom<&str> for ZakuraServiceId {
    type Error = DiscoveryWireError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl TryFrom<String> for ZakuraServiceId {
    type Error = DiscoveryWireError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// The signed fields in a Zakura node record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraNodeRecordBody {
    /// The author's keys. Their hash is the author's node id, and the
    /// record is signed with the Ed25519 key among them.
    pub keys: NodeKeyList,
    /// Direct dial addresses advertised by the author.
    pub direct_addrs: Vec<SocketAddr>,
    /// Native services advertised by the author.
    pub services: Vec<ZakuraServiceId>,
    /// Lowest supported Zakura protocol version.
    pub zakura_protocol_min: u16,
    /// Highest supported Zakura protocol version.
    pub zakura_protocol_max: u16,
    /// Zakura network id.
    pub network_id: ZakuraNetworkId,
    /// Genesis hash / chain id.
    pub chain_id: [u8; 32],
    /// Monotonic author sequence number.
    pub sequence: u64,
    /// Unix timestamp when this record expires.
    pub expires_at_unix_secs: u64,
    /// Signed extension area: every body byte after the fixed fields.
    ///
    /// The area is TLVs (`u16` type, `u16` length, value bytes). Its last two hold the
    /// author's ML-DSA-65 public key and record signature, which
    /// [`ZakuraNodeRecord::sign`] writes and [`ZakuraNodeRecord::verify`] requires; the
    /// `record_signature` module gives their encoding.
    ///
    /// Future record fields go before them as TLVs of other types, so a release can add
    /// record contents, such as a new address kind, without a hard break. A reader ignores
    /// TLVs it does not know. This release reads only the two it defines and keeps every
    /// byte verbatim, so both signatures still verify and a relayed record reaches the next
    /// hop unchanged. [`MAX_NODE_RECORD_BODY_BYTES`] bounds the whole body, extension area
    /// included.
    ///
    /// A new address kind MUST NOT appear as a new family byte in `direct_addrs`: a release
    /// that does not know the family skips the whole record.
    pub extensions: Vec<u8>,
}

impl ZakuraNodeRecordBody {
    /// The authoring node's id: the hash of [`Self::keys`].
    pub fn node_id(&self) -> NodeId {
        self.keys.node_id()
    }

    /// Encodes this body into canonical bytes for signing and verification.
    pub fn encode_for_signature(&self) -> Result<Vec<u8>, DiscoveryWireError> {
        self.encode_for_signature_with_room(0)
    }

    /// Encodes only the current body, counting any trailing signature TLV against the final cap.
    fn encode_for_signature_with_room(
        &self,
        trailing_bytes: usize,
    ) -> Result<Vec<u8>, DiscoveryWireError> {
        validate_record_body_bounds(self)?;

        let mut bytes = Vec::new();
        bytes.write_all(ZAKURA_NODE_RECORD_SIG_DOMAIN)?;
        bytes.write_u16::<LittleEndian>(ZAKURA_NODE_RECORD_FORMAT_VERSION)?;
        let body_start = bytes.len();
        write_record_body(self, &mut bytes);
        // Bound the body, not the pre-image, so every body that decodes also verifies.
        let body_len = (bytes.len() - body_start).saturating_add(trailing_bytes);
        if body_len > MAX_NODE_RECORD_BODY_BYTES {
            return Err(DiscoveryWireError::OversizedPayload {
                actual: body_len,
                max: MAX_NODE_RECORD_BODY_BYTES,
            });
        }
        Ok(bytes)
    }
}

/// A self-signed Zakura node record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraNodeRecord {
    /// Signed record body. Its extension area ends in the author's ML-DSA-65 key and
    /// signature.
    pub body: ZakuraNodeRecordBody,
    /// Ed25519 signature over [`ZakuraNodeRecordBody::encode_for_signature`], by the key
    /// behind [`ZakuraNodeRecordBody::node_id`].
    pub signature: [u8; 64],
}

impl ZakuraNodeRecord {
    /// Signs `body` with both of the signer's keys, when its full author key
    /// list matches the signer's credential.
    ///
    /// `body.extensions` holds the author's other extensions. The returned
    /// record's area is those, then the signer's ML-DSA-65 key and its
    /// ML-DSA-65 signature over the body up to there, and the Ed25519
    /// signature covers the whole body. A body taken from an earlier record
    /// of the signer still ends in that record's key and signature, and they
    /// are replaced.
    ///
    /// The ML-DSA-65 signature is hedged with fresh randomness, so signing
    /// one body twice gives two records that differ in their signatures.
    pub fn sign(
        body: ZakuraNodeRecordBody,
        secret_key: &NodeSecretKey,
    ) -> Result<Self, DiscoveryWireError> {
        use rand_10::Rng;

        let mut randomness = [0; 32];
        zakura_rt::rand::rng().fill_bytes(&mut randomness);
        Self::sign_with_randomness(body, secret_key, randomness)
    }

    /// Signs `body` as [`Self::sign`] does, hedging the ML-DSA-65 signature
    /// with `randomness`. The same inputs give the same record, which a
    /// known-answer test needs. A caller that publishes the record draws
    /// `randomness` fresh for each signature.
    pub fn sign_with_randomness(
        mut body: ZakuraNodeRecordBody,
        secret_key: &NodeSecretKey,
        randomness: [u8; 32],
    ) -> Result<Self, DiscoveryWireError> {
        if &body.keys != secret_key.key_list() {
            return Err(DiscoveryWireError::SigningKeyMismatch);
        }
        record_signature::write_key(&mut body.extensions, secret_key)?;
        let prefix = body.encode_for_signature_with_room(record_signature::SIGNATURE_TLV_BYTES)?;
        let ml_dsa_signature = secret_key
            .sign_record_ml_dsa_65(&prefix, randomness)
            .map_err(|_| DiscoveryWireError::RecordSigning)?;
        record_signature::write_signature(&mut body.extensions, &ml_dsa_signature);
        let signature = secret_key.sign(&body.encode_for_signature()?);
        Ok(Self { body, signature })
    }

    /// Verifies this record's signatures and advisory import context.
    ///
    /// The author's checks run first, so an expired record with a bad
    /// signature fails as [`DiscoveryRecordError::InvalidSignature`].
    pub fn verify(
        &self,
        context: &DiscoveryRecordValidationContext,
    ) -> Result<(), DiscoveryRecordError> {
        self.verify_authentic(context)?;
        validate_record_expiry(&self.body, context)
    }

    /// Verifies what only the record's author controls: bounds, both
    /// signatures, network, chain, and protocol overlap. Expiry depends on
    /// the local clock, so [`validate_record_expiry`] checks it separately.
    ///
    /// A record is authentic only if its Ed25519 signature and its ML-DSA-65
    /// signature both verify, so forging one takes a break of both schemes.
    /// A key list that lacks the Ed25519 entry or the ML-DSA-65 entry is
    /// unverifiable, not forged (zakura-quic ID-11).
    pub(super) fn verify_authentic(
        &self,
        context: &DiscoveryRecordValidationContext,
    ) -> Result<(), DiscoveryRecordError> {
        validate_record_body_bounds(&self.body)?;
        let keys = &self.body.keys;
        // Decided from the key list alone, before any signature, so a record
        // this release can't verify is never held against its relay.
        let ed25519 = keys
            .ed25519()
            .filter(|_| keys.contains_tag(ML_DSA_65_KEY_TAG))
            .ok_or(DiscoveryRecordError::NoSupportedKey)?;
        let pre_image = self
            .body
            .encode_for_signature()
            .map_err(DiscoveryRecordError::Wire)?;
        // The TLS handshake verifies with the same strict policy. A key with a
        // torsion component passes the cofactored equation alone, but it can
        // never authenticate a dial, so its record is useless to the book.
        //
        // Ed25519 goes first, as it did when it was the only check, so a
        // record it refuses fails as it always has. The order changes no
        // verdict: either failure refuses the record with the same severity.
        ed25519
            .verify_strict(&pre_image, &self.signature)
            .map_err(|_| DiscoveryRecordError::InvalidSignature)?;
        record_signature::verify(keys, &self.body.extensions, &pre_image)?;
        validate_record_context(&self.body, context)
    }
}

/// Context used when validating a node record for import.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DiscoveryRecordValidationContext {
    /// Expected local network id.
    pub expected_network_id: ZakuraNetworkId,
    /// Expected local chain id.
    pub expected_chain_id: [u8; 32],
    /// Current Unix timestamp.
    pub current_unix_secs: u64,
    /// Lowest locally supported Zakura protocol version.
    pub supported_protocol_min: u16,
    /// Highest locally supported Zakura protocol version.
    pub supported_protocol_max: u16,
    /// Maximum accepted record TTL beyond `current_unix_secs`.
    pub max_record_ttl: Duration,
    /// Accepted wall-clock skew on expiry edges.
    pub clock_skew_tolerance: Duration,
}

/// Bounded peer sample request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetPeers {
    /// Maximum requested records.
    pub limit: u16,
    /// Optional service filter.
    pub wanted_services: Vec<ZakuraServiceId>,
    /// Node ids the responder should not return, as raw bytes in ascending
    /// order.
    pub exclude_node_ids: Vec<[u8; 32]>,
}

/// First-party live service summary request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetServices {
    /// Requested service ids, or empty for every locally available summary.
    pub wanted_services: Vec<ZakuraServiceId>,
}

impl GetServices {
    /// Whether this query asks for `service`. An empty wanted list asks for
    /// every service.
    pub(crate) fn wants(&self, service: &ZakuraServiceId) -> bool {
        self.wanted_services.is_empty() || self.wanted_services.contains(service)
    }
}

/// First-party live service summary response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Services {
    /// Node id of the responder that authored these live summaries.
    pub node_id: NodeId,
    /// Unix timestamp after which these live summaries are stale.
    pub expires_at_unix_secs: u64,
    /// Length-delimited live summaries for this responder only.
    pub summaries: Vec<ServiceSummaryEnvelope>,
}

/// Length-delimited live service summary envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceSummaryEnvelope {
    /// Service this summary describes.
    pub service_id: ZakuraServiceId,
    /// Versioned summary tag for the payload.
    pub summary_tag: u16,
    /// Bounded encoded summary payload.
    pub summary_bytes: Vec<u8>,
}

impl ServiceSummaryEnvelope {
    /// Build a header-sync summary envelope.
    pub fn header_sync(summary: &HeaderSyncServiceSummary) -> Result<Self, DiscoveryWireError> {
        let mut summary_bytes = Vec::new();
        encode_header_sync_summary(summary, &mut summary_bytes)?;
        Ok(Self {
            service_id: ZakuraServiceId::header_sync(),
            summary_tag: SUMMARY_TAG_HEADER_SYNC,
            summary_bytes,
        })
    }

    /// Build a discovery summary envelope.
    pub fn discovery(summary: &DiscoveryServiceSummary) -> Result<Self, DiscoveryWireError> {
        let mut summary_bytes = Vec::new();
        encode_discovery_summary(summary, &mut summary_bytes)?;
        Ok(Self {
            service_id: ZakuraServiceId::discovery(),
            summary_tag: SUMMARY_TAG_DISCOVERY_V1,
            summary_bytes,
        })
    }

    /// Build a block-sync summary envelope.
    pub fn block_sync(summary: &BlockSyncServiceSummary) -> Result<Self, DiscoveryWireError> {
        let mut summary_bytes = Vec::new();
        encode_block_sync_summary(summary, &mut summary_bytes)?;
        Ok(Self {
            service_id: ZakuraServiceId::block_sync(),
            summary_tag: SUMMARY_TAG_BLOCK_SYNC_V1,
            summary_bytes,
        })
    }

    /// Decode this envelope as a header-sync summary when its tag/service pair matches.
    pub fn decode_header_sync(
        &self,
    ) -> Result<Option<HeaderSyncServiceSummary>, DiscoveryWireError> {
        let is_current_header_summary = self.summary_tag == SUMMARY_TAG_HEADER_SYNC
            && self.service_id == ZakuraServiceId::header_sync();
        let is_retired_header_summary = self.summary_tag == SUMMARY_TAG_HEADER_SYNC_RETIRED
            && self.service_id == ZakuraServiceId::header_sync_retired();

        if !is_current_header_summary && !is_retired_header_summary {
            return Ok(None);
        }

        decode_header_sync_summary(&self.summary_bytes).map(Some)
    }

    /// Decode this envelope as a discovery summary when its tag matches.
    pub fn decode_discovery(&self) -> Result<Option<DiscoveryServiceSummary>, DiscoveryWireError> {
        if self.summary_tag == SUMMARY_TAG_DISCOVERY_V1 {
            decode_discovery_summary(&self.summary_bytes).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Decode this envelope as a block-sync summary when its tag matches.
    pub fn decode_block_sync(&self) -> Result<Option<BlockSyncServiceSummary>, DiscoveryWireError> {
        if self.summary_tag == SUMMARY_TAG_BLOCK_SYNC_V1 {
            decode_block_sync_summary(&self.summary_bytes).map(Some)
        } else {
            Ok(None)
        }
    }
}

/// Header-sync live summary used only as a dial/admission hint.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct HeaderSyncServiceSummary {
    /// Best known header height.
    pub best_height: block::Height,
    /// Best known header hash.
    pub best_hash: block::Hash,
    /// Finalized height, when cheaply available.
    pub finalized_height: Option<block::Height>,
    /// Whether this node is currently serving headers.
    pub serving_headers: bool,
    /// Free inbound header-sync slots.
    pub inbound_slots_free: u16,
    /// Maximum inbound header-sync slots.
    pub inbound_slots_max: u16,
    /// Free outbound header-sync slots.
    pub outbound_slots_free: u16,
    /// Maximum outbound header-sync slots.
    pub outbound_slots_max: u16,
}

impl HeaderSyncServiceSummary {
    /// Build a summary from the header-sync reactor's cheap local snapshots.
    pub fn from_snapshot(
        best_height: block::Height,
        best_hash: block::Hash,
        finalized_height: Option<block::Height>,
        serving_headers: bool,
        peers: ServicePeerSnapshot,
    ) -> Self {
        Self {
            best_height,
            best_hash,
            finalized_height,
            serving_headers,
            inbound_slots_free: saturating_u16(peers.inbound_slots_free),
            inbound_slots_max: saturating_u16(
                peers.inbound_peers.saturating_add(peers.inbound_slots_free),
            ),
            outbound_slots_free: saturating_u16(peers.outbound_slots_free),
            outbound_slots_max: saturating_u16(
                peers
                    .outbound_peers
                    .saturating_add(peers.outbound_slots_free),
            ),
        }
    }
}

/// Discovery live summary used only as a dial/admission hint.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct DiscoveryServiceSummary {
    /// Free inbound discovery exchange slots.
    pub peer_exchange_slots_free: u16,
    /// Maximum records this node will return in one peer response.
    pub max_records_per_response: u16,
    /// Whether this node expects to disconnect after one exchange.
    pub expected_disconnect_after_exchange: bool,
}

impl DiscoveryServiceSummary {
    /// Build a summary from the discovery runtime's cheap local snapshots.
    pub fn from_snapshot(
        peers: ServicePeerSnapshot,
        max_records_per_response: usize,
        expected_disconnect_after_exchange: bool,
    ) -> Self {
        Self {
            peer_exchange_slots_free: saturating_u16(peers.inbound_slots_free),
            max_records_per_response: saturating_u16(
                max_records_per_response.min(MAX_DISCOVERY_RECORDS_PER_RESPONSE),
            ),
            expected_disconnect_after_exchange,
        }
    }
}

/// Block-sync live summary used only as a dial/admission hint.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct BlockSyncServiceSummary {
    /// Earliest committed body height this node can serve.
    pub servable_low: block::Height,
    /// Highest committed body height this node can serve.
    pub servable_high: block::Height,
    /// Hash of [`servable_high`](Self::servable_high).
    pub tip_hash: block::Hash,
    /// Free serving slots for inbound `GetBlocks` requests.
    pub free_slots: u16,
    /// Maximum blocks this node will return in one block-sync response.
    pub max_blocks_per_response: u32,
    /// Maximum encoded bytes this node will return in one block-sync response.
    pub max_response_bytes: u32,
}

impl BlockSyncServiceSummary {
    /// Build a summary from the block-sync reactor's cheap local status and peer snapshots.
    pub fn from_status_and_snapshot(status: BlockSyncStatus, peers: ServicePeerSnapshot) -> Self {
        Self {
            servable_low: status.servable_low,
            servable_high: status.servable_high,
            tip_hash: status.tip_hash,
            free_slots: saturating_u16(peers.inbound_slots_free),
            max_blocks_per_response: status.max_blocks_per_response,
            max_response_bytes: status.max_response_bytes,
        }
    }
}

/// Native discovery protocol messages.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DiscoveryMessage {
    /// Sender's signed self-record.
    Hello {
        /// Signed node record.
        record: ZakuraNodeRecord,
    },
    /// Request a bounded peer sample.
    GetPeers(GetPeers),
    /// Bounded signed peer records.
    Peers {
        /// Signed node records.
        records: Vec<ZakuraNodeRecord>,
    },
    /// Request first-party live service summaries.
    GetServices(GetServices),
    /// First-party live service summaries.
    Services(Services),
}

/// A malformed discovery wire message.
#[derive(Error, Debug)]
pub enum DiscoveryWireError {
    /// A payload exceeded its hard cap.
    #[error("Zakura discovery payload length {actual} exceeds hard cap {max}")]
    OversizedPayload {
        /// Actual payload length.
        actual: usize,
        /// Maximum allowed payload length.
        max: usize,
    },

    /// An I/O error while encoding or decoding.
    #[error("Zakura discovery wire I/O error: {0}")]
    Io(#[from] io::Error),

    /// The network id is unknown.
    #[error("invalid Zakura discovery network id {0}")]
    InvalidNetworkId(u32),

    /// A first-party live field described a different node than the authenticated peer.
    #[error("Zakura discovery {field} does not match authenticated peer node id")]
    MismatchedNodeId {
        /// Field name.
        field: &'static str,
    },

    /// A decoded payload had trailing bytes.
    #[error("trailing bytes in Zakura discovery payload")]
    TrailingBytes,

    /// A required field was empty.
    #[error("empty Zakura discovery {0}")]
    Empty(&'static str),

    /// A service id was not ASCII.
    #[error("Zakura discovery service id is not ASCII")]
    NonAsciiServiceId,

    /// A boolean field was not encoded as 0 or 1.
    #[error("invalid Zakura discovery boolean {field} value {value}")]
    InvalidBoolean {
        /// Field name.
        field: &'static str,
        /// Encoded value.
        value: u8,
    },

    /// A block height exceeded Zebra's accepted height range.
    #[error("invalid Zakura discovery block height {0}")]
    InvalidHeight(u32),

    /// A numeric conversion failed while handling bounded data.
    #[error("numeric overflow while encoding Zakura discovery {0}")]
    NumericOverflow(&'static str),

    /// The signer's credential and the record name different nodes.
    #[error("Zakura discovery record author differs from the signer's node ID")]
    SigningKeyMismatch,

    /// The body's extension area can't take the record's ML-DSA-65 key and
    /// signature: its other extensions are not whole, or already hold one.
    #[error("Zakura discovery record can't take its ML-DSA-65 signature: {0}")]
    RecordSignature(#[from] RecordSignatureError),

    /// ML-DSA-65 signing gave up, which no honest input causes in practice.
    #[error("ML-DSA-65 could not sign the Zakura discovery record")]
    RecordSigning,

    /// The record has an invalid protocol range.
    #[error("invalid Zakura discovery protocol range")]
    InvalidProtocolRange,

    /// This node advertises more services than its record carries.
    #[error("this node advertises {actual} distinct services, but a Zakura discovery record carries at most {max}")]
    TooManyAdvertisedServices {
        /// Distinct services this node advertises.
        actual: usize,
        /// Maximum services in a record.
        max: usize,
    },
}

/// A signed record failed validation for import.
#[derive(Error, Debug)]
pub enum DiscoveryRecordError {
    /// The record wire shape or local bounds are invalid.
    #[error(transparent)]
    Wire(#[from] DiscoveryWireError),

    /// The record's public key bytes are malformed.
    #[error("malformed Zakura discovery node id")]
    MalformedNodeId,

    /// The record's Ed25519 signature does not verify.
    #[error("invalid Zakura discovery record signature")]
    InvalidSignature,

    /// The record's key list names an ML-DSA-65 key, and the record does not
    /// carry that key and a valid signature by it.
    #[error("invalid Zakura discovery record ML-DSA-65 signature: {0}")]
    InvalidMlDsaSignature(#[from] RecordSignatureError),

    /// The author's key list is well formed but lacks a key this release
    /// verifies a record with, the Ed25519 or the ML-DSA-65 one, so the
    /// record can't be verified.
    ///
    /// This is not the sender's fault: a node relays key lists it can't read
    /// byte for byte. It MUST only drop the record, in this and every later
    /// release, or a newer node would disconnect older relays.
    #[error("Zakura discovery record has no supported key")]
    NoSupportedKey,

    /// The record is expired beyond clock skew tolerance.
    #[error("expired Zakura discovery record")]
    Expired,

    /// The record expires too far in the future.
    #[error("far-future Zakura discovery record expiry")]
    FarFutureExpiry,

    /// The record is for another network.
    #[error("wrong Zakura discovery network")]
    WrongNetwork,

    /// The record is for another chain.
    #[error("wrong Zakura discovery chain")]
    WrongChain,

    /// The record's protocol range is invalid or incompatible.
    #[error("incompatible Zakura discovery protocol range")]
    IncompatibleProtocol,
}

/// Default maximum discovery book entries learned from peers.
pub const DEFAULT_MAX_DISCOVERY_BOOK_RECORDS: usize = 10_000;

/// Default maximum third-party discovery book entries attributed to one relay.
///
/// An honest relay discloses at most one window of 32 records per requester per
/// 10-minute epoch, so this holds eight epochs of distinct windows. It stops one
/// relay from filling the book. A relay at its quota adds an entry only in
/// place of its own expired entries. The quota does not bound insert work; the
/// `Peers` reservation, 32 records per `GetPeers`, does.
pub const DEFAULT_MAX_DISCOVERY_RECORDS_PER_SOURCE: usize = 256;

const HIGH_DIAL_FAILURE_COUNT: u32 = 3;

/// Local storage limits for the native Zakura discovery book.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ZakuraDiscoveryBookLimits {
    /// Maximum non-static records learned from peers.
    pub max_records: usize,
    /// Maximum records imported from one peer response.
    pub max_imported_records_per_response: usize,
    /// Maximum direct addresses in an imported record.
    pub max_direct_addrs_per_record: usize,
    /// Maximum services in an imported record.
    pub max_services_per_record: usize,
    /// Maximum encoded record size accepted by the book.
    pub max_encoded_record_bytes: usize,
    /// Maximum third-party records attributed to one relay.
    pub max_records_per_source: usize,
}

impl Default for ZakuraDiscoveryBookLimits {
    fn default() -> Self {
        Self {
            max_records: DEFAULT_MAX_DISCOVERY_BOOK_RECORDS,
            max_imported_records_per_response: MAX_DISCOVERY_RECORDS_PER_RESPONSE,
            max_direct_addrs_per_record: MAX_DIRECT_ADDRS_PER_RECORD,
            max_services_per_record: MAX_SERVICES_PER_RECORD,
            max_encoded_record_bytes: MAX_NODE_RECORD_BYTES,
            max_records_per_source: DEFAULT_MAX_DISCOVERY_RECORDS_PER_SOURCE,
        }
    }
}

/// A stored Zakura discovery record with local dial metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraDiscoveryEntry {
    record: VerifiedRecord,
    source: Option<NodeId>,
    is_static: bool,
    last_seen: u64,
    last_dial_attempt: Option<u64>,
    last_success: Option<u64>,
    last_short_lived_exchange: Option<u64>,
    confirmed_addrs: Vec<SocketAddr>,
    dialed_addrs: Vec<SocketAddr>,
    failure_count: u32,
    /// No dial before this Unix time after an ALPN mismatch (zakura-quic DIAL-5).
    alpn_backoff_until: Option<u64>,
}

impl ZakuraDiscoveryEntry {
    /// Returns the latest valid signed record for this node.
    pub fn record(&self) -> &ZakuraNodeRecord {
        &self.record
    }

    /// Returns the stored record's verification evidence.
    pub(super) fn verified_record(&self) -> &VerifiedRecord {
        &self.record
    }

    /// Returns the peer that supplied this record, if any.
    pub fn source(&self) -> Option<NodeId> {
        self.source
    }

    /// Returns true when this entry came from static/bootstrap configuration.
    pub fn is_static(&self) -> bool {
        self.is_static
    }

    /// Returns when this entry was last seen as a Unix timestamp.
    pub fn last_seen(&self) -> u64 {
        self.last_seen
    }

    /// Returns the last dial attempt as a Unix timestamp.
    pub fn last_dial_attempt(&self) -> Option<u64> {
        self.last_dial_attempt
    }

    /// Returns the last successful dial as a Unix timestamp.
    pub fn last_success(&self) -> Option<u64> {
        self.last_success
    }

    /// Returns the last successful short-lived discovery exchange as a Unix timestamp.
    pub fn last_short_lived_exchange(&self) -> Option<u64> {
        self.last_short_lived_exchange
    }

    /// Returns the stored record's addresses that this node confirmed, in
    /// canonical form.
    ///
    /// A connection confirms only the remote address it authenticated: the
    /// record addresses on the IP of the record owner's own `Hello` session,
    /// or the exact address a successful local dial reached. A trusted static/operator import confirms
    /// every address of its record. Third-party gossip confirms nothing.
    ///
    /// An entry with a confirmed address is eligible for peer samples. A
    /// replacement record keeps only the confirmed addresses it still lists.
    /// A record that replaces an expired one without a higher sequence keeps
    /// none, and only the replacing import's own authenticated addresses are
    /// confirmed.
    pub fn confirmed_addrs(&self) -> &[SocketAddr] {
        &self.confirmed_addrs
    }

    /// Returns the confirmed addresses that a successful local dial reached,
    /// in canonical form.
    ///
    /// A `Hello` confirms every record address on its IP, so the dial
    /// candidate lists these addresses before the other confirmed ones. The
    /// rules of [`Self::confirmed_addrs`] for replacement records apply to
    /// these addresses too.
    pub fn dialed_addrs(&self) -> &[SocketAddr] {
        &self.dialed_addrs
    }

    /// Returns true when the stored record lists an address this node confirmed.
    pub fn is_confirmed(&self) -> bool {
        !self.confirmed_addrs.is_empty()
    }

    /// Adds the `authenticated` and `dialed` addresses that the stored record
    /// lists, and returns true when that confirms a previously unconfirmed
    /// entry.
    ///
    /// A `dialed` address is also confirmed. The confirmed and dialed
    /// addresses stay canonical, sorted and free of duplicates, and the
    /// stored record lists each of them. An import or dial that adds nothing
    /// changes nothing and allocates nothing.
    fn confirm(&mut self, authenticated: &[SocketAddr], dialed: &[SocketAddr]) -> bool {
        if authenticated.is_empty() && dialed.is_empty() {
            return false;
        }
        let was_confirmed = self.is_confirmed();
        for addr in authenticated.iter().chain(dialed) {
            insert_listed(&mut self.confirmed_addrs, &self.record, *addr);
        }
        for addr in dialed {
            insert_listed(&mut self.dialed_addrs, &self.record, *addr);
        }
        !was_confirmed && self.is_confirmed()
    }

    /// Stores `record` in place of the entry's record, and keeps only the
    /// confirmed and dialed addresses that `record` lists.
    fn replace_record(&mut self, record: VerifiedRecord) {
        self.record = record;
        let record = &self.record;
        self.confirmed_addrs
            .retain(|addr| lists_addr(record, *addr));
        self.dialed_addrs.retain(|addr| lists_addr(record, *addr));
    }

    /// Returns the consecutive dial failure count.
    pub fn failure_count(&self) -> u32 {
        self.failure_count
    }
}

/// A persistence-layer entry for the discovery book.
///
/// This type intentionally contains no filesystem behavior. Cache readers and
/// writers can serialize these values, then re-import them through the book so
/// every loaded record is re-validated before use.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraDiscoveryPersistedEntry {
    /// The signed node record.
    pub record: ZakuraNodeRecord,
    /// The peer that supplied the record, if any.
    pub source: Option<NodeId>,
    /// Whether this entry came from static/bootstrap configuration.
    pub is_static: bool,
    /// Last seen Unix timestamp.
    pub last_seen: u64,
    /// Last dial attempt Unix timestamp.
    pub last_dial_attempt: Option<u64>,
    /// Last successful dial Unix timestamp.
    pub last_success: Option<u64>,
    /// Confirmed addresses, as [`ZakuraDiscoveryEntry::confirmed_addrs`] returns them.
    pub confirmed_addrs: Vec<SocketAddr>,
    /// Dialed addresses, as [`ZakuraDiscoveryEntry::dialed_addrs`] returns them.
    pub dialed_addrs: Vec<SocketAddr>,
    /// Consecutive dial failure count.
    pub failure_count: u32,
}

/// A locally dialable discovery candidate.
///
/// Candidates may come from signed discovery records or from trusted static bootstrap
/// configuration. Only signed records are eligible for peer samples; unsigned static candidates
/// are local dial hints.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraDiscoveryDialCandidate {
    /// Candidate node id.
    pub node_id: NodeId,
    /// Direct addresses to pass to iroh for dialing.
    pub direct_addrs: Vec<SocketAddr>,
    /// Whether this candidate came from static/operator configuration.
    pub is_static: bool,
}

/// What a dialer did with one offered dial candidate.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum DialAdmission {
    /// The dialer will dial the candidate. It counts toward the round's limit.
    Admitted,
    /// The dialer can't dial the candidate now. The next candidate takes its
    /// place.
    Skipped,
    /// The dialer can't dial any more candidates this round.
    Exhausted,
}

/// What the discovery book knows about dialing one node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum DialTarget {
    /// The book has no usable record or static candidate for the node, or the
    /// node is this one.
    Unknown,
    /// The node can be dialed once its backoff ends.
    InBackoff,
    /// The node can be dialed now, at these addresses.
    Dialable(ZakuraDiscoveryDialCandidate),
}

impl ZakuraDiscoveryDialCandidate {
    /// Converts this candidate into a dial address.
    pub fn node_addr(&self) -> NodeAddr {
        NodeAddr {
            id: self.node_id,
            direct: self.direct_addrs.clone(),
        }
    }
}

/// Header-sync candidate selection hints owned by the header-sync reactor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraHeaderSyncCandidateState {
    /// Lowest header height that would make a new peer useful.
    pub target_height: block::Height,
    /// Peers already admitted by header sync; advisory "full" summaries do not remove them.
    pub admitted_node_ids: Vec<NodeId>,
    /// Peers in local, non-punitive advisory backoff after failing to confirm usefulness.
    ///
    /// Sorted and deduplicated, so readers can binary-search it.
    pub backed_off_node_ids: Vec<NodeId>,
}

impl Default for ZakuraHeaderSyncCandidateState {
    fn default() -> Self {
        Self {
            target_height: block::Height::MIN,
            admitted_node_ids: Vec::new(),
            backed_off_node_ids: Vec::new(),
        }
    }
}

/// Block-sync candidate selection hints owned by the block-sync reactor.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ZakuraBlockSyncCandidateState {
    /// Header-known body heights currently missing from local state.
    pub missing_block_bodies: Vec<block::Height>,
    /// Peers already admitted by block sync; advisory "full" summaries do not remove them.
    pub admitted_node_ids: Vec<NodeId>,
}

/// The result of importing one signed discovery record.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ImportOutcome {
    /// A new node entry was inserted.
    Added,
    /// A newer signed record replaced the previous signed record.
    Updated,
    /// An equal-sequence record refreshed local metadata only.
    MetadataUpdated,
    /// An older record was valid but ignored.
    IgnoredOlder,
}

/// Summary of importing a bounded batch of discovery records.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub struct ImportBatchOutcome {
    /// Number of records offered to the book before the per-response cap stopped import.
    pub attempted: usize,
    /// Number of newly added records.
    pub added: usize,
    /// Number of updated records.
    pub updated: usize,
    /// Number of metadata-only updates.
    pub metadata_updated: usize,
    /// Number of older records ignored.
    pub ignored_older: usize,
    /// Number of records rejected by validation.
    pub rejected: usize,
    /// Number of records skipped because the response exceeded the import cap.
    pub dropped_for_limit: usize,
}

impl ImportBatchOutcome {
    pub(super) fn record_success(&mut self, outcome: ImportOutcome) {
        match outcome {
            ImportOutcome::Added => self.added += 1,
            ImportOutcome::Updated => self.updated += 1,
            ImportOutcome::MetadataUpdated => self.metadata_updated += 1,
            ImportOutcome::IgnoredOlder => self.ignored_older += 1,
        }
    }
}

/// A discovery book import or storage error.
#[derive(Error, Debug)]
pub enum DiscoveryBookError {
    /// The signed record failed validation.
    #[error(transparent)]
    Record(#[from] DiscoveryRecordError),

    /// The record describes the local node and self-record import was not requested.
    #[error("Zakura discovery book rejected local self-record")]
    SelfRecord,

    /// A connected peer's self-record did not match its authenticated identity.
    #[error("Zakura discovery connected self-record author does not match authenticated peer")]
    MismatchedConnectedPeerRecord,

    /// The record has no direct address usable for a future dial attempt.
    #[error("Zakura discovery record has no usable direct address")]
    NoUsableDirectAddress,

    /// The record contains a direct address that must not be used for discovery.
    #[error("Zakura discovery record contains non-dialable direct address {addr}")]
    NonDialableDirectAddress {
        /// The rejected direct address.
        addr: SocketAddr,
    },

    /// The runtime shut down before the record's verification ran.
    #[error("Zakura discovery record verification was cancelled")]
    VerificationCancelled,

    /// A record field exceeded a book-specific storage limit.
    #[error("Zakura discovery record {field} count {actual} exceeds book limit {max}")]
    Limit {
        /// The limited field.
        field: &'static str,
        /// Actual count or size.
        actual: usize,
        /// Maximum accepted count or size.
        max: usize,
    },
}

/// What a failed record import means for the peer that sent it.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum RecordVerdict {
    /// Local policy or the local clock rejected an authentic record.
    Drop,
    /// The peer sent a record no conformant peer sends.
    Disconnect,
}

/// The verdict for a failed `Hello` import.
///
/// The match names every variant, so a new error fails the build until it is
/// classified. Expiry depends on the local clock and TTL, and address and
/// storage policy are local, so those only drop the record.
pub(super) fn hello_verdict(error: &DiscoveryBookError) -> RecordVerdict {
    match error {
        DiscoveryBookError::Record(error) => match error {
            DiscoveryRecordError::Wire(_)
            | DiscoveryRecordError::MalformedNodeId
            | DiscoveryRecordError::InvalidSignature
            | DiscoveryRecordError::InvalidMlDsaSignature(_)
            | DiscoveryRecordError::WrongNetwork
            | DiscoveryRecordError::WrongChain
            | DiscoveryRecordError::IncompatibleProtocol => RecordVerdict::Disconnect,
            DiscoveryRecordError::NoSupportedKey
            | DiscoveryRecordError::Expired
            | DiscoveryRecordError::FarFutureExpiry => RecordVerdict::Drop,
        },
        DiscoveryBookError::MismatchedConnectedPeerRecord => RecordVerdict::Disconnect,
        DiscoveryBookError::SelfRecord
        | DiscoveryBookError::NoUsableDirectAddress
        | DiscoveryBookError::NonDialableDirectAddress { .. }
        | DiscoveryBookError::Limit { .. }
        | DiscoveryBookError::VerificationCancelled => RecordVerdict::Drop,
    }
}

/// The verdict for a relayed record that failed its author checks.
///
/// The match names every variant, so a new error fails the build until it is
/// classified. A relay cannot change a third party's signed bytes, and it can
/// know nodes whose protocol range does not overlap this node's, so that
/// record only drops. A record can expire in transit, so expiry only drops.
fn relay_verdict(error: &DiscoveryRecordError) -> RecordVerdict {
    match error {
        DiscoveryRecordError::IncompatibleProtocol
        | DiscoveryRecordError::NoSupportedKey
        | DiscoveryRecordError::Expired
        | DiscoveryRecordError::FarFutureExpiry => RecordVerdict::Drop,
        DiscoveryRecordError::Wire(_)
        | DiscoveryRecordError::MalformedNodeId
        | DiscoveryRecordError::InvalidSignature
        | DiscoveryRecordError::InvalidMlDsaSignature(_)
        | DiscoveryRecordError::WrongNetwork
        | DiscoveryRecordError::WrongChain => RecordVerdict::Disconnect,
    }
}

/// Runs the author checks of relayed records. Returns the authentic records
/// and the number dropped, or the first error that disconnects the relay.
fn verify_relayed(
    records: Vec<ZakuraNodeRecord>,
    context: &DiscoveryRecordValidationContext,
) -> Result<(Vec<VerifiedRecord>, usize), DiscoveryRecordError> {
    let mut authentic = Vec::with_capacity(records.len());
    let mut dropped = 0;
    for record in records {
        match VerifiedRecord::verify(record, context) {
            Ok(verified) => authentic.push(verified),
            Err(error) => match relay_verdict(&error) {
                RecordVerdict::Drop => dropped += 1,
                RecordVerdict::Disconnect => return Err(error),
            },
        }
    }
    Ok((authentic, dropped))
}

/// A book file entry whose record passed its author checks, with the dial
/// history the file kept for it.
#[derive(Debug)]
pub(super) struct VerifiedPersistedEntry {
    record: VerifiedRecord,
    metadata: DiscoveryEntryMetadata,
}

/// Runs the author checks of book file entries. Returns the authentic
/// entries and the number refused. The file is local, so a refused record
/// costs nobody a connection.
fn verify_persisted(
    entries: impl IntoIterator<Item = ZakuraDiscoveryPersistedEntry>,
    context: &DiscoveryRecordValidationContext,
) -> (Vec<VerifiedPersistedEntry>, usize) {
    let mut authentic = Vec::new();
    let mut refused = 0;
    for entry in entries {
        let metadata = DiscoveryEntryMetadata {
            source: entry.source,
            is_static: entry.is_static,
            last_seen: entry.last_seen,
            last_dial_attempt: entry.last_dial_attempt,
            last_success: entry.last_success,
            confirmed_addrs: entry.confirmed_addrs,
            dialed_addrs: entry.dialed_addrs,
            failure_count: entry.failure_count,
        };
        match VerifiedRecord::verify(entry.record, context) {
            Ok(record) => authentic.push(VerifiedPersistedEntry { record, metadata }),
            Err(_) => refused += 1,
        }
    }
    (authentic, refused)
}

/// The secret key for a requester's disclosure window.
/// The runtime supplies random bytes; replay supplies the recorded bytes.
#[derive(Clone)]
pub(super) struct DisclosureKey([u8; 32]);

impl DisclosureKey {
    pub(super) fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    fn random() -> Self {
        use rand_10::Rng;

        let mut bytes = [0; 32];
        zakura_rt::rand::rng().fill_bytes(&mut bytes);
        Self::new(bytes)
    }

    /// Keys a requester's sample window with domain-separated BLAKE2b.
    /// The explicit key and little-endian epoch make identical inputs replayable.
    fn hash(&self, requester: NodeId, epoch: u64) -> u64 {
        let mut hasher = blake2b_simd::Params::new()
            .hash_length(8)
            .key(&self.0)
            .personal(b"ZkDiscWindowV1__")
            .to_state();
        hasher.update(requester.as_bytes());
        hasher.update(&epoch.to_le_bytes());
        u64::from_le_bytes(
            hasher
                .finalize()
                .as_bytes()
                .try_into()
                .expect("the configured hash has eight bytes"),
        )
    }
}

impl fmt::Debug for DisclosureKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DisclosureKey").finish_non_exhaustive()
    }
}

/// One change to the book's stored signed records.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum BookChange {
    /// A new entry stores its first record.
    Installed {
        node_id: NodeId,
        sequence: u64,
        source: Option<NodeId>,
    },
    /// An existing entry stores a record that replaces its old one.
    Replaced {
        node_id: NodeId,
        previous_sequence: u64,
        sequence: u64,
        source: Option<NodeId>,
    },
    /// An entry left the book to make room.
    Evicted {
        node_id: NodeId,
        sequence: u64,
        cause: EvictionCause,
    },
}

/// Why an entry left the book.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum EvictionCause {
    /// An expired entry gave way to its relay's next record.
    RelayQuota,
    /// The book exceeded its record limit.
    BookLimit,
}

/// A verification result and the slot that funds it until installation.
///
/// Fields drop in declaration order, so the result ends before its capacity
/// returns. A record with stored evidence needs no verification and holds no slot.
#[derive(Debug)]
struct VerifiedHold<T> {
    result: T,
    slot: Option<SlotPermit>,
}

/// Logs each change to the book. The handle calls this after it releases the
/// state lock, so the book's transitions stay free of logging.
fn log_book_changes(changes: &[BookChange]) {
    for change in changes {
        tracing::debug!(?change, "Zakura discovery book changed");
    }
}

/// In-memory storage for signed Zakura discovery records.
#[derive(Clone, Debug)]
pub struct ZakuraDiscoveryBook {
    entries: HashMap<NodeId, ZakuraDiscoveryEntry>,
    static_candidates: HashMap<NodeId, ZakuraStaticDiscoveryCandidate>,
    limits: ZakuraDiscoveryBookLimits,
    local_node_id: Option<NodeId>,
    /// Process-local secret that places each requester's sample window.
    disclosure_key: DisclosureKey,
    /// The shuffled sample candidates of the current disclosure epoch.
    sample_snapshot: Option<SampleSnapshot>,
    /// Changes that can add sample candidates: a new or newly confirmed
    /// entry, or a new record for an entry. A small snapshot compares it to
    /// tell when the book may have new candidates for it.
    generation: u64,
    /// Third-party entries attributed to each relay. A relay with no entries
    /// has no key.
    relayed: HashMap<NodeId, usize>,
    /// The non-static entries in eviction order. Every change to an entry
    /// updates it.
    eviction: EvictionIndex,
    /// Every node in `entries` or `static_candidates`, so a gateway ID finds
    /// its nodes without a scan.
    gateways: GatewayIndex,
    /// Which addresses records learned from peers may carry.
    address_scope: AddressScope,
}

/// One disclosure epoch's peer-sample candidates, in random order.
///
/// A requester's sample is a window over this list. Each epoch starts a new
/// list. Within an epoch the list only grows, and only while one window
/// covers it, so no requester learns more than one window of ids per epoch.
#[derive(Clone, Debug)]
struct SampleSnapshot {
    epoch: u64,
    node_ids: Vec<NodeId>,
    /// The book's `generation` when this snapshot last took candidates.
    generation: u64,
}

/// Passive runtime limits and timing policy for native Zakura discovery.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraDiscoveryConfig {
    /// Lifetime of locally authored self-records.
    pub record_ttl: Duration,
    /// How long before its expiry the self-record is re-signed.
    pub refresh_interval: Duration,
    /// Default peer sample size for future exchange logic.
    pub peer_sample_limit: usize,
    /// Discovery book storage limits.
    pub book_limits: ZakuraDiscoveryBookLimits,
    /// Maximum node ids this node excludes in its own `GetPeers`.
    pub max_excluded_node_ids: usize,
    /// Base backoff for future discovery dials.
    pub dial_backoff_base: Duration,
    /// Maximum backoff for future discovery dials.
    pub dial_backoff_max: Duration,
    /// Maximum concurrent future discovery dials.
    pub max_concurrent_discovery_dials: usize,
    /// Slots reserved below the Zakura connection cap for maintained peers.
    pub discovery_connection_headroom: usize,
    /// Total Zakura connection cap used to derive the discovery soft cap.
    pub max_zakura_connections: usize,
    /// Discovery peer caps and queue limits owned by this runtime.
    pub peer_limits: ServicePeerLimits,
    /// Maximum accepted future TTL on imported records.
    pub max_record_ttl: Duration,
    /// Accepted clock skew around expiry checks.
    pub clock_skew_tolerance: Duration,
}

impl Default for ZakuraDiscoveryConfig {
    fn default() -> Self {
        Self {
            record_ttl: DEFAULT_DISCOVERY_RECORD_TTL,
            refresh_interval: DEFAULT_DISCOVERY_REFRESH_INTERVAL,
            peer_sample_limit: DEFAULT_DISCOVERY_PEER_SAMPLE_LIMIT,
            book_limits: ZakuraDiscoveryBookLimits::default(),
            max_excluded_node_ids: MAX_DISCOVERY_EXCLUDED_NODE_IDS,
            dial_backoff_base: DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
            dial_backoff_max: DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            max_concurrent_discovery_dials: DEFAULT_MAX_CONCURRENT_DISCOVERY_DIALS,
            discovery_connection_headroom: DEFAULT_DISCOVERY_CONNECTION_HEADROOM,
            max_zakura_connections: DEFAULT_DISCOVERY_ZAKURA_MAX_CONNECTIONS,
            peer_limits: ServicePeerLimits::default(),
            max_record_ttl: DEFAULT_DISCOVERY_MAX_RECORD_TTL,
            clock_skew_tolerance: DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE,
        }
    }
}

/// Construction inputs for the locally authored Zakura discovery self-record.
#[derive(Clone)]
pub struct ZakuraDiscoveryLocalConfig {
    /// Local node secret key used to sign self-records.
    pub secret_key: NodeSecretKey,
    /// Configured direct listener addresses to advertise if routable.
    pub direct_addrs: Vec<SocketAddr>,
    /// Locally supported native Zakura services.
    pub services: Vec<ZakuraServiceId>,
    /// Lowest supported Zakura protocol version.
    pub zakura_protocol_min: u16,
    /// Highest supported Zakura protocol version.
    pub zakura_protocol_max: u16,
    /// Local Zakura network id.
    pub network_id: ZakuraNetworkId,
    /// Local genesis hash / chain id.
    pub chain_id: [u8; 32],
    /// Last locally authored self-record sequence loaded from durable storage.
    ///
    /// The first sequence is the later of this sequence plus one and the wall clock in
    /// nanoseconds. Without a stored sequence, a backward clock step across a restart can
    /// author a lower sequence, and peers keep the older record until it expires.
    pub last_authored_sequence: Option<u64>,
}

impl fmt::Debug for ZakuraDiscoveryLocalConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZakuraDiscoveryLocalConfig")
            .field("node_id", &self.secret_key.public())
            .field("direct_addrs", &self.direct_addrs)
            .field("services", &self.services)
            .field("zakura_protocol_min", &self.zakura_protocol_min)
            .field("zakura_protocol_max", &self.zakura_protocol_max)
            .field("network_id", &self.network_id)
            .field("chain_id", &self.chain_id)
            .field("last_authored_sequence", &self.last_authored_sequence)
            .finish()
    }
}

/// Evidence from the last ordinary dial round that peer queries may slow down.
#[derive(Debug)]
pub(super) struct PeerQueryReserve {
    registrations: watch::Receiver<Vec<ZakuraPeerId>>,
    candidates: [NodeId; MIN_SPARE_DIAL_CANDIDATES],
    checked: zakura_rt::time::Instant,
}

impl PeerQueryReserve {
    fn still_usable(&self, state: &DiscoveryState) -> bool {
        let config = state.config();
        let backoff = (config.dial_backoff_base, config.dial_backoff_max);
        let now = current_unix_secs();
        matches!(self.registrations.has_changed(), Ok(false))
            && self.checked.elapsed() < super::candidate_dialer::QUERY_RESERVE_VALIDITY
            && self.candidates.iter().all(|id| {
                matches!(
                    state.book().dial_target(id, now, backoff),
                    DialTarget::Dialable(_)
                )
            })
    }
}

/// Cloneable passive runtime handle for native Zakura discovery state.
///
/// The handle is discovery's IO. It holds the logical [`DiscoveryState`] under
/// one mutex and owns the runtime resources around it: the clocks, the random
/// source, the signing key, the verification slots, and the watches it
/// publishes.
#[derive(Clone)]
pub struct ZakuraDiscoveryHandle {
    /// Ordinary slot budget shared by discovery scheduling and connection admission.
    pub(crate) ordinary_connection_cap: usize,
    /// Ordinary outbound connections discovery dials up to. See
    /// [`discovery_outbound_target`].
    pub(crate) ordinary_outbound_target: usize,
    inner: Arc<AsyncMutex<DiscoveryState>>,
    connected: watch::Receiver<Vec<ZakuraPeerId>>,
    self_record: watch::Receiver<Arc<ZakuraNodeRecord>>,
    self_record_tx: watch::Sender<Arc<ZakuraNodeRecord>>,
    peer_snapshot: watch::Receiver<ServicePeerSnapshot>,
    peer_snapshot_tx: watch::Sender<ServicePeerSnapshot>,
    /// Signs each self-record body the state proposes.
    signing_key: Arc<NodeSecretKey>,
    /// The state's validation context, copied at construction so record
    /// verification runs outside the lock. Every field except the time is fixed
    /// for the handle's lifetime.
    verification_context: DiscoveryRecordValidationContext,
    /// Node-wide slots for verification workers and their pending results.
    /// Each session reader holds at most one slot until it installs or drops its result.
    verify_slots: SlotBudget,
    /// Durable storage for each authored self-record sequence, if the node has one.
    sequence_file: Option<Arc<AuthoredSequenceFile>>,
}

/// Signature verification slots: a quarter of the cores, and at least one.
fn record_verify_slots() -> SlotBudget {
    let slots = std::thread::available_parallelism()
        .map_or(1, |cores| cores.get() / 4)
        .max(1);
    SlotBudget::new(slots)
        .expect("the slot count is at least one and far below the semaphore maximum")
}

impl fmt::Debug for ZakuraDiscoveryHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZakuraDiscoveryHandle")
            .field(
                "self_record_node_id",
                &self.self_record.borrow().body.node_id(),
            )
            .finish_non_exhaustive()
    }
}
/// A decoded first-party live service summary cached while its peer remains connected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ZakuraCachedLiveServiceSummary {
    /// Service this cached summary describes.
    pub service_id: ZakuraServiceId,
    /// Versioned summary payload tag.
    pub summary_tag: u16,
    /// Decoded payload for known service summary tags.
    pub summary: ZakuraLiveServiceSummary,
    /// Local Unix timestamp when this summary was observed.
    pub observed_at_unix_secs: u64,
    /// Effective local expiry, clamped to the local live-summary TTL.
    pub expires_at_unix_secs: u64,
}

impl ZakuraCachedLiveServiceSummary {
    pub(super) fn from_envelope(
        envelope: &ServiceSummaryEnvelope,
        observed_at_unix_secs: u64,
        expires_at_unix_secs: u64,
    ) -> Result<Self, DiscoveryWireError> {
        let summary = if let Some(summary) = envelope.decode_header_sync()? {
            ZakuraLiveServiceSummary::HeaderSync(summary)
        } else if let Some(summary) = envelope.decode_discovery()? {
            ZakuraLiveServiceSummary::Discovery(summary)
        } else if let Some(summary) = envelope.decode_block_sync()? {
            ZakuraLiveServiceSummary::BlockSync(summary)
        } else {
            ZakuraLiveServiceSummary::Unknown
        };
        Ok(Self {
            service_id: envelope.service_id.clone(),
            summary_tag: envelope.summary_tag,
            summary,
            observed_at_unix_secs,
            expires_at_unix_secs,
        })
    }
}

/// Decoded payload for a cached first-party live service summary.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ZakuraLiveServiceSummary {
    /// Header-sync dial/admission hint.
    HeaderSync(HeaderSyncServiceSummary),
    /// Discovery exchange hint.
    Discovery(DiscoveryServiceSummary),
    /// Block-sync dial/admission hint.
    BlockSync(BlockSyncServiceSummary),
    /// Unknown or reserved summary tag, kept only as a freshness hint.
    Unknown,
}

#[allow(dead_code)]
impl ZakuraDiscoveryHandle {
    /// Creates passive discovery state using the current wall-clock sequence.
    pub fn new(
        local_config: ZakuraDiscoveryLocalConfig,
        config: ZakuraDiscoveryConfig,
        connected: watch::Receiver<Vec<ZakuraPeerId>>,
    ) -> Result<Self, DiscoveryWireError> {
        Self::new_at(
            local_config,
            config,
            connected,
            current_unix_secs(),
            current_sequence_tick(),
        )
    }

    fn new_at(
        local_config: ZakuraDiscoveryLocalConfig,
        config: ZakuraDiscoveryConfig,
        connected: watch::Receiver<Vec<ZakuraPeerId>>,
        now_unix_secs: u64,
        wall_clock_sequence: u64,
    ) -> Result<Self, DiscoveryWireError> {
        let mut local = LocalRecordState::new(&local_config, wall_clock_sequence)?;
        let signing_key = Arc::new(local_config.secret_key);
        let self_record = Arc::new(ZakuraNodeRecord::sign(
            local.next_body(now_unix_secs, wall_clock_sequence, config.record_ttl),
            &signing_key,
        )?);
        let ordinary_outbound_target = discovery_outbound_target(
            config.max_zakura_connections,
            config.discovery_connection_headroom,
        );
        let (self_record_tx, self_record_rx) = watch::channel(self_record);
        let (peer_snapshot_tx, peer_snapshot_rx) =
            watch::channel(ServicePeerSnapshot::new(0, 0, config.peer_limits));
        let ordinary_connection_cap = discovery_ordinary_cap(
            config.max_zakura_connections,
            config.discovery_connection_headroom,
        );
        let state = DiscoveryState::new(local, config, DisclosureKey::random());
        let verification_context = state.validation_context(now_unix_secs);
        Ok(Self {
            ordinary_connection_cap,
            ordinary_outbound_target,
            inner: Arc::new(AsyncMutex::new(state)),
            connected,
            self_record: self_record_rx,
            self_record_tx,
            peer_snapshot: peer_snapshot_rx,
            peer_snapshot_tx,
            signing_key,
            verification_context,
            verify_slots: record_verify_slots(),
            sequence_file: None,
        })
    }

    /// Store each self-record sequence this handle authors in `file` before
    /// publishing it, starting with the startup record's sequence.
    ///
    /// Seed [`ZakuraDiscoveryLocalConfig::last_authored_sequence`] from
    /// [`AuthoredSequenceFile::load`], so a restart authors a newer sequence
    /// even after a backward clock step.
    pub(crate) fn with_sequence_file(mut self, file: AuthoredSequenceFile) -> Self {
        file.store_or_warn(self.current_self_record().body.sequence);
        self.sequence_file = Some(Arc::new(file));
        self
    }

    /// Returns the current signed local self-record without taking the state lock.
    pub fn current_self_record(&self) -> Arc<ZakuraNodeRecord> {
        self.self_record.borrow().clone()
    }

    /// Returns a locally authored record that remains valid through the next refresh interval.
    ///
    /// A node can keep its native connections longer than the record TTL. Refreshing lazily before
    /// a discovery exchange prevents a long-running node from sending an expired `Hello` to a new
    /// peer after its startup record has aged out.
    pub(crate) async fn current_self_record_for_gossip(
        &self,
    ) -> Result<Arc<ZakuraNodeRecord>, DiscoveryWireError> {
        self.current_self_record_for_gossip_at(current_unix_secs(), current_sequence_tick())
            .await
    }

    pub(super) async fn current_self_record_for_gossip_at(
        &self,
        now_unix_secs: u64,
        wall_clock_sequence: u64,
    ) -> Result<Arc<ZakuraNodeRecord>, DiscoveryWireError> {
        let mut state = self.inner.lock().await;
        let current = self.current_self_record();
        if state.self_record_is_fresh(&current, now_unix_secs) {
            return Ok(current);
        }
        let body = state.next_self_record_body(now_unix_secs, wall_clock_sequence);
        let record = Arc::new(ZakuraNodeRecord::sign(body, &self.signing_key)?);
        // Store the sequence before any peer can see it, so a restart never reuses it.
        if let Some(file) = &self.sequence_file {
            let file = Arc::clone(file);
            let sequence = record.body.sequence;
            if let Err(error) =
                zakura_rt::task::spawn_blocking_named("discovery_sequence_store", move || {
                    file.store_or_warn(sequence)
                })
                .await
            {
                tracing::warn!(
                    ?error,
                    "the discovery self-record sequence store task failed"
                );
            }
        }
        // Publish before releasing the state lock so concurrent refreshers cannot publish a lower
        // sequence after a newer record.
        self.self_record_tx.send_replace(record.clone());
        Ok(record)
    }

    /// Returns the local node id used in authored self-records.
    pub fn local_node_id(&self) -> NodeId {
        self.self_record.borrow().body.node_id()
    }

    /// Returns the configured peer sample limit for active exchanges.
    pub async fn peer_sample_limit(&self) -> usize {
        let state = self.inner.lock().await;
        state.config().peer_sample_limit
    }

    /// Holds the discovery state lock until the returned guard drops.
    #[cfg(test)]
    pub(crate) async fn lock_for_test(&self) -> impl Sized + '_ {
        self.inner.lock().await
    }

    /// Return the currently cached discovery peer slot snapshot.
    pub fn peer_snapshot(&self) -> ServicePeerSnapshot {
        *self.peer_snapshot.borrow()
    }

    /// Subscribe to discovery peer slot snapshots.
    pub fn subscribe_peer_snapshot(&self) -> watch::Receiver<ServicePeerSnapshot> {
        self.peer_snapshot.clone()
    }

    /// Build this node's first-party discovery service summary.
    pub async fn local_discovery_summary(&self) -> DiscoveryServiceSummary {
        DiscoveryServiceSummary::from_snapshot(
            self.peer_snapshot(),
            self.peer_sample_limit().await,
            true,
        )
    }

    /// Wrap first-party live summaries in a short-lived service response.
    pub fn local_services_response(&self, summaries: Vec<ServiceSummaryEnvelope>) -> Services {
        Services {
            node_id: self.local_node_id(),
            expires_at_unix_secs: current_unix_secs()
                .saturating_add(DEFAULT_LIVE_SERVICE_SUMMARY_TTL.as_secs()),
            summaries,
        }
    }

    /// Admits `session`, replacing an older session of the same peer, and
    /// publishes the new slot snapshot when it is admitted.
    pub(super) async fn admit_peer_session(
        &self,
        session: DiscoverySessionKey,
        direction: ServicePeerDirection,
    ) -> ServiceAdmissionDecision {
        let mut state = self.inner.lock().await;
        let decision = state.admit_session(session, direction);
        if decision == ServiceAdmissionDecision::Admit {
            self.publish_peer_snapshot_locked(&state);
        }
        decision
    }

    /// Remove a locally closed or disconnected discovery service session.
    pub async fn remove_peer(&self, peer_id: &ZakuraPeerId, conn_id: ZakuraConnId) {
        let mut state = self.inner.lock().await;
        state.remove_connection(peer_id, conn_id);
        self.publish_peer_snapshot_locked(&state);
    }

    /// Remove one exact ordered discovery stream generation.
    pub(super) async fn remove_session(&self, session: &DiscoverySessionKey) {
        let mut state = self.inner.lock().await;
        state.remove_session(session);
        self.publish_peer_snapshot_locked(&state);
    }

    /// Returns whether an ordered discovery stream is the currently admitted generation.
    pub(super) async fn is_current_session(&self, session: &DiscoverySessionKey) -> bool {
        self.inner.lock().await.is_current_session(session)
    }

    fn publish_peer_snapshot_locked(&self, state: &DiscoveryState) {
        let _ = self.peer_snapshot_tx.send(state.peer_snapshot());
    }

    /// Builds the next peer query unless this stream queried recently and the
    /// node holds its outbound target in registered peers with a reserve of
    /// dialable peers (see [`Self::update_peer_query_reserve`]).
    pub(super) async fn next_peer_query(
        &self,
        last_sent: Option<zakura_rt::time::Instant>,
    ) -> Option<GetPeers> {
        let state = self.inner.lock().await;
        if last_sent.is_some_and(|sent| sent.elapsed() < HEALTHY_PEER_QUERY_INTERVAL)
            && state
                .peer_query_reserve
                .as_ref()
                .is_some_and(|reserve| reserve.still_usable(&state))
        {
            return None;
        }
        let connected = connected_peer_node_ids(&self.connected.borrow());
        let config = state.config();
        Some(GetPeers {
            limit: u16::try_from(
                config
                    .peer_sample_limit
                    .clamp(1, MAX_DISCOVERY_RECORDS_PER_RESPONSE),
            )
            .expect("the largest wire limit fits u16"),
            wanted_services: Vec::new(),
            exclude_node_ids: state.peer_sample_exclusions(&connected),
        })
    }

    /// Records two replacement candidates that pass the ordinary dialer's live
    /// route and identity checks once the registered ordinary peers reach
    /// [`Self::ordinary_outbound_target`]. No outbound connection is started
    /// or reserved.
    ///
    /// Peers count in either direction. A node that holds that many, with two
    /// spares to dial, needs no new addresses soon. A node still short of
    /// outbound peers dials the spares, and queries resume once they run out.
    pub(super) async fn update_peer_query_reserve(
        &self,
        held: &HeldPlaces,
        mut usable: impl FnMut(ZakuraDiscoveryDialCandidate) -> bool,
    ) {
        let mut registrations = self.connected.clone();
        let ordinary = registrations
            .borrow_and_update()
            .iter()
            .filter(|peer| !held.contains_bytes(peer.as_bytes()))
            .count();
        let mut state = self.inner.lock().await;
        let previous = state.peer_query_reserve.take();
        if ordinary < self.ordinary_outbound_target {
            return;
        }

        let now = current_unix_secs();
        let backoff = (
            state.config().dial_backoff_base,
            state.config().dial_backoff_max,
        );
        let book = state.book();
        let mut candidates = Vec::with_capacity(MIN_SPARE_DIAL_CANDIDATES);
        // Recheck the previous witnesses first so a stable, full node normally
        // checks only two book entries per round.
        if let Some(previous) = previous {
            for id in previous.candidates {
                if let DialTarget::Dialable(candidate) = book.dial_target(&id, now, backoff) {
                    if usable(candidate) {
                        candidates.push(id);
                    }
                }
            }
        }
        if candidates.len() < MIN_SPARE_DIAL_CANDIDATES {
            for candidate in book.dial_candidate_refs() {
                if book.dial_readiness(&candidate, now, backoff) == DialReadiness::Ready
                    && usable(candidate.into_candidate())
                {
                    candidates.push(candidate.node_id());
                    if candidates.len() == MIN_SPARE_DIAL_CANDIDATES {
                        break;
                    }
                }
            }
        }
        if let Ok(candidates) = candidates.try_into() {
            state.peer_query_reserve = Some(PeerQueryReserve {
                registrations,
                candidates,
                checked: zakura_rt::time::Instant::now(),
            });
        }
    }

    /// Returns bounded node ids to exclude from a peer-sample request.
    ///
    /// Exclusions include the local node, currently connected peers, and recent known records.
    /// The list holds raw node ids in byte order, as the wire requires.
    pub async fn peer_sample_exclusions(&self) -> Vec<[u8; 32]> {
        let connected = connected_peer_node_ids(&self.connected.borrow());
        self.inner.lock().await.peer_sample_exclusions(&connected)
    }

    /// Imports a relayed batch of peer-supplied signed records from `source`.
    ///
    /// Verification of every record finishes before any record is imported:
    ///
    /// 1. One lock hold compares the batch with the stored records. A record identical
    ///    to the one stored for its node was verified when it was stored, so it skips
    ///    verification.
    /// 2. The rest verify off the lock, under one node-wide verification slot.
    /// 3. One lock hold offers the authentic records to the book, up to
    ///    `max_imported_records_per_response`, and applies expiry, staleness,
    ///    address, storage, and per-relay policy. Each of those only drops its
    ///    record: a record can expire in transit, and policy is local.
    ///
    /// The import limit applies after verification, so a forged record past it
    /// still rejects the batch. The caller bounds the batch: a `Peers` holds at
    /// most 32 records.
    ///
    /// Returns the first verification error that disconnects the relay; see
    /// [`relay_verdict`]. Nothing from the batch is imported then.
    pub async fn import_peer_records(
        &self,
        records: impl IntoIterator<Item = ZakuraNodeRecord>,
        source: Option<NodeId>,
    ) -> Result<ImportBatchOutcome, DiscoveryRecordError> {
        self.import_relayed_batch(records, source, None).await
    }

    /// Imports a `Peers` answer that `session` received, as
    /// [`Self::import_peer_records`] does. The lock hold installs nothing once
    /// `session` is replaced, and rejects the batch's records instead: the
    /// answer's verification can outlive its session.
    pub(super) async fn import_session_peer_records(
        &self,
        session: &DiscoverySessionKey,
        records: impl IntoIterator<Item = ZakuraNodeRecord>,
        source: NodeId,
    ) -> Result<ImportBatchOutcome, DiscoveryRecordError> {
        self.import_relayed_batch(records, Some(source), Some(session))
            .await
    }

    async fn import_relayed_batch(
        &self,
        records: impl IntoIterator<Item = ZakuraNodeRecord>,
        source: Option<NodeId>,
        session: Option<&DiscoverySessionKey>,
    ) -> Result<ImportBatchOutcome, DiscoveryRecordError> {
        let mut outcome = ImportBatchOutcome::default();
        let batch: Vec<_> = records.into_iter().collect();
        if batch.is_empty() {
            return Ok(outcome);
        }

        let mut verification_slot = None;
        let mut authentic = Vec::with_capacity(batch.len());
        let mut unverified = Vec::new();
        {
            let state = self.inner.lock().await;
            for record in batch {
                match state.stored_evidence(record) {
                    Ok(stored) => authentic.push(stored),
                    Err(record) => unverified.push(record),
                }
            }
        }
        if !unverified.is_empty() {
            let unverified_len = unverified.len();
            let Some(VerifiedHold { result, slot }) = self
                .verify_off_lock(move |context| verify_relayed(unverified, context))
                .await
            else {
                // Shutdown cancelled the task. The relay is not at fault.
                outcome.rejected += unverified_len;
                return Ok(outcome);
            };
            verification_slot = slot;
            let (fresh, dropped) = result?;
            outcome.rejected += dropped;
            authentic.extend(fresh);
        }

        let now = current_unix_secs();
        let mut changes = Vec::new();
        {
            let mut state = self.inner.lock().await;
            if session.is_none_or(|session| state.is_current_session(session)) {
                state.install_relayed(authentic, source, now, &mut outcome, &mut changes);
            } else {
                outcome.rejected += authentic.len();
            }
        }
        drop(verification_slot);
        log_book_changes(&changes);
        Ok(outcome)
    }

    /// Imports a connected peer's first-party live service summaries.
    ///
    /// Live summaries are accepted only from the authenticated peer they describe, are bounded by
    /// the connected-peer set, and expire independently of durable signed node records.
    pub async fn import_connected_peer_services(
        &self,
        services: Services,
        peer_node_id: NodeId,
    ) -> Result<(), DiscoveryWireError> {
        self.import_connected_peer_services_at(services, peer_node_id, current_unix_secs())
            .await
    }

    async fn import_connected_peer_services_at(
        &self,
        services: Services,
        peer_node_id: NodeId,
        now: u64,
    ) -> Result<(), DiscoveryWireError> {
        let connected_node_ids = connected_peer_node_ids(&self.connected.borrow());
        self.inner.lock().await.receive_live_summaries(
            peer_node_id,
            services,
            &connected_node_ids,
            now,
        )
    }

    /// Imports a connected peer's first-party live service summaries, received on `session`, as
    /// [`Self::import_connected_peer_services`] does. A replaced `session` caches nothing.
    pub(super) async fn import_session_services(
        &self,
        session: &DiscoverySessionKey,
        services: Services,
        peer_node_id: NodeId,
    ) -> Result<(), DiscoveryWireError> {
        let now = current_unix_secs();
        let connected_node_ids = connected_peer_node_ids(&self.connected.borrow());
        self.inner.lock().await.receive_session_live_summaries(
            session,
            peer_node_id,
            services,
            &connected_node_ids,
            now,
        )
    }

    /// Imports one trusted static signed record through the static validation path.
    pub async fn import_static_record(
        &self,
        record: ZakuraNodeRecord,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let now = current_unix_secs();
        let mut changes = Vec::new();
        let result = self
            .inner
            .lock()
            .await
            .import_static_record(record, now, &mut changes);
        log_book_changes(&changes);
        result
    }

    /// Imports a connected peer's latest self-record and updates active service hints.
    ///
    /// Active service hints come only from the authenticated peer's own signed `Hello`.
    /// Addressless or locally non-dialable records can still update active services, because the
    /// live connection is already established; they are still rejected from dialable storage.
    ///
    /// The import confirms the record addresses on `remote_ip`, the
    /// connection's authenticated remote IP, and no other address.
    ///
    /// Signature verification runs outside the discovery lock. A record identical to the
    /// stored one skips it, and policy runs in one short lock hold.
    pub async fn import_connected_peer_record(
        &self,
        record: ZakuraNodeRecord,
        peer_node_id: NodeId,
        remote_ip: Option<IpAddr>,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let verified = self
            .verify_connected_peer_record(record, peer_node_id)
            .await?;
        let now = current_unix_secs();
        let connected_node_ids = connected_peer_node_ids(&self.connected.borrow());
        let mut changes = Vec::new();
        let result = self.inner.lock().await.install_connected_peer_record(
            verified.result,
            remote_ip,
            &connected_node_ids,
            now,
            &mut changes,
        );
        log_book_changes(&changes);
        result
    }

    /// Imports a connected peer's latest self-record, received on `session`, as
    /// [`Self::import_connected_peer_record`] does. The lock hold installs nothing once
    /// `session` is replaced.
    pub(super) async fn import_session_record(
        &self,
        session: &DiscoverySessionKey,
        record: ZakuraNodeRecord,
        peer_node_id: NodeId,
        remote_ip: Option<IpAddr>,
    ) -> Result<ImportOutcome, SessionRecordError> {
        let verified = self
            .verify_connected_peer_record(record, peer_node_id)
            .await?;
        let now = current_unix_secs();
        let connected_node_ids = connected_peer_node_ids(&self.connected.borrow());
        let mut changes = Vec::new();
        let result = self.inner.lock().await.install_session_record(
            session,
            verified.result,
            remote_ip,
            &connected_node_ids,
            now,
            &mut changes,
        );
        log_book_changes(&changes);
        result
    }

    /// Checks that `record` is `peer_node_id`'s own and verifies it unless it is already stored.
    ///
    /// The bounds, network, chain, and protocol checks run before the
    /// signature. Each failure disconnects a `Hello`, as a bad signature does,
    /// so the order changes no verdict. A relayed record keeps the signature
    /// first, since its context failures only drop it.
    async fn verify_connected_peer_record(
        &self,
        record: ZakuraNodeRecord,
        peer_node_id: NodeId,
    ) -> Result<VerifiedHold<VerifiedRecord>, DiscoveryBookError> {
        if record.body.node_id() != peer_node_id {
            return Err(DiscoveryBookError::MismatchedConnectedPeerRecord);
        }
        validate_record_body_bounds(&record.body).map_err(DiscoveryRecordError::Wire)?;
        validate_record_context(&record.body, &self.verification_context)?;
        self.verify_unless_stored(record).await
    }

    /// Verifies `record`'s author checks off the lock, unless the record is
    /// already stored.
    ///
    /// A record identical to the one stored for its node, in the book or in the live
    /// service hints, was verified when it was stored, so it skips verification.
    async fn verify_unless_stored(
        &self,
        record: ZakuraNodeRecord,
    ) -> Result<VerifiedHold<VerifiedRecord>, DiscoveryBookError> {
        let record = match self.inner.lock().await.stored_evidence(record) {
            Ok(stored) => {
                return Ok(VerifiedHold {
                    result: stored,
                    slot: None,
                })
            }
            Err(record) => record,
        };
        let VerifiedHold { result, slot } = self
            .verify_off_lock(move |context| VerifiedRecord::verify(record, context))
            .await
            .ok_or(DiscoveryBookError::VerificationCancelled)?;
        Ok(VerifiedHold {
            result: result.map_err(DiscoveryBookError::Record)?,
            slot,
        })
    }

    /// Runs `verify` in a blocking task under a node-wide verification slot,
    /// with the validation context for now. The result retains the slot until installation.
    /// Returns `None` if shutdown cancelled the task.
    async fn verify_off_lock<T: Send + 'static>(
        &self,
        verify: impl FnOnce(&DiscoveryRecordValidationContext) -> T + Send + 'static,
    ) -> Option<VerifiedHold<T>> {
        let slot = self.verify_slots.reserve().await;
        let context = DiscoveryRecordValidationContext {
            current_unix_secs: current_unix_secs(),
            ..self.verification_context.clone()
        };
        crate::zakura::resume_task_panic(
            zakura_rt::task::spawn_blocking_named("discovery_verify", move || VerifiedHold {
                result: verify(&context),
                slot: Some(slot),
            })
            .await,
        )
        .ok()
    }

    /// Imports records loaded from persistent storage through the validation path.
    ///
    /// The whole file verifies in one blocking task, under one node-wide
    /// verification slot, before a short lock hold installs the authentic
    /// entries. A full file is 256 records with two signatures each, which
    /// is too much work for the async runtime or the book lock.
    pub async fn import_persisted_entries(
        &self,
        entries: impl IntoIterator<Item = ZakuraDiscoveryPersistedEntry>,
    ) -> ImportBatchOutcome {
        let entries: Vec<_> = entries.into_iter().collect();
        let mut outcome = ImportBatchOutcome::default();
        if entries.is_empty() {
            return outcome;
        }
        let entries_len = entries.len();
        let Some(VerifiedHold {
            result: (verified, refused),
            slot,
        }) = self
            .verify_off_lock(move |context| verify_persisted(entries, context))
            .await
        else {
            // Shutdown cancelled the task.
            outcome.attempted = entries_len;
            outcome.rejected = entries_len;
            return outcome;
        };
        outcome.attempted = refused;
        outcome.rejected = refused;

        let now = current_unix_secs();
        let mut changes = Vec::new();
        self.inner.lock().await.install_persisted_entries(
            verified,
            now,
            &mut outcome,
            &mut changes,
        );
        drop(slot);
        log_book_changes(&changes);
        outcome
    }

    /// Inserts a trusted static/bootstrap dial candidate.
    pub async fn insert_static_candidate(
        &self,
        node_addr: NodeAddr,
    ) -> Result<(), DiscoveryBookError> {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .insert_static_candidate(node_addr, current_unix_secs())
    }

    /// Returns a bounded sample of owned peer records for one authenticated requester.
    ///
    /// Only confirmed records are disclosed, and results come from a per-requester
    /// per-epoch disclosure window; see [`ZakuraDiscoveryBook::sample_peers`].
    /// `exclude_node_ids` must be in ascending byte order, as the wire decoder
    /// guarantees.
    pub async fn sample_peers(
        &self,
        requester: NodeId,
        limit: usize,
        wanted_services: &[ZakuraServiceId],
        exclude_node_ids: &[[u8; 32]],
    ) -> Vec<ZakuraNodeRecord> {
        let now = current_unix_secs();
        let mut state = self.inner.lock().await;
        state.sample_peers(
            requester,
            limit,
            wanted_services,
            exclude_node_ids,
            now,
            &mut zakura_rt::rand::rng(),
        )
    }

    /// Returns owned dial candidates, excluding peers currently registered with the supervisor.
    pub async fn dial_candidates(
        &self,
        wanted_services: &[ZakuraServiceId],
        in_flight_node_ids: &[NodeId],
    ) -> Vec<ZakuraDiscoveryDialCandidate> {
        let mut selected = Vec::new();
        self.admit_dial_candidates_with(
            wanted_services,
            &[],
            in_flight_node_ids,
            &HeldPlaces::default(),
            |candidate| {
                selected.push(candidate);
                DialAdmission::Admitted
            },
        )
        .await;
        selected
    }

    /// Returns what the book knows about the node each of `gateways` names,
    /// in the same order, and about dialing it by the checks the ordinary
    /// dial candidates pass.
    ///
    /// It looks at the book only: the caller accounts for registered peers
    /// and dials in flight. The book stays locked for the whole list.
    pub(crate) async fn gateway_targets(
        &self,
        gateways: &[GatewayId],
    ) -> Vec<GatewayMatch<(NodeId, DialTarget)>> {
        let now = current_unix_secs();
        let state = self.inner.lock().await;
        gateways
            .iter()
            .map(|gateway| state.gateway_target(gateway, now))
            .collect()
    }

    /// Offers service-matching candidates to `admit` first, followed by
    /// general candidates, until it admits the free dial slots' worth. The
    /// places in `held_places` stay free of these dials.
    pub(crate) async fn admit_dial_candidates_preferring_any_service(
        &self,
        preferred_services: &[ZakuraServiceId],
        in_flight_node_ids: &[NodeId],
        held_places: &HeldPlaces,
        admit: impl FnMut(ZakuraDiscoveryDialCandidate) -> DialAdmission,
    ) {
        self.admit_dial_candidates_with(
            &[],
            preferred_services,
            in_flight_node_ids,
            held_places,
            admit,
        )
        .await
    }

    /// Offers dial candidates that advertise every `required_services` entry
    /// to `admit`, those advertising any `preferred_services` entry first,
    /// until it admits the free dial slots' worth. Registered peers and
    /// in-flight dials outside `held_places`' members take those slots,
    /// and its held places are never among them.
    ///
    /// The book stays locked while `admit` runs, so `admit` must not wait.
    async fn admit_dial_candidates_with(
        &self,
        required_services: &[ZakuraServiceId],
        preferred_services: &[ZakuraServiceId],
        in_flight_node_ids: &[NodeId],
        held_places: &HeldPlaces,
        admit: impl FnMut(ZakuraDiscoveryDialCandidate) -> DialAdmission,
    ) {
        let connected = self.connected.borrow().clone();
        let preferred = |id: &[u8]| held_places.contains_bytes(id);
        // An attempt stays in flight after its peer registers, until the
        // attempt settles. Such a peer counts once, as in flight.
        let ordinary_in_flight = in_flight_node_ids
            .iter()
            .filter(|node_id| !preferred(node_id.as_bytes()))
            .count();
        let ordinary_registered = connected
            .iter()
            .filter(|peer_id| {
                !preferred(peer_id.as_bytes())
                    && !in_flight_node_ids
                        .iter()
                        .any(|node_id| peer_id.as_bytes() == node_id.as_bytes())
            })
            .count();
        let limit = self.inner.lock().await.dial_slot_limit(
            ordinary_registered.saturating_add(ordinary_in_flight),
            in_flight_node_ids.len(),
        );
        if limit == 0 {
            return;
        }

        let connected_node_ids = connected_peer_node_ids(&connected);
        let now = current_unix_secs();
        let state = self.inner.lock().await;
        state.admit_dial_candidates(
            limit,
            required_services,
            preferred_services,
            DialCandidateExclusions {
                connected_node_ids: &connected_node_ids,
                in_flight_node_ids,
            },
            now,
            &mut zakura_rt::rand::rng(),
            admit,
        );
    }

    /// The addresses the book's signed records advertise for each of
    /// `node_ids` in turn, as [`ZakuraDiscoveryBook::record_addrs`] gives
    /// them, without repeats.
    pub(crate) async fn record_addrs(&self, node_ids: &[NodeId]) -> Vec<SocketAddr> {
        let now = current_unix_secs();
        let state = self.inner.lock().await;
        let mut addrs = Vec::new();
        for addr in node_ids
            .iter()
            .flat_map(|id| state.book().record_addrs(id, now))
        {
            if !addrs.contains(&addr) {
                addrs.push(addr);
            }
        }
        addrs
    }

    pub(crate) async fn dial_backoff(&self) -> (Duration, Duration) {
        let state = self.inner.lock().await;
        (
            state.config().dial_backoff_base,
            state.config().dial_backoff_max,
        )
    }

    /// The most discovery dials that may be in flight at once.
    pub(crate) async fn max_concurrent_dials(&self) -> usize {
        self.inner
            .lock()
            .await
            .config()
            .max_concurrent_discovery_dials
    }

    /// Marks a discovery dial attempt for `node_id`.
    pub async fn mark_dial_attempt(&self, node_id: &NodeId) {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .mark_dial_attempt(node_id, current_unix_secs());
    }

    /// Marks a successful discovery dial for `node_id`, which confirms the
    /// dial's `authenticated_addr` as [`ZakuraDiscoveryBook::mark_dial_success`] does.
    pub async fn mark_dial_success(
        &self,
        node_id: &NodeId,
        authenticated_addr: Option<SocketAddr>,
    ) {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .mark_dial_success(node_id, authenticated_addr, current_unix_secs());
    }

    /// Marks a failed discovery dial for `node_id`.
    pub async fn mark_dial_failure(&self, node_id: &NodeId) {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .mark_dial_failure(node_id, current_unix_secs());
    }

    /// Marks a dial that failed on an ALPN mismatch (zakura-quic DIAL-5).
    pub async fn mark_alpn_mismatch(&self, node_id: &NodeId) {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .mark_alpn_mismatch(node_id, current_unix_secs());
    }

    /// Marks a completed short-lived discovery exchange for local redial backoff.
    pub async fn mark_short_lived_exchange(&self, node_id: &NodeId) {
        let mut state = self.inner.lock().await;
        state
            .book_mut()
            .mark_short_lived_exchange(node_id, current_unix_secs());
    }

    /// Returns a connected peer's advertised services as a derived supervisor-watch projection.
    pub async fn active_services(&self, node_id: NodeId) -> Option<Vec<ZakuraServiceId>> {
        let connected = connected_peer_node_ids(&self.connected.borrow());
        let now = current_unix_secs();
        self.inner
            .lock()
            .await
            .active_services(node_id, &connected, now)
    }

    /// Returns fresh first-party live summaries cached for a connected peer.
    pub async fn live_service_summaries(
        &self,
        node_id: NodeId,
    ) -> Option<Vec<ZakuraCachedLiveServiceSummary>> {
        self.live_service_summaries_at(node_id, current_unix_secs())
            .await
    }

    async fn live_service_summaries_at(
        &self,
        node_id: NodeId,
        now: u64,
    ) -> Option<Vec<ZakuraCachedLiveServiceSummary>> {
        let connected = connected_peer_node_ids(&self.connected.borrow());
        self.inner
            .lock()
            .await
            .live_service_summaries(node_id, &connected, now)
    }

    /// Replaces the host-derived verification slots, so a replay runs with a fixed count.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    #[must_use]
    pub fn with_verification_slots(mut self, slots: usize) -> Self {
        self.verify_slots = SlotBudget::new(slots).expect("the fixture's slot count is valid");
        self
    }

    /// Returns how many verification slots are free.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub fn free_verification_slots(&self) -> usize {
        self.verify_slots.available()
    }

    /// Holds the state lock, as a slow transition does, while `hold` runs.
    /// `hold` receives the number of discovered records in the book.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub async fn hold_state<F: std::future::Future<Output = ()>>(
        &self,
        hold: impl FnOnce(usize) -> F,
    ) {
        let state = self.inner.lock().await;
        hold(state.book().discovered_len()).await;
        drop(state);
    }

    /// Holds every free verification slot until the returned permits drop.
    #[cfg(test)]
    pub(super) fn hold_verify_slots(&self) -> Vec<crate::zakura::regulation::SlotPermit> {
        self.verify_slots.hold_free()
    }

    /// Returns a stored discovery record for `node_id`, if present.
    pub async fn record_for(&self, node_id: NodeId) -> Option<ZakuraNodeRecord> {
        let state = self.inner.lock().await;
        state
            .book()
            .get(&node_id)
            .map(|entry| entry.record().clone())
    }

    /// Returns owned entries for the native discovery cache.
    pub async fn persisted_entries(&self) -> Vec<ZakuraDiscoveryPersistedEntry> {
        let state = self.inner.lock().await;
        state.book().persisted_entries()
    }

    /// Returns the at most `max` entries the book file keeps at `now`; see
    /// [`ZakuraDiscoveryBook::entries_to_persist`].
    pub(super) async fn entries_to_persist(
        &self,
        now: u64,
        max: usize,
    ) -> Vec<ZakuraDiscoveryPersistedEntry> {
        let state = self.inner.lock().await;
        state.book().entries_to_persist(now, max)
    }
}
impl Default for ZakuraDiscoveryBook {
    fn default() -> Self {
        Self::new(ZakuraDiscoveryBookLimits::default())
    }
}

impl ZakuraDiscoveryBook {
    /// Creates an empty discovery book with `limits` and a fresh random disclosure key.
    pub fn new(limits: ZakuraDiscoveryBookLimits) -> Self {
        Self::with_disclosure_key(limits, None, DisclosureKey::random())
    }

    /// Creates an empty discovery book that rejects the local node's record.
    pub fn with_local_node_id(limits: ZakuraDiscoveryBookLimits, local_node_id: NodeId) -> Self {
        Self::with_disclosure_key(limits, Some(local_node_id), DisclosureKey::random())
    }

    /// Creates an empty discovery book that places sample windows with `disclosure_key`.
    ///
    /// The book rejects `local_node_id`'s record when one is given.
    pub(super) fn with_disclosure_key(
        limits: ZakuraDiscoveryBookLimits,
        local_node_id: Option<NodeId>,
        disclosure_key: DisclosureKey,
    ) -> Self {
        Self {
            entries: HashMap::new(),
            static_candidates: HashMap::new(),
            limits,
            local_node_id,
            disclosure_key,
            sample_snapshot: None,
            generation: 0,
            relayed: HashMap::new(),
            eviction: EvictionIndex::default(),
            gateways: GatewayIndex::default(),
            address_scope: AddressScope::default(),
        }
    }

    /// Lets records learned from peers carry the addresses `scope` allows.
    pub(super) fn with_address_scope(mut self, scope: AddressScope) -> Self {
        self.address_scope = scope;
        self
    }

    /// Returns how many node ids the current sample snapshot retains.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub(super) fn sample_snapshot_len(&self) -> usize {
        self.sample_snapshot
            .as_ref()
            .map_or(0, |snapshot| snapshot.node_ids.len())
    }

    /// Checks the book's invariants:
    /// - each entry sits under its record's author;
    /// - each relay's attribution counts exactly its third-party entries, and
    ///   stays within the per-relay quota;
    /// - the eviction index holds exactly the entries, and the gateway index
    ///   exactly the entries and static candidates;
    /// - the discovered entries stay within the record limit;
    /// - an entry's confirmed addresses are ones its record lists, and its
    ///   dialed addresses are confirmed;
    /// - the sample snapshot repeats no id, and grows past one window only
    ///   when its epoch starts.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub(super) fn assert_invariants(&self) {
        const PROPERTY: &str = "discovery/record-book";
        let mut relayed: HashMap<NodeId, usize> = HashMap::new();
        let mut eviction = EvictionIndex::default();
        let mut statics = 0;
        for (node_id, entry) in &self.entries {
            eviction.insert(*node_id, entry);
            assert_eq!(
                entry.record.body.node_id(),
                *node_id,
                "{PROPERTY}: an entry under another node id"
            );
            if let Some(relay) = relay_of(entry.source, *node_id) {
                *relayed.entry(relay).or_default() += 1;
            }
            statics += usize::from(entry.is_static);
            assert!(
                entry
                    .confirmed_addrs
                    .iter()
                    .all(|addr| lists_addr(&entry.record, canonical_addr(*addr))),
                "{PROPERTY}: a confirmed address the record does not list"
            );
            assert!(
                entry.dialed_addrs.iter().all(|addr| entry
                    .confirmed_addrs
                    .iter()
                    .any(|confirmed| canonical_addr(*confirmed) == *addr)),
                "{PROPERTY}: a dialed address that is not confirmed"
            );
        }
        // Not `assert_eq!`: a map's `Debug` order varies between runs, and the
        // simulator's replay compares failure messages exactly.
        assert!(
            self.relayed == relayed,
            "{PROPERTY}: relay attribution disagrees with the entries"
        );
        assert!(
            self.eviction == eviction,
            "{PROPERTY}: the eviction index disagrees with the entries"
        );
        let mut gateways = GatewayIndex::default();
        for node_id in self.entries.keys().chain(self.static_candidates.keys()) {
            gateways.insert(*node_id);
        }
        assert!(
            self.gateways == gateways,
            "{PROPERTY}: the gateway index disagrees with the entries and static candidates"
        );
        let busiest = relayed.values().copied().max().unwrap_or(0);
        assert!(
            busiest <= self.limits.max_records_per_source,
            "{PROPERTY}: a relay holds {busiest} records, above its quota of {}",
            self.limits.max_records_per_source
        );
        assert!(
            self.discovered_len() <= self.limits.max_records,
            "{PROPERTY}: {} discovered records above the limit",
            self.discovered_len()
        );
        if let Some(snapshot) = &self.sample_snapshot {
            let unique: HashSet<_> = snapshot.node_ids.iter().collect();
            assert_eq!(
                unique.len(),
                snapshot.node_ids.len(),
                "{PROPERTY}: the sample snapshot repeats an id"
            );
            assert!(
                snapshot.node_ids.len()
                    <= self.limits.max_records.max(self.sample_window()) + statics,
                "{PROPERTY}: the sample snapshot exceeds the book"
            );
        }
    }

    /// Returns each relay's attributed entries, in node id order.
    #[cfg(any(test, feature = "p2p-fuzz"))]
    pub(super) fn relayed_counts(&self) -> Vec<(NodeId, usize)> {
        let mut counts: Vec<_> = self.relayed.iter().map(|(id, n)| (*id, *n)).collect();
        counts.sort_unstable_by_key(|(id, _)| node_id_sort_key(id));
        counts
    }

    /// Returns the storage limits.
    pub fn limits(&self) -> ZakuraDiscoveryBookLimits {
        self.limits
    }

    /// Returns the total number of stored records, including static records.
    pub fn len(&self) -> usize {
        self.entries.len()
            + self
                .static_candidates
                .keys()
                .filter(|node_id| !self.entries.contains_key(*node_id))
                .count()
    }

    /// Returns true when the book has no records.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the number of non-static records learned from peers.
    pub fn discovered_len(&self) -> usize {
        self.eviction.len()
    }

    /// Returns the entry for `node_id`, if present.
    pub fn get(&self, node_id: &NodeId) -> Option<&ZakuraDiscoveryEntry> {
        self.entries.get(node_id)
    }

    /// Inserts or refreshes one trusted static/bootstrap dial candidate.
    ///
    /// Configured bootstrap peers are not signed discovery records, so they are stored separately
    /// from peer-supplied records and are never returned in peer samples.
    pub fn insert_static_candidate(
        &mut self,
        node_addr: NodeAddr,
        now: u64,
    ) -> Result<(), DiscoveryBookError> {
        if self.local_node_id == Some(node_addr.id) {
            return Err(DiscoveryBookError::SelfRecord);
        }

        let mut direct_addrs = node_addr.direct;
        direct_addrs.sort_unstable();
        direct_addrs.dedup();
        if direct_addrs.is_empty() {
            return Err(DiscoveryBookError::NoUsableDirectAddress);
        }
        for addr in &direct_addrs {
            if !is_static_discovery_configured_addr_usable(addr) {
                return Err(DiscoveryBookError::NonDialableDirectAddress { addr: *addr });
            }
        }

        self.gateways.insert(node_addr.id);
        let candidate = self
            .static_candidates
            .entry(node_addr.id)
            .or_insert_with(|| ZakuraStaticDiscoveryCandidate {
                node_id: node_addr.id,
                direct_addrs: Vec::new(),
                last_seen: now,
                last_dial_attempt: None,
                last_success: None,
                last_short_lived_exchange: None,
                failure_count: 0,
                alpn_backoff_until: None,
            });
        candidate.direct_addrs.extend(direct_addrs);
        candidate.direct_addrs.sort_unstable();
        candidate.direct_addrs.dedup();
        candidate.last_seen = now;
        Ok(())
    }

    /// Imports one signed peer record from a discovery source.
    ///
    /// The import authenticates no address, so it confirms none, even when
    /// `source` is the record's author.
    pub fn import_record(
        &mut self,
        record: ZakuraNodeRecord,
        source: Option<NodeId>,
        now: u64,
        context: &DiscoveryRecordValidationContext,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        self.import_record_inner(record, source, false, now, context, &mut Vec::new())
    }

    /// Imports one peer record whose author checks already passed, and appends
    /// each resulting change to `changes`, including on failure.
    ///
    /// `authenticated_ip` is the remote IP of the connection that delivered
    /// the record. When `source` is the record's author, the import confirms
    /// the record addresses on that IP, whatever their port, and no other.
    /// The port is ignored because a peer behind NAT connects from a port
    /// other than the one it listens on.
    ///
    /// Expiry, storage limits, address policy, and sequence order still run
    /// here.
    pub(super) fn import_verified_record(
        &mut self,
        record: VerifiedRecord,
        source: Option<NodeId>,
        authenticated_ip: Option<IpAddr>,
        now: u64,
        context: &DiscoveryRecordValidationContext,
        changes: &mut Vec<BookChange>,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let metadata = import_metadata(&record, source, authenticated_ip, false, now);
        self.install_record(record, metadata, now, context, changes)
    }

    /// Imports one signed static/bootstrap record.
    ///
    /// Static records are trusted-by-operator configuration, so this import path permits loopback
    /// and other local direct addresses needed by single-host regtest deployments. Untrusted
    /// peer/gossip imports through [`Self::import_record`] keep the book's [`AddressScope`]:
    /// globally dialable addresses, plus loopback and private ones on Regtest.
    pub fn import_static_record(
        &mut self,
        record: ZakuraNodeRecord,
        now: u64,
        context: &DiscoveryRecordValidationContext,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        self.import_static_record_tracked(record, now, context, &mut Vec::new())
    }

    /// Imports one signed static/bootstrap record as [`Self::import_static_record`]
    /// does, and appends each resulting change to `changes`.
    pub(super) fn import_static_record_tracked(
        &mut self,
        record: ZakuraNodeRecord,
        now: u64,
        context: &DiscoveryRecordValidationContext,
        changes: &mut Vec<BookChange>,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        self.import_record_inner(record, None, true, now, context, changes)
    }

    /// Returns a bounded peer sample from the requester's disclosure window.
    ///
    /// Only confirmed entries (see [`ZakuraDiscoveryEntry::confirmed_addrs`]) are eligible:
    /// a third-party gossiped record is a local dial hint, not something this node vouches
    /// for to other peers.
    ///
    /// Each disclosure epoch has one shuffled snapshot of the eligible node ids. A
    /// requester's window is the `max_imported_records_per_response` ids, at most 32, that
    /// start at an offset keyed by the book's process-local `disclosure_key` over
    /// `(requester, epoch)`.
    /// The requester-controlled service filter and exclusion list apply only inside that
    /// window, so repeated queries from one requester within an epoch reveal one stable
    /// bounded subset of the book, no matter how the requester varies its limits, filters,
    /// or exclusions. The limit is a ceiling: a window with too few matches returns a short
    /// sample, and the sample never probes past its window.
    ///
    /// The bound is per identity: a sybil holding many authenticated node ids still sees one
    /// window per identity per epoch, so total disclosure is throttled by connection slots.
    ///
    /// A request costs one keyed hash, at most one map lookup per window slot, and at most
    /// `limit` record clones, whatever the book size. Collecting the snapshot scans the book
    /// once per epoch. While the snapshot is shorter than a window, every window covers
    /// all of it, so the book's new candidates join it until it fills one window: a new or
    /// newly confirmed entry, or a new record for an entry. A new node therefore discloses
    /// its first peers without waiting for the next epoch. The snapshot never drops an id
    /// within an epoch, so book churn cannot widen what a requester learns.
    ///
    /// `exclude_node_ids` must be in ascending byte order.
    pub fn sample_peers(
        &mut self,
        limit: usize,
        wanted_services: &[ZakuraServiceId],
        exclude_node_ids: &[[u8; 32]],
        now: u64,
        requester: NodeId,
    ) -> Vec<ZakuraNodeRecord> {
        self.sample_peers_with_rng(
            limit,
            wanted_services,
            exclude_node_ids,
            now,
            requester,
            &mut zakura_rt::rand::rng(),
        )
    }

    /// Returns the same sample as [`Self::sample_peers`], with `rng` shuffling a
    /// new snapshot and the returned sample.
    pub(super) fn sample_peers_with_rng<R: rand_10::Rng + ?Sized>(
        &mut self,
        limit: usize,
        wanted_services: &[ZakuraServiceId],
        exclude_node_ids: &[[u8; 32]],
        now: u64,
        requester: NodeId,
        rng: &mut R,
    ) -> Vec<ZakuraNodeRecord> {
        debug_assert!(
            exclude_node_ids.is_sorted(),
            "the decoder admits only sorted exclusions"
        );
        let window = self.sample_window();
        let limit = limit.min(window);
        self.refresh_sample_snapshot(now, rng);
        let snapshot = self
            .sample_snapshot
            .as_ref()
            .expect("refreshing always leaves a snapshot");
        let len = snapshot.node_ids.len();
        if len == 0 || limit == 0 {
            return Vec::new();
        }
        // The remainder is below `len`, so it fits usize.
        let offset = (self.disclosure_key.hash(requester, snapshot.epoch) % len as u64) as usize;

        let mut records: Vec<ZakuraNodeRecord> = snapshot
            .node_ids
            .iter()
            .cycle()
            .skip(offset)
            .take(window.min(len))
            .filter(|node_id| exclude_node_ids.binary_search(node_id.as_bytes()).is_err())
            .filter_map(|node_id| self.entries.get(node_id))
            .filter(|entry| {
                self.is_sample_eligible(entry, now)
                    && advertises_all_services(&entry.record, wanted_services)
            })
            .take(limit)
            .map(|entry| entry.record().clone())
            .collect();
        // The order would reveal each record's place in the snapshot.
        records.shuffle(rng);
        records
    }

    /// A requester's window: the import limit, and never more than one
    /// response's records, so a larger configured limit cannot widen what a
    /// requester learns in an epoch.
    fn sample_window(&self) -> usize {
        self.limits
            .max_imported_records_per_response
            .min(MAX_DISCOVERY_RECORDS_PER_RESPONSE)
    }

    /// Whether `entry` may appear in a peer sample now.
    fn is_sample_eligible(&self, entry: &ZakuraDiscoveryEntry, now: u64) -> bool {
        self.local_node_id != Some(entry.record.body.node_id())
            && !entry_is_expired(entry, now)
            && entry.is_confirmed()
            && has_discovery_dialable_direct_addrs(&entry.record, self.address_scope)
    }

    /// Starts a new snapshot for a new epoch, and adds the book's new
    /// candidates to a snapshot shorter than one window.
    ///
    /// See [`Self::sample_peers`] for why.
    fn refresh_sample_snapshot<R: rand_10::Rng + ?Sized>(&mut self, now: u64, rng: &mut R) {
        let epoch = now / DISCOVERY_DISCLOSURE_EPOCH.as_secs();
        let window = self.sample_window();
        let snapshot = match self.sample_snapshot.take() {
            Some(mut snapshot) if snapshot.epoch == epoch => {
                let room = window.saturating_sub(snapshot.node_ids.len());
                if room > 0 && snapshot.generation != self.generation {
                    let added = self.sample_candidates(now, &snapshot.node_ids, rng);
                    snapshot.node_ids.extend(added.into_iter().take(room));
                    snapshot.generation = self.generation;
                }
                snapshot
            }
            _ => SampleSnapshot {
                epoch,
                node_ids: self.sample_candidates(now, &[], rng),
                generation: self.generation,
            },
        };
        self.sample_snapshot = Some(snapshot);
    }

    /// The sample-eligible ids not in `known`, in random order.
    fn sample_candidates<R: rand_10::Rng + ?Sized>(
        &self,
        now: u64,
        known: &[NodeId],
        rng: &mut R,
    ) -> Vec<NodeId> {
        let mut node_ids: Vec<NodeId> = self
            .entries
            .iter()
            .filter(|(node_id, entry)| {
                self.is_sample_eligible(entry, now) && !known.contains(node_id)
            })
            .map(|(node_id, _)| *node_id)
            .collect();
        // Hash-table iteration must not choose how the supplied RNG permutes the ids.
        node_ids.sort_unstable_by_key(node_id_sort_key);
        node_ids.shuffle(rng);
        node_ids
    }

    /// Returns at most `limit` dial candidates in dial order.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn dial_candidates<R: rand_10::Rng + ?Sized>(
        &self,
        limit: usize,
        required_services: &[ZakuraServiceId],
        preferred_services: &[ZakuraServiceId],
        exclusions: DialCandidateExclusions<'_>,
        now: u64,
        dial_backoff: (Duration, Duration),
        rng: &mut R,
    ) -> Vec<ZakuraDiscoveryDialCandidate> {
        let mut selected = Vec::new();
        self.admit_dial_candidates(
            limit,
            required_services,
            preferred_services,
            exclusions,
            now,
            dial_backoff,
            rng,
            |candidate| {
                selected.push(candidate);
                DialAdmission::Admitted
            },
        );
        selected
    }

    /// Offers dial candidates to `admit` in dial order until it admits
    /// `limit` of them, it reports [`DialAdmission::Exhausted`], or the book
    /// runs out.
    ///
    /// A candidate that `admit` skips doesn't count, so the next candidate in
    /// order takes its place.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn admit_dial_candidates<R: rand_10::Rng + ?Sized>(
        &self,
        limit: usize,
        required_services: &[ZakuraServiceId],
        preferred_services: &[ZakuraServiceId],
        exclusions: DialCandidateExclusions<'_>,
        now: u64,
        dial_backoff: (Duration, Duration),
        rng: &mut R,
        mut admit: impl FnMut(ZakuraDiscoveryDialCandidate) -> DialAdmission,
    ) {
        let connected_node_ids: HashSet<_> =
            exclusions.connected_node_ids.iter().copied().collect();
        let in_flight_node_ids: HashSet<_> =
            exclusions.in_flight_node_ids.iter().copied().collect();
        let candidates: Vec<_> = self
            .dial_candidate_refs()
            .filter(|candidate| {
                let node_id = candidate.node_id();
                !connected_node_ids.contains(&node_id)
                    && !in_flight_node_ids.contains(&node_id)
                    && candidate.advertises_all_services(required_services)
                    && self.dial_readiness(candidate, now, dial_backoff) == DialReadiness::Ready
            })
            .collect();

        // Bounded top-k selection instead of a full sort. The book can hold `max_records`
        // (default 10_000) entries and this selection runs under the global discovery mutex on the
        // per-second candidate-dialer path, yet only `limit` candidates are ever admitted. When
        // `admit` takes the best `limit`, an O(n) partial select plus an O(limit log limit) sort
        // of the survivors replaces sorting the whole set, keeping the order identical within each
        // preference group. See finding `claude-discovery-expensive-work-under-global-mutex`
        // (SR-2/SR-4). Only skips sort the rest.
        let mut keyed: Vec<((bool, DialCandidateSortKey), DialCandidateRef<'_>)> = candidates
            .into_iter()
            .map(|candidate| {
                let is_general = match &candidate {
                    DialCandidateRef::SignedRecord(entry) => {
                        !advertises_any_service(&entry.record, preferred_services)
                    }
                    DialCandidateRef::StaticConfigured(_) => true,
                };
                (
                    (is_general, dial_candidate_sort_key(&candidate, rng)),
                    candidate,
                )
            })
            .collect();

        let head = limit.min(keyed.len());
        if head < keyed.len() {
            keyed.select_nth_unstable_by(head, |a, b| a.0.cmp(&b.0));
        }
        keyed[..head].sort_unstable_by_key(|a| a.0);

        let mut admitted = 0;
        for index in 0..keyed.len() {
            if admitted == limit {
                return;
            }
            if index == head {
                keyed[head..].sort_unstable_by_key(|a| a.0);
            }
            match admit(keyed[index].1.into_candidate()) {
                DialAdmission::Admitted => admitted += 1,
                DialAdmission::Skipped => {}
                DialAdmission::Exhausted => return,
            }
        }
    }

    /// Offers each identity once, preferring its signed record over a static address.
    fn dial_candidate_refs(&self) -> impl Iterator<Item = DialCandidateRef<'_>> {
        self.entries
            .values()
            .map(DialCandidateRef::SignedRecord)
            .chain(
                self.static_candidates
                    .values()
                    .filter(|candidate| !self.entries.contains_key(&candidate.node_id))
                    .map(DialCandidateRef::StaticConfigured),
            )
    }

    /// Whether the book could dial `candidate` at `now`, before the caller's
    /// own exclusions such as connected peers and dials in flight.
    ///
    /// This node's own ID, an expired record and a record with an address
    /// discovery must not dial are unusable. A candidate inside its dial,
    /// short-lived-exchange or ALPN backoff waits for it to end.
    fn dial_readiness(
        &self,
        candidate: &DialCandidateRef<'_>,
        now: u64,
        dial_backoff: (Duration, Duration),
    ) -> DialReadiness {
        if self.local_node_id == Some(candidate.node_id())
            || !candidate.is_usable(now, self.address_scope)
        {
            DialReadiness::Unusable
        } else if candidate.in_backoff(now, dial_backoff) {
            DialReadiness::InBackoff
        } else {
            DialReadiness::Ready
        }
    }

    /// What the book knows about dialing `node_id` at `now`, by the same
    /// checks [`Self::admit_dial_candidates`] applies. Like that method, it
    /// offers a node through its signed record when it has one. It requires
    /// no services and does not know about connections or dials in flight.
    pub(crate) fn dial_target(
        &self,
        node_id: &NodeId,
        now: u64,
        dial_backoff: (Duration, Duration),
    ) -> DialTarget {
        let candidate = match self.entries.get(node_id) {
            Some(entry) => DialCandidateRef::SignedRecord(entry),
            None => match self.static_candidates.get(node_id) {
                Some(candidate) => DialCandidateRef::StaticConfigured(candidate),
                None => return DialTarget::Unknown,
            },
        };
        match self.dial_readiness(&candidate, now, dial_backoff) {
            DialReadiness::Unusable => DialTarget::Unknown,
            DialReadiness::InBackoff => DialTarget::InBackoff,
            DialReadiness::Ready => DialTarget::Dialable(candidate.into_candidate()),
        }
    }

    /// The addresses `node_id`'s signed record advertises, dialed and
    /// confirmed ones first, or none when the book holds no record for it
    /// that [`Self::dial_target`] would offer at `now`. It ignores dial
    /// backoff.
    pub(crate) fn record_addrs(&self, node_id: &NodeId, now: u64) -> Vec<SocketAddr> {
        match self.entries.get(node_id) {
            Some(entry)
                if DialCandidateRef::SignedRecord(entry).is_usable(now, self.address_scope) =>
            {
                confirmed_first(entry)
            }
            _ => Vec::new(),
        }
    }

    /// The nodes the book holds whose IDs start with `gateway`: none,
    /// several, or exactly one, with what [`Self::dial_target`] says about
    /// dialing it at `now`.
    pub(crate) fn gateway_target(
        &self,
        gateway: &GatewayId,
        now: u64,
        dial_backoff: (Duration, Duration),
    ) -> GatewayMatch<(NodeId, DialTarget)> {
        self.gateways
            .find(gateway)
            .map(|node_id| (node_id, self.dial_target(&node_id, now, dial_backoff)))
    }

    /// Marks a dial attempt for `node_id`.
    pub fn mark_dial_attempt(&mut self, node_id: &NodeId, now: u64) {
        if let Some(entry) = self.entries.get_mut(node_id) {
            entry.last_dial_attempt = Some(now);
        }
        if let Some(candidate) = self.static_candidates.get_mut(node_id) {
            candidate.last_dial_attempt = Some(now);
        }
    }

    /// Marks a successful dial for `node_id`.
    ///
    /// The dial confirms `authenticated_addr`, the address whose handshake
    /// authenticated the node, if the stored record lists it, and records it
    /// as a dialed address.
    pub fn mark_dial_success(
        &mut self,
        node_id: &NodeId,
        authenticated_addr: Option<SocketAddr>,
        now: u64,
    ) {
        let newly_confirmed = self.update_entry(node_id, |entry| {
            entry.last_success = Some(now);
            entry.failure_count = 0;
            entry.confirm(&[], authenticated_addr.as_slice())
        });
        if newly_confirmed == Some(true) {
            self.generation += 1;
        }
        if let Some(candidate) = self.static_candidates.get_mut(node_id) {
            candidate.last_success = Some(now);
            candidate.failure_count = 0;
        }
    }

    /// Marks a failed dial for `node_id` without blacklisting it.
    pub fn mark_dial_failure(&mut self, node_id: &NodeId, _now: u64) {
        self.update_entry(node_id, |entry| {
            entry.failure_count = entry.failure_count.saturating_add(1);
        });
        if let Some(candidate) = self.static_candidates.get_mut(node_id) {
            candidate.failure_count = candidate.failure_count.saturating_add(1);
        }
    }

    /// Marks a dial that failed on an ALPN mismatch. The node isn't dialed again
    /// for [`ZAKURA_ALPN_MISMATCH_BACKOFF`], whatever addresses it advertises
    /// next (zakura-quic DIAL-5).
    pub fn mark_alpn_mismatch(&mut self, node_id: &NodeId, now: u64) {
        let until = now.saturating_add(ZAKURA_ALPN_MISMATCH_BACKOFF.as_secs());
        self.mark_dial_failure(node_id, now);
        if let Some(entry) = self.entries.get_mut(node_id) {
            entry.alpn_backoff_until = Some(until);
        }
        if let Some(candidate) = self.static_candidates.get_mut(node_id) {
            candidate.alpn_backoff_until = Some(until);
        }
    }

    /// Marks a successful short-lived discovery exchange for `node_id`.
    pub fn mark_short_lived_exchange(&mut self, node_id: &NodeId, now: u64) {
        if let Some(entry) = self.entries.get_mut(node_id) {
            entry.last_short_lived_exchange = Some(now);
        }
        if let Some(candidate) = self.static_candidates.get_mut(node_id) {
            candidate.last_short_lived_exchange = Some(now);
        }
    }

    pub(super) fn recent_node_ids(&self, limit: usize) -> Vec<NodeId> {
        let mut entries: Vec<_> = self.entries.values().collect();
        entries.sort_unstable_by_key(|entry| {
            (
                Reverse(entry.last_seen),
                node_id_sort_key(&entry.record.body.node_id()),
            )
        });
        entries
            .into_iter()
            .take(limit)
            .map(|entry| entry.record.body.node_id())
            .collect()
    }

    /// Returns entries suitable for a Zakura-specific persistent cache.
    pub fn persisted_entries(&self) -> Vec<ZakuraDiscoveryPersistedEntry> {
        let mut entries: Vec<_> = self.entries.values().map(persisted).collect();
        entries.sort_by_key(|entry| node_id_sort_key(&entry.record.body.node_id()));
        entries
    }

    /// Returns the at most `max` entries most worth keeping across a restart:
    /// the ones [`persist_order`] puts first among those live at `now`.
    ///
    /// It ranks the book's entries where they are and copies only the ones it
    /// keeps. A record may fill its extension area, so a copy of a full book
    /// would be tens of megabytes made under the book's lock.
    pub(super) fn entries_to_persist(
        &self,
        now: u64,
        max: usize,
    ) -> Vec<ZakuraDiscoveryPersistedEntry> {
        let mut live: Vec<_> = self
            .entries
            .values()
            .filter(|entry| entry.record.body.expires_at_unix_secs >= now)
            .map(|entry| (node_id_sort_key(&entry.record.body.node_id()), entry))
            .collect();
        // Entries that rank alike keep node ID order, whatever order the map
        // yields them in.
        live.sort_by_key(|(node_id, entry)| {
            (persist_order(entry.last_success, entry.last_seen), *node_id)
        });
        live.into_iter()
            .take(max)
            .map(|(_, entry)| persisted(entry))
            .collect()
    }

    /// Re-validates and imports entries loaded from a persistent cache.
    ///
    /// Each record's signatures are verified here, on the caller's thread.
    /// The node's own reload verifies off the async runtime instead:
    /// [`ZakuraDiscoveryHandle::import_persisted_entries`].
    pub fn import_persisted_entries(
        &mut self,
        entries: impl IntoIterator<Item = ZakuraDiscoveryPersistedEntry>,
        now: u64,
        context: &DiscoveryRecordValidationContext,
    ) -> ImportBatchOutcome {
        let (verified, refused) = verify_persisted(entries, context);
        let mut outcome = ImportBatchOutcome {
            attempted: refused,
            rejected: refused,
            ..ImportBatchOutcome::default()
        };
        self.install_persisted_entries(verified, now, context, &mut outcome, &mut Vec::new());
        outcome
    }

    /// Stores book file entries whose records passed their author checks,
    /// counts each in `outcome`, and appends each resulting change to
    /// `changes`. Expiry, address and storage policy still run here, and
    /// each only rejects its entry.
    pub(super) fn install_persisted_entries(
        &mut self,
        entries: Vec<VerifiedPersistedEntry>,
        now: u64,
        context: &DiscoveryRecordValidationContext,
        outcome: &mut ImportBatchOutcome,
        changes: &mut Vec<BookChange>,
    ) {
        for VerifiedPersistedEntry { record, metadata } in entries {
            outcome.attempted += 1;
            match self.install_record(record, metadata, now, context, changes) {
                Ok(import_outcome) => outcome.record_success(import_outcome),
                Err(_) => outcome.rejected += 1,
            }
        }
    }

    fn import_record_inner(
        &mut self,
        record: ZakuraNodeRecord,
        source: Option<NodeId>,
        is_static: bool,
        now: u64,
        context: &DiscoveryRecordValidationContext,
        changes: &mut Vec<BookChange>,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let record = self.verify_foreign(record, context)?;
        let metadata = import_metadata(&record, source, None, is_static, now);
        self.install_record(record, metadata, now, context, changes)
    }

    /// Runs the author checks of a record about another node.
    ///
    /// The local node's own record fails as [`DiscoveryBookError::SelfRecord`]
    /// before any check runs.
    fn verify_foreign(
        &self,
        record: ZakuraNodeRecord,
        context: &DiscoveryRecordValidationContext,
    ) -> Result<VerifiedRecord, DiscoveryBookError> {
        if self.local_node_id == Some(record.body.node_id()) {
            return Err(DiscoveryBookError::SelfRecord);
        }
        Ok(VerifiedRecord::verify(record, context)?)
    }

    /// Validates and stores one record whose author checks passed.
    ///
    /// Expiry, storage-limit, address-policy, insertion, and eviction steps run
    /// here, under the caller's lock.
    fn install_record(
        &mut self,
        record: VerifiedRecord,
        metadata: DiscoveryEntryMetadata,
        now: u64,
        context: &DiscoveryRecordValidationContext,
        changes: &mut Vec<BookChange>,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        if self.local_node_id == Some(record.body.node_id()) {
            return Err(DiscoveryBookError::SelfRecord);
        }

        validate_record_expiry(&record.body, context)?;
        self.validate_record_storage_limits(&record)?;
        let direct_addr_policy = if metadata.is_static {
            DiscoveryDirectAddrPolicy::StaticConfigured
        } else {
            DiscoveryDirectAddrPolicy::UntrustedPeer(self.address_scope)
        };
        validate_discovery_direct_addrs(&record, direct_addr_policy)?;

        let node_id = record.body.node_id();
        let sequence = record.body.sequence;
        // A relay may hold only so many third-party entries.
        let full_relay = relay_of(metadata.source, node_id).filter(|relay| {
            self.relayed.get(relay).copied().unwrap_or(0) >= self.limits.max_records_per_source
        });
        if let Some(entry) = self.entries.get_mut(&node_id) {
            // An update keeps the book's size, so it is never refused. A full
            // relay leaves the entry's source alone, so two relays cannot pass
            // entries back and forth to add without bound.
            let mut metadata = metadata;
            if full_relay.is_some() {
                metadata.source = entry.source;
            }
            let old_relay = relay_of(entry.source, node_id);
            let previous_sequence = entry.record.body.sequence;
            self.eviction.remove(node_id, entry);
            let (outcome, newly_confirmed) = update_existing_entry(entry, record, metadata, now);
            self.eviction.insert(node_id, entry);
            if outcome == ImportOutcome::Updated {
                changes.push(BookChange::Replaced {
                    node_id,
                    previous_sequence,
                    sequence,
                    source: entry.source,
                });
            }
            if outcome == ImportOutcome::Updated || newly_confirmed {
                self.generation += 1;
            }
            let new_relay = relay_of(entry.source, node_id);
            if new_relay != old_relay {
                self.unattribute(old_relay);
                self.attribute(new_relay);
            }
            return Ok(outcome);
        }
        if let Some(relay) = full_relay {
            if !self.remove_expired_relayed(relay, now, changes) {
                return Err(DiscoveryBookError::Limit {
                    field: "records per relay",
                    actual: self.limits.max_records_per_source + 1,
                    max: self.limits.max_records_per_source,
                });
            }
        }
        self.attribute(relay_of(metadata.source, node_id));
        changes.push(BookChange::Installed {
            node_id,
            sequence,
            source: metadata.source,
        });

        let mut entry = ZakuraDiscoveryEntry {
            record,
            source: metadata.source,
            is_static: metadata.is_static,
            last_seen: metadata.last_seen,
            last_dial_attempt: metadata.last_dial_attempt,
            last_success: metadata.last_success,
            last_short_lived_exchange: None,
            confirmed_addrs: Vec::new(),
            dialed_addrs: Vec::new(),
            failure_count: metadata.failure_count,
            alpn_backoff_until: None,
        };
        if entry.confirm(&metadata.confirmed_addrs, &metadata.dialed_addrs) {
            self.generation += 1;
        }
        self.eviction.insert(node_id, &entry);
        self.gateways.insert(node_id);
        self.entries.insert(node_id, entry);
        self.evict_to_limits(now, changes);
        if !self.entries.contains_key(&node_id) {
            // Every other entry outranks the new one, so it was evicted.
            return Err(DiscoveryBookError::Limit {
                field: "records",
                actual: self.limits.max_records + 1,
                max: self.limits.max_records,
            });
        }
        Ok(ImportOutcome::Added)
    }

    fn validate_record_storage_limits(
        &self,
        record: &ZakuraNodeRecord,
    ) -> Result<(), DiscoveryBookError> {
        if record.body.direct_addrs.len() > self.limits.max_direct_addrs_per_record {
            return Err(DiscoveryBookError::Limit {
                field: "direct address",
                actual: record.body.direct_addrs.len(),
                max: self.limits.max_direct_addrs_per_record,
            });
        }
        if record.body.services.len() > self.limits.max_services_per_record {
            return Err(DiscoveryBookError::Limit {
                field: "service",
                actual: record.body.services.len(),
                max: self.limits.max_services_per_record,
            });
        }

        let encoded_len = record_len(record);
        if encoded_len > self.limits.max_encoded_record_bytes {
            return Err(DiscoveryBookError::Limit {
                field: "encoded record byte",
                actual: encoded_len,
                max: self.limits.max_encoded_record_bytes,
            });
        }

        Ok(())
    }

    fn evict_to_limits(&mut self, now: u64, changes: &mut Vec<BookChange>) {
        while self.discovered_len() > self.limits.max_records {
            let Some(node_id) = self.eviction.candidate(now) else {
                break;
            };
            self.remove_entry(&node_id, EvictionCause::BookLimit, changes);
        }
    }

    /// Removes `node_id`'s entry and its attribution.
    fn remove_entry(
        &mut self,
        node_id: &NodeId,
        cause: EvictionCause,
        changes: &mut Vec<BookChange>,
    ) {
        if let Some(entry) = self.entries.remove(node_id) {
            self.eviction.remove(*node_id, &entry);
            if !self.static_candidates.contains_key(node_id) {
                self.gateways.remove(node_id);
            }
            self.unattribute(relay_of(entry.source, *node_id));
            changes.push(BookChange::Evicted {
                node_id: *node_id,
                sequence: entry.record.body.sequence,
                cause,
            });
        }
    }

    /// Removes `relay`'s expired third-party entries. Returns whether any
    /// were removed.
    ///
    /// It scans the book, but only for a relay at its quota.
    fn remove_expired_relayed(
        &mut self,
        relay: NodeId,
        now: u64,
        changes: &mut Vec<BookChange>,
    ) -> bool {
        let mut expired: Vec<NodeId> = self
            .entries
            .iter()
            .filter(|(node_id, entry)| {
                relay_of(entry.source, **node_id) == Some(relay) && entry_is_expired(entry, now)
            })
            .map(|(node_id, _)| *node_id)
            .collect();
        // Hash-table iteration must not choose the order of the changes.
        expired.sort_unstable_by_key(node_id_sort_key);
        for node_id in &expired {
            self.remove_entry(node_id, EvictionCause::RelayQuota, changes);
        }
        !expired.is_empty()
    }

    /// Counts one more entry for `relay`.
    fn attribute(&mut self, relay: Option<NodeId>) {
        if let Some(relay) = relay {
            *self.relayed.entry(relay).or_default() += 1;
        }
    }

    /// Counts one fewer entry for `relay`.
    fn unattribute(&mut self, relay: Option<NodeId>) {
        let Some(relay) = relay else {
            return;
        };
        if let hash_map::Entry::Occupied(mut count) = self.relayed.entry(relay) {
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }

    /// Applies `update` to `node_id`'s entry, if the book has one, and keeps
    /// the eviction index in step. Returns what `update` returned.
    fn update_entry<R>(
        &mut self,
        node_id: &NodeId,
        update: impl FnOnce(&mut ZakuraDiscoveryEntry) -> R,
    ) -> Option<R> {
        let entry = self.entries.get_mut(node_id)?;
        self.eviction.remove(*node_id, entry);
        let result = update(entry);
        self.eviction.insert(*node_id, entry);
        Some(result)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DiscoveryEntryMetadata {
    source: Option<NodeId>,
    is_static: bool,
    last_seen: u64,
    last_dial_attempt: Option<u64>,
    last_success: Option<u64>,
    /// The addresses this import confirms. The book keeps those its stored
    /// record lists.
    confirmed_addrs: Vec<SocketAddr>,
    /// The addresses this import confirms as dialed. The book keeps those its
    /// stored record lists.
    dialed_addrs: Vec<SocketAddr>,
    failure_count: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ZakuraStaticDiscoveryCandidate {
    node_id: NodeId,
    direct_addrs: Vec<SocketAddr>,
    last_seen: u64,
    last_dial_attempt: Option<u64>,
    last_success: Option<u64>,
    last_short_lived_exchange: Option<u64>,
    failure_count: u32,
    /// No dial before this Unix time after an ALPN mismatch (zakura-quic DIAL-5).
    alpn_backoff_until: Option<u64>,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) struct DialCandidateExclusions<'a> {
    connected_node_ids: &'a [NodeId],
    in_flight_node_ids: &'a [NodeId],
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum DiscoveryDirectAddrPolicy {
    /// A record learned from a peer, checked against the book's scope.
    UntrustedPeer(AddressScope),
    StaticConfigured,
}

/// Whether the book could dial a candidate now, before the caller's own
/// exclusions.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
enum DialReadiness {
    /// The candidate can never be dialed as it stands.
    Unusable,
    /// The candidate can be dialed once its backoff ends.
    InBackoff,
    /// The candidate can be dialed now.
    Ready,
}

#[derive(Clone, Copy)]
enum DialCandidateRef<'a> {
    SignedRecord(&'a ZakuraDiscoveryEntry),
    StaticConfigured(&'a ZakuraStaticDiscoveryCandidate),
}

impl DialCandidateRef<'_> {
    fn node_id(&self) -> NodeId {
        match self {
            Self::SignedRecord(entry) => entry.record.body.node_id(),
            Self::StaticConfigured(candidate) => candidate.node_id,
        }
    }

    fn is_static(&self) -> bool {
        match self {
            Self::SignedRecord(entry) => entry.is_static,
            Self::StaticConfigured(_) => true,
        }
    }

    fn last_seen(&self) -> u64 {
        match self {
            Self::SignedRecord(entry) => entry.last_seen,
            Self::StaticConfigured(candidate) => candidate.last_seen,
        }
    }

    fn last_success(&self) -> Option<u64> {
        match self {
            Self::SignedRecord(entry) => entry.last_success,
            Self::StaticConfigured(candidate) => candidate.last_success,
        }
    }

    fn failure_count(&self) -> u32 {
        match self {
            Self::SignedRecord(entry) => entry.failure_count,
            Self::StaticConfigured(candidate) => candidate.failure_count,
        }
    }

    /// Whether the candidate advertises every `required_services` entry. A
    /// static candidate has no signed list of services, so it only fits when
    /// none are required.
    fn advertises_all_services(&self, required_services: &[ZakuraServiceId]) -> bool {
        match self {
            Self::SignedRecord(entry) => advertises_all_services(&entry.record, required_services),
            Self::StaticConfigured(_) => required_services.is_empty(),
        }
    }

    /// Whether the candidate's record is unexpired at `now` and lists only
    /// addresses discovery may dial in `scope`. A static candidate's addresses come from
    /// the operator, so it is always usable.
    fn is_usable(&self, now: u64, scope: AddressScope) -> bool {
        match self {
            Self::SignedRecord(entry) => {
                !entry_is_expired(entry, now) && has_discovery_usable_direct_addrs(entry, scope)
            }
            Self::StaticConfigured(_) => true,
        }
    }

    /// Whether the candidate is inside its ALPN, dial or short-lived-exchange
    /// backoff at `now`.
    fn in_backoff(&self, now: u64, (base, max): (Duration, Duration)) -> bool {
        let (alpn_backoff_until, last_dial_attempt, last_short_lived_exchange) = match self {
            Self::SignedRecord(entry) => (
                entry.alpn_backoff_until,
                entry.last_dial_attempt,
                entry.last_short_lived_exchange,
            ),
            Self::StaticConfigured(candidate) => (
                candidate.alpn_backoff_until,
                candidate.last_dial_attempt,
                candidate.last_short_lived_exchange,
            ),
        };
        in_alpn_backoff(alpn_backoff_until, now)
            || entry_metadata_in_dial_backoff(
                last_dial_attempt,
                self.failure_count(),
                now,
                base,
                max,
            )
            || entry_metadata_in_short_lived_exchange_backoff(
                last_short_lived_exchange,
                now,
                base,
                max,
            )
    }

    fn into_candidate(self) -> ZakuraDiscoveryDialCandidate {
        match self {
            Self::SignedRecord(entry) => ZakuraDiscoveryDialCandidate {
                node_id: entry.record.body.node_id(),
                direct_addrs: confirmed_first(entry),
                is_static: entry.is_static,
            },
            Self::StaticConfigured(candidate) => ZakuraDiscoveryDialCandidate {
                node_id: candidate.node_id,
                direct_addrs: candidate.direct_addrs.clone(),
                is_static: true,
            },
        }
    }
}

/// Total dial-priority key for one candidate: prefer signed records over static ones, then most
/// recent success, fewest failures, most recently seen, with a per-call random tie-break for
/// non-static candidates and a deterministic node-id tie-break for static ones.
type DialCandidateSortKey = (
    bool,
    Reverse<u64>,
    u32,
    Reverse<u64>,
    u64,
    [u8; NODE_ID_BYTES],
);

/// Computes the dial-priority key used to select the best dial candidates.
///
/// Factored out of [`ZakuraDiscoveryBook::dial_candidates`] so the key can be computed once per
/// candidate and fed to a bounded top-k selection instead of a full sort, which keeps expensive
/// per-book ordering work bounded under the global discovery mutex (finding
/// `claude-discovery-expensive-work-under-global-mutex`).
fn dial_candidate_sort_key<R: rand_10::Rng + ?Sized>(
    candidate: &DialCandidateRef<'_>,
    rng: &mut R,
) -> DialCandidateSortKey {
    let non_static_random_tie = if !candidate.is_static() {
        rand_10::RngExt::random::<u64>(rng)
    } else {
        0
    };
    let static_deterministic_tie = if candidate.is_static() {
        node_id_sort_key(&candidate.node_id())
    } else {
        [0; NODE_ID_BYTES]
    };
    (
        !candidate.is_static(),
        Reverse(candidate.last_success().unwrap_or(0)),
        candidate.failure_count(),
        Reverse(candidate.last_seen()),
        non_static_random_tie,
        static_deterministic_tie,
    )
}

/// The relay an entry with `source` is attributed to: its source, unless the
/// source authored the record for `node_id`.
fn relay_of(source: Option<NodeId>, node_id: NodeId) -> Option<NodeId> {
    source.filter(|source| *source != node_id)
}

/// The metadata of a freshly imported record from `source`.
///
/// Trusted static configuration confirms every address of its record. A
/// first-party import, from the record's author over a connection, confirms
/// only the record addresses on that connection's `authenticated_ip`. The
/// author's own self-record inside its `Peers` response, and every
/// third-party gossiped record, confirm nothing.
fn import_metadata(
    record: &ZakuraNodeRecord,
    source: Option<NodeId>,
    authenticated_ip: Option<IpAddr>,
    is_static: bool,
    now: u64,
) -> DiscoveryEntryMetadata {
    let confirmed_addrs = if is_static {
        record.body.direct_addrs.clone()
    } else if let Some(ip) = authenticated_ip.filter(|_| source == Some(record.body.node_id())) {
        record
            .body
            .direct_addrs
            .iter()
            .copied()
            .filter(|addr| addr.ip().to_canonical() == ip.to_canonical())
            .collect()
    } else {
        Vec::new()
    };
    DiscoveryEntryMetadata {
        source,
        is_static,
        last_seen: now,
        last_dial_attempt: None,
        last_success: None,
        confirmed_addrs,
        dialed_addrs: Vec::new(),
        failure_count: 0,
    }
}

/// `entry`'s record addresses with the dialed ones first, then the other
/// confirmed ones, each group in record order.
///
/// The candidate dialer dials only the first address of each IP, so on an IP
/// with a dialed or confirmed address it dials that address rather than
/// another port the record lists there. A `Hello` confirms every port on its
/// IP, so only a dial proves which port listens.
fn confirmed_first(entry: &ZakuraDiscoveryEntry) -> Vec<SocketAddr> {
    let mut addrs = entry.record.body.direct_addrs.clone();
    addrs.sort_by_key(|addr| {
        let addr = canonical_addr(*addr);
        (
            !entry.dialed_addrs.contains(&addr),
            !entry.confirmed_addrs.contains(&addr),
        )
    });
    addrs
}

/// `addr` with an IPv4-mapped IPv6 address in its IPv4 form, so a connection's
/// remote address matches the record address it reached.
fn canonical_addr(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip().to_canonical(), addr.port())
}

/// Whether `record` lists the canonical `addr`, in any form.
fn lists_addr(record: &ZakuraNodeRecord, addr: SocketAddr) -> bool {
    record
        .body
        .direct_addrs
        .iter()
        .any(|listed| canonical_addr(*listed) == addr)
}

/// Inserts the canonical form of `addr` into the sorted `addrs` if `record`
/// lists it and `addrs` doesn't hold it yet.
fn insert_listed(addrs: &mut Vec<SocketAddr>, record: &ZakuraNodeRecord, addr: SocketAddr) {
    let addr = canonical_addr(addr);
    if !lists_addr(record, addr) {
        return;
    }
    if let Err(index) = addrs.binary_search(&addr) {
        addrs.insert(index, addr);
    }
}

/// Applies an import to an existing entry, and returns its outcome and whether
/// it confirmed a previously unconfirmed entry.
fn update_existing_entry(
    entry: &mut ZakuraDiscoveryEntry,
    record: VerifiedRecord,
    metadata: DiscoveryEntryMetadata,
    now: u64,
) -> (ImportOutcome, bool) {
    let incoming_sequence = record.body.sequence;
    let stored_sequence = entry.record.body.sequence;
    // An expired record no longer orders its node's records, so a node that
    // reset its sequence recovers once its old record expires.
    let stored_orders = !entry_is_expired(entry, now);

    if stored_orders && incoming_sequence < stored_sequence {
        return (ImportOutcome::IgnoredOlder, false);
    }
    let same_sequence = stored_orders && incoming_sequence == stored_sequence;

    let preserve_first_party_source = same_sequence
        && entry.source == Some(entry.record.body.node_id())
        && metadata.source != Some(entry.record.body.node_id());

    if !preserve_first_party_source {
        entry.source = metadata.source;
    }
    entry.is_static |= metadata.is_static;
    entry.last_seen = if same_sequence {
        entry.last_seen.max(metadata.last_seen)
    } else {
        metadata.last_seen
    };

    // Confirmation attaches to addresses, not to the node identity: a later
    // record keeps the confirmed addresses it still lists, and an import adds
    // only the addresses it authenticated. A record that replaces an expired
    // one without a higher sequence is a reset or a replay, not a newer
    // version of the confirmed record, so it keeps only what this import
    // authenticates.
    if !stored_orders && incoming_sequence <= stored_sequence {
        entry.confirmed_addrs.clear();
        entry.dialed_addrs.clear();
    }
    let outcome = if same_sequence {
        ImportOutcome::MetadataUpdated
    } else {
        entry.replace_record(record);
        ImportOutcome::Updated
    };
    let newly_confirmed = entry.confirm(&metadata.confirmed_addrs, &metadata.dialed_addrs);
    (outcome, newly_confirmed)
}

pub(super) fn current_unix_secs() -> u64 {
    utc_now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

/// Wall-clock-nanosecond self-record sequence seed.
///
/// This alone strictly increases across a same-key restart only while the system clock is
/// monotonic. [`AuthoredSequenceFile`] covers a backward clock step.
fn current_sequence_tick() -> u64 {
    utc_now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Keeps the addresses `scope` allows in this node's own record, sorted and
/// without duplicates, up to the per-record limit.
pub(super) fn normalize_direct_addrs(
    addrs: Vec<SocketAddr>,
    scope: AddressScope,
) -> Vec<SocketAddr> {
    let mut addrs: Vec<_> = addrs
        .into_iter()
        .filter(|addr| scope.allows(addr))
        .collect();
    addrs.sort_unstable();
    addrs.dedup();
    addrs.truncate(MAX_DIRECT_ADDRS_PER_RECORD);
    addrs
}

pub(super) fn normalize_services(mut services: Vec<ZakuraServiceId>) -> Vec<ZakuraServiceId> {
    services.sort_unstable();
    services.dedup();
    services
}

/// Normalizes this node's advertised services.
///
/// It rejects a list the self-record cannot carry. Truncating the sorted list
/// would silently drop built-in `zakura.*` services behind custom ids.
pub(super) fn advertised_services(
    services: Vec<ZakuraServiceId>,
) -> Result<Vec<ZakuraServiceId>, DiscoveryWireError> {
    let services = normalize_services(services);
    if services.len() > MAX_SERVICES_PER_RECORD {
        return Err(DiscoveryWireError::TooManyAdvertisedServices {
            actual: services.len(),
            max: MAX_SERVICES_PER_RECORD,
        });
    }
    Ok(services)
}

pub(super) fn push_unique_service(services: &mut Vec<ZakuraServiceId>, service: ZakuraServiceId) {
    if services.iter().any(|existing| existing == &service) {
        return;
    }
    if services.len() < MAX_SERVICES_PER_RECORD {
        services.push(service);
        services.sort_unstable();
    }
}

/// Returns the node IDs of the connected peers, skipping peer ids that aren't
/// node IDs.
///
/// Runs on every discovery message, so it relies on the peer ids of
/// authenticated connections carrying their already checked node IDs.
fn connected_peer_node_ids(connected: &[ZakuraPeerId]) -> Vec<NodeId> {
    connected.iter().filter_map(ZakuraPeerId::node_id).collect()
}

fn discovery_ordinary_cap(max_connections: usize, connection_headroom: usize) -> usize {
    max_connections.saturating_sub(connection_headroom)
}

/// Returns the ordinary outbound connections discovery dials up to: the
/// transport's outbound reserve, 23 of the default 92, within the soft cap of
/// [`discovery_dial_slot_limit`].
///
/// Each dial takes an inbound slot on the peer it reaches. Without the
/// target, reachable nodes fill each other's slots up to the soft cap and
/// leave only the few above it for nodes whose records carry no address,
/// which can only dial.
/// The target stays above the headroom, so at the connection budget floor a
/// node that holds only its bootstrap peers, such as a seed holding every
/// other seed, still has a discovery dial left (see `min_budgeted_connections`).
fn discovery_outbound_target(max_connections: usize, connection_headroom: usize) -> usize {
    let soft_cap = discovery_ordinary_cap(max_connections, connection_headroom);
    let outbound_reserve =
        max_connections - crate::zakura::transport::inbound_share(max_connections);
    soft_cap.min(outbound_reserve.max(connection_headroom.saturating_add(1)))
}

/// Returns how many ordinary discovery dials may start.
///
/// Registered peers and in-flight dials outside the preferred set,
/// `ordinary_occupied`, take slots under the soft cap,
/// `max_connections - connection_headroom`. The headroom stays free
/// for maintained peers. Preferred connections have their own allowance. Every in-flight
/// dial, `in_flight_count`, counts against the concurrent-dial cap.
pub(crate) fn discovery_dial_slot_limit(
    ordinary_occupied: usize,
    in_flight_count: usize,
    max_connections: usize,
    connection_headroom: usize,
    max_concurrent_dials: usize,
) -> usize {
    let soft_cap = discovery_ordinary_cap(max_connections, connection_headroom);
    let available_connection_slots = soft_cap.saturating_sub(ordinary_occupied);
    let available_dial_slots = max_concurrent_dials.saturating_sub(in_flight_count);
    available_connection_slots.min(available_dial_slots)
}

fn advertises_all_services(record: &ZakuraNodeRecord, wanted_services: &[ZakuraServiceId]) -> bool {
    wanted_services
        .iter()
        .all(|wanted| record.body.services.contains(wanted))
}

fn advertises_any_service(record: &ZakuraNodeRecord, wanted_services: &[ZakuraServiceId]) -> bool {
    wanted_services
        .iter()
        .any(|wanted| record.body.services.contains(wanted))
}

/// Which addresses the records this node learns from peers, and its own record,
/// may carry.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub(super) enum AddressScope {
    /// Only globally routable addresses. Every network except Regtest.
    #[default]
    Public,
    /// Also loopback, RFC 1918 private and IPv6 unique-local addresses.
    ///
    /// Only Regtest, whose nodes share one host or a private network and
    /// have no public addresses to exchange. Link-local targets such as
    /// 169.254.169.254, and other special ranges, stay refused.
    Local,
}

impl AddressScope {
    /// Returns the scope for the network `network_id` names.
    pub(super) fn for_network(network_id: ZakuraNetworkId) -> Self {
        match network_id {
            ZakuraNetworkId::Regtest => Self::Local,
            ZakuraNetworkId::Mainnet | ZakuraNetworkId::Testnet | ZakuraNetworkId::Configured => {
                Self::Public
            }
        }
    }

    /// Whether `addr` may appear in a record in this scope.
    fn allows(self, addr: &SocketAddr) -> bool {
        match self {
            Self::Public => is_discovery_dialable_addr(addr),
            Self::Local => is_discovery_dialable_addr(addr) || is_local_network_addr(addr),
        }
    }
}

/// Validates direct addresses for discovery-book storage.
///
/// Outside Regtest, untrusted peer/gossip records must only contain globally routable
/// addresses, preserving the discovery security rule that gossiped records cannot inject
/// loopback, link-local, multicast, broadcast, RFC 1918 private, RFC 6598 shared (CGNAT), or
/// RFC 4193 unique-local targets. On Regtest they may also carry loopback, RFC 1918 private
/// and unique-local addresses (see [`AddressScope`]). Static records are
/// trusted-by-configuration bootstrap records, so they may use local addresses for regtest and
/// single-host deployments, but still reject empty, unspecified, and port-0 targets that
/// cannot be dialed as configured peers.
fn validate_discovery_direct_addrs(
    record: &ZakuraNodeRecord,
    policy: DiscoveryDirectAddrPolicy,
) -> Result<(), DiscoveryBookError> {
    if record.body.direct_addrs.is_empty() {
        return Err(DiscoveryBookError::NoUsableDirectAddress);
    }

    for addr in &record.body.direct_addrs {
        let is_valid = match policy {
            DiscoveryDirectAddrPolicy::UntrustedPeer(scope) => scope.allows(addr),
            DiscoveryDirectAddrPolicy::StaticConfigured => {
                is_static_discovery_configured_addr_usable(addr)
            }
        };
        if !is_valid {
            return Err(DiscoveryBookError::NonDialableDirectAddress { addr: *addr });
        }
    }

    Ok(())
}

fn has_discovery_dialable_direct_addrs(record: &ZakuraNodeRecord, scope: AddressScope) -> bool {
    !record.body.direct_addrs.is_empty()
        && record
            .body
            .direct_addrs
            .iter()
            .all(|addr| scope.allows(addr))
}

fn has_discovery_usable_direct_addrs(entry: &ZakuraDiscoveryEntry, scope: AddressScope) -> bool {
    !entry.record.body.direct_addrs.is_empty()
        && entry.record.body.direct_addrs.iter().all(|addr| {
            if entry.is_static {
                is_static_discovery_configured_addr_usable(addr)
            } else {
                scope.allows(addr)
            }
        })
}

/// Returns true only for addresses that are safe to dial from untrusted discovery gossip
/// outside Regtest (see [`AddressScope`]).
///
/// A signed `ZakuraNodeRecord` proves control of the node key, not ownership of the advertised
/// `direct_addrs`. To stop an authenticated discovery peer from steering the candidate dialer at
/// arbitrary non-public targets, gossiped records must advertise only globally routable addresses.
/// Besides the obvious loopback/link-local/multicast/broadcast cases, this rejects RFC 1918 private,
/// RFC 6598 shared (CGNAT), and RFC 4193 unique-local ranges, which are reachable internal targets
/// the dialer would otherwise scan on the operator's network.
fn is_discovery_dialable_addr(addr: &SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }

    match canonical_ip(addr.ip()) {
        IpAddr::V4(ip) => is_discovery_dialable_ipv4(&ip),
        IpAddr::V6(ip) => {
            !ip.is_unspecified()
                && !ip.is_loopback()
                && !ip.is_multicast()
                && !is_ipv6_unicast_link_local(&ip)
                && !is_ipv6_unique_local(&ip)
                && !is_ipv6_site_local(&ip)
                && !is_ipv6_nat64_translation(&ip)
                && !is_ipv6_documentation(&ip)
        }
    }
}

fn is_discovery_dialable_ipv4(ip: &Ipv4Addr) -> bool {
    !ip.is_unspecified()
        && ip.octets()[0] != 0
        && !ip.is_loopback()
        && !ip.is_multicast()
        && !ip.is_broadcast()
        && !ip.is_link_local()
        && !ip.is_private()
        && !is_ipv4_shared(ip)
        && !is_ipv4_protocol_assignment(ip)
        && !is_ipv4_documentation(ip)
        && !is_ipv4_benchmarking(ip)
        && !is_ipv4_reserved(ip)
}

/// Returns true for a loopback, RFC 1918 private or IPv6 unique-local address
/// with a port: the local addresses Regtest nodes exchange.
fn is_local_network_addr(addr: &SocketAddr) -> bool {
    // Only the IPv4-mapped form is unwrapped: 6to4, Teredo and NAT64
    // addresses embed an IPv4 address but do not reach it locally.
    addr.port() != 0
        && match addr.ip().to_canonical() {
            IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
            IpAddr::V6(ip) => ip.is_loopback() || is_ipv6_unique_local(&ip),
        }
}

fn is_static_discovery_configured_addr_usable(addr: &SocketAddr) -> bool {
    if addr.port() == 0 {
        return false;
    }

    match canonical_ip(addr.ip()) {
        IpAddr::V4(ip) => !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast(),
        IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast(),
    }
}

fn is_ipv6_unicast_link_local(ip: &Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xffc0) == 0xfe80
}

fn is_ipv4_protocol_assignment(ip: &Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 192 && octets[1] == 0 && octets[2] == 0
}

fn is_ipv4_benchmarking(ip: &Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 198 && matches!(octets[1], 18 | 19)
}

fn is_ipv4_reserved(ip: &Ipv4Addr) -> bool {
    ip.octets()[0] >= 240
}

// `Ipv4Addr::is_documentation` is still unstable, so match the three RFC 5737
// documentation ranges (TEST-NET-1/2/3) directly. These are reserved for docs
// and examples, never globally routable, so an advertised documentation address
// can only be an attempt to steer a dial at an internal or bogus target.
fn is_ipv4_documentation(ip: &Ipv4Addr) -> bool {
    let octets = ip.octets();
    matches!(
        (octets[0], octets[1], octets[2]),
        (192, 0, 2) | (198, 51, 100) | (203, 0, 113)
    )
}

// `Ipv6Addr::is_documentation` is still unstable, so match the RFC 3849
// 2001:db8::/32 documentation range directly (IPv6 counterpart of the RFC 5737
// TEST-NET ranges).
fn is_ipv6_documentation(ip: &Ipv6Addr) -> bool {
    let segments = ip.segments();
    segments[0] == 0x2001 && segments[1] == 0x0db8
}

// `Ipv4Addr::is_shared` is still unstable, so match the RFC 6598 100.64.0.0/10 range directly,
// mirroring `is_ipv6_unicast_link_local`.
fn is_ipv4_shared(ip: &Ipv4Addr) -> bool {
    let octets = ip.octets();
    octets[0] == 100 && (octets[1] & 0b1100_0000) == 0b0100_0000
}

// `Ipv6Addr::is_unique_local` is still unstable, so match the RFC 4193 fc00::/7 range directly.
fn is_ipv6_unique_local(ip: &Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xfe00) == 0xfc00
}

// Deprecated RFC 3879 site-local addresses remain internal targets even though they are outside
// the modern RFC 4193 unique-local range.
fn is_ipv6_site_local(ip: &Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xffc0) == 0xfec0
}

fn is_ipv6_nat64_translation(ip: &Ipv6Addr) -> bool {
    let segments = ip.segments();
    segments[0] == 0x0064 && segments[1] == 0xff9b && (segments[2..6] == [0; 4] || segments[2] == 1)
}

// Import accepts records inside the clock-skew window, but runtime liveness is strict.
pub(super) fn entry_is_expired(entry: &ZakuraDiscoveryEntry, now: u64) -> bool {
    entry.record.body.expires_at_unix_secs < now
}

fn entry_metadata_in_dial_backoff(
    last_dial_attempt: Option<u64>,
    failure_count: u32,
    now: u64,
    dial_backoff_base: Duration,
    dial_backoff_max: Duration,
) -> bool {
    let Some(last_dial_attempt) = last_dial_attempt else {
        return false;
    };
    let backoff = dial_backoff_secs(
        failure_count,
        dial_backoff_base.as_secs(),
        dial_backoff_max.as_secs(),
    );
    now < last_dial_attempt.saturating_add(backoff)
}

fn in_alpn_backoff(alpn_backoff_until: Option<u64>, now: u64) -> bool {
    alpn_backoff_until.is_some_and(|until| now < until)
}

fn entry_metadata_in_short_lived_exchange_backoff(
    last_short_lived_exchange: Option<u64>,
    now: u64,
    dial_backoff_base: Duration,
    dial_backoff_max: Duration,
) -> bool {
    let Some(last_short_lived_exchange) = last_short_lived_exchange else {
        return false;
    };
    let backoff = dial_backoff_secs(1, dial_backoff_base.as_secs(), dial_backoff_max.as_secs());
    now < last_short_lived_exchange.saturating_add(backoff)
}

fn dial_backoff_secs(failure_count: u32, base_secs: u64, max_secs: u64) -> u64 {
    if failure_count == 0 {
        return 0;
    }

    let shift = failure_count.saturating_sub(1).min(10);
    base_secs.saturating_mul(1u64 << shift).min(max_secs)
}

fn node_id_sort_key(node_id: &NodeId) -> [u8; NODE_ID_BYTES] {
    *node_id.as_bytes()
}

/// The order in which the book file keeps entries: the most recent
/// successful dial first, then the most recent sighting.
pub(super) fn persist_order(last_success: Option<u64>, last_seen: u64) -> impl Ord {
    (Reverse(last_success), Reverse(last_seen))
}

/// The form of `entry` that the book file stores.
fn persisted(entry: &ZakuraDiscoveryEntry) -> ZakuraDiscoveryPersistedEntry {
    ZakuraDiscoveryPersistedEntry {
        record: entry.record().clone(),
        source: entry.source,
        is_static: entry.is_static,
        last_seen: entry.last_seen,
        last_dial_attempt: entry.last_dial_attempt,
        last_success: entry.last_success,
        confirmed_addrs: entry.confirmed_addrs.clone(),
        dialed_addrs: entry.dialed_addrs.clone(),
        failure_count: entry.failure_count,
    }
}

/// Check the record's network, chain, and protocol range against ours.
fn validate_record_context(
    body: &ZakuraNodeRecordBody,
    context: &DiscoveryRecordValidationContext,
) -> Result<(), DiscoveryRecordError> {
    if body.network_id != context.expected_network_id {
        return Err(DiscoveryRecordError::WrongNetwork);
    }
    if body.chain_id != context.expected_chain_id {
        return Err(DiscoveryRecordError::WrongChain);
    }
    if body.zakura_protocol_min > body.zakura_protocol_max
        || context.supported_protocol_min > context.supported_protocol_max
        || body.zakura_protocol_max < context.supported_protocol_min
        || context.supported_protocol_max < body.zakura_protocol_min
    {
        return Err(DiscoveryRecordError::IncompatibleProtocol);
    }
    Ok(())
}

/// Check the record's expiry against the local clock and TTL limit.
pub(super) fn validate_record_expiry(
    body: &ZakuraNodeRecordBody,
    context: &DiscoveryRecordValidationContext,
) -> Result<(), DiscoveryRecordError> {
    let skew = context.clock_skew_tolerance.as_secs();
    if body.expires_at_unix_secs.saturating_add(skew) < context.current_unix_secs {
        return Err(DiscoveryRecordError::Expired);
    }

    let max_future = context
        .current_unix_secs
        .saturating_add(context.max_record_ttl.as_secs())
        .saturating_add(skew);
    if body.expires_at_unix_secs > max_future {
        return Err(DiscoveryRecordError::FarFutureExpiry);
    }

    Ok(())
}

pub(super) fn validate_record_body_bounds(
    body: &ZakuraNodeRecordBody,
) -> Result<(), DiscoveryWireError> {
    if body.direct_addrs.len() > MAX_DIRECT_ADDRS_PER_RECORD {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: body.direct_addrs.len(),
            max: MAX_DIRECT_ADDRS_PER_RECORD,
        });
    }
    if body.services.len() > MAX_SERVICES_PER_RECORD {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: body.services.len(),
            max: MAX_SERVICES_PER_RECORD,
        });
    }
    if body.zakura_protocol_min > body.zakura_protocol_max {
        return Err(DiscoveryWireError::InvalidProtocolRange);
    }
    Ok(())
}

/// The service id a known summary tag is bound to, or `None` for an unknown tag.
pub(super) fn summary_tag_service(summary_tag: u16) -> Option<&'static str> {
    match summary_tag {
        SUMMARY_TAG_HEADER_SYNC => Some(SERVICE_ID_HEADER_SYNC),
        SUMMARY_TAG_HEADER_SYNC_RETIRED => Some(SERVICE_ID_HEADER_SYNC_RETIRED),
        SUMMARY_TAG_DISCOVERY_V1 => Some(SERVICE_ID_DISCOVERY),
        SUMMARY_TAG_BLOCK_SYNC_V1 => Some(SERVICE_ID_BLOCK_SYNC),
        _ => None,
    }
}

pub(super) fn validate_known_summary_payload(
    summary_tag: u16,
    summary_bytes: &[u8],
) -> Result<(), DiscoveryWireError> {
    match summary_tag {
        SUMMARY_TAG_HEADER_SYNC | SUMMARY_TAG_HEADER_SYNC_RETIRED => {
            decode_header_sync_summary(summary_bytes)?;
        }
        SUMMARY_TAG_DISCOVERY_V1 => {
            decode_discovery_summary(summary_bytes)?;
        }
        SUMMARY_TAG_BLOCK_SYNC_V1 => {
            decode_block_sync_summary(summary_bytes)?;
        }
        _ => {}
    }
    Ok(())
}

fn validate_service_id(bytes: &[u8]) -> Result<(), DiscoveryWireError> {
    if bytes.is_empty() {
        return Err(DiscoveryWireError::Empty("service id"));
    }
    if bytes.len() > MAX_ZAKURA_SERVICE_ID_BYTES {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: bytes.len(),
            max: MAX_ZAKURA_SERVICE_ID_BYTES,
        });
    }
    if !bytes.is_ascii() {
        return Err(DiscoveryWireError::NonAsciiServiceId);
    }
    Ok(())
}

pub(super) fn network_id_from_code(value: u32) -> Result<ZakuraNetworkId, DiscoveryWireError> {
    match value {
        1 => Ok(ZakuraNetworkId::Mainnet),
        2 => Ok(ZakuraNetworkId::Testnet),
        3 => Ok(ZakuraNetworkId::Regtest),
        4 => Ok(ZakuraNetworkId::Configured),
        _ => Err(DiscoveryWireError::InvalidNetworkId(value)),
    }
}

fn encode_header_sync_summary(
    summary: &HeaderSyncServiceSummary,
    writer: &mut impl Write,
) -> Result<(), DiscoveryWireError> {
    write_height(writer, summary.best_height)?;
    writer.write_all(&summary.best_hash.0)?;
    write_optional_height(writer, summary.finalized_height)?;
    write_bool(writer, summary.serving_headers)?;
    writer.write_u16::<LittleEndian>(summary.inbound_slots_free)?;
    writer.write_u16::<LittleEndian>(summary.inbound_slots_max)?;
    writer.write_u16::<LittleEndian>(summary.outbound_slots_free)?;
    writer.write_u16::<LittleEndian>(summary.outbound_slots_max)?;
    Ok(())
}

fn decode_header_sync_summary(
    bytes: &[u8],
) -> Result<HeaderSyncServiceSummary, DiscoveryWireError> {
    if bytes.len() > MAX_SERVICE_SUMMARY_BYTES {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: bytes.len(),
            max: MAX_SERVICE_SUMMARY_BYTES,
        });
    }
    let mut reader = Cursor::new(bytes);
    let best_height = read_height(&mut reader)?;
    let mut best_hash = [0u8; 32];
    reader.read_exact(&mut best_hash)?;
    let finalized_height = read_optional_height(&mut reader)?;
    let serving_headers = read_bool(&mut reader, "header sync serving_headers")?;
    let inbound_slots_free = reader.read_u16::<LittleEndian>()?;
    let inbound_slots_max = reader.read_u16::<LittleEndian>()?;
    let outbound_slots_free = reader.read_u16::<LittleEndian>()?;
    let outbound_slots_max = reader.read_u16::<LittleEndian>()?;
    reject_trailing(bytes, &reader)?;
    Ok(HeaderSyncServiceSummary {
        best_height,
        best_hash: block::Hash(best_hash),
        finalized_height,
        serving_headers,
        inbound_slots_free,
        inbound_slots_max,
        outbound_slots_free,
        outbound_slots_max,
    })
}

fn encode_discovery_summary(
    summary: &DiscoveryServiceSummary,
    writer: &mut impl Write,
) -> Result<(), DiscoveryWireError> {
    writer.write_u16::<LittleEndian>(summary.peer_exchange_slots_free)?;
    writer.write_u16::<LittleEndian>(summary.max_records_per_response)?;
    write_bool(writer, summary.expected_disconnect_after_exchange)?;
    Ok(())
}

fn decode_discovery_summary(bytes: &[u8]) -> Result<DiscoveryServiceSummary, DiscoveryWireError> {
    if bytes.len() > MAX_SERVICE_SUMMARY_BYTES {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: bytes.len(),
            max: MAX_SERVICE_SUMMARY_BYTES,
        });
    }
    let mut reader = Cursor::new(bytes);
    let peer_exchange_slots_free = reader.read_u16::<LittleEndian>()?;
    let max_records_per_response = reader.read_u16::<LittleEndian>()?;
    let expected_disconnect_after_exchange =
        read_bool(&mut reader, "discovery expected_disconnect_after_exchange")?;
    reject_trailing(bytes, &reader)?;
    Ok(DiscoveryServiceSummary {
        peer_exchange_slots_free,
        max_records_per_response,
        expected_disconnect_after_exchange,
    })
}

fn encode_block_sync_summary(
    summary: &BlockSyncServiceSummary,
    writer: &mut impl Write,
) -> Result<(), DiscoveryWireError> {
    validate_block_sync_summary(summary)?;
    write_height(writer, summary.servable_low)?;
    write_height(writer, summary.servable_high)?;
    writer.write_all(&summary.tip_hash.0)?;
    writer.write_u16::<LittleEndian>(summary.free_slots)?;
    writer.write_u32::<LittleEndian>(summary.max_blocks_per_response)?;
    writer.write_u32::<LittleEndian>(summary.max_response_bytes)?;
    Ok(())
}

fn decode_block_sync_summary(bytes: &[u8]) -> Result<BlockSyncServiceSummary, DiscoveryWireError> {
    if bytes.len() > MAX_SERVICE_SUMMARY_BYTES {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: bytes.len(),
            max: MAX_SERVICE_SUMMARY_BYTES,
        });
    }
    let mut reader = Cursor::new(bytes);
    let servable_low = read_height(&mut reader)?;
    let servable_high = read_height(&mut reader)?;
    let mut tip_hash = [0u8; 32];
    reader.read_exact(&mut tip_hash)?;
    let free_slots = reader.read_u16::<LittleEndian>()?;
    let max_blocks_per_response = reader.read_u32::<LittleEndian>()?;
    let max_response_bytes = reader.read_u32::<LittleEndian>()?;
    reject_trailing(bytes, &reader)?;
    let summary = BlockSyncServiceSummary {
        servable_low,
        servable_high,
        tip_hash: block::Hash(tip_hash),
        free_slots,
        max_blocks_per_response,
        max_response_bytes,
    };
    validate_block_sync_summary(&summary)?;
    Ok(summary)
}

fn validate_block_sync_summary(
    summary: &BlockSyncServiceSummary,
) -> Result<(), DiscoveryWireError> {
    if summary.servable_low > summary.servable_high {
        return Err(DiscoveryWireError::InvalidProtocolRange);
    }
    if summary.max_blocks_per_response == 0
        || summary.max_blocks_per_response > MAX_BS_BLOCKS_PER_REQUEST
    {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: usize::try_from(summary.max_blocks_per_response).unwrap_or(usize::MAX),
            max: usize::try_from(MAX_BS_BLOCKS_PER_REQUEST).unwrap_or(usize::MAX),
        });
    }
    if summary.max_response_bytes == 0 || summary.max_response_bytes > MAX_BS_RESPONSE_BYTES {
        return Err(DiscoveryWireError::OversizedPayload {
            actual: usize::try_from(summary.max_response_bytes).unwrap_or(usize::MAX),
            max: usize::try_from(MAX_BS_RESPONSE_BYTES).unwrap_or(usize::MAX),
        });
    }
    Ok(())
}

fn write_height(writer: &mut impl Write, height: block::Height) -> Result<(), DiscoveryWireError> {
    writer.write_u32::<LittleEndian>(height.0)?;
    Ok(())
}

fn read_height(reader: &mut impl Read) -> Result<block::Height, DiscoveryWireError> {
    let height = reader.read_u32::<LittleEndian>()?;
    block::Height::try_from(height).map_err(|_| DiscoveryWireError::InvalidHeight(height))
}

fn write_optional_height(
    writer: &mut impl Write,
    height: Option<block::Height>,
) -> Result<(), DiscoveryWireError> {
    match height {
        Some(height) => {
            writer.write_u8(1)?;
            write_height(writer, height)?;
        }
        None => writer.write_u8(0)?,
    }
    Ok(())
}

fn read_optional_height(
    reader: &mut impl Read,
) -> Result<Option<block::Height>, DiscoveryWireError> {
    match reader.read_u8()? {
        0 => Ok(None),
        1 => read_height(reader).map(Some),
        value => Err(DiscoveryWireError::InvalidBoolean {
            field: "optional height present",
            value,
        }),
    }
}

fn write_bool(writer: &mut impl Write, value: bool) -> Result<(), DiscoveryWireError> {
    writer.write_u8(u8::from(value))?;
    Ok(())
}

fn read_bool(reader: &mut impl Read, field: &'static str) -> Result<bool, DiscoveryWireError> {
    match reader.read_u8()? {
        0 => Ok(false),
        1 => Ok(true),
        value => Err(DiscoveryWireError::InvalidBoolean { field, value }),
    }
}

fn saturating_u16(value: usize) -> u16 {
    u16::try_from(value).unwrap_or(u16::MAX)
}

fn reject_trailing(bytes: &[u8], reader: &Cursor<&[u8]>) -> Result<(), DiscoveryWireError> {
    let consumed = usize::try_from(reader.position())
        .map_err(|_| DiscoveryWireError::NumericOverflow("cursor position"))?;
    if consumed != bytes.len() {
        return Err(DiscoveryWireError::TrailingBytes);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{net::IpAddr, time::Duration};

    use rand_10::{rngs::StdRng, SeedableRng};
    use zakura_quic::{
        CredentialKey, NodeCredential, NodeSecretKey, ED25519_KEY_TAG, ML_DSA_65_KEY_TAG,
    };

    use super::*;
    use crate::zakura::{
        wire_codec::{decode_frame, encode_frame, WireError},
        Frame,
    };

    const NOW: u64 = 1_700_000_000;
    const CHAIN_ID: [u8; 32] = [7; 32];

    #[test]
    fn disclosure_key_uses_stable_keyed_hash_vectors() {
        let requester = NodeId::from_bytes(&[
            0x3b, 0x6a, 0x27, 0xbc, 0xce, 0xb6, 0xa4, 0x2d, 0x62, 0xa3, 0xa8, 0xd0, 0x2a, 0x6f,
            0x0d, 0x73, 0x65, 0x32, 0x15, 0x77, 0x1d, 0xe2, 0x43, 0xa6, 0x3a, 0xc0, 0x48, 0xa1,
            0x8b, 0x59, 0xda, 0x29,
        ]);
        // Python hashlib.blake2b independently generated these eight-byte vectors.
        for (key, epoch, expected) in [
            (7, 123, 6_598_621_294_292_466_246),
            (8, 123, 8_505_510_220_519_877_603),
            (7, 124, 9_050_357_187_271_330_853),
        ] {
            assert_eq!(
                DisclosureKey::new([key; 32]).hash(requester, epoch),
                expected
            );
        }
        assert_eq!(
            format!("{:?}", DisclosureKey::new([7; 32])),
            "DisclosureKey { .. }"
        );
    }

    /// A key tag this release does not know.
    const UNREADABLE_KEY_TAG: u16 = 0x7f00;

    fn secret_key() -> NodeSecretKey {
        NodeSecretKey::generate()
    }

    fn service(index: usize) -> ZakuraServiceId {
        ZakuraServiceId::new(format!("zakura.test.{index}.v1")).expect("test service id is valid")
    }

    fn context() -> DiscoveryRecordValidationContext {
        DiscoveryRecordValidationContext {
            expected_network_id: ZakuraNetworkId::Regtest,
            expected_chain_id: CHAIN_ID,
            current_unix_secs: NOW,
            supported_protocol_min: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            supported_protocol_max: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            max_record_ttl: Duration::from_secs(24 * 60 * 60),
            clock_skew_tolerance: Duration::from_secs(300),
        }
    }

    fn body(secret_key: &NodeSecretKey) -> ZakuraNodeRecordBody {
        ZakuraNodeRecordBody {
            keys: secret_key.key_list().clone(),
            direct_addrs: vec![
                SocketAddr::new(IpAddr::V4(Ipv4Addr::new(45, 33, 30, 10)), 8233),
                SocketAddr::new(
                    IpAddr::V6(Ipv6Addr::new(0x2606, 0x4700, 0x4700, 0, 0, 0, 0, 0x10)),
                    18233,
                ),
            ],
            services: vec![
                ZakuraServiceId::discovery(),
                ZakuraServiceId::legacy_gossip(),
                ZakuraServiceId::legacy_requests(),
            ],
            zakura_protocol_min: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            zakura_protocol_max: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            network_id: ZakuraNetworkId::Regtest,
            chain_id: CHAIN_ID,
            sequence: 42,
            expires_at_unix_secs: NOW + 60,
            extensions: Vec::new(),
        }
    }

    fn signed_record() -> ZakuraNodeRecord {
        let secret_key = secret_key();
        ZakuraNodeRecord::sign(body(&secret_key), &secret_key).expect("test record signs")
    }

    fn sign_record_with_prefix(
        body: ZakuraNodeRecordBody,
        secret_key: &NodeSecretKey,
        domain: &[u8],
        record_format_version: u16,
    ) -> ZakuraNodeRecord {
        let mut bytes = Vec::new();
        bytes.write_all(domain).expect("test domain writes");
        bytes
            .write_u16::<LittleEndian>(record_format_version)
            .expect("test record format version writes");
        write_record_body(&body, &mut bytes);

        let signature = secret_key.sign(&bytes);
        ZakuraNodeRecord { body, signature }
    }

    fn signed_record_with(
        sequence: u64,
        service: ZakuraServiceId,
        addr: SocketAddr,
    ) -> ZakuraNodeRecord {
        signed_record_with_addrs(sequence, service, vec![addr])
    }

    /// Signs a record that outlives the default 60-second test TTL.
    ///
    /// Tests that step `now` across disclosure epochs need records that stay unexpired for
    /// the whole walk; the declared expiry stays inside `DEFAULT_DISCOVERY_MAX_RECORD_TTL`.
    fn long_lived_record_with(
        sequence: u64,
        service: ZakuraServiceId,
        addr: SocketAddr,
    ) -> ZakuraNodeRecord {
        let secret_key = secret_key();
        let mut body = body(&secret_key);
        body.sequence = sequence;
        body.direct_addrs = vec![addr];
        body.services = vec![service];
        body.expires_at_unix_secs = NOW + DEFAULT_DISCOVERY_MAX_RECORD_TTL.as_secs();
        ZakuraNodeRecord::sign(body, &secret_key).expect("test record signs")
    }

    fn signed_record_with_addrs(
        sequence: u64,
        service: ZakuraServiceId,
        addrs: Vec<SocketAddr>,
    ) -> ZakuraNodeRecord {
        let secret_key = secret_key();
        let mut body = body(&secret_key);
        body.sequence = sequence;
        body.direct_addrs = addrs;
        body.services = vec![service];
        ZakuraNodeRecord::sign(body, &secret_key).expect("test record signs")
    }

    fn record_with_secret(
        secret_key: &NodeSecretKey,
        sequence: u64,
        service: ZakuraServiceId,
    ) -> ZakuraNodeRecord {
        let mut body = body(secret_key);
        body.sequence = sequence;
        body.services = vec![service];
        ZakuraNodeRecord::sign(body, secret_key).expect("test record signs")
    }

    fn test_addr(index: u8) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(45, 33, 30, index)), 8233)
    }

    fn candidate_for(record: &ZakuraNodeRecord, is_static: bool) -> ZakuraDiscoveryDialCandidate {
        ZakuraDiscoveryDialCandidate {
            node_id: record.body.node_id(),
            direct_addrs: record.body.direct_addrs.clone(),
            is_static,
        }
    }

    /// Imports `record` as its author's own `Hello` over a connection from the
    /// IP of the record's first address, which the import confirms.
    fn import_confirmed_record(
        book: &mut ZakuraDiscoveryBook,
        record: ZakuraNodeRecord,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        import_hello(book, record, NOW)
    }

    /// Imports `record` at `now` as its author's own `Hello` over a connection
    /// from the IP of the record's first address.
    fn import_hello(
        book: &mut ZakuraDiscoveryBook,
        record: ZakuraNodeRecord,
        now: u64,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let authenticated_ip = record.body.direct_addrs.first().map(SocketAddr::ip);
        import_hello_from(book, record, authenticated_ip, now)
    }

    /// Imports `record` at `now` as its author's own `Hello` over a connection
    /// from `authenticated_ip`.
    fn import_hello_from(
        book: &mut ZakuraDiscoveryBook,
        record: ZakuraNodeRecord,
        authenticated_ip: Option<IpAddr>,
        now: u64,
    ) -> Result<ImportOutcome, DiscoveryBookError> {
        let source = record.body.node_id();
        let context = DiscoveryRecordValidationContext {
            current_unix_secs: now,
            ..context()
        };
        let verified = VerifiedRecord::verify(record, &context)?;
        book.import_verified_record(
            verified,
            Some(source),
            authenticated_ip,
            now,
            &context,
            &mut Vec::new(),
        )
    }

    /// The authenticated requester used by peer-sample tests.
    ///
    /// Window placement uses a per-book random disclosure key, so tests assert
    /// the set properties — stability within an epoch, rotation across epochs, and the
    /// disclosure bound — rather than any specific node id ordering.
    fn test_requester() -> NodeId {
        secret_key().public()
    }

    /// A `now` inside the disclosure epoch after the one containing `now`.
    fn next_epoch(now: u64) -> u64 {
        now + DISCOVERY_DISCLOSURE_EPOCH.as_secs()
    }

    fn small_book(max_records: usize) -> ZakuraDiscoveryBook {
        ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_records,
            ..ZakuraDiscoveryBookLimits::default()
        })
    }

    fn runtime_record_with(
        sequence: u64,
        service: ZakuraServiceId,
        addr: SocketAddr,
    ) -> ZakuraNodeRecord {
        let secret_key = secret_key();
        runtime_record_with_secret(&secret_key, sequence, service, addr)
    }

    fn runtime_record_with_secret(
        secret_key: &NodeSecretKey,
        sequence: u64,
        service: ZakuraServiceId,
        addr: SocketAddr,
    ) -> ZakuraNodeRecord {
        runtime_record_with_secret_and_addrs(secret_key, sequence, service, vec![addr])
    }

    fn runtime_record_with_secret_and_addrs(
        secret_key: &NodeSecretKey,
        sequence: u64,
        service: ZakuraServiceId,
        addrs: Vec<SocketAddr>,
    ) -> ZakuraNodeRecord {
        let mut body = body(secret_key);
        body.sequence = sequence;
        body.direct_addrs = addrs;
        body.services = vec![service];
        body.expires_at_unix_secs = current_unix_secs() + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
        ZakuraNodeRecord::sign(body, secret_key).expect("runtime test record signs")
    }

    fn local_config_with(
        secret_key: NodeSecretKey,
        direct_addrs: Vec<SocketAddr>,
        services: Vec<ZakuraServiceId>,
    ) -> ZakuraDiscoveryLocalConfig {
        ZakuraDiscoveryLocalConfig {
            secret_key,
            direct_addrs,
            services,
            zakura_protocol_min: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            zakura_protocol_max: crate::zakura::ZAKURA_PROTOCOL_VERSION_CURRENT,
            network_id: ZakuraNetworkId::Regtest,
            chain_id: CHAIN_ID,
            last_authored_sequence: None,
        }
    }

    fn discovery_handle_at(
        local_config: ZakuraDiscoveryLocalConfig,
        config: ZakuraDiscoveryConfig,
        connected: watch::Receiver<Vec<ZakuraPeerId>>,
        now: u64,
    ) -> ZakuraDiscoveryHandle {
        ZakuraDiscoveryHandle::new_at(local_config, config, connected, now, now)
            .expect("test discovery state constructs")
    }

    fn discovery_handle_at_with_sequence(
        local_config: ZakuraDiscoveryLocalConfig,
        config: ZakuraDiscoveryConfig,
        connected: watch::Receiver<Vec<ZakuraPeerId>>,
        now: u64,
        wall_clock_sequence: u64,
    ) -> ZakuraDiscoveryHandle {
        ZakuraDiscoveryHandle::new_at(local_config, config, connected, now, wall_clock_sequence)
            .expect("test discovery state constructs")
    }

    /// Imports `record` as its author's own `Hello` over a connection from the
    /// IP of the record's first address, which the import confirms.
    async fn import_hello_record(handle: &ZakuraDiscoveryHandle, record: ZakuraNodeRecord) {
        let author = record.body.node_id();
        let authenticated_ip = record.body.direct_addrs.first().map(SocketAddr::ip);
        handle
            .import_connected_peer_record(record, author, authenticated_ip)
            .await
            .expect("authentic test record imports into the book");
    }

    /// Imports one peer record through the relayed-batch path and asserts the book accepted it.
    async fn import_one_peer_record(
        handle: &ZakuraDiscoveryHandle,
        record: ZakuraNodeRecord,
        source: Option<NodeId>,
    ) {
        let outcome = handle
            .import_peer_records([record], source)
            .await
            .expect("authentic test record verifies");
        assert_eq!(outcome.rejected, 0, "test record imports into the book");
    }

    fn discovery_handle_with_connected(
        connected: watch::Receiver<Vec<ZakuraPeerId>>,
    ) -> ZakuraDiscoveryHandle {
        discovery_handle_at(
            local_config_with(
                secret_key(),
                vec![test_addr(200)],
                vec![ZakuraServiceId::discovery()],
            ),
            ZakuraDiscoveryConfig::default(),
            connected,
            NOW,
        )
    }

    fn peer_id_for(node_id: NodeId) -> ZakuraPeerId {
        ZakuraPeerId::new(node_id.as_bytes().to_vec()).expect("node id is a valid peer id")
    }

    fn header_summary() -> HeaderSyncServiceSummary {
        HeaderSyncServiceSummary {
            best_height: block::Height(42),
            best_hash: block::Hash([7; 32]),
            finalized_height: Some(block::Height(40)),
            serving_headers: true,
            inbound_slots_free: 3,
            inbound_slots_max: 10,
            outbound_slots_free: 4,
            outbound_slots_max: 11,
        }
    }

    fn retired_header_sync_envelope(summary: &HeaderSyncServiceSummary) -> ServiceSummaryEnvelope {
        let mut summary_bytes = Vec::new();
        encode_header_sync_summary(summary, &mut summary_bytes)
            .expect("test header summary encodes");
        ServiceSummaryEnvelope {
            service_id: ZakuraServiceId::header_sync_retired(),
            summary_tag: SUMMARY_TAG_HEADER_SYNC_RETIRED,
            summary_bytes,
        }
    }

    fn discovery_summary() -> DiscoveryServiceSummary {
        DiscoveryServiceSummary {
            peer_exchange_slots_free: 5,
            max_records_per_response: 12,
            expected_disconnect_after_exchange: true,
        }
    }

    fn block_sync_summary() -> BlockSyncServiceSummary {
        BlockSyncServiceSummary {
            servable_low: block::Height(10),
            servable_high: block::Height(42),
            tip_hash: block::Hash([9; 32]),
            free_slots: 3,
            max_blocks_per_response: 16,
            max_response_bytes: MAX_BS_RESPONSE_BYTES,
        }
    }

    fn block_sync_status() -> BlockSyncStatus {
        BlockSyncStatus {
            servable_low: block::Height(10),
            servable_high: block::Height(42),
            tip_hash: block::Hash([9; 32]),
            max_blocks_per_response: 16,
            max_inflight_requests: 4,
            max_response_bytes: MAX_BS_RESPONSE_BYTES,
        }
    }

    fn services_message(summaries: Vec<ServiceSummaryEnvelope>) -> DiscoveryMessage {
        DiscoveryMessage::Services(Services {
            node_id: secret_key().public(),
            expires_at_unix_secs: NOW + 30,
            summaries,
        })
    }

    fn first_party_services(
        node_id: NodeId,
        expires_at_unix_secs: u64,
        summaries: Vec<ServiceSummaryEnvelope>,
    ) -> Services {
        Services {
            node_id,
            expires_at_unix_secs,
            summaries,
        }
    }

    /// Tests write a discovery message as its frame type byte followed by its
    /// payload, so hand-built fixtures name their type inline.
    trait TestFraming: Sized {
        fn encode(&self) -> Result<Vec<u8>, WireError>;
        fn decode(bytes: &[u8]) -> Result<Self, WireError>;
    }

    impl TestFraming for DiscoveryMessage {
        fn encode(&self) -> Result<Vec<u8>, WireError> {
            let frame = encode_frame(self)?;
            let message_type = u8::try_from(frame.message_type)
                .map_err(|_| WireError::UnknownMessageType(frame.message_type))?;
            let mut bytes = vec![message_type];
            bytes.extend_from_slice(&frame.payload);
            Ok(bytes)
        }

        fn decode(bytes: &[u8]) -> Result<Self, WireError> {
            let (&message_type, payload) =
                bytes.split_first().ok_or(WireError::Truncated("type"))?;
            decode_frame(&Frame {
                message_type: u16::from(message_type),
                flags: 0,
                payload: payload.to_vec(),
            })
        }
    }

    #[test]
    fn service_id_accepts_valid_ids_and_rejects_invalid_ids() {
        assert_eq!(
            ZakuraServiceId::new("zakura.custom.v1").unwrap().as_str(),
            "zakura.custom.v1"
        );
        assert!(matches!(
            ZakuraServiceId::new(""),
            Err(DiscoveryWireError::Empty("service id"))
        ));
        assert!(matches!(
            ZakuraServiceId::new("zakura.\u{2603}.v1"),
            Err(DiscoveryWireError::NonAsciiServiceId)
        ));
        assert!(matches!(
            ZakuraServiceId::new("a".repeat(MAX_ZAKURA_SERVICE_ID_BYTES + 1)),
            Err(DiscoveryWireError::OversizedPayload { .. })
        ));
    }

    #[test]
    fn block_sync_summary_uses_live_peer_slots() {
        let limits = ServicePeerLimits {
            max_inbound_peers: Some(2),
            ..ServicePeerLimits::default()
        };
        let status = block_sync_status();

        let open = BlockSyncServiceSummary::from_status_and_snapshot(
            status,
            ServicePeerSnapshot::new(1, 0, limits),
        );
        assert_eq!(open.free_slots, 1);

        let full = BlockSyncServiceSummary::from_status_and_snapshot(
            status,
            ServicePeerSnapshot::new(2, 0, limits),
        );
        assert_eq!(full.free_slots, 0);
    }

    #[test]
    fn node_record_encode_decode_roundtrip() {
        let record = signed_record();
        let signed_bytes = record.body.encode_for_signature().expect("record signs");
        let mut signed_bytes_reader =
            Cursor::new(&signed_bytes[ZAKURA_NODE_RECORD_SIG_DOMAIN.len()..]);
        assert!(signed_bytes.starts_with(ZAKURA_NODE_RECORD_SIG_DOMAIN));
        assert_eq!(
            signed_bytes_reader.read_u16::<LittleEndian>().unwrap(),
            ZAKURA_NODE_RECORD_FORMAT_VERSION
        );

        let mut body_bytes = Vec::new();
        write_record_body(&record.body, &mut body_bytes);
        assert_eq!(
            &signed_bytes[ZAKURA_NODE_RECORD_SIG_DOMAIN.len() + 2..],
            body_bytes.as_slice()
        );

        let bytes = DiscoveryMessage::Hello {
            record: record.clone(),
        }
        .encode()
        .expect("hello encodes");
        let encoded_body_len =
            usize::try_from(Cursor::new(&bytes[1..]).read_u32::<LittleEndian>().unwrap())
                .expect("encoded record body length fits in usize");
        assert_eq!(encoded_body_len, body_bytes.len());
        assert_eq!(bytes.len() - 1, record_len(&record));

        let DiscoveryMessage::Hello { record: decoded } =
            DiscoveryMessage::decode(&bytes).expect("hello decodes")
        else {
            panic!("expected a hello message");
        };

        assert_eq!(decoded, record);
        assert_eq!(decoded.body.encode_for_signature().unwrap(), signed_bytes);
        decoded.verify(&context()).expect("record verifies");
    }

    #[test]
    fn discovery_message_roundtrips_every_variant() {
        let record = signed_record();
        let other = signed_record();
        let services = vec![ZakuraServiceId::discovery(), service(1)];
        let mut excluded = [
            *record.body.node_id().as_bytes(),
            *other.body.node_id().as_bytes(),
        ];
        excluded.sort_unstable();
        let header_envelope =
            ServiceSummaryEnvelope::header_sync(&header_summary()).expect("summary encodes");
        let discovery_envelope =
            ServiceSummaryEnvelope::discovery(&discovery_summary()).expect("summary encodes");
        let block_envelope =
            ServiceSummaryEnvelope::block_sync(&block_sync_summary()).expect("summary encodes");
        let messages = vec![
            DiscoveryMessage::Hello {
                record: record.clone(),
            },
            DiscoveryMessage::GetPeers(GetPeers {
                limit: 2,
                wanted_services: services.clone(),
                exclude_node_ids: excluded.to_vec(),
            }),
            DiscoveryMessage::Peers {
                records: vec![record.clone(), other.clone()],
            },
            DiscoveryMessage::GetServices(GetServices {
                wanted_services: services,
            }),
            services_message(vec![header_envelope, discovery_envelope, block_envelope]),
        ];

        for message in messages {
            let encoded = message.encode().expect("message encodes");
            assert_eq!(DiscoveryMessage::decode(&encoded).unwrap(), message);
        }
    }

    #[test]
    fn service_summary_envelopes_roundtrip_and_unknown_tags_are_skipped() {
        let header = header_summary();
        let discovery = discovery_summary();
        let block = block_sync_summary();
        let header_envelope =
            ServiceSummaryEnvelope::header_sync(&header).expect("header summary encodes");
        let discovery_envelope =
            ServiceSummaryEnvelope::discovery(&discovery).expect("discovery summary encodes");
        let block_envelope =
            ServiceSummaryEnvelope::block_sync(&block).expect("block summary encodes");
        let unknown_envelope = ServiceSummaryEnvelope {
            service_id: service(99),
            summary_tag: 999,
            summary_bytes: vec![1, 2, 3, 4],
        };

        assert_eq!(header_envelope.decode_header_sync().unwrap(), Some(header));
        assert_eq!(
            discovery_envelope.decode_discovery().unwrap(),
            Some(discovery)
        );
        assert_eq!(block_envelope.decode_block_sync().unwrap(), Some(block));

        let message = services_message(vec![
            unknown_envelope.clone(),
            header_envelope.clone(),
            discovery_envelope.clone(),
            block_envelope.clone(),
        ]);
        let decoded = DiscoveryMessage::decode(&message.encode().expect("message encodes"))
            .expect("message decodes");

        let DiscoveryMessage::Services(services) = decoded else {
            panic!("expected service response");
        };
        assert_eq!(services.summaries[0], unknown_envelope);
        assert_eq!(
            services.summaries[1].decode_header_sync().unwrap(),
            Some(header)
        );
        assert_eq!(
            services.summaries[2].decode_discovery().unwrap(),
            Some(discovery)
        );
        assert_eq!(
            services.summaries[3].decode_block_sync().unwrap(),
            Some(block)
        );
    }

    #[test]
    fn service_summary_decode_rejects_lying_truncated_and_oversized_lengths() {
        let node_id = secret_key().public();
        let mut lying = vec![MSG_DISCOVERY_SERVICES];
        lying.write_all(node_id.as_bytes()).unwrap();
        lying.write_u64::<LittleEndian>(NOW + 30).unwrap();
        lying.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&service(1), &mut lying);
        lying.write_u16::<LittleEndian>(999).unwrap();
        lying.write_u16::<LittleEndian>(4).unwrap();
        lying.write_u8(1).unwrap();

        assert!(matches!(
            DiscoveryMessage::decode(&lying),
            Err(WireError::Truncated("service summary"))
        ));

        let mut truncated_known = vec![MSG_DISCOVERY_SERVICES];
        truncated_known.write_all(node_id.as_bytes()).unwrap();
        truncated_known.write_u64::<LittleEndian>(NOW + 30).unwrap();
        truncated_known.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&ZakuraServiceId::header_sync(), &mut truncated_known);
        truncated_known
            .write_u16::<LittleEndian>(SUMMARY_TAG_HEADER_SYNC)
            .unwrap();
        truncated_known.write_u16::<LittleEndian>(1).unwrap();
        truncated_known.write_u8(0).unwrap();

        assert!(DiscoveryMessage::decode(&truncated_known).is_err());

        let mut truncated_block = vec![MSG_DISCOVERY_SERVICES];
        truncated_block.write_all(node_id.as_bytes()).unwrap();
        truncated_block.write_u64::<LittleEndian>(NOW + 30).unwrap();
        truncated_block.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&ZakuraServiceId::block_sync(), &mut truncated_block);
        truncated_block
            .write_u16::<LittleEndian>(SUMMARY_TAG_BLOCK_SYNC_V1)
            .unwrap();
        truncated_block.write_u16::<LittleEndian>(8).unwrap();
        write_height(&mut truncated_block, block::Height(10)).unwrap();
        write_height(&mut truncated_block, block::Height(42)).unwrap();

        assert!(DiscoveryMessage::decode(&truncated_block).is_err());

        let mut oversized = vec![MSG_DISCOVERY_SERVICES];
        oversized.write_all(node_id.as_bytes()).unwrap();
        oversized.write_u64::<LittleEndian>(NOW + 30).unwrap();
        oversized.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&ZakuraServiceId::block_sync(), &mut oversized);
        oversized
            .write_u16::<LittleEndian>(SUMMARY_TAG_BLOCK_SYNC_V1)
            .unwrap();
        oversized
            .write_u16::<LittleEndian>(
                u16::try_from(MAX_SERVICE_SUMMARY_BYTES + 1).expect("test length fits"),
            )
            .unwrap();

        assert!(matches!(
            DiscoveryMessage::decode(&oversized),
            Err(WireError::OutOfRange("service summary length"))
        ));
    }

    #[test]
    fn known_service_summary_payload_trailing_bytes_are_rejected() {
        let mut envelope =
            ServiceSummaryEnvelope::header_sync(&header_summary()).expect("summary encodes");
        envelope.summary_bytes.push(0);

        assert!(matches!(
            services_message(vec![envelope.clone()]).encode(),
            Err(WireError::OutOfRange("service summary"))
        ));

        let node_id = secret_key().public();
        let mut encoded = vec![MSG_DISCOVERY_SERVICES];
        encoded.write_all(node_id.as_bytes()).unwrap();
        encoded.write_u64::<LittleEndian>(NOW + 30).unwrap();
        encoded.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&envelope.service_id, &mut encoded);
        encoded
            .write_u16::<LittleEndian>(envelope.summary_tag)
            .unwrap();
        encoded
            .write_u16::<LittleEndian>(
                u16::try_from(envelope.summary_bytes.len()).expect("test length fits"),
            )
            .unwrap();
        encoded.write_all(&envelope.summary_bytes).unwrap();

        assert!(matches!(
            DiscoveryMessage::decode(&encoded),
            Err(WireError::OutOfRange("service summary"))
        ));

        let mut block_envelope =
            ServiceSummaryEnvelope::block_sync(&block_sync_summary()).expect("summary encodes");
        block_envelope.summary_bytes.push(0);

        assert!(matches!(
            services_message(vec![block_envelope]).encode(),
            Err(WireError::OutOfRange("service summary"))
        ));
    }

    #[test]
    fn signing_refuses_another_identity_with_the_same_ed25519_key() {
        let signer = secret_key();
        let mut record = body(&signer);
        record.keys = NodeKeyList::from_entries([
            (ED25519_KEY_TAG, *signer.public_key().as_bytes()),
            (UNREADABLE_KEY_TAG, [0x55; 32]),
        ])
        .expect("the two entries have distinct increasing tags");
        assert!(matches!(
            ZakuraNodeRecord::sign(record, &signer),
            Err(DiscoveryWireError::SigningKeyMismatch)
        ));
    }

    #[test]
    fn signature_verifies_for_author_and_fails_after_mutation() {
        let record = signed_record();
        record.verify(&context()).expect("record verifies");
        assert!(record
            .body
            .encode_for_signature()
            .expect("record pre-image encodes")
            .starts_with(ZAKURA_NODE_RECORD_SIG_DOMAIN));

        let mutations: Vec<
            Box<dyn FnOnce(&mut ZakuraNodeRecord, &mut DiscoveryRecordValidationContext)>,
        > = vec![
            Box::new(|record, _context| {
                record
                    .body
                    .direct_addrs
                    .push("45.33.30.1:8233".parse().unwrap())
            }),
            Box::new(|record, _context| record.body.services.push(service(9))),
            Box::new(|record, _context| record.body.zakura_protocol_min = 0),
            Box::new(|record, _context| record.body.zakura_protocol_max += 1),
            Box::new(|record, context| {
                record.body.network_id = ZakuraNetworkId::Mainnet;
                context.expected_network_id = ZakuraNetworkId::Mainnet;
            }),
            Box::new(|record, context| {
                record.body.chain_id[0] ^= 1;
                context.expected_chain_id = record.body.chain_id;
            }),
            Box::new(|record, _context| record.body.sequence += 1),
            Box::new(|record, _context| record.body.expires_at_unix_secs += 1),
        ];

        for mutate in mutations {
            let mut mutated = record.clone();
            let mut context = context();
            mutate(&mut mutated, &mut context);
            assert!(matches!(
                mutated.verify(&context),
                Err(DiscoveryRecordError::InvalidSignature)
            ));
        }

        let other_secret = secret_key();
        let mut mutated = record;
        mutated.body.keys = other_secret.key_list().clone();
        assert!(matches!(
            mutated.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    /// F-61: a key with a torsion component signs a record that the
    /// cofactored equation accepts, but TLS can never authenticate that key.
    #[test]
    fn record_from_mixed_order_node_id_is_rejected() {
        use curve25519_dalek::{
            constants::ED25519_BASEPOINT_POINT, edwards::CompressedEdwardsY,
            traits::IsIdentity as _, Scalar,
        };
        use sha2::{Digest as _, Sha512};

        /// A point of order 8.
        const ORDER_8: [u8; 32] = [
            0xc7, 0x17, 0x6a, 0x70, 0x3d, 0x4d, 0xd8, 0x4f, 0xba, 0x3c, 0x0b, 0x76, 0x0d, 0x10,
            0x67, 0x0f, 0x2a, 0x20, 0x53, 0xfa, 0x2c, 0x39, 0xcc, 0xc6, 0x4e, 0xc7, 0xfd, 0x77,
            0x92, 0xac, 0x03, 0x7a,
        ];

        // Derive the honest secret scalar `a` as RFC 8032 does.
        let secret_key = NodeSecretKey::from_bytes(&[61; 32]);
        let expanded = Sha512::digest(secret_key.to_bytes());
        let mut a_bytes = [0u8; 32];
        a_bytes.copy_from_slice(&expanded[..32]);
        a_bytes[0] &= 248;
        a_bytes[31] &= 127;
        a_bytes[31] |= 64;
        let a = Scalar::from_bytes_mod_order(a_bytes);

        // The mixed-order key is A' = aB + T for a point T of order 8.
        let torsion = CompressedEdwardsY(ORDER_8)
            .decompress()
            .expect("the order-8 constant is a curve point");
        let mixed_point = a * ED25519_BASEPOINT_POINT + torsion;
        let mixed_bytes = mixed_point.compress().to_bytes();
        let mixed =
            zakura_quic::NodeKey::from_bytes(&mixed_bytes).expect("a mixed-order key parses");

        let honest =
            ZakuraNodeRecord::sign(body(&secret_key), &secret_key).expect("test record signs");
        let mut body = body(&secret_key);
        // The list also needs an ML-DSA-65 entry, or the record is
        // unverifiable before any signature is checked. The Ed25519 check
        // fails first, so the entry's value does not matter here.
        body.keys = NodeKeyList::from_entries([
            (ED25519_KEY_TAG, *mixed.as_bytes()),
            (ML_DSA_65_KEY_TAG, [0x33; 32]),
        ])
        .expect("two entries in increasing tag order form a list");
        let message = body
            .encode_for_signature()
            .expect("test record body encodes");

        // Sign with challenge H(R || A' || M). The cofactored equation
        // multiplies T away, so the signature verifies under A'.
        let r = Scalar::from_bytes_mod_order([3; 32]);
        let r_point = (r * ED25519_BASEPOINT_POINT).compress().to_bytes();
        let challenge: [u8; 64] = Sha512::new()
            .chain_update(r_point)
            .chain_update(mixed_bytes)
            .chain_update(&message)
            .finalize()
            .into();
        let k = Scalar::from_bytes_mod_order_wide(&challenge);
        let s = r + k * a;
        let mut signature = [0u8; 64];
        signature[..32].copy_from_slice(&r_point);
        signature[32..].copy_from_slice(s.as_bytes());

        // The cofactored equation [8](sB - R - kA') = 0 accepts it.
        assert!(
            (s * ED25519_BASEPOINT_POINT - r * ED25519_BASEPOINT_POINT - k * mixed_point)
                .mul_by_cofactor()
                .is_identity(),
            "the cofactored equation accepts the mixed-order signature"
        );

        let record = ZakuraNodeRecord { body, signature };
        assert!(matches!(
            record.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));

        // Control: the same secret key signs a record for its honest key,
        // and that record verifies.
        assert!(honest.verify(&context()).is_ok());
    }

    /// A record's author checks run before its expiry, so an expired or
    /// incompatible record with a bad signature fails as a bad signature.
    #[test]
    fn bad_signature_outranks_expiry_and_protocol() {
        let secret_key = secret_key();
        let mut expired = body(&secret_key);
        expired.expires_at_unix_secs = NOW - 3_600;
        let mut expired = ZakuraNodeRecord::sign(expired, &secret_key).expect("test record signs");
        assert!(matches!(
            expired.verify(&context()),
            Err(DiscoveryRecordError::Expired)
        ));
        expired.body.sequence += 1;
        assert!(matches!(
            expired.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));

        let mut incompatible = body(&secret_key);
        incompatible.zakura_protocol_min = u16::MAX;
        incompatible.zakura_protocol_max = u16::MAX;
        let mut incompatible =
            ZakuraNodeRecord::sign(incompatible, &secret_key).expect("test record signs");
        assert!(matches!(
            incompatible.verify(&context()),
            Err(DiscoveryRecordError::IncompatibleProtocol)
        ));
        incompatible.body.sequence += 1;
        assert!(matches!(
            incompatible.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    /// A node that reset its sequence recovers once its stored record expires.
    #[test]
    fn expired_record_no_longer_orders_its_node() {
        let secret_key = secret_key();
        let node_id = secret_key.public();
        let mut book = ZakuraDiscoveryBook::default();
        let mut stored = body(&secret_key);
        stored.sequence = 10;
        stored.expires_at_unix_secs = NOW + 60;
        let stored = ZakuraNodeRecord::sign(stored, &secret_key).expect("test record signs");
        book.import_record(stored, Some(node_id), NOW, &context())
            .expect("first record imports");

        let mut reset = body(&secret_key);
        reset.sequence = 1;
        reset.expires_at_unix_secs = NOW + 3_600;
        let reset = ZakuraNodeRecord::sign(reset, &secret_key).expect("test record signs");
        assert_eq!(
            book.import_record(reset.clone(), Some(node_id), NOW, &context())
                .expect("an older record is ignored, not rejected"),
            ImportOutcome::IgnoredOlder
        );

        let later = NOW + 120;
        let later_context = DiscoveryRecordValidationContext {
            current_unix_secs: later,
            ..context()
        };
        assert_eq!(
            book.import_record(reset.clone(), Some(node_id), later, &later_context)
                .expect("the reset record imports after the stored one expires"),
            ImportOutcome::Updated
        );
        assert_eq!(
            book.get(&node_id).map(ZakuraDiscoveryEntry::record),
            Some(&reset)
        );
    }

    #[test]
    fn signature_fails_with_wrong_domain_or_record_format_version() {
        let secret_key = secret_key();
        let body = body(&secret_key);

        let wrong_domain = sign_record_with_prefix(
            body.clone(),
            &secret_key,
            b"zakura-other-record-v1",
            ZAKURA_NODE_RECORD_FORMAT_VERSION,
        );
        assert!(matches!(
            wrong_domain.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));

        let wrong_version = sign_record_with_prefix(
            body,
            &secret_key,
            ZAKURA_NODE_RECORD_SIG_DOMAIN,
            ZAKURA_NODE_RECORD_FORMAT_VERSION + 1,
        );
        assert!(matches!(
            wrong_version.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    #[test]
    fn discovery_network_id_decode_matches_handshake_wire_codes() {
        for network_id in [
            ZakuraNetworkId::Mainnet,
            ZakuraNetworkId::Testnet,
            ZakuraNetworkId::Regtest,
            ZakuraNetworkId::Configured,
        ] {
            assert_eq!(
                network_id_from_code(network_id.code()).expect("network id code is valid"),
                network_id
            );
        }
    }

    #[test]
    fn record_validation_rejects_expired_wrong_network_wrong_chain_and_protocol() {
        let record = signed_record();

        let secret_key = secret_key();
        let mut expired = body(&secret_key);
        expired.expires_at_unix_secs = NOW - context().clock_skew_tolerance.as_secs() - 1;
        let expired = ZakuraNodeRecord::sign(expired, &secret_key).expect("test record signs");
        assert!(matches!(
            expired.verify(&context()),
            Err(DiscoveryRecordError::Expired)
        ));

        let mut wrong_network_context = context();
        wrong_network_context.expected_network_id = ZakuraNetworkId::Mainnet;
        assert!(matches!(
            record.verify(&wrong_network_context),
            Err(DiscoveryRecordError::WrongNetwork)
        ));

        let mut wrong_chain_context = context();
        wrong_chain_context.expected_chain_id[0] ^= 1;
        assert!(matches!(
            record.verify(&wrong_chain_context),
            Err(DiscoveryRecordError::WrongChain)
        ));

        let mut incompatible_context = context();
        incompatible_context.supported_protocol_min = 1;
        incompatible_context.supported_protocol_max = 1;
        assert!(matches!(
            record.verify(&incompatible_context),
            Err(DiscoveryRecordError::IncompatibleProtocol)
        ));
    }

    /// A record whose protocol range shares one version with ours imports,
    /// so nodes on either side of a protocol break still discover each other.
    /// A disjoint range on either side never reaches the dialer.
    #[test]
    fn record_protocol_range_must_overlap_ours() {
        let secret_key = secret_key();
        let mut local = context();
        local.supported_protocol_min = 3;
        local.supported_protocol_max = 5;
        let range = |min, max| {
            let mut body = body(&secret_key);
            body.zakura_protocol_min = min;
            body.zakura_protocol_max = max;
            ZakuraNodeRecord::sign(body, &secret_key)
                .expect("test record signs")
                .verify(&local)
        };

        for (min, max) in [(1, 3), (5, 9), (4, 4), (1, 9)] {
            assert!(range(min, max).is_ok(), "{min}..={max} overlaps 3..=5");
        }
        for (min, max) in [(1, 2), (6, 9)] {
            assert!(
                matches!(
                    range(min, max),
                    Err(DiscoveryRecordError::IncompatibleProtocol)
                ),
                "{min}..={max} must not import"
            );
        }
    }

    #[test]
    fn record_bounds_reject_too_many_addresses_and_services() {
        let secret_key = secret_key();
        let mut too_many_addrs = body(&secret_key);
        too_many_addrs.direct_addrs =
            vec!["45.33.30.1:8233".parse().unwrap(); MAX_DIRECT_ADDRS_PER_RECORD + 1];
        assert!(ZakuraNodeRecord::sign(too_many_addrs, &secret_key).is_err());

        let mut too_many_services = body(&secret_key);
        too_many_services.services = (0..=MAX_SERVICES_PER_RECORD).map(service).collect();
        assert!(ZakuraNodeRecord::sign(too_many_services, &secret_key).is_err());
    }

    #[test]
    fn response_and_query_bounds_are_enforced() {
        let records = vec![signed_record(); MAX_DISCOVERY_RECORDS_PER_RESPONSE + 1];
        assert!(DiscoveryMessage::Peers {
            records: records.clone()
        }
        .encode()
        .is_err());

        let wanted_services = (0..=MAX_SERVICES_PER_RECORD).map(service).collect();
        assert!(DiscoveryMessage::GetPeers(GetPeers {
            limit: 1,
            wanted_services,
            exclude_node_ids: Vec::new(),
        })
        .encode()
        .is_err());

        let wanted_services = (0..=MAX_GET_SERVICES_WANTED).map(service).collect();
        assert!(
            DiscoveryMessage::GetServices(GetServices { wanted_services })
                .encode()
                .is_err()
        );

        assert!(DiscoveryMessage::GetPeers(GetPeers {
            limit: u16::try_from(MAX_DISCOVERY_RECORDS_PER_RESPONSE + 1)
                .expect("test limit fits in u16"),
            wanted_services: Vec::new(),
            exclude_node_ids: Vec::new(),
        })
        .encode()
        .is_err());

        let too_many_summaries = vec![
            ServiceSummaryEnvelope {
                service_id: service(1),
                summary_tag: 999,
                summary_bytes: Vec::new(),
            };
            MAX_SERVICE_SUMMARIES_PER_RESPONSE + 1
        ];
        assert!(services_message(too_many_summaries).encode().is_err());

        let oversized_summary = ServiceSummaryEnvelope {
            service_id: service(1),
            summary_tag: 999,
            summary_bytes: vec![0; MAX_SERVICE_SUMMARY_BYTES + 1],
        };
        assert!(services_message(vec![oversized_summary]).encode().is_err());

        let large_summary = ServiceSummaryEnvelope {
            service_id: service(1),
            summary_tag: 999,
            summary_bytes: vec![0; MAX_SERVICE_SUMMARY_BYTES],
        };
        let total_oversized = vec![large_summary; 16];
        assert!(matches!(
            services_message(total_oversized).encode(),
            Err(WireError::CountOutOfRange { count: 16, .. })
        ));
    }

    /// Retiring header-sync v6 must not break discovery with peers that have not
    /// upgraded. A pre-upgrade peer still sends the retired tag with the retired
    /// service id; that pairing must stay wire-valid, or every `Services` exchange
    /// with such a peer fails as a protocol violation and takes discovery down with
    /// it. The payload remains a valid advisory summary for peers that independently
    /// advertise the current header-sync service.
    #[test]
    fn retired_header_sync_summary_from_a_pre_upgrade_peer_decodes_as_advisory() {
        let summary = header_summary();
        let retired = retired_header_sync_envelope(&summary);

        let encoded = services_message(vec![retired.clone()])
            .encode()
            .expect("a pre-upgrade peer's header-sync summary must still encode");
        assert!(
            DiscoveryMessage::decode(&encoded).is_ok(),
            "a pre-upgrade peer's Services message must not be a wire protocol violation"
        );

        assert_eq!(
            retired
                .decode_header_sync()
                .expect("the retired payload is well-formed"),
            Some(summary),
            "a retired-generation summary remains an advisory payload"
        );
    }

    #[test]
    fn known_summary_tags_must_match_their_service_ids() {
        let mismatched_header = ServiceSummaryEnvelope {
            service_id: ZakuraServiceId::discovery(),
            summary_tag: SUMMARY_TAG_HEADER_SYNC,
            summary_bytes: {
                let mut bytes = Vec::new();
                encode_header_sync_summary(&header_summary(), &mut bytes)
                    .expect("test header summary encodes");
                bytes
            },
        };
        assert!(matches!(
            services_message(vec![mismatched_header.clone()]).encode(),
            Err(WireError::OutOfRange("summary tag service"))
        ));
        let mut mismatched_header_wire = vec![MSG_DISCOVERY_SERVICES];
        mismatched_header_wire
            .write_all(secret_key().public().as_bytes())
            .expect("test node id writes");
        mismatched_header_wire
            .write_u64::<LittleEndian>(NOW + 30)
            .expect("test expiry writes");
        mismatched_header_wire
            .write_u16::<LittleEndian>(1)
            .expect("test summary count writes");
        super::super::wire::write_service_id(
            &ZakuraServiceId::discovery(),
            &mut mismatched_header_wire,
        );
        mismatched_header_wire
            .write_u16::<LittleEndian>(SUMMARY_TAG_HEADER_SYNC)
            .expect("test summary tag writes");
        mismatched_header_wire
            .write_u16::<LittleEndian>(
                u16::try_from(mismatched_header.summary_bytes.len())
                    .expect("test summary length fits in u16"),
            )
            .expect("test summary length writes");
        mismatched_header_wire
            .write_all(&mismatched_header.summary_bytes)
            .expect("test summary payload writes");
        assert!(matches!(
            DiscoveryMessage::decode(&mismatched_header_wire),
            Err(WireError::OutOfRange("summary tag service"))
        ));

        let mismatched_discovery = ServiceSummaryEnvelope {
            service_id: ZakuraServiceId::header_sync(),
            summary_tag: SUMMARY_TAG_DISCOVERY_V1,
            summary_bytes: {
                let mut bytes = Vec::new();
                encode_discovery_summary(&discovery_summary(), &mut bytes)
                    .expect("test discovery summary encodes");
                bytes
            },
        };
        assert!(matches!(
            services_message(vec![mismatched_discovery]).encode(),
            Err(WireError::OutOfRange("summary tag service"))
        ));

        let mismatched_block = ServiceSummaryEnvelope {
            service_id: ZakuraServiceId::header_sync(),
            summary_tag: SUMMARY_TAG_BLOCK_SYNC_V1,
            summary_bytes: {
                let mut bytes = Vec::new();
                encode_block_sync_summary(&block_sync_summary(), &mut bytes)
                    .expect("test block summary encodes");
                bytes
            },
        };
        assert!(matches!(
            services_message(vec![mismatched_block]).encode(),
            Err(WireError::OutOfRange("summary tag service"))
        ));
    }

    #[test]
    fn decode_rejects_too_many_records_services_and_excluded_ids_before_allocation() {
        fn too_many(count: usize) -> u16 {
            u16::try_from(count + 1).expect("test count fits in u16")
        }

        let mut peers = vec![MSG_DISCOVERY_PEERS];
        peers
            .write_u16::<LittleEndian>(too_many(MAX_DISCOVERY_RECORDS_PER_RESPONSE))
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&peers),
            Err(WireError::CountOutOfRange { .. })
        ));

        let mut query = vec![MSG_DISCOVERY_GET_PEERS];
        query.write_u16::<LittleEndian>(1).unwrap();
        query
            .write_u16::<LittleEndian>(too_many(MAX_GET_PEERS_WANTED_SERVICES))
            .unwrap();
        query.write_u16::<LittleEndian>(0).unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&query),
            Err(WireError::CountOutOfRange { .. })
        ));

        let mut query = vec![MSG_DISCOVERY_GET_PEERS];
        query.write_u16::<LittleEndian>(1).unwrap();
        query.write_u16::<LittleEndian>(0).unwrap();
        query
            .write_u16::<LittleEndian>(too_many(MAX_DISCOVERY_EXCLUDED_NODE_IDS))
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&query),
            Err(WireError::CountOutOfRange { .. })
        ));

        let mut service_query = vec![MSG_DISCOVERY_GET_SERVICES];
        service_query
            .write_u16::<LittleEndian>(too_many(MAX_GET_SERVICES_WANTED))
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&service_query),
            Err(WireError::CountOutOfRange { .. })
        ));

        let mut service_response = vec![MSG_DISCOVERY_SERVICES];
        service_response
            .write_all(secret_key().public().as_bytes())
            .unwrap();
        service_response
            .write_u64::<LittleEndian>(NOW + 30)
            .unwrap();
        service_response
            .write_u16::<LittleEndian>(too_many(MAX_SERVICE_SUMMARIES_PER_RESPONSE))
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&service_response),
            Err(WireError::CountOutOfRange { .. })
        ));

        // A count within its cap still needs the bytes to back it.
        let mut peers = vec![MSG_DISCOVERY_PEERS];
        peers.write_u16::<LittleEndian>(2).unwrap();
        peers.write_all(&[0; 200]).unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&peers),
            Err(WireError::CountExceedsPayload { count: 2, .. })
        ));

        let mut oversized_summary = vec![MSG_DISCOVERY_SERVICES];
        oversized_summary
            .write_all(secret_key().public().as_bytes())
            .unwrap();
        oversized_summary
            .write_u64::<LittleEndian>(NOW + 30)
            .unwrap();
        oversized_summary.write_u16::<LittleEndian>(1).unwrap();
        super::super::wire::write_service_id(&service(1), &mut oversized_summary);
        oversized_summary.write_u16::<LittleEndian>(999).unwrap();
        oversized_summary
            .write_u16::<LittleEndian>(
                u16::try_from(MAX_SERVICE_SUMMARY_BYTES + 1).expect("summary cap fits in u16"),
            )
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&oversized_summary),
            Err(WireError::OutOfRange("service summary length"))
        ));
    }

    #[test]
    fn peers_response_cannot_encode_live_summaries_structurally() {
        let message = DiscoveryMessage::Peers {
            records: vec![signed_record()],
        };
        let encoded = message.encode().expect("peers message encodes");
        let decoded = DiscoveryMessage::decode(&encoded).expect("peers message decodes");

        match decoded {
            DiscoveryMessage::Peers { records } => assert_eq!(records.len(), 1),
            DiscoveryMessage::Services(_) => panic!("PEERS decoded as SERVICES"),
            _ => panic!("unexpected discovery message variant"),
        }
    }

    #[test]
    fn decode_rejects_malformed_record_body_counts_before_allocation() {
        fn hello_with_body(mut body_bytes: Vec<u8>, record: &ZakuraNodeRecord) -> Vec<u8> {
            body_bytes.resize(super::super::wire::RECORD_BODY_MIN_BYTES, 0);
            let mut encoded = vec![MSG_DISCOVERY_HELLO];
            encoded
                .write_u32::<LittleEndian>(
                    u32::try_from(body_bytes.len()).expect("test body length fits in u32"),
                )
                .unwrap();
            encoded.write_all(&body_bytes).unwrap();
            encoded.write_all(&record.signature).unwrap();
            encoded
        }

        let record = signed_record();
        let mut body_bytes = Vec::new();
        body_bytes.write_all(&record.body.keys.encode()).unwrap();
        body_bytes
            .write_u16::<LittleEndian>(
                u16::try_from(MAX_DIRECT_ADDRS_PER_RECORD + 1)
                    .expect("test address count fits in u16"),
            )
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&hello_with_body(body_bytes, &record)),
            Err(WireError::CountOutOfRange { .. })
        ));

        let mut body_bytes = Vec::new();
        body_bytes.write_all(&record.body.keys.encode()).unwrap();
        body_bytes.write_u16::<LittleEndian>(0).unwrap();
        body_bytes
            .write_u16::<LittleEndian>(
                u16::try_from(MAX_SERVICES_PER_RECORD + 1).expect("test service count fits in u16"),
            )
            .unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&hello_with_body(body_bytes, &record)),
            Err(WireError::CountOutOfRange { .. })
        ));
    }

    #[test]
    fn signature_fails_when_signed_vectors_are_reordered() {
        let record = signed_record();
        let signed_bytes = record
            .body
            .encode_for_signature()
            .expect("record pre-image encodes");

        let mut reordered_services = record.clone();
        reordered_services.body.services.swap(0, 1);
        assert_ne!(
            reordered_services
                .body
                .encode_for_signature()
                .expect("reordered services pre-image encodes"),
            signed_bytes
        );
        assert!(matches!(
            reordered_services.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));

        let mut reordered_addrs = record;
        reordered_addrs.body.direct_addrs.swap(0, 1);
        assert_ne!(
            reordered_addrs
                .body
                .encode_for_signature()
                .expect("reordered addrs pre-image encodes"),
            signed_bytes
        );
        assert!(matches!(
            reordered_addrs.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    #[test]
    fn far_future_expiry_and_clock_skew_edges_are_enforced() {
        let mut record = signed_record();

        record.body.expires_at_unix_secs =
            NOW + context().max_record_ttl.as_secs() + context().clock_skew_tolerance.as_secs();
        let signing_secret = secret_key();
        record = ZakuraNodeRecord::sign(
            ZakuraNodeRecordBody {
                keys: signing_secret.key_list().clone(),
                ..record.body
            },
            &signing_secret,
        )
        .expect("record signs");
        record.verify(&context()).expect("skew edge is accepted");

        let signing_secret = secret_key();
        let mut too_far = body(&signing_secret);
        too_far.expires_at_unix_secs =
            NOW + context().max_record_ttl.as_secs() + context().clock_skew_tolerance.as_secs() + 1;
        let too_far = ZakuraNodeRecord::sign(too_far, &signing_secret).expect("record signs");
        assert!(matches!(
            too_far.verify(&context()),
            Err(DiscoveryRecordError::FarFutureExpiry)
        ));

        let signing_secret = secret_key();
        let mut just_expired = body(&signing_secret);
        just_expired.expires_at_unix_secs = NOW - context().clock_skew_tolerance.as_secs();
        let just_expired =
            ZakuraNodeRecord::sign(just_expired, &signing_secret).expect("record signs");
        just_expired
            .verify(&context())
            .expect("just expired within skew is accepted");
    }

    /// The signed extension area is relayed verbatim: it survives decode and re-encode,
    /// the signature still verifies, and the extension bytes are covered by it.
    #[test]
    fn node_record_extensions_round_trip_and_verify() {
        let secret_key = secret_key();
        let mut body = body(&secret_key);
        // An unknown TLV: type 0x7001, length 3.
        body.extensions = vec![0x01, 0x70, 0x03, 0x00, 0xaa, 0xbb, 0xcc];
        let record = ZakuraNodeRecord::sign(body, &secret_key).expect("record signs");

        let encoded = DiscoveryMessage::Hello {
            record: record.clone(),
        }
        .encode()
        .expect("message encodes");
        let DiscoveryMessage::Hello { record: decoded } =
            DiscoveryMessage::decode(&encoded).expect("message decodes")
        else {
            panic!("expected a hello message");
        };
        assert_eq!(decoded, record);
        decoded
            .verify(&context())
            .expect("extended record verifies");
        assert_eq!(
            DiscoveryMessage::Hello {
                record: decoded.clone()
            }
            .encode()
            .expect("message re-encodes"),
            encoded,
            "a relayed record is byte-identical"
        );

        assert_eq!(record_len(&record), encoded.len() - 1);

        let mut mutated = decoded;
        mutated.body.extensions[4] ^= 1;
        assert!(matches!(
            mutated.verify(&context()),
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    /// The body cap holds the largest fields, the ML-DSA-65 key and
    /// signature every record carries, and 2,627 bytes of extensions this
    /// release does not know. A record that uses all of it is exactly as
    /// long as a record may be. The node verifies both signatures over the
    /// unknown extensions, relays the record byte for byte, serves it from
    /// the book and restores it from the book file. One byte more is
    /// refused.
    #[test]
    fn a_key_and_signature_fit_beside_the_largest_fields() {
        use super::super::book_file::DiscoveryBookFile;

        // The longest key list: the signer's two keys and 30 entries this
        // release cannot read, each a key given as its fingerprint.
        let signer = secret_key();
        let own = |tag| {
            let key = signer.credential().key(tag).unwrap().to_vec();
            (tag, CredentialKey::Full(key))
        };
        let unreadable = (0..30u8).map(|index| {
            let fingerprint = CredentialKey::Fingerprint([index; 32]);
            (UNREADABLE_KEY_TAG + u16::from(index), fingerprint)
        });
        let credential = NodeCredential::from_entries(
            [own(ED25519_KEY_TAG), own(ML_DSA_65_KEY_TAG)]
                .into_iter()
                .chain(unreadable),
        )
        .expect("32 entries in increasing tag order are a valid credential");
        assert_eq!(
            credential.key_list().encoded_len(),
            zakura_quic::MAX_NODE_KEY_LIST_BYTES
        );
        let signer = signer
            .with_credential(credential)
            .expect("the credential holds the signer's own keys");

        let mut body = body(&signer);
        body.direct_addrs = (1..=MAX_DIRECT_ADDRS_PER_RECORD)
            .map(|index| {
                let host = u16::try_from(index).expect("a record holds a few addresses");
                SocketAddr::new(
                    IpAddr::V6(Ipv6Addr::new(0x2606, 0x4700, 0x4700, 0, 0, 0, 0, host)),
                    8233,
                )
            })
            .collect();
        body.services = (0..MAX_SERVICES_PER_RECORD)
            .map(|index| {
                ZakuraServiceId::new(format!("zakura.test.{index:017}.v1"))
                    .expect("a 32-byte service id is valid")
            })
            .collect();
        let mut fields = Vec::new();
        write_record_body(&body, &mut fields);
        assert_eq!(fields.len(), MAX_NODE_RECORD_FIELDS_BYTES);

        // The room is sized for an SLH-DSA-128s key and signature, and an
        // ML-DSA-87 pair needs less. FIPS 204 and 205 give the lengths,
        // restated here so the test does not take them from the constants
        // it checks.
        const { assert!(4 + 32 + 4 + 7_856 == RECORD_SIGNATURE_EXTENSION_BYTES) };
        const { assert!(4 + 2_592 + 4 + 4_627 <= RECORD_SIGNATURE_EXTENSION_BYTES) };
        // The ML-DSA-65 key and signature take 5,269 bytes of it, so two
        // extensions this release does not know, types 0x7002 and 0x7003,
        // fill the other 2,627.
        let unknown_extension = |value_len: usize| {
            let mut extension = 0x7002u16.to_le_bytes().to_vec();
            extension.extend_from_slice(&32u16.to_le_bytes());
            extension.extend_from_slice(&[0xbc; 32]);
            extension.extend_from_slice(&0x7003u16.to_le_bytes());
            extension.extend_from_slice(&u16::try_from(value_len).unwrap().to_le_bytes());
            extension.resize(extension.len() + value_len, 0xcd);
            extension
        };
        let unknown = unknown_extension(2_587);
        assert_eq!(
            unknown.len() + 4 + 1_952 + 4 + 3_309,
            RECORD_SIGNATURE_EXTENSION_BYTES
        );

        let mut too_long = body.clone();
        too_long.extensions = unknown_extension(2_588);
        assert!(matches!(
            ZakuraNodeRecord::sign(too_long, &signer),
            Err(DiscoveryWireError::OversizedPayload { .. })
        ));

        body.extensions = unknown.clone();
        let record = ZakuraNodeRecord::sign(body, &signer).expect("the largest record signs");
        assert_eq!(record_len(&record), MAX_NODE_RECORD_BYTES);
        record
            .verify(&context())
            .expect("both signatures cover the unknown extensions");
        let extension = record.body.extensions.clone();
        assert!(extension.starts_with(&unknown));
        assert_eq!(extension.len(), RECORD_SIGNATURE_EXTENSION_BYTES);

        let encoded = DiscoveryMessage::Hello {
            record: record.clone(),
        }
        .encode()
        .expect("the largest record encodes");
        let DiscoveryMessage::Hello { record: relayed } =
            DiscoveryMessage::decode(&encoded).expect("the largest record decodes")
        else {
            panic!("expected a hello message");
        };
        assert_eq!(relayed.body.extensions, extension);
        assert_eq!(
            DiscoveryMessage::Hello { record: relayed }
                .encode()
                .expect("the relayed record encodes"),
            encoded,
            "a relayed record is byte-identical"
        );

        let node_id = record.body.node_id();
        let mut book = ZakuraDiscoveryBook::default();
        import_confirmed_record(&mut book, record.clone()).expect("the largest record imports");
        assert_eq!(
            book.sample_peers(1, &[], &[], NOW, test_requester()),
            std::slice::from_ref(&record),
            "a `Peers` answer serves the stored record unchanged"
        );
        book.mark_dial_success(&node_id, None, NOW);
        let dir = tempfile::tempdir().unwrap();
        let file = DiscoveryBookFile::new(dir.path().join("book"));
        file.store(book.persisted_entries(), NOW).unwrap();
        let mut reloaded = ZakuraDiscoveryBook::default();
        let outcome = reloaded.import_persisted_entries(file.load(), NOW, &context());
        assert_eq!((outcome.added, outcome.rejected), (1, 0));
        assert_eq!(
            reloaded
                .get(&node_id)
                .expect("the saved record reloads")
                .record(),
            &record
        );
    }

    /// A record body this release cannot decode fails the whole `Peers`
    /// message. New record contents go only in the extension area, so a
    /// conformant relay never sends such a body.
    #[test]
    fn peers_message_rejects_undecodable_record_bodies() {
        fn push_record(record: &ZakuraNodeRecord, out: &mut Vec<u8>) {
            let mut body = Vec::new();
            write_record_body(&record.body, &mut body);
            out.write_u32::<LittleEndian>(u32::try_from(body.len()).unwrap())
                .unwrap();
            out.write_all(&body).unwrap();
            out.write_all(&record.signature).unwrap();
        }

        let first = signed_record_with(1, service(1), test_addr(1));
        let mut valid = vec![MSG_DISCOVERY_PEERS];
        valid.write_u16::<LittleEndian>(1).unwrap();
        push_record(&first, &mut valid);
        assert_eq!(
            DiscoveryMessage::decode(&valid).expect("message decodes"),
            DiscoveryMessage::Peers {
                records: vec![first.clone()],
            }
        );

        // A record with an address family this release does not know.
        let unknown_family = signed_record_with(3, service(3), test_addr(3));
        let mut unknown_body = Vec::new();
        write_record_body(&unknown_family.body, &mut unknown_body);
        let family_offset = unknown_family.body.keys.encoded_len() + 2;
        assert_eq!(unknown_body[family_offset], 4);
        unknown_body[family_offset] = 9;

        let mut encoded = vec![MSG_DISCOVERY_PEERS];
        encoded.write_u16::<LittleEndian>(2).unwrap();
        push_record(&first, &mut encoded);
        encoded
            .write_u32::<LittleEndian>(u32::try_from(unknown_body.len()).unwrap())
            .unwrap();
        encoded.write_all(&unknown_body).unwrap();
        encoded.write_all(&unknown_family.signature).unwrap();
        assert!(matches!(
            DiscoveryMessage::decode(&encoded),
            Err(WireError::OutOfRange("address family"))
        ));

        // A truncated signature fails the whole message.
        let mut truncated = valid.clone();
        truncated.pop();
        assert!(matches!(
            DiscoveryMessage::decode(&truncated),
            Err(WireError::Truncated("record signature"))
        ));

        // An oversize body length fails before the reader takes the body.
        let mut oversize = vec![MSG_DISCOVERY_PEERS];
        oversize.write_u16::<LittleEndian>(1).unwrap();
        oversize
            .write_u32::<LittleEndian>(u32::try_from(MAX_NODE_RECORD_BODY_BYTES + 1).unwrap())
            .unwrap();
        oversize.resize(1 + 2 + super::super::wire::NODE_RECORD_MIN_BYTES, 0);
        assert!(matches!(
            DiscoveryMessage::decode(&oversize),
            Err(WireError::OutOfRange("record body length"))
        ));
    }

    /// A full sample of maximal records fills one `Peers` message exactly.
    #[test]
    fn sample_peers_fits_one_peers_message() {
        let mut book = ZakuraDiscoveryBook::default();
        for index in 1..=40u8 {
            let secret_key = secret_key();
            let mut body = body(&secret_key);
            body.direct_addrs = vec![test_addr(index)];
            let mut body_bytes = Vec::new();
            write_record_body(&body, &mut body_bytes);
            // One unknown TLV fills what the key and signature leave.
            let room = MAX_NODE_RECORD_BODY_BYTES
                - body_bytes.len()
                - RECORD_ML_DSA_65_EXTENSION_BYTES
                - RECORD_EXTENSION_HEADER_BYTES;
            body.extensions = 0x7001u16.to_le_bytes().to_vec();
            body.extensions
                .extend_from_slice(&u16::try_from(room).unwrap().to_le_bytes());
            body.extensions
                .resize(RECORD_EXTENSION_HEADER_BYTES + room, index);
            let record = ZakuraNodeRecord::sign(body, &secret_key).expect("record signs");
            assert_eq!(record_len(&record), MAX_NODE_RECORD_BYTES);
            import_confirmed_record(&mut book, record).expect("first-party record imports");
        }

        let sample = book.sample_peers(
            MAX_DISCOVERY_RECORDS_PER_RESPONSE,
            &[],
            &[],
            NOW,
            test_requester(),
        );
        assert_eq!(sample.len(), MAX_DISCOVERY_RECORDS_PER_RESPONSE);
        let encoded = DiscoveryMessage::Peers {
            records: sample.clone(),
        }
        .encode()
        .expect("the sample fits one Peers message");
        assert_eq!(encoded.len() - 1, super::super::wire::PEERS_MAX_BYTES);

        // Seven maximum-sized records fit within the outgoing byte budget.
        use super::super::wire::{records_within, served_peers_cap, SERVED_PEERS_MAX_BYTES};
        assert_eq!(SERVED_PEERS_MAX_BYTES, 67_562);
        let cap = served_peers_cap(32);
        assert_eq!(cap.bytes, 67_562);
        let served = records_within(sample.clone(), cap.bytes);
        assert_eq!(served, sample[..7], "seven of the largest records fit");
        let encoded = DiscoveryMessage::Peers { records: served }
            .encode()
            .expect("the served answer encodes");
        assert_eq!(encoded.len() - 1, 2 + 7 * MAX_NODE_RECORD_BYTES);
        // A request for one record is owed one, and no cap leaves room for
        // a record that doesn't fit.
        assert_eq!(served_peers_cap(1).bytes, 2 + MAX_NODE_RECORD_BYTES as u64);
        assert_eq!(
            records_within(sample.clone(), served_peers_cap(1).bytes).len(),
            1
        );
        assert!(records_within(sample, 2 + MAX_NODE_RECORD_BYTES as u64 - 1).is_empty());
    }

    /// Every record carries an ML-DSA-65 key and signature, so a full
    /// sample of records with no other extension is past the served cap,
    /// and an answer carries the first twelve.
    #[test]
    fn a_full_sample_of_signed_records_is_served_twelve_at_a_time() {
        use super::super::wire::{records_within, served_peers_cap, SERVED_PEERS_MAX_BYTES};

        let records: Vec<_> = (1..=32u8)
            .map(|index| signed_record_with(1, service(1), test_addr(index)))
            .collect();
        let record_bytes = record_len(&records[0]);
        assert_eq!((SERVED_PEERS_MAX_BYTES - 2) / record_bytes, 12);
        assert_eq!(
            records_within(records.clone(), served_peers_cap(32).bytes),
            records[..12]
        );
        // Without the key and signature all 32 fit, as they did before
        // records were signed with ML-DSA-65.
        assert!(
            2 + 32 * (record_bytes - RECORD_ML_DSA_65_EXTENSION_BYTES) <= SERVED_PEERS_MAX_BYTES
        );
    }

    #[test]
    fn decode_rejects_trailing_and_unknown_bytes() {
        let mut encoded = DiscoveryMessage::Hello {
            record: signed_record(),
        }
        .encode()
        .expect("message encodes");
        encoded.push(0);
        assert!(matches!(
            DiscoveryMessage::decode(&encoded),
            Err(WireError::TrailingBytes)
        ));

        assert!(matches!(
            DiscoveryMessage::decode(&[99]),
            Err(WireError::UnknownMessageType(99))
        ));
    }

    /// A node with more connected peers than the exclusion cap still sends an
    /// exclusion list the wire accepts: capped, unique, and in byte order.
    #[tokio::test]
    async fn peer_sample_exclusions_always_encode() {
        let connected: Vec<ZakuraPeerId> = (0..MAX_DISCOVERY_EXCLUDED_NODE_IDS + 10)
            .map(|_| peer_id_for(secret_key().public()))
            .collect();
        let (_connected_tx, connected_rx) = watch::channel(connected);
        let handle = discovery_handle_with_connected(connected_rx);

        let exclude_node_ids = handle.peer_sample_exclusions().await;
        assert_eq!(exclude_node_ids.len(), MAX_DISCOVERY_EXCLUDED_NODE_IDS);
        assert!(exclude_node_ids.windows(2).all(|pair| pair[0] < pair[1]));
        DiscoveryMessage::GetPeers(GetPeers {
            limit: 1,
            wanted_services: Vec::new(),
            exclude_node_ids,
        })
        .encode()
        .expect("the local exclusion list encodes");
    }

    /// Only connected peers whose ids are node IDs join the exclusion list,
    /// whether the id kept its node ID from the connection or is plain
    /// bytes. Short legacy ids are skipped.
    #[tokio::test]
    async fn peer_sample_exclusions_skip_connected_ids_that_are_not_node_ids() {
        let from_connection = secret_key().public();
        let from_bytes = secret_key().public();
        let connected = vec![
            ZakuraPeerId::from_node_id(from_connection),
            peer_id_for(from_bytes),
            ZakuraPeerId::new(vec![1, 2, 3]).expect("a short legacy id is a valid peer id"),
        ];
        let local = secret_key();
        let local_node_id = local.public();
        let (_connected_tx, connected_rx) = watch::channel(connected);
        let handle = discovery_handle_at(
            local_config_with(
                local,
                vec![test_addr(200)],
                vec![ZakuraServiceId::discovery()],
            ),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );

        // The local node always excludes itself as well.
        let mut expected = vec![
            *local_node_id.as_bytes(),
            *from_connection.as_bytes(),
            *from_bytes.as_bytes(),
        ];
        expected.sort_unstable();
        assert_eq!(handle.peer_sample_exclusions().await, expected);
    }

    #[test]
    fn discovery_book_imports_valid_record() {
        let mut book = ZakuraDiscoveryBook::default();
        let source = secret_key().public();
        let record = signed_record();
        let node_id = record.body.node_id();

        assert_eq!(
            book.import_record(record.clone(), Some(source), NOW, &context())
                .expect("valid record imports"),
            ImportOutcome::Added
        );

        let entry = book.get(&node_id).expect("entry was inserted");
        assert_eq!(entry.record(), &record);
        assert_eq!(entry.source(), Some(source));
        assert_eq!(entry.last_seen(), NOW);
        assert!(!entry.is_static());
    }

    #[test]
    fn discovery_book_rejects_invalid_signature_expired_wrong_network_and_wrong_chain() {
        let mut book = ZakuraDiscoveryBook::default();

        let mut invalid_signature = signed_record();
        invalid_signature.body.sequence += 1;
        assert!(matches!(
            book.import_record(invalid_signature, None, NOW, &context()),
            Err(DiscoveryBookError::Record(
                DiscoveryRecordError::InvalidSignature
            ))
        ));

        let signing_secret = secret_key();
        let mut expired = body(&signing_secret);
        expired.expires_at_unix_secs = NOW - context().clock_skew_tolerance.as_secs() - 1;
        let expired = ZakuraNodeRecord::sign(expired, &signing_secret).expect("record signs");
        assert!(matches!(
            book.import_record(expired, None, NOW, &context()),
            Err(DiscoveryBookError::Record(DiscoveryRecordError::Expired))
        ));

        let mut wrong_network_context = context();
        wrong_network_context.expected_network_id = ZakuraNetworkId::Mainnet;
        assert!(matches!(
            book.import_record(signed_record(), None, NOW, &wrong_network_context),
            Err(DiscoveryBookError::Record(
                DiscoveryRecordError::WrongNetwork
            ))
        ));

        let mut wrong_chain_context = context();
        wrong_chain_context.expected_chain_id[0] ^= 1;
        assert!(matches!(
            book.import_record(signed_record(), None, NOW, &wrong_chain_context),
            Err(DiscoveryBookError::Record(DiscoveryRecordError::WrongChain))
        ));
    }

    #[test]
    fn discovery_book_rejects_self_record_no_usable_address_and_far_future_expiry() {
        let local_secret = secret_key();
        let local_record = record_with_secret(&local_secret, 1, service(1));
        let mut book = ZakuraDiscoveryBook::with_local_node_id(
            ZakuraDiscoveryBookLimits::default(),
            local_secret.public(),
        );

        assert!(matches!(
            book.import_record(local_record.clone(), None, NOW, &context()),
            Err(DiscoveryBookError::SelfRecord)
        ));
        assert!(book.get(&local_secret.public()).is_none());

        let signing_secret = secret_key();
        let mut no_addr = body(&signing_secret);
        no_addr.direct_addrs = Vec::new();
        let no_addr = ZakuraNodeRecord::sign(no_addr, &signing_secret).expect("record signs");
        assert!(matches!(
            book.import_record(no_addr, None, NOW, &context()),
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));

        let signing_secret = secret_key();
        let mut too_far = body(&signing_secret);
        too_far.expires_at_unix_secs =
            NOW + context().max_record_ttl.as_secs() + context().clock_skew_tolerance.as_secs() + 1;
        let too_far = ZakuraNodeRecord::sign(too_far, &signing_secret).expect("record signs");
        assert!(matches!(
            book.import_record(too_far, None, NOW, &context()),
            Err(DiscoveryBookError::Record(
                DiscoveryRecordError::FarFutureExpiry
            ))
        ));
    }

    #[test]
    fn discovery_book_rejects_non_dialable_direct_addresses() {
        let bad_addrs = [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(45, 33, 30, 20)), 0),
        ];

        for (index, bad_addr) in bad_addrs.into_iter().enumerate() {
            let mut book = ZakuraDiscoveryBook::default();
            let record = signed_record_with_addrs(
                u64::try_from(index).expect("small test index fits in u64"),
                service(index),
                vec![test_addr(20), bad_addr],
            );

            assert!(matches!(
                book.import_record(record, None, NOW, &context()),
                Err(DiscoveryBookError::NonDialableDirectAddress { addr }) if addr == bad_addr
            ));
            assert!(book.is_empty());
        }
    }

    #[test]
    fn discovery_book_peer_import_rejects_private_and_internal_direct_addresses() {
        // A signed record only proves control of the node key, not ownership of the advertised
        // direct addresses. Untrusted gossip must therefore be restricted to globally routable
        // targets; otherwise an authenticated discovery peer could seed signed records pointing at
        // the honest node's private/internal network and turn the candidate dialer into an internal
        // SSRF/scanner. Private, shared, special-purpose, IPv4-embedded, NAT64 translation, and
        // unique/site-local ranges are not all covered by the standard loopback/link-local checks.
        let bad_addrs = [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 16, 5, 5)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 1, 2, 3)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 18, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(240, 0, 0, 1)), 8233),
            // RFC 5737 documentation ranges (TEST-NET-1/2/3) are reserved for
            // docs, never globally routable.
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 5)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 5)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 8233),
            // RFC 3849 IPv6 documentation range 2001:db8::/32.
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 5)),
                8233,
            ),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0xfd12, 0x3456, 0, 0, 0, 0, 0, 1)),
                8233,
            ),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x7f00, 1)),
                8233,
            ),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0xffff, 0x0a00, 1)),
                8233,
            ),
            // 6to4 embeds 10.0.0.1 in bits 16..48.
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2002, 0x0a00, 1, 0, 0, 0, 0, 0)),
                8233,
            ),
            // Teredo stores the client IPv4 address bitwise-inverted in the final 32 bits.
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(
                    0x2001, 0, 0xc000, 0x022d, 0, 0, 0xf5ff, 0xfffe,
                )),
                8233,
            ),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0, 0, 0, 0, 0, 0, 0x0a00, 1)), 8233),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x0064, 0xff9b, 0, 0, 0, 0, 0x0a00, 1)),
                8233,
            ),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x0064, 0xff9b, 1, 0, 0, 0, 0x0a00, 1)),
                8233,
            ),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 1)), 8233),
        ];

        for (index, bad_addr) in bad_addrs.into_iter().enumerate() {
            let mut book = ZakuraDiscoveryBook::default();
            // Pair the malicious target with a genuinely routable address to prove the whole
            // record is rejected, not just dropped down to its usable addresses.
            let record = signed_record_with_addrs(
                u64::try_from(index).expect("small test index fits in u64"),
                service(index),
                vec![test_addr(30), bad_addr],
            );

            assert!(
                matches!(
                    book.import_record(record, Some(secret_key().public()), NOW, &context()),
                    Err(DiscoveryBookError::NonDialableDirectAddress { addr }) if addr == bad_addr
                ),
                "untrusted gossip must reject internal direct address {bad_addr}"
            );
            assert!(book.is_empty());
        }

        // A genuinely globally routable gossip target still imports.
        let mut book = ZakuraDiscoveryBook::default();
        let public_record = signed_record_with_addrs(99, service(99), vec![test_addr(40)]);
        assert_eq!(
            book.import_record(public_record, Some(secret_key().public()), NOW, &context())
                .expect("public gossip record imports"),
            ImportOutcome::Added
        );

        // Trusted/static configuration is unchanged: operators may still configure private targets
        // for LAN/regtest deployments.
        let mut static_book = ZakuraDiscoveryBook::default();
        let private_static = signed_record_with_addrs(
            1,
            service(1),
            vec![SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
                8233,
            )],
        );
        assert_eq!(
            static_book
                .import_static_record(private_static, NOW, &context())
                .expect("configured static private record imports"),
            ImportOutcome::Added
        );
    }

    #[test]
    fn discovery_book_gossiped_public_third_party_record_is_dialable() {
        let mut book = ZakuraDiscoveryBook::default();
        let gossip_source = secret_key().public();
        let public_target = signed_record_with_addrs(
            1,
            service(1),
            vec![SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)),
                8233,
            )],
        );
        let target_id = public_target.body.node_id();

        assert_eq!(
            book.import_record(public_target.clone(), Some(gossip_source), NOW, &context())
                .expect("valid public third-party gossip record still imports"),
            ImportOutcome::Added
        );
        assert_eq!(
            book.get(&target_id).expect("entry is stored").record(),
            &public_target
        );

        assert_eq!(
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW,
                (
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
                ),
                &mut StdRng::seed_from_u64(7),
            ),
            vec![candidate_for(&public_target, false)],
            "valid public gossip must expand discovery beyond directly connected peers"
        );

        // Dialability is a local hint only: until the record owner confirms first-party or a
        // local dial succeeds, the record must not be re-gossiped through peer samples.
        assert!(
            book.sample_peers(10, &[], &[], NOW, test_requester())
                .is_empty(),
            "unconfirmed third-party gossip must stay out of peer samples"
        );

        // A later first-party exchange updates the record's source metadata, keeps its
        // dialability, and confirms it for peer samples.
        assert_eq!(
            import_hello(&mut book, public_target.clone(), NOW + 1)
                .expect("first-party self-record confirmation imports"),
            ImportOutcome::MetadataUpdated
        );
        assert_eq!(
            book.sample_peers(10, &[], &[], NOW + 1, test_requester()),
            vec![public_target.clone()],
            "first-party confirmation makes the record sample-eligible"
        );
        assert_eq!(
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW + 1,
                (
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
                ),
                &mut StdRng::seed_from_u64(7),
            ),
            vec![candidate_for(&public_target, false)]
        );
    }

    #[test]
    fn discovery_book_static_import_allows_loopback_direct_address() {
        let mut book = ZakuraDiscoveryBook::default();
        let loopback_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233);
        let record = signed_record_with_addrs(1, service(1), vec![loopback_addr]);
        let node_id = record.body.node_id();

        assert_eq!(
            book.import_static_record(record.clone(), NOW, &context())
                .expect("configured static loopback record imports"),
            ImportOutcome::Added
        );

        let entry = book
            .get(&node_id)
            .expect("static loopback entry was stored");
        assert!(entry.is_static());
        assert_eq!(entry.record(), &record);
    }

    #[test]
    fn discovery_book_peer_import_still_rejects_loopback_direct_address() {
        let mut book = ZakuraDiscoveryBook::default();
        let loopback_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233);
        let record = signed_record_with_addrs(1, service(1), vec![loopback_addr]);

        assert!(matches!(
            book.import_record(record, Some(secret_key().public()), NOW, &context()),
            Err(DiscoveryBookError::NonDialableDirectAddress { addr }) if addr == loopback_addr
        ));
        assert!(book.is_empty());
    }

    #[test]
    fn only_regtest_records_may_carry_local_addresses() {
        assert_eq!(
            AddressScope::for_network(ZakuraNetworkId::Regtest),
            AddressScope::Local
        );
        for network_id in [
            ZakuraNetworkId::Mainnet,
            ZakuraNetworkId::Testnet,
            ZakuraNetworkId::Configured,
        ] {
            assert_eq!(AddressScope::for_network(network_id), AddressScope::Public);
        }
    }

    #[test]
    fn discovery_book_peer_import_accepts_local_addresses_on_regtest() {
        let mut book = ZakuraDiscoveryBook::default().with_address_scope(AddressScope::Local);
        let record = signed_record_with_addrs(
            1,
            service(1),
            vec![
                SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233),
                SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 7)), 8233),
            ],
        );

        assert_eq!(
            book.import_record(record.clone(), Some(secret_key().public()), NOW, &context())
                .expect("a Regtest book stores gossiped local addresses"),
            ImportOutcome::Added
        );
        assert_eq!(
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW,
                (
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
                ),
                &mut StdRng::seed_from_u64(7),
            ),
            vec![candidate_for(&record, false)],
            "a Regtest book dials gossiped local addresses"
        );
    }

    #[test]
    fn discovery_book_peer_import_on_regtest_accepts_every_local_range() {
        for addr in [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 16, 3, 4)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfd12, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()), 8233),
        ] {
            let mut book = ZakuraDiscoveryBook::default().with_address_scope(AddressScope::Local);
            let record = signed_record_with_addrs(1, service(1), vec![addr]);

            assert!(
                matches!(
                    book.import_record(record, Some(secret_key().public()), NOW, &context()),
                    Ok(ImportOutcome::Added)
                ),
                "{addr}"
            );
        }
    }

    /// Peer exchange on Regtest works only if a node passes on the local
    /// records it has confirmed.
    #[test]
    fn a_regtest_book_shares_a_confirmed_loopback_record() {
        let mut book = ZakuraDiscoveryBook::default().with_address_scope(AddressScope::Local);
        let record = signed_record_with_addrs(
            1,
            service(1),
            vec![SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233)],
        );

        import_hello(&mut book, record.clone(), NOW).expect("a Regtest book stores the hello");

        assert_eq!(
            book.sample_peers(10, &[], &[], NOW, test_requester()),
            vec![record]
        );
    }

    #[test]
    fn discovery_book_peer_import_on_regtest_still_rejects_undialable_addresses() {
        for addr in [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            // Link-local, such as a cloud metadata address.
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(169, 254, 169, 254)), 80),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)), 8233),
            // RFC 6598 shared address space.
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1)), 8233),
            // Deprecated site-local, and 6to4 wrapping a private address.
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfec0, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(
                IpAddr::V6(Ipv6Addr::new(0x2002, 0x0a00, 0x0001, 0, 0, 0, 0, 0)),
                8233,
            ),
        ] {
            let mut book = ZakuraDiscoveryBook::default().with_address_scope(AddressScope::Local);
            let record = signed_record_with_addrs(1, service(1), vec![addr]);

            assert!(matches!(
                book.import_record(record, Some(secret_key().public()), NOW, &context()),
                Err(DiscoveryBookError::NonDialableDirectAddress { addr: rejected }) if rejected == addr
            ));
        }
    }

    #[test]
    fn discovery_book_static_import_rejects_unspecified_and_port_zero_addresses() {
        let bad_addrs = [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ];

        for (index, bad_addr) in bad_addrs.into_iter().enumerate() {
            let mut book = ZakuraDiscoveryBook::default();
            let record = signed_record_with_addrs(
                u64::try_from(index).expect("small test index fits in u64"),
                service(index),
                vec![bad_addr],
            );

            assert!(matches!(
                book.import_static_record(record, NOW, &context()),
                Err(DiscoveryBookError::NonDialableDirectAddress { addr }) if addr == bad_addr
            ));
            assert!(book.is_empty());
        }
    }

    #[test]
    fn discovery_book_inserts_static_bootstrap_candidate_without_gossiping_it() {
        let mut book = ZakuraDiscoveryBook::default();
        let node_id = secret_key().public();
        let loopback_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233);
        let second_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8234);
        let node_addr = NodeAddr::with_addrs(node_id, [loopback_addr]);

        book.insert_static_candidate(node_addr, NOW)
            .expect("configured static loopback candidate imports");
        book.insert_static_candidate(NodeAddr::with_addrs(node_id, [second_addr]), NOW + 1)
            .expect("additional address for the same static identity imports");

        assert!(book
            .sample_peers(10, &[], &[], NOW, test_requester())
            .is_empty());
        let mut rng = StdRng::seed_from_u64(7);
        assert_eq!(
            book.dial_candidates(
                10,
                &[],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW,
                (
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
                ),
                &mut rng,
            ),
            vec![ZakuraDiscoveryDialCandidate {
                node_id,
                direct_addrs: vec![loopback_addr, second_addr],
                is_static: true,
            }]
        );
    }

    #[test]
    fn discovery_book_static_bootstrap_candidate_rejects_unusable_addresses() {
        let bad_addrs = [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xff02, 0, 0, 0, 0, 0, 0, 1)), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::BROADCAST), 8233),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        ];

        for bad_addr in bad_addrs {
            let mut book = ZakuraDiscoveryBook::default();
            let node_addr = NodeAddr::with_addrs(secret_key().public(), [bad_addr]);

            assert!(matches!(
                book.insert_static_candidate(node_addr, NOW),
                Err(DiscoveryBookError::NonDialableDirectAddress { addr }) if addr == bad_addr
            ));
            assert!(book.is_empty());
        }
    }

    #[test]
    fn discovery_book_sequence_rules_keep_newest_record() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let newer = record_with_secret(&secret, 10, service(1));
        let older = record_with_secret(&secret, 9, service(2));
        let equal = record_with_secret(&secret, 10, service(3));
        let node_id = newer.body.node_id();

        assert_eq!(
            book.import_record(newer.clone(), None, NOW, &context())
                .unwrap(),
            ImportOutcome::Added
        );
        assert_eq!(
            book.import_record(older, Some(secret_key().public()), NOW + 1, &context())
                .unwrap(),
            ImportOutcome::IgnoredOlder
        );
        assert_eq!(
            book.get(&node_id).unwrap().record().body.services,
            newer.body.services
        );

        let equal_source = secret_key().public();
        assert_eq!(
            book.import_record(equal, Some(equal_source), NOW + 2, &context())
                .unwrap(),
            ImportOutcome::MetadataUpdated
        );
        let entry = book.get(&node_id).unwrap();
        assert_eq!(entry.record().body.services, newer.body.services);
        assert_eq!(entry.source(), Some(equal_source));
        assert_eq!(entry.last_seen(), NOW + 2);

        let newest = record_with_secret(&secret, 11, service(4));
        assert_eq!(
            book.import_record(newest.clone(), None, NOW + 3, &context())
                .unwrap(),
            ImportOutcome::Updated
        );
        assert_eq!(book.get(&node_id).unwrap().record(), &newest);
    }

    #[test]
    fn discovery_book_total_capacity_and_eviction_order_are_enforced() {
        let mut book = small_book(2);

        let expired_secret = secret_key();
        let mut expired_body = body(&expired_secret);
        expired_body.sequence = 1;
        expired_body.expires_at_unix_secs = NOW - 1;
        let expired_context = DiscoveryRecordValidationContext {
            current_unix_secs: NOW - context().clock_skew_tolerance.as_secs(),
            ..context()
        };
        let expired = ZakuraNodeRecord::sign(expired_body, &expired_secret).expect("record signs");
        let expired_id = expired.body.node_id();
        book.import_record(
            expired,
            None,
            NOW - context().clock_skew_tolerance.as_secs(),
            &expired_context,
        )
        .expect("expired-later record imports before eviction time");

        let failed = signed_record_with(2, service(2), test_addr(2));
        let failed_id = failed.body.node_id();
        book.import_record(failed, None, NOW, &context()).unwrap();
        for _ in 0..HIGH_DIAL_FAILURE_COUNT {
            book.mark_dial_failure(&failed_id, NOW);
        }

        let survivor = signed_record_with(3, service(3), test_addr(3));
        let survivor_id = survivor.body.node_id();
        book.import_record(survivor, None, NOW, &context()).unwrap();

        assert!(book.get(&expired_id).is_none());
        assert!(book.get(&failed_id).is_some());
        assert!(book.get(&survivor_id).is_some());

        let replacement = signed_record_with(4, service(4), test_addr(4));
        let replacement_id = replacement.body.node_id();
        book.import_record(replacement, None, NOW, &context())
            .unwrap();

        assert!(book.get(&failed_id).is_none());
        assert!(book.get(&survivor_id).is_some());
        assert!(book.get(&replacement_id).is_some());
        assert_eq!(book.discovered_len(), 2);
    }

    #[test]
    fn discovery_book_static_entries_survive_eviction_storm() {
        let mut book = small_book(1);
        let static_record = signed_record_with(1, service(1), test_addr(1));
        let static_id = static_record.body.node_id();
        book.import_static_record(static_record, NOW, &context())
            .expect("static record imports");

        for index in 2..=10 {
            // Each flood record either replaces the last one or is evicted
            // itself.
            assert!(matches!(
                book.import_record(
                    signed_record_with(index.into(), service(index as usize), test_addr(index)),
                    Some(secret_key().public()),
                    NOW,
                    &context(),
                ),
                Ok(ImportOutcome::Added) | Err(DiscoveryBookError::Limit { .. })
            ));
        }

        assert!(book
            .get(&static_id)
            .expect("static entry remains")
            .is_static());
        assert_eq!(book.discovered_len(), 1);
        assert_eq!(book.len(), 2);
    }

    #[test]
    fn discovery_book_evicts_least_recently_successful_entry() {
        let mut book = small_book(2);
        let older_success = signed_record_with(1, service(1), test_addr(1));
        let recent_success = signed_record_with(2, service(2), test_addr(2));
        let replacement = signed_record_with(3, service(3), test_addr(3));
        let older_success_id = older_success.body.node_id();
        let recent_success_id = recent_success.body.node_id();
        let replacement_id = replacement.body.node_id();

        let persisted = [older_success, recent_success, replacement]
            .into_iter()
            .enumerate()
            .map(|(index, record)| ZakuraDiscoveryPersistedEntry {
                record,
                source: None,
                is_static: false,
                last_seen: NOW,
                last_dial_attempt: None,
                last_success: Some(
                    NOW + u64::try_from(index).expect("small test index fits in u64") + 1,
                ),
                confirmed_addrs: Vec::new(),
                dialed_addrs: Vec::new(),
                failure_count: 0,
            });

        let outcome = book.import_persisted_entries(persisted, NOW, &context());

        assert_eq!(outcome.added, 3);
        assert!(book.get(&older_success_id).is_none());
        assert!(book.get(&recent_success_id).is_some());
        assert!(book.get(&replacement_id).is_some());
        assert_eq!(book.discovered_len(), 2);
    }

    /// One fixture entry: its record's key seed and expiry, and its dial
    /// metadata.
    struct EvictionFixture {
        seed: u8,
        expires_at: u64,
        last_seen: u64,
        last_success: Option<u64>,
        failure_count: u32,
        confirmed: bool,
        is_static: bool,
    }

    impl EvictionFixture {
        fn new(seed: u8, last_seen: u64) -> Self {
            Self {
                seed,
                expires_at: NOW + 3_600,
                last_seen,
                last_success: None,
                failure_count: 0,
                confirmed: false,
                is_static: false,
            }
        }

        fn record(&self, sequence: u64, expires_at: u64) -> ZakuraNodeRecord {
            let secret = NodeSecretKey::from_bytes(&[self.seed; 32]);
            let mut body = body(&secret);
            body.sequence = sequence;
            body.direct_addrs = vec![test_addr(self.seed)];
            body.services = vec![service(self.seed.into())];
            body.expires_at_unix_secs = expires_at;
            ZakuraNodeRecord::sign(body, &secret).expect("test record signs")
        }

        fn node_id(&self) -> NodeId {
            NodeSecretKey::from_bytes(&[self.seed; 32]).public()
        }

        fn persisted(&self) -> ZakuraDiscoveryPersistedEntry {
            ZakuraDiscoveryPersistedEntry {
                record: self.record(1, self.expires_at),
                source: None,
                is_static: self.is_static,
                last_seen: self.last_seen,
                last_dial_attempt: None,
                last_success: self.last_success,
                confirmed_addrs: if self.confirmed {
                    vec![test_addr(self.seed)]
                } else {
                    Vec::new()
                },
                dialed_addrs: Vec::new(),
                failure_count: self.failure_count,
            }
        }
    }

    /// Returns `a` and `b` lowest node ID first, the tie order of every
    /// eviction rule.
    fn by_node_id(a: NodeId, b: NodeId) -> [NodeId; 2] {
        if node_id_sort_key(&a) < node_id_sort_key(&b) {
            [a, b]
        } else {
            [b, a]
        }
    }

    /// Pins the eviction order on a literal book: expired records first,
    /// earliest expiry first; then never-successful records with at least
    /// `HIGH_DIAL_FAILURE_COUNT` failures, most failures and then least
    /// recently seen first; then the rest, unconfirmed before confirmed,
    /// least recently successful and then least recently seen first. Ties go
    /// to the lowest node ID, and static entries stay. Dial outcomes and a
    /// newer record move entries between those groups.
    #[test]
    fn discovery_book_eviction_order_matches_fixture() {
        let expiring = |seed, expires_at| EvictionFixture {
            expires_at,
            ..EvictionFixture::new(seed, NOW - 1)
        };
        let failing = |seed, failure_count, last_seen| EvictionFixture {
            failure_count,
            ..EvictionFixture::new(seed, last_seen)
        };
        let fixture = [
            expiring(1, NOW + 20),
            expiring(2, NOW + 10),
            expiring(3, NOW + 20),
            failing(4, 7, NOW),
            failing(5, 5, NOW - 50),
            // A success below takes it out of the failing group.
            failing(6, 5, NOW - 10),
            EvictionFixture {
                last_success: Some(NOW - 5),
                ..failing(7, 5, NOW - 60)
            },
            // Three failures below put it in the failing group.
            EvictionFixture::new(8, NOW - 30),
            EvictionFixture {
                confirmed: true,
                ..EvictionFixture::new(9, NOW - 90)
            },
            EvictionFixture {
                is_static: true,
                ..EvictionFixture::new(10, NOW - 100)
            },
            // A newer record below takes it out of the expired group.
            expiring(11, NOW + 20),
            EvictionFixture::new(12, NOW - 40),
            EvictionFixture::new(13, NOW - 40),
            failing(14, 5, NOW - 50),
        ];
        let id = |seed: u8| fixture[usize::from(seed) - 1].node_id();
        let mut book = ZakuraDiscoveryBook::default();
        let outcome = book.import_persisted_entries(
            fixture.iter().map(|entry| entry.persisted()),
            NOW,
            &context(),
        );
        assert_eq!(outcome.added, fixture.len());
        book.mark_dial_success(&id(6), Some(test_addr(6)), NOW + 1);
        for _ in 0..HIGH_DIAL_FAILURE_COUNT {
            book.mark_dial_failure(&id(8), NOW + 1);
        }
        assert_eq!(
            book.import_record(
                fixture[10].record(2, NOW + 3_600),
                None,
                NOW + 2,
                &context()
            )
            .expect("the newer record imports"),
            ImportOutcome::Updated
        );

        book.limits.max_records = 0;
        let mut changes = Vec::new();
        book.evict_to_limits(NOW + 100, &mut changes);
        let evicted: Vec<NodeId> = changes
            .iter()
            .map(|change| match change {
                BookChange::Evicted {
                    node_id,
                    cause: EvictionCause::BookLimit,
                    ..
                } => *node_id,
                other => panic!("expected only book-limit evictions, got {other:?}"),
            })
            .collect();

        let mut expected = vec![id(2)];
        expected.extend(by_node_id(id(1), id(3)));
        expected.push(id(4));
        expected.extend(by_node_id(id(5), id(14)));
        expected.push(id(8));
        expected.extend(by_node_id(id(12), id(13)));
        expected.extend([id(11), id(7), id(9), id(6)]);
        assert_eq!(evicted, expected);
        assert_eq!(book.discovered_len(), 0);
        assert!(book
            .get(&id(10))
            .is_some_and(ZakuraDiscoveryEntry::is_static));
    }

    /// disco-24 `book-work-per-answer`: the record count and the next
    /// eviction victim read a number of index keys that doesn't grow with the
    /// book. Each eviction group reads one key, so an answer reads at most
    /// three, at 1,000 records and at 10,000 alike.
    ///
    /// The book keeps its index equal to one built from its entries (see
    /// `assert_invariants`), so this builds the index from entries directly.
    /// Each entry clones one of two verified records: record verification
    /// dominates the cost of a 10,000-record book in a debug build.
    #[test]
    fn book_answers_read_no_more_keys_as_the_book_grows() {
        /// Returns how many group heads the eviction answer at `now` read, and
        /// the answer.
        fn answer(index: &EvictionIndex, now: u64) -> (usize, Option<NodeId>) {
            let heads: Vec<_> = index.group_heads(now).collect();
            let read = heads
                .iter()
                .position(Option::is_some)
                .map_or(heads.len(), |head| head + 1);
            let candidate = index.candidate(now);
            assert_eq!(candidate, heads.into_iter().flatten().next());
            (read, candidate)
        }

        let template = |expires_at| {
            let secret = secret_key();
            let mut body = body(&secret);
            body.expires_at_unix_secs = expires_at;
            let record = ZakuraNodeRecord::sign(body, &secret).expect("test record signs");
            let node_id = record.body.node_id();
            let mut book = ZakuraDiscoveryBook::default();
            book.import_record(record, None, NOW, &context())
                .expect("the template record imports");
            book.entries
                .remove(&node_id)
                .expect("the book holds the template entry")
        };
        let early = template(NOW + 10);
        let late = template(NOW + 3_600);

        let mut reads = Vec::new();
        for size in [1_000_u32, 10_000] {
            let ids: Vec<NodeId> = (0..size)
                .map(|index| {
                    let mut seed = [0x5a; 32];
                    seed[..4].copy_from_slice(&index.to_le_bytes());
                    NodeSecretKey::from_bytes(&seed).public()
                })
                .collect();
            let last = ids.len() - 1;
            // Entry 0 expires early, entry 1 fails, and the last entry is
            // the least recently seen.
            let entry = |index: usize, failure_count: u32| {
                let mut entry = if index == 0 {
                    early.clone()
                } else {
                    late.clone()
                };
                entry.last_seen = NOW - u64::try_from(index).expect("the index fits u64");
                entry.failure_count = failure_count;
                entry
            };
            let mut eviction = EvictionIndex::default();
            for (index, node_id) in ids.iter().enumerate() {
                let failures = if index == 1 {
                    HIGH_DIAL_FAILURE_COUNT
                } else {
                    0
                };
                eviction.insert(*node_id, &entry(index, failures));
            }
            assert_eq!(eviction.len(), ids.len());

            let expired = answer(&eviction, NOW + 100);
            let failing = answer(&eviction, NOW + 5);
            eviction.remove(ids[1], &entry(1, HIGH_DIAL_FAILURE_COUNT));
            eviction.insert(ids[1], &entry(1, 0));
            let ranked = answer(&eviction, NOW + 5);
            assert_eq!(expired, (1, Some(ids[0])));
            assert_eq!(failing, (2, Some(ids[1])));
            assert_eq!(ranked, (3, Some(ids[last])));
            reads.push([expired.0, failing.0, ranked.0]);
        }
        assert_eq!(
            reads[0], reads[1],
            "the reads per answer grew with the book"
        );
    }

    /// A full book evicts unconfirmed relayed records before confirmed ones,
    /// so relays cannot empty the sample snapshot's windows.
    #[test]
    fn relayed_records_cannot_evict_confirmed_entries() {
        let mut book = small_book(2);
        let requester = test_requester();
        // The confirmed entry is the least recently seen.
        let confirmed = signed_record_with(1, service(1), test_addr(1));
        import_hello(&mut book, confirmed.clone(), NOW - 1).expect("a first-party record imports");
        assert_eq!(
            book.sample_peers(32, &[], &[], NOW, requester),
            vec![confirmed.clone()]
        );

        let relay = secret_key().public();
        for index in 2..=5u8 {
            // Each relayed record either replaces the other unconfirmed
            // entry or is evicted itself.
            assert!(matches!(
                book.import_record(
                    signed_record_with(index.into(), service(index.into()), test_addr(index)),
                    Some(relay),
                    NOW,
                    &context(),
                ),
                Ok(ImportOutcome::Added) | Err(DiscoveryBookError::Limit { .. })
            ));
        }
        assert_eq!(book.discovered_len(), 2);
        assert_eq!(
            book.sample_peers(32, &[], &[], NOW, requester),
            vec![confirmed.clone()]
        );

        // A book full of confirmed entries refuses a relayed record, because
        // the record would evict itself.
        let mut full = small_book(1);
        import_confirmed_record(&mut full, confirmed).expect("a first-party record imports");
        let relayed = signed_record_with(6, service(6), test_addr(6));
        let relayed_node_id = relayed.body.node_id();
        assert!(matches!(
            full.import_record(relayed, Some(relay), NOW, &context()),
            Err(DiscoveryBookError::Limit { .. })
        ));
        assert!(full.get(&relayed_node_id).is_none());
    }

    /// disco-18: relayed records never evict confirmed entries. Sybil relays,
    /// each at its quota, send more records than a full production book holds.
    /// Every confirmed entry stays, even the least recently seen, and the book
    /// stays at its limit.
    #[test]
    fn sybil_relays_cannot_evict_confirmed_entries_from_a_full_book() {
        use rayon::prelude::*;

        const CONFIRMED: u8 = 64;
        let mut book = ZakuraDiscoveryBook::default();
        let limits = book.limits;
        let confirmed: Vec<_> = (1..=CONFIRMED)
            .map(|index| {
                let record = long_lived_record_with(1, service(index.into()), test_addr(index));
                import_hello(&mut book, record.clone(), NOW - 1)
                    .expect("a first-party record imports");
                record.body.node_id()
            })
            .collect();

        // Enough relays at quota to replace every entry in the book. Each
        // record is verified before the book takes it, as a relayed batch
        // is, and in parallel, because signatures dominate a debug build.
        let relays = limits.max_records / limits.max_records_per_source + 1;
        let records: Vec<_> = (0..relays * limits.max_records_per_source)
            .into_par_iter()
            .map(|index| {
                let octet = u8::try_from(index % 250 + 1).expect("the octet fits in u8");
                let record = long_lived_record_with(1, service(index), test_addr(octet));
                VerifiedRecord::verify(record, &context()).expect("a sybil record is authentic")
            })
            .collect();
        let mut refused = 0;
        for batch in records.chunks(limits.max_records_per_source) {
            let relay = secret_key().public();
            for record in batch {
                match book.import_verified_record(
                    record.clone(),
                    Some(relay),
                    None,
                    NOW,
                    &context(),
                    &mut Vec::new(),
                ) {
                    Ok(ImportOutcome::Added) => {}
                    Err(DiscoveryBookError::Limit { .. }) => refused += 1,
                    other => panic!("a new relayed record adds or is refused: {other:?}"),
                }
            }
        }

        assert!(refused > 0, "the relays overfilled the book");
        assert_eq!(book.discovered_len(), limits.max_records);
        for node_id in &confirmed {
            assert!(
                book.get(node_id)
                    .is_some_and(ZakuraDiscoveryEntry::is_confirmed),
                "a relayed record evicted a confirmed entry"
            );
        }
    }

    /// A small snapshot is rebuilt when an entry it left out for expiry gets a
    /// new record, so the entry returns to samples within the epoch.
    #[test]
    fn a_renewed_record_rejoins_a_small_snapshot() {
        let mut book = ZakuraDiscoveryBook::default();
        let requester = test_requester();
        let secret = secret_key();
        let mut first = body(&secret);
        first.sequence = 1;
        let first = ZakuraNodeRecord::sign(first, &secret).expect("test record signs");
        import_confirmed_record(&mut book, first).expect("a first-party record imports");

        // The record expires at `NOW + 60`, inside the epoch that starts before `NOW`.
        let later = NOW + 120;
        assert_eq!(
            later / DISCOVERY_DISCLOSURE_EPOCH.as_secs(),
            NOW / DISCOVERY_DISCLOSURE_EPOCH.as_secs()
        );
        assert!(book.sample_peers(32, &[], &[], later, requester).is_empty());

        let mut renewed = body(&secret);
        renewed.sequence = 2;
        renewed.expires_at_unix_secs = later + 60;
        let renewed = ZakuraNodeRecord::sign(renewed, &secret).expect("test record signs");
        assert_eq!(
            book.import_record(renewed.clone(), Some(secret.public()), later, &context())
                .expect("a renewed first-party record imports"),
            ImportOutcome::Updated
        );
        assert_eq!(
            book.sample_peers(32, &[], &[], later, requester),
            vec![renewed]
        );
    }

    /// Each requester's window starts at its own keyed offset, so requesters
    /// see different windows of a book larger than one window.
    #[test]
    fn windows_depend_on_the_requester() {
        let mut book = ZakuraDiscoveryBook::default();
        for index in 1..=4 * MAX_DISCOVERY_RECORDS_PER_RESPONSE {
            let index = u8::try_from(index).expect("128 records fit u8 indices");
            import_confirmed_record(
                &mut book,
                signed_record_with(index.into(), service(index.into()), test_addr(index)),
            )
            .expect("a first-party record imports");
        }
        let windows: HashSet<Vec<NodeId>> = (0..8)
            .map(|_| {
                let mut window: Vec<NodeId> = book
                    .sample_peers(32, &[], &[], NOW, test_requester())
                    .into_iter()
                    .map(|record| record.body.node_id())
                    .collect();
                window.sort_by_key(|node_id| *node_id.as_bytes());
                window
            })
            .collect();
        assert!(windows.len() > 1, "eight requesters share one window");
    }

    /// A configured import limit above one response's records does not widen
    /// a requester's window.
    #[test]
    fn sample_window_never_exceeds_one_response() {
        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_imported_records_per_response: 2 * MAX_DISCOVERY_RECORDS_PER_RESPONSE,
            ..ZakuraDiscoveryBookLimits::default()
        });
        let requester = test_requester();
        for index in 1..=40u8 {
            import_confirmed_record(
                &mut book,
                signed_record_with(index.into(), service(index.into()), test_addr(index)),
            )
            .unwrap();
        }
        let first = book.sample_peers(MAX_DISCOVERY_RECORDS_PER_RESPONSE, &[], &[], NOW, requester);
        assert_eq!(first.len(), MAX_DISCOVERY_RECORDS_PER_RESPONSE);
        let mut exclude: Vec<[u8; 32]> = first
            .iter()
            .map(|record| *record.body.node_id().as_bytes())
            .collect();
        exclude.sort_unstable();
        assert!(book
            .sample_peers(
                MAX_DISCOVERY_RECORDS_PER_RESPONSE,
                &[],
                &exclude,
                NOW,
                requester,
            )
            .is_empty());
    }

    #[test]
    fn discovery_book_samples_are_bounded_excluded_and_service_filtered() {
        let mut book = ZakuraDiscoveryBook::default();
        let wanted = service(1);
        let other = service(2);
        let matching_a = signed_record_with(1, wanted.clone(), test_addr(1));
        let matching_b = signed_record_with(2, wanted.clone(), test_addr(2));
        let matching_c = signed_record_with(3, wanted.clone(), test_addr(3));
        let non_matching = signed_record_with(4, other, test_addr(4));
        let excluded = matching_a.body.node_id();
        import_confirmed_record(&mut book, matching_a).unwrap();
        import_confirmed_record(&mut book, matching_b).unwrap();
        import_confirmed_record(&mut book, matching_c).unwrap();
        import_confirmed_record(&mut book, non_matching).unwrap();

        let sample = book.sample_peers(
            1,
            std::slice::from_ref(&wanted),
            &[*excluded.as_bytes()],
            NOW,
            test_requester(),
        );
        let sample_ids: HashSet<_> = sample.iter().map(|record| record.body.node_id()).collect();

        assert_eq!(sample.len(), 1);
        assert!(!sample_ids.contains(&excluded));
        assert!(sample
            .iter()
            .all(|record| record.body.services.contains(&wanted)));
    }

    #[test]
    fn discovery_book_samples_skip_expired_records() {
        let mut book = ZakuraDiscoveryBook::default();
        let record = signed_record_with(1, service(1), test_addr(1));
        import_confirmed_record(&mut book, record).unwrap();

        let sample = book.sample_peers(10, &[], &[], NOW + 61, test_requester());

        assert!(sample.is_empty());
    }

    #[test]
    fn discovery_book_dial_metadata_updates_candidates_without_blacklisting() {
        let mut book = ZakuraDiscoveryBook::default();
        let preferred = signed_record_with(1, service(1), test_addr(1));
        let failed = signed_record_with(2, service(1), test_addr(2));
        let failed_id = failed.body.node_id();
        let preferred_id = preferred.body.node_id();

        import_confirmed_record(&mut book, failed.clone()).unwrap();
        import_confirmed_record(&mut book, preferred.clone()).unwrap();
        book.mark_dial_attempt(&failed_id, NOW);
        book.mark_dial_failure(&failed_id, NOW);
        book.mark_dial_success(&preferred_id, Some(test_addr(1)), NOW + 1);

        let mut rng = StdRng::seed_from_u64(7);
        let candidates = book.dial_candidates(
            10,
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW + 1,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut rng,
        );
        assert_eq!(candidates, vec![candidate_for(&preferred, false)]);
        assert_eq!(book.get(&failed_id).unwrap().failure_count(), 1);

        let candidates = book.dial_candidates(
            10,
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW + 60,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut rng,
        );
        assert_eq!(
            candidates,
            vec![
                candidate_for(&preferred, false),
                candidate_for(&failed, false)
            ]
        );
    }

    #[test]
    fn discovery_book_randomizes_comparable_non_static_dial_candidates() {
        let mut book = ZakuraDiscoveryBook::default();
        let records = (1u8..=32)
            .map(|index| signed_record_with(index.into(), service(1), test_addr(index)))
            .collect::<Vec<_>>();

        for record in &records {
            import_confirmed_record(&mut book, record.clone()).expect("test record imports");
        }

        let mut deterministic = records
            .iter()
            .map(|record| candidate_for(record, false))
            .collect::<Vec<_>>();
        deterministic.sort_by_key(|candidate| node_id_sort_key(&candidate.node_id));

        let mut rng = StdRng::seed_from_u64(11);
        let sampled = book.dial_candidates(
            records.len(),
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut rng,
        );
        let mut other_rng = StdRng::seed_from_u64(12);
        let other_sampled = book.dial_candidates(
            records.len(),
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut other_rng,
        );

        let sampled_ids: HashSet<_> = sampled.iter().map(|candidate| candidate.node_id).collect();
        assert_eq!(sampled_ids.len(), records.len());
        assert_eq!(
            sampled_ids,
            deterministic
                .iter()
                .map(|candidate| candidate.node_id)
                .collect::<HashSet<_>>()
        );
        assert_ne!(sampled, deterministic);
        assert_ne!(sampled, other_sampled);
    }

    #[test]
    fn discovery_book_dial_backoff_uses_configured_bounds() {
        let mut book = ZakuraDiscoveryBook::default();
        let failed = signed_record_with(1, service(1), test_addr(1));
        let failed_id = failed.body.node_id();

        import_confirmed_record(&mut book, failed.clone()).unwrap();
        book.mark_dial_attempt(&failed_id, NOW);
        book.mark_dial_failure(&failed_id, NOW);

        assert!(book
            .dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW + 29,
                (Duration::from_secs(30), Duration::from_secs(300)),
                &mut StdRng::seed_from_u64(7),
            )
            .is_empty());
        let mut rng = StdRng::seed_from_u64(7);
        assert_eq!(
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW + 30,
                (Duration::from_secs(30), Duration::from_secs(300)),
                &mut rng,
            ),
            vec![candidate_for(&failed, false)]
        );
    }

    #[test]
    fn dial_target_follows_a_record_through_backoff_and_expiry() {
        let dial_backoff = (Duration::from_secs(30), Duration::from_secs(300));
        let mut book = ZakuraDiscoveryBook::default();
        let record = signed_record_with(1, service(1), test_addr(1));
        let node_id = record.body.node_id();
        assert_eq!(
            book.dial_target(&node_id, NOW, dial_backoff),
            DialTarget::Unknown
        );

        import_confirmed_record(&mut book, record.clone()).unwrap();
        let dialable = DialTarget::Dialable(candidate_for(&record, false));
        assert_eq!(book.dial_target(&node_id, NOW, dial_backoff), dialable);

        book.mark_dial_attempt(&node_id, NOW);
        book.mark_dial_failure(&node_id, NOW);
        assert_eq!(
            book.dial_target(&node_id, NOW + 29, dial_backoff),
            DialTarget::InBackoff
        );
        assert_eq!(book.dial_target(&node_id, NOW + 30, dial_backoff), dialable);

        let expired = record.body.expires_at_unix_secs + 1;
        assert_eq!(
            book.dial_target(&node_id, expired, dial_backoff),
            DialTarget::Unknown
        );
    }

    #[test]
    fn dial_target_offers_a_static_candidate_unless_a_record_supersedes_it() {
        let dial_backoff = (Duration::from_secs(30), Duration::from_secs(300));
        let mut book = ZakuraDiscoveryBook::default();
        let static_id = NodeSecretKey::generate().public();
        book.insert_static_candidate(NodeAddr::with_addrs(static_id, vec![test_addr(2)]), NOW)
            .unwrap();
        assert_eq!(
            book.dial_target(&static_id, NOW, dial_backoff),
            DialTarget::Dialable(ZakuraDiscoveryDialCandidate {
                node_id: static_id,
                direct_addrs: vec![test_addr(2)],
                is_static: true,
            })
        );
        book.mark_dial_attempt(&static_id, NOW);
        book.mark_alpn_mismatch(&static_id, NOW);
        assert_eq!(
            book.dial_target(&static_id, NOW + 1, dial_backoff),
            DialTarget::InBackoff
        );

        let record = signed_record_with(1, service(1), test_addr(1));
        let record_id = record.body.node_id();
        book.insert_static_candidate(NodeAddr::with_addrs(record_id, vec![test_addr(3)]), NOW)
            .unwrap();
        import_confirmed_record(&mut book, record).unwrap();
        let DialTarget::Dialable(candidate) = book.dial_target(&record_id, NOW, dial_backoff)
        else {
            panic!("a fresh confirmed record is dialable");
        };
        assert_eq!(candidate.direct_addrs, vec![test_addr(1)]);
    }

    // V12 F-305594: an ALPN mismatch used to count as an ordinary failure on
    // the node, so a record rotated to a fresh address became dialable after
    // 60 s. The node now waits out the ten-minute floor whatever it advertises.
    #[test]
    fn discovery_book_alpn_backoff_survives_an_address_rotation() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret_key = secret_key();
        let record_at = |sequence, addr| {
            let mut body = body(&secret_key);
            body.sequence = sequence;
            body.direct_addrs = vec![addr];
            body.services = vec![service(1)];
            body.expires_at_unix_secs = NOW + DEFAULT_DISCOVERY_MAX_RECORD_TTL.as_secs();
            ZakuraNodeRecord::sign(body, &secret_key).expect("test record signs")
        };
        let first = record_at(1, test_addr(1));
        let node_id = first.body.node_id();
        import_confirmed_record(&mut book, first).unwrap();
        book.mark_dial_attempt(&node_id, NOW);
        book.mark_alpn_mismatch(&node_id, NOW);

        let rotated = record_at(2, test_addr(2));
        assert_eq!(
            import_confirmed_record(&mut book, rotated.clone()).unwrap(),
            ImportOutcome::Updated
        );

        let candidates_at = |book: &ZakuraDiscoveryBook, now: u64| {
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                now,
                (Duration::from_secs(60), Duration::from_secs(3_600)),
                &mut StdRng::seed_from_u64(7),
            )
        };
        let floor = ZAKURA_ALPN_MISMATCH_BACKOFF.as_secs();
        assert!(candidates_at(&book, NOW + 61).is_empty());
        assert!(candidates_at(&book, NOW + floor - 1).is_empty());
        assert_eq!(
            candidates_at(&book, NOW + floor),
            vec![candidate_for(&rotated, false)]
        );
    }

    #[test]
    fn discovery_book_short_lived_exchange_backoff_is_non_punitive() {
        let mut book = ZakuraDiscoveryBook::default();
        let exchanged = signed_record_with(1, service(1), test_addr(1));
        let exchanged_id = exchanged.body.node_id();

        import_confirmed_record(&mut book, exchanged.clone()).unwrap();
        book.mark_dial_success(&exchanged_id, Some(test_addr(1)), NOW);
        book.mark_short_lived_exchange(&exchanged_id, NOW);

        let entry = book.get(&exchanged_id).unwrap();
        assert_eq!(entry.failure_count(), 0);
        assert_eq!(entry.last_short_lived_exchange(), Some(NOW));

        assert!(book
            .dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW + 29,
                (Duration::from_secs(30), Duration::from_secs(300)),
                &mut StdRng::seed_from_u64(7),
            )
            .is_empty());
        assert_eq!(
            book.dial_candidates(
                10,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW + 30,
                (Duration::from_secs(30), Duration::from_secs(300)),
                &mut StdRng::seed_from_u64(7),
            ),
            vec![candidate_for(&exchanged, false)]
        );
    }

    #[test]
    fn discovery_book_services_and_persistence_hooks_revalidate_records() {
        let mut book = ZakuraDiscoveryBook::default();
        let record = signed_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        import_confirmed_record(&mut book, record.clone()).unwrap();
        book.mark_dial_success(&node_id, Some(test_addr(9)), NOW);
        book.mark_dial_attempt(&node_id, NOW + 1);
        book.mark_dial_failure(&node_id, NOW + 1);

        let mut persisted = book.persisted_entries();
        persisted.push(ZakuraDiscoveryPersistedEntry {
            record: {
                let mut invalid = record.clone();
                invalid.body.sequence += 1;
                invalid
            },
            source: None,
            is_static: false,
            last_seen: NOW,
            last_dial_attempt: None,
            last_success: None,
            confirmed_addrs: Vec::new(),
            dialed_addrs: Vec::new(),
            failure_count: 0,
        });

        let mut reloaded = ZakuraDiscoveryBook::default();
        let outcome = reloaded.import_persisted_entries(persisted, NOW, &context());

        assert_eq!(outcome.added, 1);
        assert_eq!(outcome.rejected, 1);
        let reloaded_entry = reloaded
            .get(&node_id)
            .expect("valid persisted entry reloads");
        assert_eq!(reloaded_entry.record(), &record);
        assert_eq!(reloaded_entry.last_dial_attempt(), Some(NOW + 1));
        assert_eq!(reloaded_entry.failure_count(), 1);
        assert_eq!(
            reloaded_entry.confirmed_addrs(),
            record.body.direct_addrs.as_slice(),
            "confirmation must survive a persistence round-trip"
        );
        assert_eq!(
            reloaded_entry.dialed_addrs(),
            &[test_addr(9)],
            "the dialed address must survive a persistence round-trip"
        );
    }

    /// A book saved to its file reloads with its dial history, and the reload
    /// still re-verifies every record.
    #[test]
    fn discovery_book_file_round_trip_restores_dial_history() {
        use super::super::book_file::DiscoveryBookFile;

        let mut book = ZakuraDiscoveryBook::default();
        let record = signed_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        import_confirmed_record(&mut book, record.clone()).unwrap();
        book.mark_dial_success(&node_id, Some(test_addr(9)), NOW);

        let dir = tempfile::tempdir().unwrap();
        let file = DiscoveryBookFile::new(dir.path().join("book"));
        assert!(file.load().is_empty(), "a missing file loads as empty");
        file.store(book.persisted_entries(), NOW).unwrap();

        let mut reloaded = ZakuraDiscoveryBook::default();
        let outcome = reloaded.import_persisted_entries(file.load(), NOW, &context());
        assert_eq!(outcome.added, 1);
        let entry = reloaded.get(&node_id).expect("the saved peer reloads");
        assert_eq!(entry.record(), &record);
        assert_eq!(entry.last_success(), Some(NOW));
        assert_eq!(entry.dialed_addrs(), &[test_addr(9)]);

        // A record altered on disk fails its signature check on reload.
        let mut tampered = book.persisted_entries();
        tampered[0].record.body.sequence += 1;
        file.store(tampered, NOW).unwrap();
        let mut reloaded = ZakuraDiscoveryBook::default();
        let outcome = reloaded.import_persisted_entries(file.load(), NOW, &context());
        assert_eq!((outcome.added, outcome.rejected), (0, 1));
    }

    #[test]
    fn restoring_a_saved_peer_preserves_a_newer_live_sighting() {
        let mut book = ZakuraDiscoveryBook::default();
        let record = signed_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        import_hello(&mut book, record.clone(), NOW).unwrap();
        let saved = book.persisted_entries();

        let later = NOW + 1;
        let mut reloaded = ZakuraDiscoveryBook::default();
        import_hello(&mut reloaded, record, later).unwrap();
        let outcome = reloaded.import_persisted_entries(saved, later, &context());

        assert_eq!(outcome.metadata_updated, 1);
        assert_eq!(reloaded.get(&node_id).unwrap().last_seen(), later);
    }

    /// The saver asks the book for only the entries the file keeps. That
    /// selection is the one the file makes from a copy of the whole book:
    /// live entries, the most recent successful dial first, then node ID
    /// order, cut to the limit.
    #[test]
    fn the_book_selects_the_entries_its_file_keeps() {
        use super::super::book_file::DiscoveryBookFile;

        let mut book = ZakuraDiscoveryBook::default();
        let mut ids = Vec::new();
        for index in 1..=6u8 {
            let record = signed_record_with(1, service(1), test_addr(index));
            ids.push(record.body.node_id());
            import_confirmed_record(&mut book, record).unwrap();
        }
        book.mark_dial_success(&ids[2], None, NOW - 10);
        book.mark_dial_success(&ids[4], None, NOW - 5);
        // An expired record is not kept, however recent its success.
        let mut expiring = body(&secret_key());
        expiring.direct_addrs = vec![test_addr(7)];
        expiring.expires_at_unix_secs = NOW + 1;
        let secret = secret_key();
        expiring.keys = secret.key_list().clone();
        let expiring = ZakuraNodeRecord::sign(expiring, &secret).unwrap();
        let expired_id = expiring.body.node_id();
        import_confirmed_record(&mut book, expiring).unwrap();
        book.mark_dial_success(&expired_id, None, NOW);
        let later = NOW + 2;

        let node_ids = |entries: &[ZakuraDiscoveryPersistedEntry]| -> Vec<NodeId> {
            entries
                .iter()
                .map(|entry| entry.record.body.node_id())
                .collect()
        };
        let dir = tempfile::tempdir().unwrap();
        let file = DiscoveryBookFile::new(dir.path().join("book"));
        file.store(book.persisted_entries(), later).unwrap();
        let from_file = node_ids(&file.load());
        assert_eq!(from_file.len(), 6);
        assert_eq!(from_file[..2], [ids[4], ids[2]]);
        assert!(!from_file.contains(&expired_id));

        assert_eq!(node_ids(&book.entries_to_persist(later, 6)), from_file);
        assert_eq!(
            node_ids(&book.entries_to_persist(later, 3)),
            from_file[..3],
            "a smaller limit keeps the first of the same order"
        );
        assert!(book.entries_to_persist(later, 0).is_empty());
    }

    /// The file keeps the most recently successful peers, stores static peers as
    /// ordinary peers, and a run with nothing to save keeps the previous file.
    #[test]
    fn discovery_book_file_keeps_useful_entries_and_the_previous_file() {
        use super::super::{book_file::DiscoveryBookFile, wire::MAX_PERSISTED_DISCOVERY_ENTRIES};

        let entry =
            |index: u8, last_success: Option<u64>, is_static: bool| ZakuraDiscoveryPersistedEntry {
                record: signed_record_with(1, service(1), test_addr(index)),
                source: None,
                is_static,
                last_seen: NOW,
                last_dial_attempt: None,
                last_success,
                confirmed_addrs: Vec::new(),
                dialed_addrs: Vec::new(),
                failure_count: 0,
            };
        let dir = tempfile::tempdir().unwrap();
        let file = DiscoveryBookFile::new(dir.path().join("book"));

        let mut entries: Vec<_> = (0..MAX_PERSISTED_DISCOVERY_ENTRIES)
            .map(|_| entry(1, None, false))
            .collect();
        let recent = entry(2, Some(NOW), false);
        let bootstrap = entry(3, Some(NOW + 1), true);
        entries.push(recent.clone());
        entries.push(bootstrap.clone());
        // These historical successes must not displace live, never-dialed peers.
        let mut expired = entry(4, Some(NOW + 2), false);
        expired.record.body.expires_at_unix_secs = NOW - 1;
        entries.extend(vec![expired; MAX_PERSISTED_DISCOVERY_ENTRIES]);
        file.store(entries, NOW).unwrap();

        let saved = file.load();
        assert_eq!(saved.len(), MAX_PERSISTED_DISCOVERY_ENTRIES);
        assert_eq!(
            saved[0],
            ZakuraDiscoveryPersistedEntry {
                is_static: false,
                ..bootstrap
            },
            "the most recent success is kept first, as an ordinary entry"
        );
        assert_eq!(saved[1], recent);

        file.store(Vec::new(), NOW).unwrap();
        assert_eq!(
            file.load().len(),
            MAX_PERSISTED_DISCOVERY_ENTRIES,
            "a run with nothing to save keeps the previous file"
        );

        std::fs::write(dir.path().join("book"), b"not a discovery book").unwrap();
        assert!(file.load().is_empty(), "an undecodable file loads as empty");
    }

    /// Decoding a book file enforces its entry cap and rejects trailing bytes.
    #[test]
    fn discovery_book_file_decoding_is_bounded() {
        use super::super::wire::{decode_persisted_entries, encode_persisted_entries};

        let mut book = ZakuraDiscoveryBook::default();
        for index in 1..=2 {
            import_confirmed_record(
                &mut book,
                signed_record_with(1, service(1), test_addr(index)),
            )
            .unwrap();
        }
        let entries = book.persisted_entries();
        assert!(encode_persisted_entries(&entries, 1).is_err());

        let bytes = encode_persisted_entries(&entries, 2).unwrap();
        assert_eq!(decode_persisted_entries(&bytes, 2).unwrap(), entries);
        let mut configured = entries.clone();
        configured[0].is_static = true;
        assert_eq!(
            encode_persisted_entries(&configured, 2).unwrap(),
            bytes,
            "the file format cannot convey static trust"
        );
        assert!(decode_persisted_entries(&bytes, 1).is_err());

        let mut trailing = bytes;
        trailing.push(0);
        assert!(decode_persisted_entries(&trailing, 2).is_err());
    }

    #[test]
    fn self_record_includes_local_node_addresses_services_and_verifies() {
        let secret = secret_key();
        let node_id = secret.public();
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(
                secret,
                vec![test_addr(42)],
                vec![
                    ZakuraServiceId::legacy_requests(),
                    ZakuraServiceId::discovery(),
                ],
            ),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );

        let record = handle.current_self_record();

        assert_eq!(record.body.node_id(), node_id);
        assert_eq!(record.body.direct_addrs, vec![test_addr(42)]);
        assert_eq!(
            record.body.services,
            vec![
                ZakuraServiceId::discovery(),
                ZakuraServiceId::legacy_requests()
            ]
        );
        record.verify(&context()).expect("self-record verifies");
    }

    #[test]
    fn startup_rejects_more_advertised_services_than_a_record_carries() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        // Custom ids sort ahead of the built-ins, so truncation would drop built-ins.
        let mut services = crate::zakura::discovery::default_advertised_services();
        let custom = MAX_SERVICES_PER_RECORD + 1 - services.len();
        services.extend((0..custom).map(|index| {
            ZakuraServiceId::new(format!("valar.custom.{index}.v1")).expect("valid service id")
        }));

        let Err(error) = ZakuraDiscoveryHandle::new_at(
            local_config_with(secret_key(), vec![test_addr(43)], services.clone()),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
            NOW,
        ) else {
            panic!("an oversized service list fails startup");
        };
        assert!(matches!(
            error,
            DiscoveryWireError::TooManyAdvertisedServices { actual, max: MAX_SERVICES_PER_RECORD }
                if actual == MAX_SERVICES_PER_RECORD + 1
        ));

        // Duplicates do not count against the limit.
        services.pop();
        services.push(services[0].clone());
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(secret_key(), vec![test_addr(43)], services),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );
        assert_eq!(
            handle.current_self_record().body.services.len(),
            MAX_SERVICES_PER_RECORD
        );
    }

    #[tokio::test]
    async fn self_record_for_gossip_refreshes_before_expiry() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let config = ZakuraDiscoveryConfig {
            record_ttl: Duration::from_secs(60),
            refresh_interval: Duration::from_secs(10),
            ..ZakuraDiscoveryConfig::default()
        };
        let handle = discovery_handle_at_with_sequence(
            local_config_with(secret_key(), vec![test_addr(43)], vec![service(1)]),
            config,
            connected_rx,
            NOW,
            100,
        );
        let initial = handle.current_self_record();

        let still_current = handle
            .current_self_record_for_gossip_at(NOW + 49, 101)
            .await
            .expect("current self-record remains valid past the refresh window");
        assert_eq!(still_current, initial);

        let refreshed = handle
            .current_self_record_for_gossip_at(NOW + 50, 102)
            .await
            .expect("self-record refresh signs");
        assert!(refreshed.body.sequence > initial.body.sequence);
        assert_eq!(refreshed.body.expires_at_unix_secs, NOW + 110);
        assert_eq!(handle.current_self_record(), refreshed);
    }

    #[test]
    fn derived_sequence_does_not_regress_after_restart() {
        let secret = secret_key();
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let first = discovery_handle_at(
            local_config_with(secret.clone(), vec![test_addr(44)], vec![service(1)]),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let restarted = discovery_handle_at(
            local_config_with(secret, vec![test_addr(44)], vec![service(1)]),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW + 1,
        );

        assert!(
            restarted.current_self_record().body.sequence
                > first.current_self_record().body.sequence
        );
        assert_eq!(
            restarted.current_self_record().body.node_id(),
            first.current_self_record().body.node_id()
        );
    }

    /// A restart after a backward clock step still authors a newer record,
    /// because the handle stores every sequence it authors, including refreshes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_restart_after_a_clock_rollback_authors_a_newer_record() {
        let dir = tempfile::tempdir().unwrap();
        let file = || AuthoredSequenceFile::new(dir.path().join("sequence"));
        let secret = secret_key();
        let config = ZakuraDiscoveryConfig {
            record_ttl: Duration::from_secs(60),
            refresh_interval: Duration::from_secs(10),
            ..ZakuraDiscoveryConfig::default()
        };
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let mut local = local_config_with(secret.clone(), vec![test_addr(44)], vec![service(1)]);
        local.last_authored_sequence = file().load();
        let first =
            discovery_handle_at_with_sequence(local, config.clone(), connected_rx, NOW, 1_000)
                .with_sequence_file(file());
        assert_eq!(file().load(), Some(1_000), "the startup record is stored");
        let refreshed = first
            .current_self_record_for_gossip_at(NOW + 50, 2_000)
            .await
            .expect("self-record refresh signs");
        assert_eq!(file().load(), Some(refreshed.body.sequence));

        // The clock went back past both records, and the node now advertises
        // a new address.
        let mut local = local_config_with(secret, vec![test_addr(45)], vec![service(1)]);
        local.last_authored_sequence = file().load();
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let restarted =
            discovery_handle_at_with_sequence(local, config, connected_rx, NOW - 3_600, 500)
                .with_sequence_file(file());
        let restarted_record = restarted.current_self_record();
        assert!(restarted_record.body.sequence > refreshed.body.sequence);
        assert_eq!(restarted_record.body.direct_addrs, vec![test_addr(45)]);
        assert_eq!(file().load(), Some(restarted_record.body.sequence));
    }

    #[test]
    fn persisted_sequence_seed_makes_fast_restart_record_newer() {
        let secret = secret_key();
        let same_unix_second = NOW;
        let same_sequence_tick = 10_000_000_000;
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let first = discovery_handle_at_with_sequence(
            local_config_with(secret.clone(), vec![test_addr(44)], vec![service(1)]),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            same_unix_second,
            same_sequence_tick,
        );
        let first_record = first.current_self_record();

        let mut restarted_config = local_config_with(secret, vec![test_addr(45)], vec![service(2)]);
        restarted_config.last_authored_sequence = Some(first_record.body.sequence);
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let restarted = discovery_handle_at_with_sequence(
            restarted_config,
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            same_unix_second,
            same_sequence_tick,
        );
        let restarted_record = restarted.current_self_record();

        assert_eq!(restarted_record.body.node_id(), first_record.body.node_id());
        assert!(restarted_record.body.sequence > first_record.body.sequence);
        assert_eq!(restarted_record.body.direct_addrs, vec![test_addr(45)]);
        assert_eq!(restarted_record.body.services, vec![service(2)]);
    }

    /// The addresses a node lists, as its self-record carries them on the
    /// network `network_id` names.
    fn self_record_addrs(network_id: ZakuraNetworkId) -> Vec<SocketAddr> {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            ZakuraDiscoveryLocalConfig {
                network_id,
                ..local_config_with(
                    secret_key(),
                    vec![
                        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233),
                        SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8233),
                        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8233),
                        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 8233),
                        test_addr(45),
                    ],
                    vec![service(1)],
                )
            },
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );
        handle.current_self_record().body.direct_addrs.clone()
    }

    #[test]
    fn self_record_filters_non_routable_direct_addresses() {
        assert_eq!(
            self_record_addrs(ZakuraNetworkId::Mainnet),
            vec![test_addr(45)]
        );
    }

    #[test]
    fn regtest_self_record_keeps_local_direct_addresses() {
        let mut expected = vec![
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233),
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8233),
            test_addr(45),
        ];
        expected.sort_unstable();

        assert_eq!(self_record_addrs(ZakuraNetworkId::Regtest), expected);
    }

    #[tokio::test]
    async fn active_services_follow_supervisor_watch_connect_and_disconnect() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);
        handle
            .import_connected_peer_record(record, node_id, None)
            .await
            .expect("connected self-record imports");

        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(9)])
        );

        connected_tx.send_replace(Vec::new());
        assert_eq!(handle.active_services(node_id).await, None);
    }

    #[tokio::test]
    async fn active_services_drop_connected_hello_absent_from_supervisor_watch() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        handle
            .import_connected_peer_record(record, node_id, None)
            .await
            .expect("connected self-record imports");
        assert_eq!(handle.active_services(node_id).await, None);
        // The hint was pruned, not hidden: connecting the peer later does not reveal it.
        connected_tx.send_replace(vec![peer_id_for(node_id)]);
        assert_eq!(handle.active_services(node_id).await, None);
    }

    #[tokio::test]
    async fn gossiped_service_record_does_not_create_active_services() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();

        handle
            .import_peer_records([record], None)
            .await
            .expect("authentic test records import");
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        assert_eq!(handle.active_services(node_id).await, None);
    }

    #[tokio::test]
    async fn connected_services_import_creates_and_updates_first_party_live_summary() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let node_id = secret_key().public();
        let now = current_unix_secs();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        let first_summary = DiscoveryServiceSummary {
            peer_exchange_slots_free: 1,
            ..discovery_summary()
        };
        handle
            .import_connected_peer_services_at(
                first_party_services(
                    node_id,
                    u64::MAX,
                    vec![ServiceSummaryEnvelope::discovery(&first_summary)
                        .expect("test discovery summary encodes")],
                ),
                node_id,
                now,
            )
            .await
            .expect("first-party services import");

        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![ZakuraServiceId::discovery()])
        );
        let cached = handle
            .live_service_summaries_at(node_id, now)
            .await
            .expect("live summary entry exists");
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].observed_at_unix_secs, now);
        assert_eq!(
            cached[0].expires_at_unix_secs,
            now + DEFAULT_LIVE_SERVICE_SUMMARY_TTL.as_secs()
        );
        assert_eq!(
            cached[0].summary,
            ZakuraLiveServiceSummary::Discovery(first_summary)
        );

        let updated_summary = DiscoveryServiceSummary {
            peer_exchange_slots_free: 9,
            ..discovery_summary()
        };
        handle
            .import_connected_peer_services_at(
                first_party_services(
                    node_id,
                    now + 10,
                    vec![ServiceSummaryEnvelope::discovery(&updated_summary)
                        .expect("test discovery summary encodes")],
                ),
                node_id,
                now + 1,
            )
            .await
            .expect("newer first-party services update");

        let cached = handle
            .live_service_summaries_at(node_id, now + 1)
            .await
            .expect("updated live summary entry exists");
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].observed_at_unix_secs, now + 1);
        assert_eq!(cached[0].expires_at_unix_secs, now + 10);
        assert_eq!(
            cached[0].summary,
            ZakuraLiveServiceSummary::Discovery(updated_summary)
        );
    }

    #[tokio::test]
    async fn connected_services_tolerate_clock_skew_with_a_local_receipt_ttl() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let node_id = secret_key().public();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        handle
            .import_connected_peer_services_at(
                first_party_services(
                    node_id,
                    NOW - 1,
                    vec![ServiceSummaryEnvelope::discovery(&discovery_summary())
                        .expect("test discovery summary encodes")],
                ),
                node_id,
                NOW,
            )
            .await
            .expect("a live first-party summary inside the clock-skew window imports");
        let cached = handle
            .live_service_summaries_at(node_id, NOW)
            .await
            .expect("clock-skew-tolerant summary remains live");
        assert_eq!(
            cached[0].expires_at_unix_secs,
            NOW + DEFAULT_LIVE_SERVICE_SUMMARY_TTL.as_secs()
        );

        handle
            .import_connected_peer_services_at(
                first_party_services(
                    node_id,
                    NOW - DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE.as_secs() - 1,
                    vec![ServiceSummaryEnvelope::discovery(&discovery_summary())
                        .expect("test discovery summary encodes")],
                ),
                node_id,
                NOW,
            )
            .await
            .expect("a stale live summary is ignored without rejecting the connection");
        assert!(handle
            .live_service_summaries_at(node_id, NOW)
            .await
            .is_none());
    }

    #[tokio::test]
    async fn connected_services_mismatched_node_id_rejected_without_live_summary() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let peer_node_id = secret_key().public();
        let claimed_node_id = secret_key().public();
        connected_tx.send_replace(vec![peer_id_for(peer_node_id)]);

        let error = handle
            .import_connected_peer_services_at(
                first_party_services(
                    claimed_node_id,
                    NOW + 30,
                    vec![ServiceSummaryEnvelope::discovery(&discovery_summary())
                        .expect("test discovery summary encodes")],
                ),
                peer_node_id,
                NOW,
            )
            .await
            .expect_err("mismatched services are rejected");

        assert!(matches!(
            error,
            DiscoveryWireError::MismatchedNodeId {
                field: "services node id"
            }
        ));
        assert_eq!(
            handle.live_service_summaries_at(peer_node_id, NOW).await,
            None
        );
        assert_eq!(
            handle.live_service_summaries_at(claimed_node_id, NOW).await,
            None
        );
    }

    #[tokio::test]
    async fn peers_response_and_gossiped_record_do_not_create_live_summary() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(9), test_addr(9));
        let node_id = record.body.node_id();
        let message = DiscoveryMessage::Peers {
            records: vec![record],
        };
        let encoded = message.encode().expect("test peers response encodes");
        let DiscoveryMessage::Peers { records } =
            DiscoveryMessage::decode(&encoded).expect("test peers response decodes")
        else {
            panic!("PEERS response decoded as a different message");
        };

        handle
            .import_peer_records(records, None)
            .await
            .expect("authentic test records import");
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        assert_eq!(handle.live_service_summaries_at(node_id, NOW).await, None);
        assert_eq!(handle.active_services(node_id).await, None);
        assert!(handle.record_for(node_id).await.is_some());
    }

    #[tokio::test]
    async fn active_services_prefer_latest_connected_hello_over_book_record() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let active_record = runtime_record_with_secret(&secret, 1, service(1), test_addr(1));
        let stale_book_record = runtime_record_with_secret(&secret, 2, service(2), test_addr(2));
        let node_id = active_record.body.node_id();

        handle
            .import_connected_peer_record(active_record, node_id, None)
            .await
            .expect("connected self-record imports");
        import_one_peer_record(&handle, stale_book_record, Some(secret_key().public())).await;
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(1)])
        );
    }

    /// A `Hello` identical to the stored record, in the book or only in the
    /// live service hints, skips verification and needs no verification slot.
    /// A changed record waits for a slot.
    #[tokio::test]
    async fn identical_hello_skips_verification() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let stored = runtime_record_with_secret(&secret, 1, service(1), test_addr(1));
        let newer = runtime_record_with_secret(&secret, 2, service(1), test_addr(1));
        let node_id = stored.body.node_id();
        let addressless_secret = secret_key();
        let addressless =
            runtime_record_with_secret_and_addrs(&addressless_secret, 1, service(2), Vec::new());
        let addressless_node_id = addressless.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id), peer_id_for(addressless_node_id)]);
        handle
            .import_connected_peer_record(stored.clone(), node_id, None)
            .await
            .expect("the first hello imports");
        assert!(matches!(
            handle
                .import_connected_peer_record(addressless.clone(), addressless_node_id, None)
                .await,
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));

        let held = handle.hold_verify_slots();
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(5),
                handle.import_connected_peer_record(stored, node_id, None),
            )
            .await
            .expect("an identical hello needs no verification slot")
            .expect("an identical hello imports"),
            ImportOutcome::MetadataUpdated
        );
        assert!(matches!(
            tokio::time::timeout(
                Duration::from_secs(5),
                handle.import_connected_peer_record(addressless, addressless_node_id, None),
            )
            .await
            .expect("an identical addressless hello needs no verification slot"),
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));
        let waiting = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .import_connected_peer_record(newer, node_id, None)
                    .await
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !waiting.is_finished(),
            "a changed hello waits for a verification slot"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), handle.record_for(node_id))
                .await
                .is_ok(),
            "a hello waiting for a slot does not hold the discovery lock"
        );

        drop(held);
        assert_eq!(
            waiting
                .await
                .expect("the import task does not panic")
                .expect("a changed hello imports once a slot is free"),
            ImportOutcome::Updated
        );
    }

    /// disco-7: a `Hello` with an oversized body or the wrong network, chain,
    /// or protocol fails before its signature. The signature check runs only
    /// under a verification slot, so with every slot held each `Hello` must
    /// finish with zero signature checks. A tampered signature changes no
    /// verdict, and each verdict disconnects as `InvalidSignature` does.
    #[tokio::test]
    async fn hello_context_checks_run_before_the_signature() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let hello = |edit: fn(&mut ZakuraNodeRecordBody)| {
            let mut record = runtime_record_with_secret(&secret, 1, service(1), test_addr(1));
            edit(&mut record.body);
            let mut record = ZakuraNodeRecord::sign(record.body, &secret)
                .expect("the bounds hold on every signed body");
            // Tampering after signing leaves only the signature check to fail.
            record.signature[0] ^= 1;
            record
        };
        let wrong_network = hello(|body| body.network_id = ZakuraNetworkId::Mainnet);
        let wrong_chain = hello(|body| body.chain_id[0] ^= 1);
        let incompatible = hello(|body| {
            body.zakura_protocol_min = u16::MAX;
            body.zakura_protocol_max = u16::MAX;
        });
        let mut oversized = hello(|_| {});
        oversized.body.services = vec![service(1); MAX_SERVICES_PER_RECORD + 1];
        let cases = [
            (wrong_network, DiscoveryRecordError::WrongNetwork),
            (wrong_chain, DiscoveryRecordError::WrongChain),
            (incompatible, DiscoveryRecordError::IncompatibleProtocol),
            (
                oversized,
                DiscoveryRecordError::Wire(DiscoveryWireError::OversizedPayload {
                    actual: MAX_SERVICES_PER_RECORD + 1,
                    max: MAX_SERVICES_PER_RECORD,
                }),
            ),
        ];

        let held = handle.hold_verify_slots();
        for (record, expected) in cases {
            let node_id = record.body.node_id();
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                handle.import_connected_peer_record(record, node_id, None),
            )
            .await
            .expect("a hello that fails a context check needs no verification slot")
            .expect_err("a hello that fails a context check never imports");
            // The error types have no `PartialEq`, and each variant has its own message.
            assert_eq!(error.to_string(), expected.to_string());
            assert_eq!(hello_verdict(&error), RecordVerdict::Disconnect);
        }
        drop(held);
    }

    #[tokio::test]
    async fn active_services_ignore_stale_and_equal_sequence_conflicting_hellos() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let newer = runtime_record_with_secret(&secret, 2, service(2), test_addr(2));
        let older = runtime_record_with_secret(&secret, 1, service(1), test_addr(1));
        let equal_conflicting = runtime_record_with_secret(&secret, 2, service(3), test_addr(3));
        let stored_newer = runtime_record_with_secret(&secret, 4, service(4), test_addr(4));
        let older_than_stored = runtime_record_with_secret(&secret, 3, service(3), test_addr(3));
        let node_id = newer.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        handle
            .import_connected_peer_record(newer, node_id, None)
            .await
            .expect("newer connected self-record imports");
        assert_eq!(
            handle
                .import_connected_peer_record(older, node_id, None)
                .await
                .expect("older connected self-record verifies and is ignored"),
            ImportOutcome::IgnoredOlder
        );
        assert_eq!(
            handle
                .import_connected_peer_record(equal_conflicting, node_id, None)
                .await
                .expect("equal-sequence connected self-record refreshes metadata only"),
            ImportOutcome::MetadataUpdated
        );
        import_one_peer_record(&handle, stored_newer, Some(secret_key().public())).await;
        assert_eq!(
            handle
                .import_connected_peer_record(older_than_stored, node_id, None)
                .await
                .expect("connected self-record older than the book is ignored"),
            ImportOutcome::IgnoredOlder
        );

        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(2)])
        );
    }

    #[tokio::test]
    async fn addressless_active_services_ignore_stale_and_equal_sequence_conflicting_hellos() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let newer = runtime_record_with_secret_and_addrs(&secret, 2, service(2), Vec::new());
        let older = runtime_record_with_secret_and_addrs(&secret, 1, service(1), Vec::new());
        let equal_conflicting =
            runtime_record_with_secret_and_addrs(&secret, 2, service(3), Vec::new());
        let node_id = newer.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        assert!(matches!(
            handle
                .import_connected_peer_record(newer, node_id, None)
                .await,
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));
        assert!(matches!(
            handle
                .import_connected_peer_record(older, node_id, None)
                .await,
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));
        assert!(matches!(
            handle
                .import_connected_peer_record(equal_conflicting, node_id, None)
                .await,
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));

        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(2)])
        );
    }

    /// A peer that reset its sequence and dropped its addresses regains its
    /// services once its old dialable record expires.
    #[tokio::test]
    async fn addressless_reset_hello_replaces_an_expired_dialable_record() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let node_id = secret.public();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);
        // Expired, but within the clock-skew tolerance, so it imports.
        let mut old = runtime_record_with_secret(&secret, 10, service(2), test_addr(2)).body;
        old.expires_at_unix_secs = current_unix_secs() - 1;
        let old = ZakuraNodeRecord::sign(old, &secret).expect("record signs");
        handle
            .import_connected_peer_record(old, node_id, None)
            .await
            .expect("a dialable record imports");

        let reset = runtime_record_with_secret_and_addrs(&secret, 1, service(3), Vec::new());
        assert!(matches!(
            handle
                .import_connected_peer_record(reset, node_id, None)
                .await,
            Err(DiscoveryBookError::NoUsableDirectAddress)
        ));
        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(3)])
        );
    }

    #[tokio::test]
    async fn expired_connected_hello_does_not_create_active_services() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let mut body = body(&secret);
        body.sequence = 1;
        body.direct_addrs = vec![test_addr(1)];
        body.services = vec![service(1)];
        body.expires_at_unix_secs = current_unix_secs()
            .saturating_sub(DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE.as_secs())
            .saturating_sub(1);
        let expired = ZakuraNodeRecord::sign(body, &secret).expect("expired record signs");
        let node_id = expired.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        assert!(matches!(
            handle
                .import_connected_peer_record(expired, node_id, None)
                .await,
            Err(DiscoveryBookError::Record(DiscoveryRecordError::Expired))
        ));
        assert_eq!(handle.active_services(node_id).await, None);
    }

    #[tokio::test]
    async fn first_party_block_sync_summary_only_imports_from_authenticated_peer() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let peer_node_id = secret_key().public();
        let claimed_node_id = secret_key().public();
        let now = current_unix_secs();
        connected_tx.send_replace(vec![peer_id_for(peer_node_id)]);

        let error = handle
            .import_connected_peer_services_at(
                first_party_services(
                    claimed_node_id,
                    now + 30,
                    vec![ServiceSummaryEnvelope::block_sync(&block_sync_summary())
                        .expect("test block summary encodes")],
                ),
                peer_node_id,
                now,
            )
            .await
            .expect_err("mismatched first-party block summary is rejected");

        assert!(matches!(
            error,
            DiscoveryWireError::MismatchedNodeId {
                field: "services node id"
            }
        ));
        assert_eq!(
            handle.live_service_summaries_at(peer_node_id, now).await,
            None
        );
        assert_eq!(
            handle.live_service_summaries_at(claimed_node_id, now).await,
            None
        );

        let record = runtime_record_with(10, ZakuraServiceId::block_sync(), test_addr(10));
        let node_id = record.body.node_id();
        let message = DiscoveryMessage::Peers {
            records: vec![record],
        };
        let encoded = message.encode().expect("test peers response encodes");
        let DiscoveryMessage::Peers { records } =
            DiscoveryMessage::decode(&encoded).expect("test peers response decodes")
        else {
            panic!("PEERS response decoded as a different message");
        };

        handle
            .import_peer_records(records, None)
            .await
            .expect("authentic test records import");
        connected_tx.send_replace(vec![peer_id_for(peer_node_id), peer_id_for(node_id)]);

        assert_eq!(handle.live_service_summaries_at(node_id, now).await, None);
        assert_eq!(handle.active_services(node_id).await, None);
    }

    #[tokio::test]
    async fn live_summaries_expire_independently_of_signed_records() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, ZakuraServiceId::discovery(), test_addr(1));
        let node_id = record.body.node_id();
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        handle
            .import_connected_peer_record(record.clone(), node_id, None)
            .await
            .expect("connected self-record imports");
        handle
            .import_connected_peer_services_at(
                first_party_services(
                    node_id,
                    NOW + 5,
                    vec![ServiceSummaryEnvelope::discovery(&discovery_summary())
                        .expect("test discovery summary encodes")],
                ),
                node_id,
                NOW,
            )
            .await
            .expect("first-party discovery summary imports");

        assert_eq!(
            handle
                .live_service_summaries_at(node_id, NOW)
                .await
                .expect("fresh summary is cached")
                .len(),
            1
        );
        assert_eq!(
            handle.live_service_summaries_at(node_id, NOW + 6).await,
            Some(Vec::new())
        );
        assert_eq!(handle.record_for(node_id).await, Some(record));
        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![ZakuraServiceId::discovery()])
        );
    }

    #[tokio::test]
    async fn expired_live_only_service_membership_is_pruned() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let service = service(42);
        let live_only_node_id = secret_key().public();
        let record_backed = runtime_record_with(1, service.clone(), test_addr(42));
        let record_backed_node_id = record_backed.body.node_id();
        let now = current_unix_secs();
        connected_tx.send_replace(vec![
            peer_id_for(live_only_node_id),
            peer_id_for(record_backed_node_id),
        ]);

        handle
            .import_connected_peer_record(record_backed, record_backed_node_id, None)
            .await
            .expect("connected record imports");
        for node_id in [live_only_node_id, record_backed_node_id] {
            handle
                .import_connected_peer_services_at(
                    first_party_services(
                        node_id,
                        now + 30,
                        vec![ServiceSummaryEnvelope {
                            service_id: service.clone(),
                            summary_tag: 999,
                            summary_bytes: vec![1, 2, 3],
                        }],
                    ),
                    node_id,
                    now,
                )
                .await
                .expect("first-party live summary imports");
        }

        assert_eq!(
            handle.active_services(live_only_node_id).await,
            Some(vec![service.clone()])
        );
        assert_eq!(
            handle.active_services(record_backed_node_id).await,
            Some(vec![service.clone()])
        );

        for node_id in [live_only_node_id, record_backed_node_id] {
            handle
                .import_connected_peer_services_at(
                    first_party_services(
                        node_id,
                        now.saturating_sub(DEFAULT_DISCOVERY_CLOCK_SKEW_TOLERANCE.as_secs()),
                        vec![ServiceSummaryEnvelope {
                            service_id: service.clone(),
                            summary_tag: 999,
                            summary_bytes: vec![1, 2, 3],
                        }],
                    ),
                    node_id,
                    now,
                )
                .await
                .expect("stale first-party live summary is dropped");
        }

        assert_eq!(handle.active_services(live_only_node_id).await, None);
        assert_eq!(
            handle.active_services(record_backed_node_id).await,
            Some(vec![service.clone()])
        );
    }

    #[tokio::test]
    async fn expired_connected_record_service_membership_is_pruned() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(43), test_addr(43));
        let node_id = record.body.node_id();
        let expires_at = record.body.expires_at_unix_secs;
        connected_tx.send_replace(vec![peer_id_for(node_id)]);

        handle
            .import_connected_peer_record(record, node_id, None)
            .await
            .expect("connected record imports");
        assert_eq!(
            handle.active_services(node_id).await,
            Some(vec![service(43)])
        );

        let mut state = handle.inner.lock().await;
        assert_eq!(
            state.active_services(node_id, &[node_id], expires_at.saturating_add(1)),
            None
        );
    }

    #[tokio::test]
    async fn handle_imports_records_through_storage_validation() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let valid = runtime_record_with(1, service(1), test_addr(1));
        let signing_secret = secret_key();
        let mut no_addr = body(&signing_secret);
        no_addr.direct_addrs = Vec::new();
        no_addr.expires_at_unix_secs = current_unix_secs() + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
        let invalid = ZakuraNodeRecord::sign(no_addr, &signing_secret).expect("record signs");

        let outcome = handle
            .import_peer_records([valid, invalid], None)
            .await
            .expect("an address policy failure only drops its record");

        assert_eq!(outcome.attempted, 2);
        assert_eq!(outcome.added, 1);
        assert_eq!(outcome.rejected, 1);
    }

    #[test]
    fn production_books_draw_distinct_disclosure_keys() {
        let requester = NodeSecretKey::from_bytes(&[40; 32]).public();
        let hashes: HashSet<u64> = (0..4)
            .map(|_| {
                ZakuraDiscoveryBook::default()
                    .disclosure_key
                    .hash(requester, 1)
            })
            .collect();
        assert_eq!(hashes.len(), 4, "each book draws a random key");
    }

    #[tokio::test]
    async fn verification_result_retains_capacity_until_its_payload_drops() {
        let (_connected, connected_rx) = watch::channel(Vec::new());
        let mut handle = discovery_handle_with_connected(connected_rx);
        handle.verify_slots = SlotBudget::new(1).unwrap();
        let result = handle
            .verify_off_lock(|_| Arc::new(vec![0u8; 1024]))
            .await
            .unwrap();
        let payload = Arc::downgrade(&result.result);
        assert_eq!(
            handle.verify_slots.available(),
            0,
            "a completed result still owns its slot"
        );
        assert!(handle.verify_slots.try_reserve().is_none());
        drop(result);
        assert!(payload.upgrade().is_none());
        assert_eq!(handle.verify_slots.available(), 1);

        let record = runtime_record_with(1, service(1), test_addr(1));
        let verified = handle
            .verify_connected_peer_record(record.clone(), record.body.node_id())
            .await
            .unwrap();
        assert!(verified.slot.is_some());
        assert_eq!(
            handle.verify_slots.available(),
            0,
            "the installation handoff retains verification capacity"
        );
        drop(verified);
        assert_eq!(handle.verify_slots.available(), 1);
    }

    #[tokio::test]
    async fn cancelled_verification_caller_keeps_the_running_worker_and_payload_charged() {
        let (_connected, connected_rx) = watch::channel(Vec::new());
        let mut handle = discovery_handle_with_connected(connected_rx);
        handle.verify_slots = SlotBudget::new(1).unwrap();
        let (started_tx, started_rx) = zakura_rt::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let caller = tokio::spawn({
            let handle = handle.clone();
            async move {
                handle
                    .verify_off_lock(move |_| {
                        let payload = Arc::new(vec![0u8; 1024]);
                        started_tx.send(Arc::downgrade(&payload)).unwrap();
                        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                        payload
                    })
                    .await
            }
        });
        let payload = tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .unwrap()
            .unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert!(payload.upgrade().is_some());
        assert_eq!(
            handle.verify_slots.available(),
            0,
            "caller cancellation cannot settle an executing worker"
        );
        assert!(
            handle.inner.try_lock().is_ok(),
            "verification never holds the discovery mutex"
        );
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while handle.verify_slots.available() == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(
            payload.upgrade().is_none(),
            "the worker destroys the abandoned result before settlement"
        );
    }

    /// Regression test for `claude-discovery-expensive-work-under-global-mutex`.
    ///
    /// An authenticated discovery peer can send a full `Peers` batch whose records carry
    /// invalid signatures. Each record triggers a full Ed25519 verification — the
    /// expensive, attacker-driven work. Verification runs in a blocking task under a
    /// verification slot, never under the global discovery mutex, so other discovery
    /// operations make progress while a batch waits for or holds a slot.
    #[tokio::test]
    async fn import_peer_records_verifies_signatures_without_holding_global_mutex() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);

        // A full Peers batch of records with valid bodies but tampered signatures: bumping
        // the sequence after signing leaves body validation passing while the Ed25519 check
        // runs in full and fails.
        let mut batch = Vec::with_capacity(MAX_DISCOVERY_RECORDS_PER_RESPONSE);
        for index in 0..MAX_DISCOVERY_RECORDS_PER_RESPONSE {
            let octet = u8::try_from(index + 1).expect("test batch index fits in u8");
            let sequence = u64::try_from(index + 1).expect("test batch index fits in u64");
            let mut record = runtime_record_with(sequence, service(1), test_addr(octet));
            record.body.sequence += 1;
            batch.push(record);
        }

        let held = handle.verify_slots.hold_free();
        let import = tokio::spawn({
            let handle = handle.clone();
            async move { handle.import_peer_records(batch, None).await }
        });
        // Let the batch reach the slot wait.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let guard = tokio::time::timeout(Duration::from_secs(5), handle.inner.lock())
            .await
            .expect("a batch waiting for verification does not hold the global mutex");
        assert!(
            !import.is_finished(),
            "the batch waits for a verification slot"
        );
        drop(guard);
        drop(held);

        let verdict = tokio::time::timeout(Duration::from_secs(5), import)
            .await
            .expect("the batch verifies once a slot frees")
            .expect("the import task does not panic");
        assert!(matches!(
            verdict,
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    /// A node on Regtest stores a relayed record that lists only a loopback
    /// address, and offers it to the dialer.
    #[tokio::test]
    async fn a_regtest_node_dials_a_relayed_loopback_record() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            ZakuraDiscoveryLocalConfig {
                network_id: ZakuraNetworkId::Regtest,
                ..local_config_with(
                    secret_key(),
                    vec![test_addr(200)],
                    vec![ZakuraServiceId::discovery()],
                )
            },
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );
        let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233);
        let record = runtime_record_with(1, service(1), loopback);

        handle
            .import_peer_records([record.clone()], Some(secret_key().public()))
            .await
            .expect("a Regtest node keeps a relayed loopback record");

        let candidates = handle.dial_candidates(&[], &[]).await;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].direct_addrs, vec![loopback]);
    }

    /// A node on any other network refuses a relayed record that lists a
    /// loopback address.
    #[tokio::test]
    async fn a_mainnet_node_refuses_a_relayed_loopback_record() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            ZakuraDiscoveryLocalConfig {
                network_id: ZakuraNetworkId::Mainnet,
                ..local_config_with(
                    secret_key(),
                    vec![test_addr(200)],
                    vec![ZakuraServiceId::discovery()],
                )
            },
            ZakuraDiscoveryConfig::default(),
            connected_rx,
            NOW,
        );
        let mainnet_record = |addr| {
            let peer_key = secret_key();
            ZakuraNodeRecord::sign(
                ZakuraNodeRecordBody {
                    network_id: ZakuraNetworkId::Mainnet,
                    direct_addrs: vec![addr],
                    services: vec![service(1)],
                    expires_at_unix_secs: current_unix_secs()
                        + DEFAULT_DISCOVERY_RECORD_TTL.as_secs(),
                    ..body(&peer_key)
                },
                &peer_key,
            )
            .expect("test record signs")
        };
        let public = mainnet_record(test_addr(1));
        let loopback = mainnet_record(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233));

        let _ = handle
            .import_peer_records([public.clone(), loopback], Some(secret_key().public()))
            .await;

        // The public record shows the batch was otherwise acceptable.
        let candidates = handle.dial_candidates(&[], &[]).await;
        assert_eq!(handle.inner.lock().await.book().len(), 1);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].node_id, public.body.node_id());
    }

    /// Relayed records follow the relay verdict table: a forged record anywhere in the
    /// batch, even past the import limit, disconnects the relay before any record is
    /// imported, and records that only fail local or compatibility checks drop alone.
    #[tokio::test]
    async fn relayed_batch_verdicts() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let relay = secret_key().public();
        let valid = || runtime_record_with(1, service(1), test_addr(1));

        for position in 0..3 {
            let handle = discovery_handle_with_connected(connected_rx.clone());
            let mut batch: Vec<_> = (0..3)
                .map(|index| runtime_record_with(1, service(index), test_addr(10 + index as u8)))
                .collect();
            batch[position].body.sequence += 1;
            assert!(matches!(
                handle.import_peer_records(batch, Some(relay)).await,
                Err(DiscoveryRecordError::InvalidSignature)
            ));
            assert_eq!(
                handle.inner.lock().await.book().len(),
                0,
                "position {position}"
            );
        }

        // A forged record past a smaller import limit still rejects the batch.
        let handle = discovery_handle_at(
            local_config_with(
                secret_key(),
                vec![test_addr(200)],
                vec![ZakuraServiceId::discovery()],
            ),
            ZakuraDiscoveryConfig {
                book_limits: ZakuraDiscoveryBookLimits {
                    max_imported_records_per_response: 1,
                    ..ZakuraDiscoveryBookLimits::default()
                },
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx.clone(),
            current_unix_secs(),
        );
        let mut forged = runtime_record_with(1, service(2), test_addr(2));
        forged.body.sequence += 1;
        assert!(matches!(
            handle
                .import_peer_records([valid(), forged], Some(relay))
                .await,
            Err(DiscoveryRecordError::InvalidSignature)
        ));
        assert_eq!(handle.inner.lock().await.book().len(), 0);

        let handle = discovery_handle_with_connected(connected_rx.clone());
        let now = current_unix_secs();
        let signer = secret_key();
        let mut incompatible = body(&signer);
        incompatible.zakura_protocol_min = u16::MAX - 1;
        incompatible.zakura_protocol_max = u16::MAX;
        incompatible.expires_at_unix_secs = now + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
        let incompatible = ZakuraNodeRecord::sign(incompatible, &signer).expect("record signs");
        let signer = secret_key();
        let mut expired = body(&signer);
        expired.expires_at_unix_secs = now - 3_600;
        let expired = ZakuraNodeRecord::sign(expired, &signer).expect("record signs");
        // A relay passes on key lists it cannot read, so a record with no key
        // this release can verify with is never the relay's fault.
        let signer = secret_key();
        let mut unverifiable = body(&signer);
        unverifiable.keys = NodeKeyList::from_entries([(UNREADABLE_KEY_TAG, [0x44; 32])])
            .expect("a list of one unreadable entry is well formed");
        unverifiable.expires_at_unix_secs = now + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
        let unverifiable = ZakuraNodeRecord {
            body: unverifiable,
            signature: [0; 64],
        };
        // An author whose list also holds an unreadable entry signs with its
        // Ed25519 key, and its record is kept under the ID of the whole list.
        let signer = secret_key();
        let own = |tag| (tag, signer.credential().key(tag).unwrap().to_vec());
        let credential = NodeCredential::from_entries([
            own(ED25519_KEY_TAG),
            own(ML_DSA_65_KEY_TAG),
            (UNREADABLE_KEY_TAG, vec![0x55; 1_312]),
        ])
        .expect("two entries in increasing tag order are a valid credential");
        let longer_list = credential.key_list().clone();
        let signer = signer
            .with_credential(credential)
            .expect("the credential holds the signer's own key");
        let mut two_keys = body(&signer);
        two_keys.expires_at_unix_secs = now + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
        let two_keys = ZakuraNodeRecord::sign(two_keys, &signer).expect("record signs");
        let outcome = handle
            .import_peer_records(
                [incompatible, expired, unverifiable, valid(), two_keys],
                Some(relay),
            )
            .await
            .expect("incompatible, expired and unverifiable records only drop");
        assert_eq!(outcome.added, 2);
        assert_eq!(outcome.rejected, 3);
        assert!(
            handle
                .inner
                .lock()
                .await
                .book()
                .get(&longer_list.node_id())
                .is_some(),
            "the record is stored under the ID of its whole key list"
        );

        // An expired record with a bad signature is forged, not stale.
        let signer = secret_key();
        let mut forged = body(&signer);
        forged.expires_at_unix_secs = now - 3_600;
        let mut forged = ZakuraNodeRecord::sign(forged, &signer).expect("record signs");
        forged.body.sequence += 1;
        assert!(matches!(
            handle.import_peer_records([forged], Some(relay)).await,
            Err(DiscoveryRecordError::InvalidSignature)
        ));
    }

    /// A record identical to the stored one is not verified again.
    #[tokio::test]
    async fn identical_relayed_records_skip_verification() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let record = runtime_record_with(1, service(1), test_addr(1));
        handle
            .import_peer_records([record.clone()], None)
            .await
            .expect("an authentic record imports");

        let _held = handle.verify_slots.hold_free();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            handle.import_peer_records([record], None),
        )
        .await
        .expect("an identical record needs no verification slot")
        .expect("an authentic record imports");
        assert_eq!(outcome.metadata_updated, 1);
    }

    /// The stored evidence wraps the incoming record itself, and a changed
    /// record comes back intact for verification.
    #[tokio::test]
    async fn stored_evidence_takes_the_incoming_record() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let stored = runtime_record_with_secret(&secret, 1, service(1), test_addr(1));
        let newer = runtime_record_with_secret(&secret, 2, service(1), test_addr(1));
        handle
            .import_peer_records([stored.clone()], None)
            .await
            .expect("an authentic record imports");

        let state = handle.inner.lock().await;
        assert_eq!(
            state.stored_evidence(stored.clone()).as_deref(),
            Ok(&stored)
        );
        assert_eq!(state.stored_evidence(newer.clone()).err(), Some(newer));
    }

    /// Recounts each relay's third-party entries from the book.
    fn recount_relayed(book: &ZakuraDiscoveryBook) -> HashMap<NodeId, usize> {
        let mut relayed = HashMap::new();
        for (node_id, entry) in &book.entries {
            if let Some(relay) = relay_of(entry.source, *node_id) {
                *relayed.entry(relay).or_default() += 1;
            }
        }
        relayed
    }

    /// One relay adds at most its quota of new third-party entries. Updates and
    /// other relays still import.
    #[test]
    fn per_relay_quota_bounds_new_entries() {
        const QUOTA: usize = 3;
        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_records_per_source: QUOTA,
            ..ZakuraDiscoveryBookLimits::default()
        });
        let relay = secret_key().public();
        let other_relay = secret_key().public();
        let mut records = Vec::new();
        for index in 0..QUOTA {
            let octet = u8::try_from(index + 1).expect("small test index fits in u8");
            let record = long_lived_record_with(1, service(index), test_addr(octet));
            book.import_record(record.clone(), Some(relay), NOW, &context())
                .expect("the relay is under its quota");
            records.push(record);
        }
        let extra = long_lived_record_with(1, service(9), test_addr(50));
        assert!(matches!(
            book.import_record(extra.clone(), Some(relay), NOW, &context()),
            Err(DiscoveryBookError::Limit {
                field: "records per relay",
                ..
            })
        ));
        book.import_record(records[0].clone(), Some(relay), NOW, &context())
            .expect("an update adds no entry");
        book.import_record(extra, Some(other_relay), NOW, &context())
            .expect("another relay has its own quota");

        // Re-attributing an entry to another relay frees room for the first.
        book.import_record(records[1].clone(), Some(other_relay), NOW, &context())
            .expect("an update adds no entry");
        book.import_record(
            long_lived_record_with(1, service(10), test_addr(51)),
            Some(relay),
            NOW,
            &context(),
        )
        .expect("the relay is back under its quota");

        // A relay at its quota cannot take over another relay's entry.
        book.import_record(
            long_lived_record_with(1, service(11), test_addr(52)),
            Some(other_relay),
            NOW,
            &context(),
        )
        .expect("the other relay is under its quota");
        book.import_record(records[0].clone(), Some(other_relay), NOW, &context())
            .expect("an update adds no entry");
        assert_eq!(
            book.get(&records[0].body.node_id())
                .expect("the entry is stored")
                .source,
            Some(relay)
        );
        assert_eq!(book.relayed.get(&relay), Some(&QUOTA));
        assert_eq!(book.relayed.get(&other_relay), Some(&QUOTA));
        assert_eq!(book.relayed, recount_relayed(&book));
    }

    /// A relay at its quota adds a new entry in place of its own expired entries,
    /// and an entry its author sent never counts against a quota.
    #[test]
    fn a_full_relay_reuses_its_expired_entries() {
        const QUOTA: usize = 2;
        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_records_per_source: QUOTA,
            ..ZakuraDiscoveryBookLimits::default()
        });
        let relay_secret = secret_key();
        let relay = relay_secret.public();
        book.import_record(
            record_with_secret(&relay_secret, 1, service(0)),
            Some(relay),
            NOW,
            &context(),
        )
        .expect("a relay's own record imports");
        let short_lived = signed_record_with(1, service(1), test_addr(1));
        book.import_record(short_lived.clone(), Some(relay), NOW, &context())
            .expect("the relay is under its quota");
        book.import_record(
            long_lived_record_with(1, service(2), test_addr(2)),
            Some(relay),
            NOW,
            &context(),
        )
        .expect("the relay's own record does not count against its quota");
        assert_eq!(book.relayed.get(&relay), Some(&QUOTA));

        let fresh = || long_lived_record_with(1, service(3), test_addr(3));
        assert!(matches!(
            book.import_record(fresh(), Some(relay), NOW, &context()),
            Err(DiscoveryBookError::Limit { .. })
        ));
        let later = short_lived.body.expires_at_unix_secs + 1;
        book.import_record(fresh(), Some(relay), later, &context())
            .expect("the expired entry makes room");
        assert!(book.get(&short_lived.body.node_id()).is_none());
        assert_eq!(book.relayed.get(&relay), Some(&QUOTA));
        assert_eq!(book.relayed, recount_relayed(&book));
    }

    /// Book eviction returns the evicted entry's attribution.
    #[test]
    fn eviction_returns_the_relays_attribution() {
        let mut book = small_book(2);
        let relay = secret_key().public();
        for index in 0..3u8 {
            let _ = book.import_record(
                long_lived_record_with(1, service(usize::from(index)), test_addr(index + 1)),
                Some(relay),
                NOW,
                &context(),
            );
        }
        assert_eq!(book.len(), 2);
        assert_eq!(book.relayed.get(&relay), Some(&2));
        assert_eq!(book.relayed, recount_relayed(&book));
    }

    /// A record by `secret` at `sequence` that lists `direct_addrs`.
    fn record_listing(
        secret: &NodeSecretKey,
        sequence: u64,
        direct_addrs: Vec<SocketAddr>,
    ) -> ZakuraNodeRecord {
        let mut record_body = body(secret);
        record_body.sequence = sequence;
        record_body.direct_addrs = direct_addrs;
        ZakuraNodeRecord::sign(record_body, secret).expect("test record signs")
    }

    /// Issue #1993: a peer's own `Hello` confirms only the record addresses on
    /// the IP its connection authenticated, on any port. A victim address on
    /// another IP stays unconfirmed, and a connection from an IP the record
    /// doesn't list confirms nothing.
    #[test]
    fn hello_confirms_only_the_authenticated_ip() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (authenticated, victim) = (test_addr(1), test_addr(2));
        let same_ip = SocketAddr::new(authenticated.ip(), 18233);
        let record = record_listing(&secret, 1, vec![authenticated, same_ip, victim]);

        // A connection from an IP the record doesn't list confirms nothing.
        import_hello_from(&mut book, record.clone(), Some(test_addr(3).ip()), NOW)
            .expect("the hello imports");
        let entry = book.get(&node_id).expect("the hello's record is stored");
        assert!(entry.confirmed_addrs().is_empty());
        assert!(book
            .sample_peers(10, &[], &[], NOW, test_requester())
            .is_empty());

        // The IPv4-mapped form of a listed IP is that IP, and every record
        // address on it is confirmed.
        let mapped = IpAddr::V6(Ipv4Addr::new(45, 33, 30, 1).to_ipv6_mapped());
        import_hello_from(&mut book, record.clone(), Some(mapped), NOW).expect("the hello imports");
        let entry = book.get(&node_id).expect("the hello's record is stored");
        assert_eq!(entry.confirmed_addrs(), &[authenticated, same_ip]);
        assert!(!entry.confirmed_addrs().contains(&victim));
        assert_eq!(
            book.sample_peers(10, &[], &[], NOW, test_requester()),
            vec![record]
        );
    }

    /// A newer record keeps only the confirmed addresses it still lists, a
    /// self-record in `Peers` confirms nothing, and a dial confirms only the
    /// address it reached.
    #[test]
    fn confirmation_follows_authenticated_addresses_across_records() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (authenticated, victim) = (test_addr(1), test_addr(2));
        import_hello(
            &mut book,
            record_listing(&secret, 1, vec![authenticated, victim]),
            NOW,
        )
        .expect("the hello imports");

        // The author's own record in its `Peers` authenticates no address.
        let reached = test_addr(3);
        let moved = record_listing(&secret, 2, vec![victim, reached]);
        assert_eq!(
            book.import_record(moved, Some(node_id), NOW, &context())
                .expect("the newer record imports"),
            ImportOutcome::Updated
        );
        assert!(!book.get(&node_id).expect("entry is stored").is_confirmed());
        assert!(book
            .sample_peers(10, &[], &[], NOW, test_requester())
            .is_empty());

        book.mark_dial_success(&node_id, Some(reached), NOW);
        assert_eq!(
            book.get(&node_id)
                .expect("entry is stored")
                .confirmed_addrs(),
            &[reached]
        );
    }

    /// A repeated `Hello`, a relayed copy of the record and a repeated dial
    /// add no address, so they keep the confirmed and dialed addresses in
    /// place instead of rebuilding them.
    #[test]
    fn repeated_confirmation_keeps_the_address_lists_in_place() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (authenticated, other) = (test_addr(1), test_addr(2));
        let same_ip = SocketAddr::new(authenticated.ip(), 18233);
        let record = record_listing(&secret, 1, vec![authenticated, same_ip, other]);
        import_hello(&mut book, record.clone(), NOW).expect("the hello imports");
        book.mark_dial_success(&node_id, Some(authenticated), NOW);
        let entry = book.get(&node_id).expect("entry is stored");
        let confirmed = entry.confirmed_addrs().as_ptr();
        let dialed = entry.dialed_addrs().as_ptr();

        assert_eq!(
            import_hello(&mut book, record.clone(), NOW + 1).expect("the hello imports"),
            ImportOutcome::MetadataUpdated
        );
        let relay = signed_record_with(9, service(9), test_addr(9))
            .body
            .node_id();
        assert_eq!(
            book.import_record(record, Some(relay), NOW + 2, &context())
                .expect("the relayed copy imports"),
            ImportOutcome::MetadataUpdated
        );
        book.mark_dial_success(&node_id, Some(authenticated), NOW + 3);

        let entry = book.get(&node_id).expect("entry is stored");
        assert_eq!(entry.confirmed_addrs(), &[authenticated, same_ip]);
        assert_eq!(entry.dialed_addrs(), &[authenticated]);
        assert_eq!(entry.confirmed_addrs().as_ptr(), confirmed);
        assert_eq!(entry.dialed_addrs().as_ptr(), dialed);
    }

    /// V12 F-571: a lower-sequence record that replaces an expired one, here
    /// from a relay, doesn't inherit the expired record's confirmations. A
    /// newer record keeps the confirmed addresses it still lists.
    #[test]
    fn an_expired_record_takes_its_confirmations_with_it() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (authenticated, other) = (test_addr(1), test_addr(2));
        let record_at = |sequence, expires| {
            let mut record_body = body(&secret);
            record_body.sequence = sequence;
            record_body.expires_at_unix_secs = expires;
            record_body.direct_addrs = vec![authenticated, other];
            ZakuraNodeRecord::sign(record_body, &secret).expect("test record signs")
        };

        // A live record's newer replacement, here from a relay, keeps the
        // confirmed address it still lists.
        import_hello(&mut book, record_at(5, NOW + 60), NOW).expect("the hello imports");
        assert_eq!(
            book.import_record(
                record_at(6, NOW + 60),
                Some(test_requester()),
                NOW,
                &context()
            )
            .expect("the newer record imports"),
            ImportOutcome::Updated
        );
        assert_eq!(
            book.get(&node_id)
                .expect("entry is stored")
                .confirmed_addrs(),
            &[authenticated]
        );

        // Once that record expires, a relayed lower-sequence record replaces
        // it and confirms nothing.
        let later = NOW + 61;
        let later_context = DiscoveryRecordValidationContext {
            current_unix_secs: later,
            ..context()
        };
        assert_eq!(
            book.import_record(
                record_at(1, later + 60),
                Some(test_requester()),
                later,
                &later_context
            )
            .expect("the reset record imports"),
            ImportOutcome::Updated
        );
        let entry = book.get(&node_id).expect("entry is stored");
        assert_eq!(entry.record().body.sequence, 1);
        assert!(!entry.is_confirmed());
        assert!(book
            .sample_peers(10, &[], &[], later, test_requester())
            .is_empty());

        // A `Hello` from the other address's IP confirms only that address.
        import_hello_from(&mut book, record_at(1, later + 60), Some(other.ip()), later)
            .expect("the hello imports");
        assert_eq!(
            book.get(&node_id)
                .expect("entry is stored")
                .confirmed_addrs(),
            &[other]
        );
    }

    /// V12 F-571: a record at the expired record's own sequence is a replay
    /// or a reset too, so it starts with no confirmed or dialed address.
    #[test]
    fn an_equal_sequence_record_over_an_expired_one_confirms_nothing() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let authenticated = test_addr(1);
        let record_until = |expires| {
            let mut record_body = body(&secret);
            record_body.sequence = 5;
            record_body.expires_at_unix_secs = expires;
            record_body.direct_addrs = vec![authenticated];
            ZakuraNodeRecord::sign(record_body, &secret).expect("test record signs")
        };
        import_hello(&mut book, record_until(NOW + 60), NOW).expect("the hello imports");
        book.mark_dial_success(&node_id, Some(authenticated), NOW);

        let later = NOW + 61;
        let later_context = DiscoveryRecordValidationContext {
            current_unix_secs: later,
            ..context()
        };
        assert_eq!(
            book.import_record(
                record_until(later + 60),
                Some(test_requester()),
                later,
                &later_context
            )
            .expect("the equal-sequence record imports"),
            ImportOutcome::Updated
        );
        let entry = book.get(&node_id).expect("entry is stored");
        assert!(!entry.is_confirmed());
        assert!(entry.dialed_addrs().is_empty());
    }

    /// The addresses of `node_id`'s dial candidate, in the order the candidate
    /// dialer tries them.
    fn dial_candidate_addrs(book: &ZakuraDiscoveryBook, node_id: NodeId) -> Vec<SocketAddr> {
        book.dial_candidates(
            10,
            &[],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut StdRng::seed_from_u64(7),
        )
        .into_iter()
        .find(|candidate| candidate.node_id == node_id)
        .expect("the entry is a dial candidate")
        .direct_addrs
    }

    /// The dial candidate lists an entry's confirmed addresses first, so the
    /// candidate dialer, which dials the first address of each IP, picks the
    /// confirmed port on a shared IP.
    #[test]
    fn dial_candidates_list_confirmed_addresses_first() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (unconfirmed, confirmed) = (test_addr(1), SocketAddr::new(test_addr(1).ip(), 18233));
        let other_ip = test_addr(2);
        let record = record_listing(&secret, 1, vec![unconfirmed, confirmed, other_ip]);
        book.import_record(record, Some(test_requester()), NOW, &context())
            .expect("the gossiped record imports");
        book.mark_dial_success(&node_id, Some(confirmed), NOW);

        assert_eq!(
            dial_candidate_addrs(&book, node_id),
            vec![confirmed, unconfirmed, other_ip]
        );
    }

    /// V12 F-570(a): the `Hello` on a dialed connection confirms every port on
    /// the dialed IP, and the dial candidate still lists the dialed port
    /// first, then the other confirmed ports, then the rest.
    #[test]
    fn a_hello_after_a_dial_keeps_the_dialed_port_first() {
        let mut book = ZakuraDiscoveryBook::default();
        let secret = secret_key();
        let node_id = secret.public();
        let (listed_first, dialed) = (test_addr(1), SocketAddr::new(test_addr(1).ip(), 18233));
        let other_ip = test_addr(2);
        let record = record_listing(&secret, 1, vec![other_ip, listed_first, dialed]);
        book.import_record(record.clone(), Some(test_requester()), NOW, &context())
            .expect("the gossiped record imports");
        book.mark_dial_success(&node_id, Some(dialed), NOW);
        import_hello_from(&mut book, record, Some(dialed.ip()), NOW).expect("the hello imports");

        let entry = book.get(&node_id).expect("entry is stored");
        assert_eq!(entry.confirmed_addrs(), &[listed_first, dialed]);
        assert_eq!(entry.dialed_addrs(), &[dialed]);
        assert_eq!(
            dial_candidate_addrs(&book, node_id),
            vec![dialed, listed_first, other_ip]
        );
    }

    /// A third-party gossiped record is a local dial hint only. Until its owner confirms
    /// first-party or a local dial succeeds, it is not eligible for `sample_peers`, so the
    /// node does not re-gossip records it has only learned second-hand.
    #[test]
    fn discovery_book_third_party_records_require_confirmation_before_sampling() {
        let mut book = ZakuraDiscoveryBook::default();
        let gossiped = signed_record_with(1, service(1), test_addr(1));
        let gossiped_id = gossiped.body.node_id();
        book.import_record(
            gossiped.clone(),
            Some(secret_key().public()),
            NOW,
            &context(),
        )
        .expect("third-party gossip record imports");

        assert!(
            book.sample_peers(10, &[], &[], NOW, test_requester())
                .is_empty(),
            "unconfirmed third-party record must not be re-gossiped"
        );

        // Re-learning the same record from other third parties never confirms it.
        book.import_record(
            gossiped.clone(),
            Some(secret_key().public()),
            NOW,
            &context(),
        )
        .expect("repeated third-party gossip imports");
        assert!(book
            .sample_peers(10, &[], &[], NOW, test_requester())
            .is_empty());
        assert!(!book
            .get(&gossiped_id)
            .expect("gossiped entry is stored")
            .is_confirmed());

        // A successful local dial is an explicit trust transition that makes it shareable.
        book.mark_dial_success(&gossiped_id, Some(test_addr(1)), NOW + 1);
        assert_eq!(
            book.sample_peers(10, &[], &[], NOW + 1, test_requester()),
            vec![gossiped],
            "locally dialed record becomes sample-eligible"
        );
    }

    /// `sample_peers` answers each requester from a bounded per-`(requester, epoch)`
    /// window, and carries forward the sampling clone/scan bound from
    /// `claude-discovery-expensive-work-under-global-mutex`: no matter how a requester
    /// varies limits, filters, and exclusions, one `(requester, epoch)` scope can only ever
    /// observe — and force clones of — one bounded window.
    #[test]
    fn discovery_book_sample_disclosure_set_is_stable_and_bounded_within_epoch() {
        const DISCLOSURE_LIMIT: usize = 4;
        const BOOK_SIZE: usize = 20;

        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_imported_records_per_response: DISCLOSURE_LIMIT,
            ..ZakuraDiscoveryBookLimits::default()
        });
        for index in 0..BOOK_SIZE {
            let octet = u8::try_from(index + 1).expect("small test index fits in u8");
            let record = long_lived_record_with(1, service(index), test_addr(octet));
            import_confirmed_record(&mut book, record).expect("test record imports");
        }
        let requester = test_requester();

        // Identical queries return the same records, in random order.
        let node_ids = |records: Vec<ZakuraNodeRecord>| -> HashSet<NodeId> {
            records.iter().map(|record| record.body.node_id()).collect()
        };
        let first = book.sample_peers(DISCLOSURE_LIMIT, &[], &[], NOW, requester);
        assert_eq!(first.len(), DISCLOSURE_LIMIT);
        let disclosure_set = node_ids(first);
        assert_eq!(
            disclosure_set,
            node_ids(book.sample_peers(DISCLOSURE_LIMIT, &[], &[], NOW, requester))
        );

        // Exclude everything already returned and query each record's unique service id.
        // Nothing outside the epoch's window is ever revealed.
        let mut seen = disclosure_set.clone();
        let mut excluded: Vec<_> = seen.iter().map(|id| *id.as_bytes()).collect();
        excluded.sort_unstable();
        for record in book.sample_peers(DISCLOSURE_LIMIT, &[], &excluded, NOW, requester) {
            seen.insert(record.body.node_id());
        }
        for index in 0..BOOK_SIZE {
            for record in
                book.sample_peers(DISCLOSURE_LIMIT, &[service(index)], &[], NOW, requester)
            {
                seen.insert(record.body.node_id());
            }
        }
        assert_eq!(
            seen, disclosure_set,
            "filters and exclusions must not reveal records outside the window"
        );

        // The set is keyed by requester and epoch. Walking `now` forward one epoch at a time
        // grows the union beyond one epoch's set, so a single requester identity in a single
        // epoch does not pin the whole book's disclosure order.
        let mut across_epochs = disclosure_set.clone();
        let mut now = NOW;
        for _ in 0..48 {
            now = next_epoch(now);
            for record in book.sample_peers(DISCLOSURE_LIMIT, &[], &[], now, requester) {
                across_epochs.insert(record.body.node_id());
            }
        }
        assert!(
            across_epochs.len() > disclosure_set.len(),
            "windows must rotate across epochs"
        );
    }

    /// Samples for one fixed requester, so every call reads the same window.
    fn sampled_node_ids(book: &mut ZakuraDiscoveryBook, now: u64) -> HashSet<NodeId> {
        let requester = NodeSecretKey::from_bytes(&[7; 32]).public();
        book.sample_peers(usize::MAX, &[], &[], now, requester)
            .iter()
            .map(|record| record.body.node_id())
            .collect()
    }

    /// While one window covers the whole snapshot, a newly confirmed entry
    /// enters the next sample in the same epoch. A full snapshot keeps every
    /// window stable until the next epoch, so new entries wait for it.
    #[test]
    fn sample_snapshot_grows_within_an_epoch_only_while_one_window_covers_it() {
        const WINDOW: usize = 4;
        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits {
            max_imported_records_per_response: WINDOW,
            ..ZakuraDiscoveryBookLimits::default()
        });

        // A gossiped record is unconfirmed until a dial confirms it.
        let gossiped = long_lived_record_with(1, service(0), test_addr(1));
        let gossiped_id = gossiped.body.node_id();
        book.import_record(gossiped, Some(test_requester()), NOW, &context())
            .expect("test record imports");
        assert!(sampled_node_ids(&mut book, NOW).is_empty());
        book.mark_dial_success(&gossiped_id, Some(test_addr(1)), NOW);
        assert_eq!(
            sampled_node_ids(&mut book, NOW),
            HashSet::from([gossiped_id])
        );

        for index in 1..=WINDOW {
            let octet = u8::try_from(index + 1).expect("small test index fits in u8");
            import_confirmed_record(
                &mut book,
                long_lived_record_with(1, service(index), test_addr(octet)),
            )
            .expect("test record imports");
        }
        let window = sampled_node_ids(&mut book, NOW);
        assert_eq!(window.len(), WINDOW, "the snapshot now fills one window");
        assert!(
            window.contains(&gossiped_id),
            "an id disclosed earlier in the epoch stays in the window"
        );

        let late = long_lived_record_with(1, service(9), test_addr(50));
        let late_id = late.body.node_id();
        import_confirmed_record(&mut book, late).expect("test record imports");
        assert_eq!(sampled_node_ids(&mut book, NOW), window);

        let mut now = NOW;
        let mut seen_late = false;
        for _ in 0..48 {
            now = next_epoch(now);
            seen_late |= sampled_node_ids(&mut book, now).contains(&late_id);
        }
        assert!(seen_late, "a later epoch's snapshot includes the new entry");
    }

    /// A requester learns at most one window of ids per epoch, even when every
    /// id it learned expires and new candidates replace them.
    #[test]
    fn book_churn_does_not_widen_an_epochs_disclosure() {
        let mut book = ZakuraDiscoveryBook::default();
        let window = MAX_DISCOVERY_RECORDS_PER_RESPONSE;
        let short_lived = (1..=window).map(|index| {
            let octet = u8::try_from(index).expect("small test index fits in u8");
            signed_record_with(octet.into(), service(1), test_addr(octet))
        });
        for record in short_lived {
            import_confirmed_record(&mut book, record).expect("test record imports");
        }
        let mut seen = sampled_node_ids(&mut book, NOW);
        assert_eq!(seen.len(), window);

        // Every record expires at `NOW + 60`, inside the epoch.
        let later = NOW + 61;
        assert_eq!(
            later / DISCOVERY_DISCLOSURE_EPOCH.as_secs(),
            NOW / DISCOVERY_DISCLOSURE_EPOCH.as_secs()
        );
        for index in window + 1..=2 * window {
            let octet = u8::try_from(index).expect("small test index fits in u8");
            import_confirmed_record(
                &mut book,
                long_lived_record_with(octet.into(), service(1), test_addr(octet)),
            )
            .expect("test record imports");
        }
        seen.extend(sampled_node_ids(&mut book, later));
        assert_eq!(seen.len(), window);

        // The next epoch discloses the new candidates.
        let next = sampled_node_ids(&mut book, next_epoch(later));
        assert_eq!(next.len(), window);
        assert!(next.is_disjoint(&seen));
    }

    /// Each sampled entry is rechecked, so one that expires leaves samples
    /// before its snapshot does.
    #[test]
    fn sample_rechecks_snapshot_entries() {
        let mut book = ZakuraDiscoveryBook::new(ZakuraDiscoveryBookLimits::default());
        let short_lived = signed_record_with_addrs(1, service(0), vec![test_addr(1)]);
        let short_lived_id = short_lived.body.node_id();
        let long_lived = long_lived_record_with(1, service(1), test_addr(2));
        let long_lived_id = long_lived.body.node_id();
        import_confirmed_record(&mut book, short_lived).expect("test record imports");
        import_confirmed_record(&mut book, long_lived).expect("test record imports");
        assert_eq!(
            sampled_node_ids(&mut book, NOW),
            HashSet::from([short_lived_id, long_lived_id])
        );

        let expired = NOW + 61;
        assert_eq!(
            expired / DISCOVERY_DISCLOSURE_EPOCH.as_secs(),
            NOW / DISCOVERY_DISCLOSURE_EPOCH.as_secs(),
            "the test stays in one epoch"
        );
        assert_eq!(
            sampled_node_ids(&mut book, expired),
            HashSet::from([long_lived_id])
        );
    }

    /// Guards the bounded top-k dial-candidate selection added for
    /// `claude-discovery-expensive-work-under-global-mutex`.
    ///
    /// `dial_candidates` now selects the best `limit` candidates with a partial select instead of
    /// sorting the whole book before `take(limit)`. With far more matching candidates than `limit`,
    /// the result must still be exactly the highest dial-priority candidates (most recent
    /// successful dial first), proving the partial selection keeps the same ordering as a full
    /// sort.
    #[test]
    fn dial_candidates_selects_top_priority_subset_under_limit() {
        let mut book = ZakuraDiscoveryBook::default();
        let records = (1u8..=10)
            .map(|index| signed_record_with(index.into(), service(1), test_addr(index)))
            .collect::<Vec<_>>();
        for record in &records {
            import_confirmed_record(&mut book, record.clone()).expect("test record imports");
        }

        // Three candidates get strictly increasing last-success times, so dial priority is
        // deterministic (most recent success first); the remaining seven have no successful dial.
        book.mark_dial_success(&records[5].body.node_id(), Some(test_addr(6)), NOW + 1);
        book.mark_dial_success(&records[3].body.node_id(), Some(test_addr(4)), NOW + 2);
        book.mark_dial_success(&records[7].body.node_id(), Some(test_addr(8)), NOW + 3);
        let expected_top = vec![
            records[7].body.node_id(),
            records[3].body.node_id(),
            records[5].body.node_id(),
        ];

        let mut rng = StdRng::seed_from_u64(99);
        let selected = book.dial_candidates(
            3,
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut rng,
        );

        assert_eq!(
            selected
                .iter()
                .map(|candidate| candidate.node_id)
                .collect::<Vec<_>>(),
            expected_top,
        );
    }

    /// The book offers candidates past a skipped best `limit`, in dial order,
    /// until `admit` admits `limit` of them. `Exhausted` ends the offers.
    #[test]
    fn admit_dial_candidates_refills_skipped_slots_in_dial_order() {
        let mut book = ZakuraDiscoveryBook::default();
        let records = (1u8..=10)
            .map(|index| signed_record_with(index.into(), service(1), test_addr(index)))
            .collect::<Vec<_>>();
        for record in &records {
            import_confirmed_record(&mut book, record.clone()).expect("test record imports");
        }
        // Strictly increasing failure counts make the whole dial order
        // deterministic: fewer failures first. With no dial attempt marked,
        // no failure backs a record off.
        for (failures, record) in records.iter().enumerate() {
            for _ in 0..failures {
                book.mark_dial_failure(&record.body.node_id(), NOW);
            }
        }
        let offer = |skip: usize, exhaust_after: Option<usize>| {
            let mut offered = Vec::new();
            book.admit_dial_candidates(
                3,
                &[service(1)],
                &[],
                DialCandidateExclusions {
                    connected_node_ids: &[],
                    in_flight_node_ids: &[],
                },
                NOW,
                (
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                    DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
                ),
                &mut StdRng::seed_from_u64(99),
                |candidate| {
                    offered.push(candidate.node_id);
                    if exhaust_after == Some(offered.len()) {
                        DialAdmission::Exhausted
                    } else if offered.len() <= skip {
                        DialAdmission::Skipped
                    } else {
                        DialAdmission::Admitted
                    }
                },
            );
            offered
        };
        let dial_order = records
            .iter()
            .map(|record| record.body.node_id())
            .collect::<Vec<_>>();

        assert_eq!(offer(0, None), dial_order[..3]);
        assert_eq!(
            offer(4, None),
            dial_order[..7],
            "four skips need four more candidates"
        );
        assert_eq!(offer(10, None), dial_order, "skips can drain the book");
        assert_eq!(offer(4, Some(5)), dial_order[..5]);
    }

    /// The book sorts the candidates past the best `limit` before it offers
    /// them. The partial select leaves a short slice fully sorted, so this
    /// book holds more records than that.
    #[test]
    fn admit_dial_candidates_offers_a_long_tail_in_dial_order() {
        let mut book = ZakuraDiscoveryBook::default();
        let records = (1u8..=40)
            .map(|index| signed_record_with(index.into(), service(1), test_addr(index)))
            .collect::<Vec<_>>();
        for record in &records {
            import_confirmed_record(&mut book, record.clone()).expect("test record imports");
        }
        // Strictly increasing failure counts make the whole dial order
        // deterministic: fewer failures first.
        for (failures, record) in records.iter().enumerate() {
            for _ in 0..failures {
                book.mark_dial_failure(&record.body.node_id(), NOW);
            }
        }

        let mut offered = Vec::new();
        book.admit_dial_candidates(
            3,
            &[service(1)],
            &[],
            DialCandidateExclusions {
                connected_node_ids: &[],
                in_flight_node_ids: &[],
            },
            NOW,
            (
                DEFAULT_DISCOVERY_DIAL_BACKOFF_BASE,
                DEFAULT_DISCOVERY_DIAL_BACKOFF_MAX,
            ),
            &mut StdRng::seed_from_u64(99),
            |candidate| {
                offered.push(candidate.node_id);
                DialAdmission::Skipped
            },
        );

        assert_eq!(
            offered,
            records
                .iter()
                .map(|record| record.body.node_id())
                .collect::<Vec<_>>(),
            "skips draw the rest of the book in dial order"
        );
    }

    #[tokio::test]
    async fn handle_samples_records_through_storage_path() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let wanted = ZakuraServiceId::block_sync();
        let matching = runtime_record_with(1, wanted.clone(), test_addr(1));
        let excluded = runtime_record_with(2, wanted.clone(), test_addr(2));
        let excluded_id = excluded.body.node_id();
        let other = runtime_record_with(3, ZakuraServiceId::legacy_gossip(), test_addr(3));
        for record in [matching.clone(), excluded, other] {
            import_hello_record(&handle, record).await;
        }

        let sample = handle
            .sample_peers(
                secret_key().public(),
                10,
                std::slice::from_ref(&wanted),
                &[*excluded_id.as_bytes()],
            )
            .await;

        assert_eq!(sample, vec![matching]);
    }

    /// A custom (non-built-in) service id in a `GetPeers` filter must not reveal any record
    /// a plain unfiltered query would not. Confirmation gates injected records out of
    /// samples, and the per-requester window bounds the rest: a filter selects
    /// strictly inside the set the requester can already see in full. The filter is
    /// therefore left free-form rather than restricted to an allowlist of built-in ids,
    /// which would add nothing and would silently stop filtering whenever a new service id
    /// ships.
    #[tokio::test]
    async fn handle_sample_hides_unconfirmed_records_from_custom_service_filters() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let custom_service = service(1);
        let custom_record = runtime_record_with(1, custom_service.clone(), test_addr(1));
        let requester = secret_key().public();

        // A third-party record is invisible to samples regardless of the filter, so a unique
        // service id cannot reveal whether that record reached this node's book.
        handle
            .import_peer_records([custom_record.clone()], Some(secret_key().public()))
            .await
            .expect("authentic test records import");
        assert!(handle
            .sample_peers(requester, 10, std::slice::from_ref(&custom_service), &[])
            .await
            .is_empty());
        assert!(handle
            .sample_peers(requester, 10, &[], &[])
            .await
            .is_empty());

        // Once its owner confirms it first-party, the record is one this node vouches for and
        // the filtered query reveals nothing the unfiltered query does not already return.
        import_hello_record(&handle, custom_record.clone()).await;
        assert_eq!(
            handle
                .sample_peers(requester, 10, std::slice::from_ref(&custom_service), &[])
                .await,
            vec![custom_record.clone()]
        );
        assert_eq!(
            handle.sample_peers(requester, 10, &[], &[]).await,
            vec![custom_record]
        );

        // Non-matching filters still constrain results.
        assert!(handle
            .sample_peers(requester, 10, &[ZakuraServiceId::block_sync()], &[])
            .await
            .is_empty());
    }

    #[tokio::test]
    async fn stale_discovery_admit_cannot_overwrite_newer_session() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let peer = peer_id_for(secret_key().public());

        assert_eq!(
            handle
                .admit_peer_session(
                    DiscoverySessionKey::new(peer.clone(), 2, 0),
                    ServicePeerDirection::Inbound
                )
                .await,
            ServiceAdmissionDecision::Admit
        );
        assert_eq!(handle.peer_snapshot().inbound_peers, 1);

        assert_eq!(
            handle
                .admit_peer_session(
                    DiscoverySessionKey::new(peer.clone(), 1, 0),
                    ServicePeerDirection::Inbound
                )
                .await,
            ServiceAdmissionDecision::RejectNotUseful
        );
        assert_eq!(handle.peer_snapshot().inbound_peers, 1);

        handle.remove_peer(&peer, 1).await;
        assert_eq!(
            handle.peer_snapshot().inbound_peers,
            1,
            "stale discovery cleanup must not remove the newer admission",
        );

        handle.remove_peer(&peer, 2).await;
        assert_eq!(handle.peer_snapshot().inbound_peers, 0);
    }

    #[tokio::test]
    async fn stale_discovery_stream_cleanup_cannot_remove_newer_stream_on_same_connection() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let peer = peer_id_for(secret_key().public());

        assert_eq!(
            handle
                .admit_peer_session(
                    DiscoverySessionKey::new(peer.clone(), 2, 1),
                    ServicePeerDirection::Inbound
                )
                .await,
            ServiceAdmissionDecision::Admit
        );
        assert_eq!(
            handle
                .admit_peer_session(
                    DiscoverySessionKey::new(peer.clone(), 2, 2),
                    ServicePeerDirection::Inbound
                )
                .await,
            ServiceAdmissionDecision::Admit
        );
        assert_eq!(
            handle
                .admit_peer_session(
                    DiscoverySessionKey::new(peer.clone(), 2, 2),
                    ServicePeerDirection::Inbound
                )
                .await,
            ServiceAdmissionDecision::RejectNotUseful
        );

        handle
            .remove_session(&DiscoverySessionKey::new(peer.clone(), 2, 1))
            .await;
        assert_eq!(handle.peer_snapshot().inbound_peers, 1);

        handle
            .remove_session(&DiscoverySessionKey::new(peer.clone(), 2, 2))
            .await;
        assert_eq!(handle.peer_snapshot().inbound_peers, 0);
    }

    #[tokio::test]
    async fn discovery_state_construction_works_with_default_config() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = ZakuraDiscoveryHandle::new(
            local_config_with(secret_key(), vec![test_addr(46)], vec![service(1)]),
            ZakuraDiscoveryConfig::default(),
            connected_rx,
        )
        .expect("default discovery state constructs");

        assert_eq!(
            handle.current_self_record().body.direct_addrs,
            vec![test_addr(46)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn peer_query_backoff_requires_full_connections_and_two_dialable_spares() {
        use zakura_rt::time::Instant;
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(secret_key(), vec![test_addr(47)], vec![service(1)]),
            ZakuraDiscoveryConfig {
                max_zakura_connections: 2,
                discovery_connection_headroom: 1,
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx,
            NOW,
        );
        let mut ids = Vec::new();
        for i in 1..=3 {
            let record = runtime_record_with(i.into(), service(1), test_addr(i));
            ids.push(record.body.node_id());
            import_hello_record(&handle, record).await;
        }
        let assess = || async {
            let mut unavailable: HashSet<_> = connected_peer_node_ids(&connected_tx.borrow())
                .into_iter()
                .collect();
            handle
                .update_peer_query_reserve(&HeldPlaces::default(), |c| {
                    unavailable.insert(c.node_id)
                })
                .await;
        };
        connected_tx.send_replace(vec![peer_id_for(ids[0])]);
        assert!(
            handle.next_peer_query(None).await.is_some(),
            "initial query"
        );
        let sent = Some(Instant::now());
        tokio::time::advance(Duration::from_secs(15)).await;
        assess().await;
        assert!(handle.next_peer_query(sent).await.is_none());
        tokio::time::advance(super::super::candidate_dialer::QUERY_RESERVE_VALIDITY).await;
        assert!(
            handle.next_peer_query(sent).await.is_some(),
            "a stopped dialer cannot keep delaying queries"
        );
        assess().await;
        connected_tx.send_replace(Vec::new());
        assert!(
            handle.next_peer_query(sent).await.is_some(),
            "connection lost"
        );
        connected_tx.send_replace(vec![peer_id_for(ids[0]), peer_id_for(ids[1])]);
        assess().await;
        assert!(
            handle.next_peer_query(sent).await.is_some(),
            "only one spare"
        );
        connected_tx.send_replace(vec![peer_id_for(ids[0])]);
        tokio::time::advance(Duration::from_secs(42)).await;
        assess().await;
        assert!(handle.next_peer_query(sent).await.is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            handle.next_peer_query(sent).await.is_some(),
            "healthy refresh due"
        );
        handle.mark_dial_attempt(&ids[1]).await;
        handle.mark_dial_failure(&ids[1]).await;
        assert!(
            handle.next_peer_query(Some(Instant::now())).await.is_some(),
            "a peer in backoff is not a spare"
        );
    }

    /// Issue 2805: discovery stops dialing at its outbound target, so
    /// reaching that target with two spares slows peer queries, as a full
    /// connection set does.
    #[tokio::test]
    async fn peer_query_backoff_starts_at_the_outbound_target() {
        use zakura_rt::time::Instant;
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(secret_key(), vec![test_addr(48)], vec![service(1)]),
            ZakuraDiscoveryConfig {
                max_zakura_connections: 92,
                discovery_connection_headroom: 9,
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx,
            NOW,
        );
        assert_eq!(handle.ordinary_outbound_target, 23);
        for i in 1..=2 {
            import_hello_record(
                &handle,
                runtime_record_with(i.into(), service(1), test_addr(i)),
            )
            .await;
        }
        let peers: Vec<_> = (0..23)
            .map(|_| peer_id_for(secret_key().public()))
            .collect();
        let sent = Some(Instant::now());

        connected_tx.send_replace(peers[..22].to_vec());
        handle
            .update_peer_query_reserve(&HeldPlaces::default(), |_| true)
            .await;
        assert!(
            handle.next_peer_query(sent).await.is_some(),
            "below the target"
        );
        connected_tx.send_replace(peers);
        handle
            .update_peer_query_reserve(&HeldPlaces::default(), |_| true)
            .await;
        assert!(
            handle.next_peer_query(sent).await.is_none(),
            "at the target with two spares"
        );
    }

    #[tokio::test]
    async fn dial_candidates_exclude_connected_peers_and_respect_soft_cap() {
        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(secret_key(), vec![test_addr(47)], vec![service(1)]),
            ZakuraDiscoveryConfig {
                max_zakura_connections: 2,
                discovery_connection_headroom: 1,
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx,
            NOW,
        );
        let candidate = runtime_record_with(1, service(1), test_addr(1));
        let connected = runtime_record_with(2, service(1), test_addr(2));
        let connected_id = connected.body.node_id();
        let candidate_id = candidate.body.node_id();
        import_one_peer_record(&handle, candidate.clone(), Some(candidate_id)).await;
        handle
            .import_connected_peer_record(connected, connected_id, None)
            .await
            .expect("connected self-record imports");

        connected_tx.send_replace(vec![peer_id_for(connected_id)]);
        assert!(handle.dial_candidates(&[service(1)], &[]).await.is_empty());

        let (connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_at(
            local_config_with(secret_key(), vec![test_addr(48)], vec![service(1)]),
            ZakuraDiscoveryConfig {
                max_zakura_connections: 4,
                discovery_connection_headroom: 1,
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx,
            NOW,
        );
        let connected = runtime_record_with(2, service(1), test_addr(2));
        let connected_id = connected.body.node_id();
        let candidate_id = candidate.body.node_id();
        import_one_peer_record(&handle, candidate.clone(), Some(candidate_id)).await;
        handle
            .import_connected_peer_record(connected, connected_id, None)
            .await
            .expect("connected self-record imports");

        connected_tx.send_replace(vec![peer_id_for(connected_id)]);
        assert_eq!(
            handle.dial_candidates(&[service(1)], &[]).await,
            vec![candidate_for(&candidate, false)]
        );
    }

    #[tokio::test]
    async fn dial_candidates_exclude_in_flight_peers() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let candidate = runtime_record_with(1, service(1), test_addr(1));
        let candidate_id = candidate.body.node_id();
        import_one_peer_record(&handle, candidate, Some(secret_key().public())).await;

        assert!(handle
            .dial_candidates(&[service(1)], &[candidate_id])
            .await
            .is_empty());
    }

    /// Every candidate the dialer would be offered, preferring `services`.
    async fn candidates_preferring_any_service(
        handle: &ZakuraDiscoveryHandle,
        services: &[ZakuraServiceId],
    ) -> Vec<ZakuraDiscoveryDialCandidate> {
        let mut offered = Vec::new();
        handle
            .admit_dial_candidates_preferring_any_service(
                services,
                &[],
                &HeldPlaces::default(),
                |candidate| {
                    offered.push(candidate);
                    DialAdmission::Admitted
                },
            )
            .await;
        offered
    }

    #[tokio::test]
    async fn dial_candidates_prefer_any_matching_service() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let wanted_a = service(1);
        let wanted_b = service(2);
        let matching_a = runtime_record_with(1, wanted_a.clone(), test_addr(1));
        let matching_b = runtime_record_with(2, wanted_b.clone(), test_addr(2));
        let neither = runtime_record_with(3, service(3), test_addr(3));

        for record in [&matching_a, &matching_b, &neither] {
            import_one_peer_record(&handle, record.clone(), Some(record.body.node_id())).await;
        }

        assert!(handle
            .dial_candidates(&[wanted_a, wanted_b], &[])
            .await
            .is_empty());

        let prioritized =
            candidates_preferring_any_service(&handle, &[service(1), service(2)]).await;
        assert_eq!(prioritized.len(), 3);
        assert_eq!(
            prioritized[..2]
                .iter()
                .map(|candidate| candidate.node_id)
                .collect::<HashSet<_>>(),
            HashSet::from([matching_a.body.node_id(), matching_b.body.node_id()])
        );
        assert_eq!(prioritized[2].node_id, neither.body.node_id());

        let general = candidates_preferring_any_service(&handle, &[]).await;
        assert_eq!(
            general
                .iter()
                .map(|candidate| candidate.node_id)
                .collect::<HashSet<_>>(),
            HashSet::from([
                matching_a.body.node_id(),
                matching_b.body.node_id(),
                neither.body.node_id(),
            ])
        );
    }

    #[test]
    fn discovery_dial_slot_limit_reserves_headroom_and_concurrent_cap() {
        assert_eq!(discovery_dial_slot_limit(0, 0, 8, 2, 4), 4);
        assert_eq!(discovery_dial_slot_limit(5, 0, 8, 2, 4), 1);
        assert_eq!(discovery_dial_slot_limit(6, 1, 8, 2, 4), 0);
        assert_eq!(discovery_dial_slot_limit(5, 1, 8, 2, 4), 1);
        assert_eq!(discovery_dial_slot_limit(6, 4, 8, 2, 4), 0);
        assert_eq!(discovery_dial_slot_limit(2, 0, 2, 4, 4), 0);
    }

    /// Discovery dials up to the outbound reserve, and at the connection
    /// budget floor a node that holds only its bootstrap peers still has a
    /// dial left.
    #[test]
    fn the_outbound_target_is_the_reserve_above_the_bootstrap_headroom() {
        use crate::zakura::{
            discovery::effective_discovery_connection_headroom, min_budgeted_connections,
        };

        assert_eq!(discovery_outbound_target(92, 9), 23);
        assert_eq!(discovery_outbound_target(92, 4), 23);
        assert_eq!(discovery_outbound_target(16, 4), 5);
        assert_eq!(discovery_outbound_target(6, 4), 2);
        for bootstrap_peers in [0, 3, 9, 20, 100] {
            let floor = min_budgeted_connections(bootstrap_peers);
            let headroom = effective_discovery_connection_headroom(bootstrap_peers);
            assert!(
                discovery_outbound_target(floor, headroom) > bootstrap_peers,
                "{bootstrap_peers} bootstrap peers"
            );
        }
    }

    proptest::proptest! {
        /// New dials never take connected peers and in-flight dials past the
        /// soft cap, nor in-flight dials past the concurrent-dial cap.
        #[test]
        fn discovery_dial_slot_limit_keeps_the_headroom_free(
            connected in 0usize..64,
            in_flight in 0usize..16,
            max_connections in 0usize..64,
            headroom in 0usize..16,
            max_concurrent in 0usize..16,
        ) {
            let occupied = connected + in_flight;
            let limit = discovery_dial_slot_limit(
                occupied,
                in_flight,
                max_connections,
                headroom,
                max_concurrent,
            );
            let soft_cap = max_connections.saturating_sub(headroom);
            proptest::prop_assert!(occupied + limit <= soft_cap.max(occupied));
            proptest::prop_assert!(in_flight + limit <= max_concurrent.max(in_flight));
            proptest::prop_assert_eq!(
                limit,
                soft_cap.saturating_sub(occupied).min(max_concurrent.saturating_sub(in_flight)),
                "the limit uses every free slot"
            );
        }
    }

    #[tokio::test]
    async fn dial_candidates_count_in_flight_dials_against_the_soft_cap() {
        let local = secret_key();
        let candidate_secret = NodeSecretKey::from_bytes(&[91; 32]);
        let candidate = runtime_record_with_secret(&candidate_secret, 1, service(1), test_addr(1));
        let candidate_id = candidate.body.node_id();
        let [connected_id, in_flight_a, in_flight_b] =
            [92, 93, 94].map(|byte| NodeSecretKey::from_bytes(&[byte; 32]).public());
        let (connected_tx, connected_rx) = watch::channel(vec![peer_id_for(connected_id)]);
        // A soft cap of three slots.
        let handle = discovery_handle_at(
            local_config_with(local, vec![test_addr(49)], vec![service(1)]),
            ZakuraDiscoveryConfig {
                max_zakura_connections: 4,
                discovery_connection_headroom: 1,
                ..ZakuraDiscoveryConfig::default()
            },
            connected_rx,
            NOW,
        );
        import_one_peer_record(&handle, candidate.clone(), Some(candidate_id)).await;

        assert!(
            handle
                .dial_candidates(&[service(1)], &[in_flight_a, in_flight_b])
                .await
                .is_empty(),
            "one connection and two unregistered dials fill the soft cap"
        );

        connected_tx.send_replace(vec![peer_id_for(connected_id), peer_id_for(in_flight_a)]);
        assert_eq!(
            handle.dial_candidates(&[service(1)], &[in_flight_a]).await,
            vec![candidate_for(&candidate, false)],
            "a registered in-flight dial counts once"
        );
    }

    #[tokio::test]
    async fn handle_records_are_owned_after_storage_changes() {
        let (_connected_tx, connected_rx) = watch::channel(Vec::new());
        let handle = discovery_handle_with_connected(connected_rx);
        let secret = secret_key();
        let old = {
            let mut record_body = body(&secret);
            record_body.sequence = 1;
            record_body.direct_addrs = vec![test_addr(10)];
            record_body.services = vec![service(1)];
            record_body.expires_at_unix_secs =
                current_unix_secs() + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
            ZakuraNodeRecord::sign(record_body, &secret).expect("old record signs")
        };
        let new = {
            let mut record_body = body(&secret);
            record_body.sequence = 2;
            record_body.direct_addrs = vec![test_addr(11)];
            record_body.services = vec![service(1)];
            record_body.expires_at_unix_secs =
                current_unix_secs() + DEFAULT_DISCOVERY_RECORD_TTL.as_secs();
            ZakuraNodeRecord::sign(record_body, &secret).expect("new record signs")
        };

        import_hello_record(&handle, old.clone()).await;
        let sample = handle
            .sample_peers(secret_key().public(), 1, &[], &[])
            .await;
        import_hello_record(&handle, new).await;

        assert_eq!(sample, vec![old]);
    }

    #[test]
    fn hello_verdicts_disconnect_only_for_records_no_conformant_peer_sends() {
        use crate::zakura::discovery::protocol::DiscoveryWireError;

        let disconnect = [
            DiscoveryBookError::Record(DiscoveryRecordError::Wire(
                DiscoveryWireError::InvalidProtocolRange,
            )),
            DiscoveryBookError::Record(DiscoveryRecordError::MalformedNodeId),
            DiscoveryBookError::Record(DiscoveryRecordError::InvalidSignature),
            DiscoveryBookError::Record(DiscoveryRecordError::WrongNetwork),
            DiscoveryBookError::Record(DiscoveryRecordError::WrongChain),
            DiscoveryBookError::Record(DiscoveryRecordError::IncompatibleProtocol),
            DiscoveryBookError::MismatchedConnectedPeerRecord,
        ];
        for error in disconnect {
            assert_eq!(hello_verdict(&error), RecordVerdict::Disconnect, "{error}");
        }

        let drop = [
            DiscoveryBookError::Record(DiscoveryRecordError::NoSupportedKey),
            DiscoveryBookError::Record(DiscoveryRecordError::Expired),
            DiscoveryBookError::Record(DiscoveryRecordError::FarFutureExpiry),
            DiscoveryBookError::SelfRecord,
            DiscoveryBookError::NoUsableDirectAddress,
            DiscoveryBookError::NonDialableDirectAddress {
                addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8233),
            },
            DiscoveryBookError::Limit {
                field: "service",
                actual: 9,
                max: 8,
            },
            DiscoveryBookError::VerificationCancelled,
        ];
        for error in drop {
            assert_eq!(hello_verdict(&error), RecordVerdict::Drop, "{error}");
        }
    }
}

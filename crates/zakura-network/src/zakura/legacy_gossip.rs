//! Legacy Zebra gossip compatibility over Zakura streams.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    future::Future,
    io::Cursor,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex as StdMutex, OnceLock,
    },
    task::{Context, Poll},
    time::Duration,
};

use indexmap::IndexSet;
use rand_10::{seq::SliceRandom, Rng};
use thiserror::Error;
use tokio::{
    sync::{mpsc, oneshot, Mutex, OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout, Instant},
};
use tower::{Service, ServiceExt};

use zakura_chain::{
    block::{self, Block, MAX_BLOCK_LOCATOR_LENGTH},
    serialization::{
        CompactSizeMessage, SerializationError, ZcashDeserialize, ZcashSerialize,
        MAX_HEADERS_PER_MESSAGE, MAX_PROTOCOL_MESSAGE_LEN,
    },
    transaction::{Transaction, UnminedTx, UnminedTxId},
};
use zakura_node_services::task::erased;

use crate::{
    constants::MAX_FIND_BLOCKS_RESPONSE_HASHES,
    inbound_resources::{vec_retained_bytes, InboundBudget, InboundCharge},
    protocol::{
        external::{InventoryHash, MAX_INCOMPLETE_MESSAGE_BYTES, MIN_INV_HASH_SIZE},
        internal::{InventoryResponse, PeerSource, Request, Response},
    },
    BoxError, MAX_TX_INV_IN_SENT_MESSAGE,
};

use super::trace::BlockBodySource;
use super::transport::COMPAT_RESPONSE_MAX_AGGREGATE_BYTES;
use super::TxRelaySessions;
use super::{
    spawn_supervised_peer_task, BoxRunFuture, CloseRow, Frame, FramedSend, OrderedSendError, Peer,
    ReactorBudget, ReceiveBudget, RequestResponseService, Service as ZakuraService,
    ServicePeerDirection, SessionDemand, SessionOpening, SessionPolicy, SinkReject, Stream,
    ZakuraConnId, ZakuraPeerHandle, ZakuraPeerId, ZakuraSupervisorHandle, ZakuraTrace,
    FRAME_HEADER_BYTES, LOCAL_MAX_CONTROL_FRAME_BYTES, ZAKURA_CAP_LEGACY_GOSSIP,
};

mod trace;

use trace::{LegacyRequestError, LegacyRequestResponse, LegacyRequestStart};

/// Zakura stream kind reserved for legacy gossip compatibility.
pub const ZAKURA_STREAM_GOSSIP: u16 = 2;
/// Zakura stream kind reserved for legacy inventory request/response compatibility.
pub const ZAKURA_STREAM_LEGACY_REQUESTS: u16 = 3;
/// Version of the legacy gossip compatibility stream.
pub const LEGACY_GOSSIP_VERSION: u16 = 1;
/// A block hash advertisement.
pub const MSG_ADVERTISE_BLOCK: u16 = 1;
/// A transaction-id advertisement.
pub const MSG_ADVERTISE_TX_IDS: u16 = 2;
/// Request block contents by hash.
pub const MSG_REQUEST_BLOCKS_BY_HASH: u16 = 3;
/// Request transaction contents by unmined transaction id.
pub const MSG_REQUEST_TRANSACTIONS_BY_ID: u16 = 4;
/// A chunk of one available block response.
pub const MSG_RESPONSE_BLOCK: u16 = 5;
/// A chunk of one available transaction response.
pub const MSG_RESPONSE_TRANSACTION: u16 = 6;
/// Missing block hashes.
pub const MSG_RESPONSE_MISSING_BLOCKS: u16 = 7;
/// Missing transaction ids.
pub const MSG_RESPONSE_MISSING_TRANSACTIONS: u16 = 8;
/// Request subsequent block hashes from a block locator.
pub const MSG_REQUEST_FIND_BLOCKS: u16 = 9;
/// Request subsequent block headers from a block locator.
pub const MSG_REQUEST_FIND_HEADERS: u16 = 10;
/// Request mempool transaction IDs.
pub const MSG_REQUEST_MEMPOOL_TRANSACTION_IDS: u16 = 11;
/// Ping a peer over the request/response stream.
pub const MSG_REQUEST_PING: u16 = 12;
/// Push an unsolicited transaction to a peer.
pub const MSG_REQUEST_PUSH_TRANSACTION: u16 = 13;
/// Subsequent block hashes response.
pub const MSG_RESPONSE_BLOCK_HASHES: u16 = 14;
/// Subsequent block headers response.
pub const MSG_RESPONSE_BLOCK_HEADERS: u16 = 15;
/// Mempool transaction IDs response.
pub const MSG_RESPONSE_TRANSACTION_IDS: u16 = 16;
/// Pong response for a ping request.
pub const MSG_RESPONSE_PONG: u16 = 17;
/// Nil response for fire-and-forget legacy requests.
pub const MSG_RESPONSE_NIL: u16 = 18;

const LEGACY_GOSSIP_INBOUND_QUEUE: usize = 256;
const LEGACY_GOSSIP_DECODED_SLOTS: usize = 8;
/// The share of [`LEGACY_GOSSIP_DECODED_SLOTS`] one peer may hold across all of its
/// gossip sessions, so a single peer cannot keep every other peer's gossip out.
const LEGACY_GOSSIP_PEER_DECODED_SLOTS: usize = 2;
const LEGACY_REQUEST_IN_FLIGHT_LIMIT: usize = 64;
/// Decoded compatibility work that the inbound queue and its handlers may retain,
/// until each handler hands its payload to the inbound service.
///
/// Later owners, such as mempool verification, keep the decoded payload outside this
/// budget. Queue slots do not bound variable-size payloads. A queued transaction can
/// be as large as a protocol message, so the in-flight limit binds first for
/// wire-maximum requests, and the queue holds many more ordinary ones.
///
/// Each node runs one sink, so the memory plan counts this budget once, as the
/// fixed term `legacy_inbound`.
pub(crate) const LEGACY_INBOUND_RETAINED_BYTES: u64 =
    // Widening usize to u64 is lossless on supported targets.
    (LEGACY_REQUEST_IN_FLIGHT_LIMIT * MAX_PROTOCOL_MESSAGE_LEN) as u64;
/// Inventory fetches that one request client runs at once, including retries.
const LEGACY_CLIENT_INVENTORY_SLOTS: usize = 256;
/// Other requests that one request client runs at once. They have a partition of
/// their own so saturated inventory fetches cannot delay chain discovery or Ping.
const LEGACY_CLIENT_CONTROL_SLOTS: usize = 32;
/// Requests that one request client runs at once. Each request holds at most one
/// outbound compatibility exchange grant at a time.
pub(super) const LEGACY_CLIENT_REQUEST_SLOTS: usize =
    LEGACY_CLIENT_INVENTORY_SLOTS + LEGACY_CLIENT_CONTROL_SLOTS;
const LEGACY_GOSSIP_SERVICE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_FIRST_SEEN_TTL: Duration = Duration::from_secs(10 * 60);
const DEFAULT_FIRST_SEEN_CAPACITY: usize = 50_000;
/// A failed gossip inbound attempt that consumed at least this long is treated as
/// "expensive" (a slow/backpressured/timed-out service), and the same inventory is
/// placed in a short cooldown. The first-seen cache is only updated after a
/// *successful* call, so without this an authenticated peer could replay the same
/// valid advertisement while the inbound service is slow/erroring and make the
/// serial gossip worker re-pay the full 30s readiness/call budget for every
/// duplicate. Fast failures stay below this threshold and remain immediately
/// retryable, so a transient blip does not drop the advertisement.
const LEGACY_GOSSIP_EXPENSIVE_ATTEMPT: Duration = Duration::from_secs(1);
/// How long an expensive failed attempt suppresses duplicate copies of the same
/// inventory before a genuine re-advertisement may retry.
const LEGACY_GOSSIP_DUPLICATE_COOLDOWN: Duration = Duration::from_secs(30);
const LEGACY_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long one transaction request attempt may run once the connection
/// starts its exchange, before the next candidate peer is tried. Time queued
/// behind earlier requests to the same peer counts only toward
/// [`LEGACY_TRANSACTION_ATTEMPT_TOTAL_TIMEOUT`].
///
/// This is above the 5 s limit on a Zakura peer's inbound service
/// (`MAX_INBOUND_RESPONSE_TIME` in `zakurad`), so a silent or trickling peer
/// is cut off soon after an honest one would have answered. That limit does
/// not cover encoding, the serving node's own queue or the transfer, so a very
/// slow honest response falls back to the next candidate.
const LEGACY_TRANSACTION_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(8);
/// How long one transaction request attempt may run in total, counted from
/// when it passes the client's pacing wait, including time queued behind
/// earlier requests to the same peer.
///
/// A connection serves one request at a time, so three honest 4 s answers
/// from one peer finish by 12 s. With negligible readiness and pacing delays,
/// an attempt that gives up by 13 s leaves about 7 s of the mempool's 20 s
/// download deadline (`TRANSACTION_DOWNLOAD_TIMEOUT` in `zakurad`) for the next
/// candidate, or about 4 s after the dual stack's 3 s legacy try
/// (`DUAL_STACK_LEGACY_INVENTORY_TIMEOUT`). This bounds each candidate's hold
/// on an attempt; it does not guarantee the fallback finishes in time.
const LEGACY_TRANSACTION_ATTEMPT_TOTAL_TIMEOUT: Duration = Duration::from_secs(13);
const SOURCE_INVENTORY_MISSING_RETRIES: usize = 8;
const SOURCE_INVENTORY_MISSING_RETRY_DELAY: Duration = Duration::from_millis(500);
/// Distinct peers a block or transaction request tries: the primary and up to
/// two fallbacks, since a missing answer is a reason to look elsewhere.
const LEGACY_INVENTORY_REQUEST_ATTEMPTS: usize = 3;
/// Distinct peers any other request tries. Empty discovery and mempool answers
/// are normal at the tip, so these keep a single fallback.
const LEGACY_REQUEST_ATTEMPTS: usize = 2;
const LEGACY_REQUEST_READY_TIMEOUT: Duration = Duration::from_secs(10);
/// Reserve half of each connection's stream-open budget for native ordered
/// streams, reconnects, and other request clients.
const LEGACY_REQUEST_STREAM_RATE_DIVISOR: u32 = 2;
/// How long the dual-stack tries the (buffered) legacy peer set for an inventory
/// fetch before falling back to Zakura. Without this bound, a node that upgraded
/// all its peers to Zakura (and so has no ready legacy peer) would block every
/// fetch on the legacy peer set forever, starving the Zakura path.
///
/// For a single block, this bounds only the wait for the peer set to hand the
/// request to a legacy peer. A full block can take longer than this to transfer,
/// so once a connection owns the request, the node keeps that transfer and also
/// asks Zakura peers. The first block to arrive wins.
const DUAL_STACK_LEGACY_INVENTORY_TIMEOUT: Duration = Duration::from_secs(3);
const LEGACY_RESPONSE_CHUNK_BYTES: usize = 512 * 1024;
/// Bound framing work while allowing a maximum-size item in 256-byte chunks.
pub(super) const LEGACY_RESPONSE_MAX_FRAMES: usize = 8192;
const REQUEST_ID_BYTES: usize = 8;
const RESPONSE_CHUNK_HEADER_BYTES: usize = REQUEST_ID_BYTES + 1;
const NO_STOP_HASH: block::Hash = block::Hash([0; 32]);
pub(crate) const LEGACY_GOSSIP_SERVICE_STREAMS: [Stream; 2] = [
    Stream {
        kind: ZAKURA_STREAM_GOSSIP,
        version: LEGACY_GOSSIP_VERSION,
        frame_cap: LOCAL_MAX_CONTROL_FRAME_BYTES,
        capability: ZAKURA_CAP_LEGACY_GOSSIP,
        ..Stream::PERSISTENT
    },
    Stream {
        kind: ZAKURA_STREAM_LEGACY_REQUESTS,
        version: LEGACY_GOSSIP_VERSION,
        frame_cap: LOCAL_MAX_CONTROL_FRAME_BYTES,
        capability: ZAKURA_CAP_LEGACY_GOSSIP,
        ..Stream::REQUEST_RESPONSE
    },
];

/// Service-declared streams for legacy gossip compatibility.
pub(crate) fn legacy_gossip_streams() -> &'static [Stream] {
    &LEGACY_GOSSIP_SERVICE_STREAMS
}

/// The frame cap of the legacy gossip stream, kind [`ZAKURA_STREAM_GOSSIP`].
// Widening u32 to u64 is lossless.
const LEGACY_GOSSIP_FRAME_BYTES: u64 = LEGACY_GOSSIP_SERVICE_STREAMS[0].frame_cap as u64;
/// The frame cap of the legacy request stream, kind
/// [`ZAKURA_STREAM_LEGACY_REQUESTS`].
// Widening u32 to u64 is lossless.
const LEGACY_REQUEST_FRAME_BYTES: u64 = LEGACY_GOSSIP_SERVICE_STREAMS[1].frame_cap as u64;
const _: () = assert!(LEGACY_GOSSIP_SERVICE_STREAMS[0].kind == ZAKURA_STREAM_GOSSIP);
const _: () = assert!(LEGACY_GOSSIP_SERVICE_STREAMS[1].kind == ZAKURA_STREAM_LEGACY_REQUESTS);

/// The legacy gossip stream's share of one connection, for kind
/// [`ZAKURA_STREAM_GOSSIP`].
///
/// - Receive: two frames. The gossip receive loop decodes each frame and hands it
///   to the inbound queue without waiting, dropping it when the queue is full. It
///   holds one frame while the reader admits the next.
/// - Output: four frames. Outbound gossip drops a frame that does not fit, here or
///   in the node's compatibility allowance (`COMPAT_NODE_OUTPUT_BYTES`), so a peer
///   that stops reading loses advertisements instead of holding more memory.
pub const LEGACY_GOSSIP_BUDGET: ReactorBudget = ReactorBudget {
    receive: ReceiveBudget::unsolicited_only(2 * LEGACY_GOSSIP_FRAME_BYTES),
    output: 4 * LEGACY_GOSSIP_FRAME_BYTES,
}
.assert_frame_cap(LEGACY_GOSSIP_SERVICE_STREAMS[0].frame_cap);

/// The legacy request stream's share of one connection, for kind
/// [`ZAKURA_STREAM_LEGACY_REQUESTS`].
///
/// A connection's serving loop runs one outbound exchange at a time, so a
/// conformant peer has one request and one response in flight on it.
/// - Receive: one request frame in `unsolicited`, which this node holds while
///   its service runs, plus the response payload of this node's one exchange in
///   `per_request`, up to `COMPAT_RESPONSE_MAX_AGGREGATE_BYTES`. The exchange's
///   frames and decode copies are funded separately by
///   [`super::COMPAT_EXCHANGE_BUDGET`].
/// - Output: one maximal response: the aggregate cap, plus a quarter for its frames'
///   overhead. A request reserves its whole response bound before its service runs,
///   here and in the node's compatibility allowance (`COMPAT_NODE_OUTPUT_BYTES`), and a
///   bound above this share refuses the request. A peer's retry after its own timeout
///   waits while a maximal response is still running.
pub const LEGACY_REQUESTS_BUDGET: ReactorBudget = ReactorBudget {
    // Widening usize to u64 is lossless on supported targets.
    receive: ReceiveBudget {
        unsolicited: LEGACY_REQUEST_FRAME_BYTES,
        per_request: COMPAT_RESPONSE_MAX_AGGREGATE_BYTES as u64,
    },
    // Widening usize to u64 is lossless on supported targets.
    output: (COMPAT_RESPONSE_MAX_AGGREGATE_BYTES + COMPAT_RESPONSE_MAX_AGGREGATE_BYTES / 4) as u64,
}
.assert_frame_cap(LEGACY_GOSSIP_SERVICE_STREAMS[1].frame_cap);

/// One legacy TCP connection's ingress: the decoder holds at most one incomplete
/// message of `MAX_INCOMPLETE_MESSAGE_BYTES`, a header and a protocol-maximum body.
///
/// TCP is not a Zakura stream kind, so this budget never enters
/// [`super::ReactorShares`]. [`crate::config::Config::tcp_ingress_bound_bytes`] multiplies
/// it by the TCP connection limit. TCP output is outside this budget.
pub const TCP_INGRESS_BUDGET: ReactorBudget = ReactorBudget {
    // Widening usize to u64 is lossless on supported targets.
    receive: ReceiveBudget::unsolicited_only(MAX_INCOMPLETE_MESSAGE_BYTES as u64),
    output: 0,
};

static FIRST_SEEN_BY_SUPERVISOR: OnceLock<std::sync::Mutex<HashMap<u64, FirstSeenCache>>> =
    OnceLock::new();
static NEXT_LEGACY_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// The adapter's switch for transaction traffic. It holds `tx-relay`'s
/// live-session record, or `None` when `tx-relay` is not registered, and
/// then every check is one branch on the empty option.
///
/// With a live session, the adapter stops moving that peer's transactions.
/// It checks when a message arrives from the peer, and when it chooses the
/// peers an advert goes to or a request may ask. Work queued or chosen
/// before the session went live still runs. Each check looks at the message
/// kind first, so block traffic never reads the record.
#[derive(Clone, Debug, Default)]
struct TxRelaySwitch(Option<TxRelaySessions>);

impl TxRelaySwitch {
    /// The switch for adapters built from `supervisor`.
    fn for_supervisor(supervisor: &ZakuraSupervisorHandle) -> Self {
        Self(supervisor.tx_relay_sessions().cloned())
    }

    /// Whether `tx-relay` has a live session for `peer`. Callers check the
    /// message kind first.
    fn relays(&self, peer: &ZakuraPeerId) -> bool {
        self.0
            .as_ref()
            .is_some_and(|sessions| sessions.is_live(peer))
    }

    /// Whether the adapter drops `frame` from or to `peer`: a transaction id
    /// advert while `peer` has a live `tx-relay` session.
    fn drops_advert(&self, peer: &ZakuraPeerId, frame: &LegacyGossipFrame) -> bool {
        self.0.is_some()
            && matches!(frame, LegacyGossipFrame::AdvertiseTransactionIds(_))
            && self.relays(peer)
    }

    /// The answer the adapter gives in place of serving `frame` from `peer`,
    /// when it is a transaction request and `peer` has a live `tx-relay`
    /// session. `None` means serve it as usual.
    fn answer_for(&self, peer: &ZakuraPeerId, frame: &LegacyRequestFrame) -> Option<Response> {
        self.0.as_ref()?;
        if !frame.kind().is_transaction() || !self.relays(peer) {
            return None;
        }
        frame.tx_relay_answer()
    }

    /// Whether the adapter must not send a request of `kind` to `peer`.
    fn skips_request(&self, peer: &ZakuraPeerId, kind: LegacyRequestKind) -> bool {
        self.0.is_some() && kind.is_transaction() && self.relays(peer)
    }
}

/// Counts `count` transaction messages of `message_type` received on the
/// adapter, with `tx-relay` on or off. Each decoded wire message counts once
/// by its type: a chunked transaction once its chunks are reassembled, and a
/// `Nil` answer to a mempool request as an empty id list (type 16).
fn count_received_tx_messages(message_type: u16, count: u64) {
    metrics::counter!(
        "zakura.p2p.legacy.inbound.tx_messages",
        "type" => message_type_label(message_type),
    )
    .increment(count);
}

/// Counts one adapter frame of `message_type` dropped at the full inbound
/// queue, as `work`, gossip or request.
fn count_queue_full(work: &'static str, message_type: u16) {
    metrics::counter!(
        "zakura.p2p.legacy.inbound.queue_full",
        "work" => work,
        "type" => message_type_label(message_type),
    )
    .increment(1);
}

/// A metric label for a legacy message type.
fn message_type_label(message_type: u16) -> &'static str {
    match message_type {
        MSG_ADVERTISE_BLOCK => "1",
        MSG_ADVERTISE_TX_IDS => "2",
        MSG_REQUEST_BLOCKS_BY_HASH => "3",
        MSG_REQUEST_TRANSACTIONS_BY_ID => "4",
        MSG_RESPONSE_BLOCK => "5",
        MSG_RESPONSE_TRANSACTION => "6",
        MSG_RESPONSE_MISSING_BLOCKS => "7",
        MSG_RESPONSE_MISSING_TRANSACTIONS => "8",
        MSG_REQUEST_FIND_BLOCKS => "9",
        MSG_REQUEST_FIND_HEADERS => "10",
        MSG_REQUEST_MEMPOOL_TRANSACTION_IDS => "11",
        MSG_REQUEST_PING => "12",
        MSG_REQUEST_PUSH_TRANSACTION => "13",
        MSG_RESPONSE_BLOCK_HASHES => "14",
        MSG_RESPONSE_BLOCK_HEADERS => "15",
        MSG_RESPONSE_TRANSACTION_IDS => "16",
        MSG_RESPONSE_PONG => "17",
        MSG_RESPONSE_NIL => "18",
        _ => "other",
    }
}

/// A typed legacy gossip frame carried by Zakura stream kind 2.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LegacyGossipFrame {
    /// Advertise one block hash.
    AdvertiseBlock(block::Hash),
    /// Advertise one or more unmined transaction IDs.
    AdvertiseTransactionIds(Vec<UnminedTxId>),
}

impl LegacyGossipFrame {
    /// Convert a legacy network request into a gossip frame.
    pub fn from_request(request: Request) -> Result<Self, LegacyGossipError> {
        match request {
            Request::AdvertiseBlock(block, _)
            | Request::AdvertiseBlockToAll(block)
            | Request::AdvertiseMinedBlock(block) => Ok(Self::AdvertiseBlock(block.hash)),
            Request::AdvertiseTransactionIds(ids, _) => Self::advertise_transaction_ids(ids),
            request => Err(LegacyGossipError::UnsupportedRequest(request.command())),
        }
    }

    /// Build a tx-id gossip frame, enforcing the outbound non-empty/cap invariant.
    pub fn advertise_transaction_ids(
        ids: impl IntoIterator<Item = UnminedTxId>,
    ) -> Result<Self, LegacyGossipError> {
        let ids = collect_outbound_tx_ids(ids)?;
        Ok(Self::AdvertiseTransactionIds(ids))
    }

    /// Convert this typed frame to a Zakura wire frame.
    pub fn encode_frame(&self) -> Result<Frame, LegacyGossipError> {
        match self {
            Self::AdvertiseBlock(hash) => {
                let mut payload = Vec::new();
                hash.zcash_serialize(&mut payload)?;
                Ok(Frame {
                    message_type: MSG_ADVERTISE_BLOCK,
                    flags: 0,
                    payload,
                })
            }
            Self::AdvertiseTransactionIds(ids) => {
                let ids = outbound_tx_id_slice(ids)?;
                let mut payload = Vec::new();
                write_tx_id_list(&mut payload, ids)?;
                Ok(Frame {
                    message_type: MSG_ADVERTISE_TX_IDS,
                    flags: 0,
                    payload,
                })
            }
        }
    }

    /// Decode a Zakura frame into a typed gossip frame.
    pub fn decode_frame(frame: Frame) -> Result<Self, LegacyGossipError> {
        if frame.flags != 0 {
            return Err(LegacyGossipError::UnsupportedFlags(frame.flags));
        }

        match frame.message_type {
            MSG_ADVERTISE_BLOCK => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let hash = block::Hash::zcash_deserialize(&mut reader)?;
                reject_trailing(&reader)?;
                Ok(Self::AdvertiseBlock(hash))
            }
            MSG_ADVERTISE_TX_IDS => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let ids = read_tx_id_list(&mut reader)?;
                if ids.is_empty() {
                    return Err(LegacyGossipError::EmptyTransactionAdvertisement);
                }
                reject_trailing(&reader)?;
                Ok(Self::AdvertiseTransactionIds(ids))
            }
            message_type => Err(LegacyGossipError::UnknownMessageType(message_type)),
        }
    }

    /// This frame's wire message type.
    fn message_type(&self) -> u16 {
        match self {
            Self::AdvertiseBlock(_) => MSG_ADVERTISE_BLOCK,
            Self::AdvertiseTransactionIds(_) => MSG_ADVERTISE_TX_IDS,
        }
    }

    fn into_request(self, peer_id: ZakuraPeerId) -> Request {
        match self {
            Self::AdvertiseBlock(hash) => {
                Request::AdvertiseBlock(hash.into(), Some(PeerSource::Zakura(peer_id)))
            }
            Self::AdvertiseTransactionIds(ids) => Request::AdvertiseTransactionIds(
                ids.into_iter().collect(),
                Some(PeerSource::Zakura(peer_id)),
            ),
        }
    }
}

/// The inventory IDs an outbound legacy request asked for, used by
/// `LegacyResponseCodec::decode_response` to reject unsolicited items.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum RequestedInventory {
    /// Requested block hashes.
    Blocks(HashSet<block::Hash>),
    /// Requested transaction IDs, in the same form as the request encoding.
    Transactions(HashSet<UnminedTxId>),
}

/// A typed legacy inventory request carried by Zakura stream kind 3.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LegacyRequestFrame {
    /// Request block contents by hash.
    BlocksByHash(Vec<block::Hash>),
    /// Request transaction contents by unmined transaction id.
    TransactionsById(Vec<UnminedTxId>),
    /// Request block hashes after a locator.
    FindBlocks {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optional stop hash.
        stop: Option<block::Hash>,
    },
    /// Request block headers after a locator.
    FindHeaders {
        /// Hashes of known blocks, ordered from highest height to lowest height.
        known_blocks: Vec<block::Hash>,
        /// Optional stop hash.
        stop: Option<block::Hash>,
    },
    /// Request mempool transaction IDs.
    MempoolTransactionIds,
    /// Ping a peer.
    Ping,
    /// Push an unsolicited transaction.
    PushTransaction(UnminedTx),
}

impl LegacyRequestFrame {
    /// Convert a legacy network request into an inventory request frame.
    pub fn from_request(request: Request) -> Result<Self, LegacyGossipError> {
        match request {
            Request::BlockByHashPrimary { hash, .. } => {
                Ok(Self::BlocksByHash(std::iter::once(hash).collect()))
            }
            Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                let hashes = truncate_to_inventory_cap(hashes)?;
                Ok(Self::BlocksByHash(hashes))
            }
            Request::TransactionsById(ids) | Request::TransactionsByIdFrom { ids, .. } => {
                let ids = truncate_to_inventory_cap(ids)?;
                Ok(Self::TransactionsById(ids))
            }
            Request::FindBlocks { known_blocks, stop } => {
                ensure_block_locator_count(known_blocks.len())?;
                Ok(Self::FindBlocks { known_blocks, stop })
            }
            Request::FindHeaders { known_blocks, stop } => {
                ensure_block_locator_count(known_blocks.len())?;
                Ok(Self::FindHeaders { known_blocks, stop })
            }
            Request::MempoolTransactionIds => Ok(Self::MempoolTransactionIds),
            Request::Ping(_) => Ok(Self::Ping),
            Request::PushTransaction(transaction, _) => Ok(Self::PushTransaction(transaction)),
            request => Err(LegacyGossipError::UnsupportedRequest(request.command())),
        }
    }

    /// Convert this typed request to a Zakura wire frame.
    pub fn encode_frame(&self) -> Result<Frame, LegacyGossipError> {
        match self {
            Self::BlocksByHash(hashes) => {
                let mut payload = Vec::new();
                write_hash_list(&mut payload, hashes)?;
                Ok(Frame {
                    message_type: MSG_REQUEST_BLOCKS_BY_HASH,
                    flags: 0,
                    payload,
                })
            }
            Self::TransactionsById(ids) => {
                let mut payload = Vec::new();
                write_tx_id_list(&mut payload, ids)?;
                Ok(Frame {
                    message_type: MSG_REQUEST_TRANSACTIONS_BY_ID,
                    flags: 0,
                    payload,
                })
            }
            Self::FindBlocks { known_blocks, stop } => {
                let mut payload = Vec::new();
                write_block_locator(&mut payload, known_blocks, *stop)?;
                Ok(Frame {
                    message_type: MSG_REQUEST_FIND_BLOCKS,
                    flags: 0,
                    payload,
                })
            }
            Self::FindHeaders { known_blocks, stop } => {
                let mut payload = Vec::new();
                write_block_locator(&mut payload, known_blocks, *stop)?;
                Ok(Frame {
                    message_type: MSG_REQUEST_FIND_HEADERS,
                    flags: 0,
                    payload,
                })
            }
            Self::MempoolTransactionIds => Ok(Frame {
                message_type: MSG_REQUEST_MEMPOOL_TRANSACTION_IDS,
                flags: 0,
                payload: Vec::new(),
            }),
            Self::Ping => Ok(Frame {
                message_type: MSG_REQUEST_PING,
                flags: 0,
                payload: Vec::new(),
            }),
            Self::PushTransaction(transaction) => Ok(Frame {
                message_type: MSG_REQUEST_PUSH_TRANSACTION,
                flags: 0,
                payload: transaction.transaction().zcash_serialize_to_vec()?,
            }),
        }
    }

    /// Decode a Zakura frame into a typed inventory request.
    pub fn decode_frame(frame: Frame) -> Result<Self, LegacyGossipError> {
        Self::decode_borrowed(&frame)
    }

    /// [`decode_frame`](Self::decode_frame) without taking the frame.
    fn decode_borrowed(frame: &Frame) -> Result<Self, LegacyGossipError> {
        if frame.flags != 0 {
            return Err(LegacyGossipError::UnsupportedFlags(frame.flags));
        }

        match frame.message_type {
            MSG_REQUEST_BLOCKS_BY_HASH => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let hashes = read_hash_list(&mut reader)?;
                reject_trailing(&reader)?;
                Ok(Self::BlocksByHash(hashes))
            }
            MSG_REQUEST_TRANSACTIONS_BY_ID => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let ids = read_tx_id_list(&mut reader)?;
                reject_trailing(&reader)?;
                Ok(Self::TransactionsById(ids))
            }
            MSG_REQUEST_FIND_BLOCKS => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let (known_blocks, stop) = read_block_locator(&mut reader)?;
                reject_trailing(&reader)?;
                Ok(Self::FindBlocks { known_blocks, stop })
            }
            MSG_REQUEST_FIND_HEADERS => {
                let mut reader = Cursor::new(frame.payload.as_slice());
                let (known_blocks, stop) = read_block_locator(&mut reader)?;
                reject_trailing(&reader)?;
                Ok(Self::FindHeaders { known_blocks, stop })
            }
            MSG_REQUEST_MEMPOOL_TRANSACTION_IDS => {
                if !frame.payload.is_empty() {
                    return Err(LegacyGossipError::TrailingBytes);
                }
                Ok(Self::MempoolTransactionIds)
            }
            MSG_REQUEST_PING => {
                if !frame.payload.is_empty() {
                    return Err(LegacyGossipError::TrailingBytes);
                }
                Ok(Self::Ping)
            }
            MSG_REQUEST_PUSH_TRANSACTION => {
                let mut bytes = frame.payload.as_slice();
                let transaction = Transaction::zcash_deserialize_bounded(&mut bytes)?;
                if !bytes.is_empty() {
                    return Err(LegacyGossipError::TrailingBytes);
                }
                Ok(Self::PushTransaction(UnminedTx::from(transaction)))
            }
            message_type => Err(LegacyGossipError::UnknownMessageType(message_type)),
        }
    }

    fn into_service_request(self, peer_id: ZakuraPeerId) -> Option<Request> {
        match self {
            Self::BlocksByHash(hashes) => Some(Request::BlocksByHash(hashes.into_iter().collect())),
            Self::TransactionsById(ids) => {
                Some(Request::TransactionsById(ids.into_iter().collect()))
            }
            Self::FindBlocks { known_blocks, stop } => {
                Some(Request::FindBlocks { known_blocks, stop })
            }
            Self::FindHeaders { known_blocks, stop } => {
                Some(Request::FindHeaders { known_blocks, stop })
            }
            Self::MempoolTransactionIds => Some(Request::MempoolTransactionIds),
            Self::Ping => None,
            Self::PushTransaction(transaction) => Some(Request::PushTransaction(
                transaction,
                Some(PeerSource::Zakura(peer_id)),
            )),
        }
    }

    /// The answer this node gives in place of serving a transaction request
    /// whose peer's transactions belong to `tx-relay`: every id missing, an
    /// empty mempool, or done for a push, whose body is dropped. `None` for
    /// other requests.
    fn tx_relay_answer(&self) -> Option<Response> {
        match self {
            Self::TransactionsById(ids) => Some(Response::Transactions(
                ids.iter()
                    .copied()
                    .map(InventoryResponse::Missing)
                    .collect(),
            )),
            Self::MempoolTransactionIds => Some(Response::TransactionIds(Vec::new())),
            Self::PushTransaction(_) => Some(Response::Nil),
            Self::BlocksByHash(_)
            | Self::FindBlocks { .. }
            | Self::FindHeaders { .. }
            | Self::Ping => None,
        }
    }

    fn kind(&self) -> LegacyRequestKind {
        match self {
            Self::BlocksByHash(_) => LegacyRequestKind::Blocks,
            Self::TransactionsById(_) => LegacyRequestKind::Transactions,
            Self::FindBlocks { .. } => LegacyRequestKind::FindBlocks,
            Self::FindHeaders { .. } => LegacyRequestKind::FindHeaders,
            Self::MempoolTransactionIds => LegacyRequestKind::MempoolTransactionIds,
            Self::Ping => LegacyRequestKind::Ping,
            Self::PushTransaction(_) => LegacyRequestKind::PushTransaction,
        }
    }
}

#[cfg(test)]
impl LegacyRequestFrame {
    /// Decodes `frames`, the answer to this request sent as `request_id`, as
    /// the request client decodes an answer: bound to the inventory it asked
    /// for. A test seam for `tx-relay`'s adapter tests.
    pub(super) fn decode_answer(
        &self,
        request_id: u64,
        frames: Vec<Frame>,
    ) -> Result<Response, LegacyGossipError> {
        let requested = match self {
            Self::BlocksByHash(hashes) => {
                Some(RequestedInventory::Blocks(hashes.iter().copied().collect()))
            }
            Self::TransactionsById(ids) => Some(RequestedInventory::Transactions(
                ids.iter().copied().collect(),
            )),
            _ => None,
        };
        LegacyResponseCodec::decode_response(request_id, self.kind(), frames, requested.as_ref())
    }
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(super) enum LegacyRequestKind {
    Blocks,
    Transactions,
    FindBlocks,
    FindHeaders,
    MempoolTransactionIds,
    Ping,
    PushTransaction,
}

impl LegacyRequestKind {
    /// Whether this kind moves transactions, so `tx-relay` takes it over for
    /// a peer with a live session.
    fn is_transaction(self) -> bool {
        match self {
            Self::Transactions | Self::MempoolTransactionIds | Self::PushTransaction => true,
            Self::Blocks | Self::FindBlocks | Self::FindHeaders | Self::Ping => false,
        }
    }

    /// Distinct peers one request of this kind tries before giving up.
    fn max_attempts(self) -> usize {
        match self {
            Self::Blocks | Self::Transactions => LEGACY_INVENTORY_REQUEST_ATTEMPTS,
            Self::FindBlocks
            | Self::FindHeaders
            | Self::MempoolTransactionIds
            | Self::Ping
            | Self::PushTransaction => LEGACY_REQUEST_ATTEMPTS,
        }
    }

    fn command(self) -> &'static str {
        match self {
            LegacyRequestKind::Blocks => "BlocksByHash",
            LegacyRequestKind::Transactions => "TransactionsById",
            LegacyRequestKind::FindBlocks => "FindBlocks",
            LegacyRequestKind::FindHeaders => "FindHeaders",
            LegacyRequestKind::MempoolTransactionIds => "MempoolTransactionIds",
            LegacyRequestKind::Ping => "Ping",
            LegacyRequestKind::PushTransaction => "PushTransaction",
        }
    }

    fn message_type(self) -> u16 {
        match self {
            LegacyRequestKind::Blocks => MSG_REQUEST_BLOCKS_BY_HASH,
            LegacyRequestKind::Transactions => MSG_REQUEST_TRANSACTIONS_BY_ID,
            LegacyRequestKind::FindBlocks => MSG_REQUEST_FIND_BLOCKS,
            LegacyRequestKind::FindHeaders => MSG_REQUEST_FIND_HEADERS,
            LegacyRequestKind::MempoolTransactionIds => MSG_REQUEST_MEMPOOL_TRANSACTION_IDS,
            LegacyRequestKind::Ping => MSG_REQUEST_PING,
            LegacyRequestKind::PushTransaction => MSG_REQUEST_PUSH_TRANSACTION,
        }
    }
}

pub(super) struct LegacyResponseCodec;

/// One response item, with completed inventory payloads decoded by the reader.
///
/// Raw frames also let the codec decode responses independently of the transport.
#[derive(Debug)]
pub(super) enum LegacyResponseItem {
    /// A control/list frame, or raw inventory chunks for standalone decoding.
    Frame(Frame),
    /// A complete block, including the reader's trailing-byte check.
    Block(Arc<Block>),
    /// A complete transaction, including the reader's trailing-byte check.
    Transaction(UnminedTx),
}

impl From<Frame> for LegacyResponseItem {
    fn from(frame: Frame) -> Self {
        Self::Frame(frame)
    }
}

impl LegacyResponseCodec {
    pub(super) fn encode_response(
        request_id: u64,
        response: Response,
        max_frame_bytes: u32,
        max_message_bytes: u32,
    ) -> Result<Vec<Frame>, LegacyGossipError> {
        let mut frames = Vec::new();
        // Bound the cumulative response so a peer that requests many available
        // blocks/transactions cannot force us to serialize and retain an
        // unbounded `Vec<Frame>` before the first byte is written. The budget is
        // shared across every frame of this response and aborts encoding early.
        let mut budget = ResponseEncodeBudget::default();
        match response {
            Response::Blocks(blocks) => {
                let mut missing = Vec::new();
                for block in blocks {
                    match block {
                        InventoryResponse::Available((block, _)) => {
                            // A withdrawn temporary body is reported missing, as on legacy TCP.
                            // Encoding is this transport's write start: frames are queued to the
                            // stream only after it.
                            let encoded = match block.pending_send() {
                                // A prepared body is chunked from its shared buffer.
                                Some(permit) => {
                                    permit.try_start_write(|| match permit.prepared_bytes() {
                                        Some(bytes) => Ok(Cow::Borrowed(bytes)),
                                        None => block.zcash_serialize_to_vec().map(Cow::Owned),
                                    })
                                }
                                None => Some(block.zcash_serialize_to_vec().map(Cow::Owned)),
                            };
                            match encoded {
                                Some(bytes) => push_chunked_response(
                                    &mut frames,
                                    &mut budget,
                                    MSG_RESPONSE_BLOCK,
                                    request_id,
                                    max_frame_bytes,
                                    max_message_bytes,
                                    &bytes?,
                                )?,
                                None => missing.push(block.hash()),
                            }
                        }
                        InventoryResponse::Missing(hash) => missing.push(hash),
                    }
                }
                if !missing.is_empty() {
                    push_response_frame(
                        &mut frames,
                        &mut budget,
                        missing_blocks_frame(request_id, missing)?,
                    )?;
                }
            }
            Response::Transactions(transactions) => {
                let mut missing = Vec::new();
                for transaction in transactions {
                    match transaction {
                        InventoryResponse::Available((transaction, _)) => {
                            push_chunked_response(
                                &mut frames,
                                &mut budget,
                                MSG_RESPONSE_TRANSACTION,
                                request_id,
                                max_frame_bytes,
                                max_message_bytes,
                                &transaction.transaction().zcash_serialize_to_vec()?,
                            )?;
                        }
                        InventoryResponse::Missing(id) => missing.push(id),
                    }
                }
                if !missing.is_empty() {
                    push_response_frame(
                        &mut frames,
                        &mut budget,
                        missing_transactions_frame(request_id, missing)?,
                    )?;
                }
            }
            Response::BlockHashes(hashes) => {
                // FindBlocks should already be service-capped; overflowing the wire cap is a bug.
                push_response_frame(
                    &mut frames,
                    &mut budget,
                    block_hashes_frame(request_id, hashes)?,
                )?;
            }
            Response::BlockHeaders(headers) => {
                // FindHeaders is protocol-capped by MAX_HEADERS_PER_MESSAGE; reject overflow.
                push_response_frame(
                    &mut frames,
                    &mut budget,
                    block_headers_frame(request_id, headers)?,
                )?;
            }
            Response::TransactionIds(ids) => {
                // Mempools can exceed one legacy inv response, so advertise the first capped page.
                push_response_frame(
                    &mut frames,
                    &mut budget,
                    transaction_ids_frame(request_id, truncate_to_inventory_cap(ids)?)?,
                )?;
            }
            Response::Pong(_) => {
                push_response_frame(
                    &mut frames,
                    &mut budget,
                    id_only_frame(MSG_RESPONSE_PONG, request_id),
                )?;
            }
            Response::Nil => {
                push_response_frame(
                    &mut frames,
                    &mut budget,
                    id_only_frame(MSG_RESPONSE_NIL, request_id),
                )?;
            }
            response => return Err(LegacyGossipError::UnexpectedResponse(response.command())),
        }
        Ok(frames)
    }

    pub(super) fn decode_response(
        request_id: u64,
        request_kind: LegacyRequestKind,
        items: impl IntoIterator<Item = impl Into<LegacyResponseItem>>,
        requested: Option<&RequestedInventory>,
    ) -> Result<Response, LegacyGossipError> {
        let (requested_block_hashes, requested_transaction_ids) = match requested {
            Some(RequestedInventory::Blocks(hashes)) => (Some(hashes), None),
            Some(RequestedInventory::Transactions(ids)) => (None, Some(ids)),
            None => (None, None),
        };
        let mut blocks = Vec::new();
        let mut transactions = Vec::new();
        let mut block_hashes = Vec::new();
        let mut block_headers = Vec::new();
        let mut transaction_ids = Vec::new();
        let mut saw_pong = false;
        let mut saw_nil = false;
        let mut reassembler = ResponseReassembler::new(request_id);

        for item in items {
            let item = match item.into() {
                LegacyResponseItem::Frame(frame) => {
                    if frame.flags != 0 {
                        return Err(LegacyGossipError::UnsupportedFlags(frame.flags));
                    }
                    match frame.message_type {
                        MSG_RESPONSE_BLOCK => {
                            if request_kind != LegacyRequestKind::Blocks {
                                return Err(LegacyGossipError::UnexpectedResponse("Blocks"));
                            }
                            let Some(bytes) = reassembler.accept(&frame.payload)? else {
                                continue;
                            };
                            let mut remaining = bytes.as_slice();
                            let block = Block::zcash_deserialize_bounded(&mut remaining)?;
                            if !remaining.is_empty() {
                                return Err(LegacyGossipError::TrailingBytes);
                            }
                            LegacyResponseItem::Block(Arc::new(block))
                        }
                        MSG_RESPONSE_TRANSACTION => {
                            if request_kind != LegacyRequestKind::Transactions {
                                return Err(LegacyGossipError::UnexpectedResponse("Transactions"));
                            }
                            let Some(bytes) = reassembler.accept(&frame.payload)? else {
                                continue;
                            };
                            let mut remaining = bytes.as_slice();
                            let transaction =
                                Transaction::zcash_deserialize_bounded(&mut remaining)?;
                            if !remaining.is_empty() {
                                return Err(LegacyGossipError::TrailingBytes);
                            }
                            LegacyResponseItem::Transaction(transaction.into())
                        }
                        _ => LegacyResponseItem::Frame(frame),
                    }
                }
                decoded => {
                    reassembler.reject_if_active()?;
                    decoded
                }
            };

            match item {
                LegacyResponseItem::Block(block) => {
                    if request_kind != LegacyRequestKind::Blocks {
                        return Err(LegacyGossipError::UnexpectedResponse("Blocks"));
                    }
                    // Bind the delivered block to a hash we actually requested.
                    // Without this, a peer can substitute any other valid block
                    // for the one requested, corrupting downstream hash/source
                    // accounting (the response is correlated only by request id
                    // and kind, not by hash).
                    if let Some(requested) = requested_block_hashes {
                        let hash = block.hash();
                        if !requested.contains(&hash) {
                            return Err(LegacyGossipError::UnsolicitedBlock(hash));
                        }
                    }
                    blocks.push(InventoryResponse::Available((block.into(), None)));
                }
                LegacyResponseItem::Transaction(transaction) => {
                    if request_kind != LegacyRequestKind::Transactions {
                        return Err(LegacyGossipError::UnexpectedResponse("Transactions"));
                    }
                    // Bind the delivered transaction to an ID we requested, as
                    // for blocks above.
                    if let Some(requested) = requested_transaction_ids {
                        if !requested.contains(&transaction.id()) {
                            return Err(LegacyGossipError::UnsolicitedTransaction(
                                transaction.id(),
                            ));
                        }
                    }
                    transactions.push(InventoryResponse::Available((transaction, None)));
                    count_received_tx_messages(MSG_RESPONSE_TRANSACTION, 1);
                }
                LegacyResponseItem::Frame(frame) => match frame.message_type {
                    MSG_RESPONSE_MISSING_BLOCKS => {
                        if request_kind != LegacyRequestKind::Blocks {
                            return Err(LegacyGossipError::UnexpectedResponse("MissingBlocks"));
                        }
                        reassembler.reject_if_active()?;
                        for hash in decode_hashes_response(request_id, frame.payload)? {
                            // A peer may only report blocks we requested as missing.
                            if let Some(requested) = requested_block_hashes {
                                if !requested.contains(&hash) {
                                    return Err(LegacyGossipError::UnsolicitedBlock(hash));
                                }
                            }
                            blocks.push(InventoryResponse::Missing(hash));
                        }
                    }
                    MSG_RESPONSE_MISSING_TRANSACTIONS => {
                        if request_kind != LegacyRequestKind::Transactions {
                            return Err(LegacyGossipError::UnexpectedResponse(
                                "MissingTransactions",
                            ));
                        }
                        reassembler.reject_if_active()?;
                        for id in decode_tx_ids_response(request_id, frame.payload)? {
                            if let Some(requested) = requested_transaction_ids {
                                if !requested.contains(&id) {
                                    return Err(LegacyGossipError::UnsolicitedTransaction(id));
                                }
                            }
                            transactions.push(InventoryResponse::Missing(id));
                        }
                        count_received_tx_messages(MSG_RESPONSE_MISSING_TRANSACTIONS, 1);
                    }
                    MSG_RESPONSE_BLOCK_HASHES => {
                        if request_kind != LegacyRequestKind::FindBlocks {
                            return Err(LegacyGossipError::UnexpectedResponse("BlockHashes"));
                        }
                        reassembler.reject_if_active()?;
                        block_hashes.extend(decode_hashes_response(request_id, frame.payload)?);
                    }
                    MSG_RESPONSE_BLOCK_HEADERS => {
                        if request_kind != LegacyRequestKind::FindHeaders {
                            return Err(LegacyGossipError::UnexpectedResponse("BlockHeaders"));
                        }
                        reassembler.reject_if_active()?;
                        block_headers.extend(decode_block_headers(request_id, frame.payload)?);
                    }
                    MSG_RESPONSE_TRANSACTION_IDS => {
                        if request_kind != LegacyRequestKind::MempoolTransactionIds {
                            return Err(LegacyGossipError::UnexpectedResponse("TransactionIds"));
                        }
                        reassembler.reject_if_active()?;
                        transaction_ids.extend(decode_tx_ids_response(request_id, frame.payload)?);
                        count_received_tx_messages(MSG_RESPONSE_TRANSACTION_IDS, 1);
                    }
                    MSG_RESPONSE_PONG => {
                        if request_kind != LegacyRequestKind::Ping {
                            return Err(LegacyGossipError::UnexpectedResponse("Pong"));
                        }
                        reassembler.reject_if_active()?;
                        decode_id_only_response(request_id, frame.payload)?;
                        saw_pong = true;
                    }
                    MSG_RESPONSE_NIL => {
                        // NIL is the empty-result sentinel for chain discovery and
                        // mempool queries: the inbound service answers an empty
                        // FindBlocks/FindHeaders/MempoolTransactionIds (and a queued
                        // PushTransaction) with Response::Nil, so accept it for those
                        // kinds and let the final match below turn it into that
                        // kind's empty response. Inventory fetches and Ping must not
                        // receive a bare NIL — for BlocksByHash/TransactionsById it
                        // means the peer has none of the requested items, so reject
                        // it as unexpected and let the caller fall back to another
                        // peer (rather than silently returning an empty fetch).
                        match request_kind {
                            LegacyRequestKind::FindBlocks
                            | LegacyRequestKind::FindHeaders
                            | LegacyRequestKind::MempoolTransactionIds
                            | LegacyRequestKind::PushTransaction => {}
                            LegacyRequestKind::Blocks
                            | LegacyRequestKind::Transactions
                            | LegacyRequestKind::Ping => {
                                return Err(LegacyGossipError::UnexpectedResponse("Nil"));
                            }
                        }
                        reassembler.reject_if_active()?;
                        decode_id_only_response(request_id, frame.payload)?;
                        // An empty mempool answer, which counts as the id list
                        // it stands for.
                        if request_kind == LegacyRequestKind::MempoolTransactionIds {
                            count_received_tx_messages(MSG_RESPONSE_TRANSACTION_IDS, 1);
                        }
                        saw_nil = true;
                    }
                    message_type => {
                        return Err(LegacyGossipError::UnknownMessageType(message_type))
                    }
                },
            }
        }

        reassembler.finish()?;

        match request_kind {
            LegacyRequestKind::Blocks if blocks.is_empty() => {
                Err(LegacyGossipError::MissingResponse(request_kind.command()))
            }
            LegacyRequestKind::Blocks => Ok(Response::Blocks(blocks)),
            LegacyRequestKind::Transactions if transactions.is_empty() => {
                Err(LegacyGossipError::MissingResponse(request_kind.command()))
            }
            LegacyRequestKind::Transactions => Ok(Response::Transactions(transactions)),
            LegacyRequestKind::FindBlocks => {
                if block_hashes.len() > MAX_FIND_BLOCKS_RESPONSE_HASHES {
                    return Err(LegacyGossipError::TooManyInventoryItems(block_hashes.len()));
                }
                // An honest responder lists distinct consecutive chain hashes.
                let mut seen = HashSet::with_capacity(block_hashes.len());
                if let Some(hash) = block_hashes.iter().find(|hash| !seen.insert(**hash)) {
                    return Err(LegacyGossipError::DuplicateBlockHash(*hash));
                }
                Ok(Response::BlockHashes(block_hashes))
            }
            LegacyRequestKind::FindHeaders => Ok(Response::BlockHeaders(block_headers)),
            LegacyRequestKind::MempoolTransactionIds => {
                Ok(Response::TransactionIds(transaction_ids))
            }
            LegacyRequestKind::Ping if saw_pong => Ok(Response::Pong(Duration::ZERO)),
            LegacyRequestKind::PushTransaction if saw_nil => Ok(Response::Nil),
            LegacyRequestKind::Ping | LegacyRequestKind::PushTransaction => {
                Err(LegacyGossipError::MissingResponse(request_kind.command()))
            }
        }
    }
}

fn collect_outbound_tx_ids(
    ids: impl IntoIterator<Item = UnminedTxId>,
) -> Result<Vec<UnminedTxId>, LegacyGossipError> {
    let max_tx_inv_in_message = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE)?;
    let ids: Vec<_> = ids.into_iter().take(max_tx_inv_in_message).collect();
    if ids.is_empty() {
        return Err(LegacyGossipError::EmptyTransactionAdvertisement);
    }
    Ok(ids)
}

fn truncate_to_inventory_cap<T>(
    items: impl IntoIterator<Item = T>,
) -> Result<Vec<T>, LegacyGossipError> {
    // Legacy `inv` uses the transaction inventory cap for both tx IDs and block hashes.
    let max = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE)?;
    let mut collected = Vec::new();
    let mut dropped = 0usize;

    for item in items {
        if collected.len() < max {
            collected.push(item);
        } else {
            dropped = dropped.saturating_add(1);
        }
    }

    if dropped > 0 {
        debug!(
            dropped,
            max, "legacy inventory request exceeded item cap; dropping extras"
        );
    }

    Ok(collected)
}

fn write_hash_list(out: &mut Vec<u8>, hashes: &[block::Hash]) -> Result<(), LegacyGossipError> {
    ensure_inventory_count(hashes.len())?;
    CompactSizeMessage::try_from(hashes.len())?.zcash_serialize(&mut *out)?;
    for hash in hashes {
        hash.zcash_serialize(&mut *out)?;
    }
    Ok(())
}

fn read_hash_list(reader: &mut Cursor<&[u8]>) -> Result<Vec<block::Hash>, LegacyGossipError> {
    let count = bounded_inventory_count(reader)?;
    let mut hashes = Vec::with_capacity(fitting_capacity(reader, count, HASH_LEN));
    for _ in 0..count {
        hashes.push(block::Hash::zcash_deserialize(&mut *reader)?);
    }
    Ok(hashes)
}

fn write_block_locator(
    out: &mut Vec<u8>,
    known_blocks: &[block::Hash],
    stop: Option<block::Hash>,
) -> Result<(), LegacyGossipError> {
    ensure_block_locator_count(known_blocks.len())?;
    CompactSizeMessage::try_from(known_blocks.len())?.zcash_serialize(&mut *out)?;
    for hash in known_blocks {
        hash.zcash_serialize(&mut *out)?;
    }
    stop.unwrap_or(NO_STOP_HASH).zcash_serialize(&mut *out)?;
    Ok(())
}

fn read_block_locator(
    reader: &mut Cursor<&[u8]>,
) -> Result<(Vec<block::Hash>, Option<block::Hash>), LegacyGossipError> {
    let count = bounded_block_locator_count(reader)?;
    let mut known_blocks = Vec::with_capacity(fitting_capacity(reader, count, HASH_LEN));
    for _ in 0..count {
        known_blocks.push(block::Hash::zcash_deserialize(&mut *reader)?);
    }
    let stop_hash = block::Hash::zcash_deserialize(&mut *reader)?;
    // A zero stop hash is the legacy locator sentinel for "no stop hash".
    let stop = (stop_hash != NO_STOP_HASH).then_some(stop_hash);
    Ok((known_blocks, stop))
}

fn write_tx_id_list(out: &mut Vec<u8>, ids: &[UnminedTxId]) -> Result<(), LegacyGossipError> {
    ensure_inventory_count(ids.len())?;
    CompactSizeMessage::try_from(ids.len())?.zcash_serialize(&mut *out)?;
    for id in ids {
        InventoryHash::from(id).zcash_serialize(&mut *out)?;
    }
    Ok(())
}

fn read_tx_id_list(reader: &mut Cursor<&[u8]>) -> Result<Vec<UnminedTxId>, LegacyGossipError> {
    let count = bounded_inventory_count(reader)?;
    let mut ids = Vec::with_capacity(fitting_capacity(reader, count, MIN_INV_HASH_SIZE));
    for _ in 0..count {
        let inv = InventoryHash::zcash_deserialize(&mut *reader)?;
        let Some(id) = inv.unmined_tx_id() else {
            return Err(LegacyGossipError::NonTransactionInventory);
        };
        ids.push(id);
    }
    Ok(ids)
}

/// Byte length of an encoded block hash.
const HASH_LEN: usize = 32;

/// Limits a declared `count` to the `item_len`-byte items the unread payload
/// can hold, so a short frame cannot reserve its full declared capacity.
fn fitting_capacity(reader: &Cursor<&[u8]>, count: usize, item_len: usize) -> usize {
    let read = usize::try_from(reader.position()).unwrap_or(usize::MAX);
    count.min(reader.get_ref().len().saturating_sub(read) / item_len)
}

fn bounded_inventory_count(reader: &mut Cursor<&[u8]>) -> Result<usize, LegacyGossipError> {
    let count = usize::from(CompactSizeMessage::zcash_deserialize(reader)?);
    ensure_inventory_count(count)?;
    Ok(count)
}

fn ensure_inventory_count(count: usize) -> Result<(), LegacyGossipError> {
    let max = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE)?;
    if count > max {
        return Err(LegacyGossipError::TooManyInventoryItems(count));
    }
    Ok(())
}

fn bounded_block_locator_count(reader: &mut Cursor<&[u8]>) -> Result<usize, LegacyGossipError> {
    let count = usize::from(CompactSizeMessage::zcash_deserialize(reader)?);
    ensure_block_locator_count(count)?;
    Ok(count)
}

fn ensure_block_locator_count(count: usize) -> Result<(), LegacyGossipError> {
    let max = usize::try_from(MAX_BLOCK_LOCATOR_LENGTH)?;
    if count > max {
        return Err(LegacyGossipError::TooManyBlockLocatorHashes(count));
    }
    Ok(())
}

fn write_header_list(
    out: &mut Vec<u8>,
    headers: &[zakura_node_services::block_memory::HeaderHandle],
) -> Result<(), LegacyGossipError> {
    ensure_header_count(headers.len())?;
    CompactSizeMessage::try_from(headers.len())?.zcash_serialize(&mut *out)?;
    for header in headers {
        // The wire form of a counted header: the header, then a zero transaction count.
        header.zcash_serialize(&mut *out)?;
        CompactSizeMessage::try_from(0usize)?.zcash_serialize(&mut *out)?;
    }
    Ok(())
}

/// Reads a header list. These headers come from a peer, so they have no read
/// admission. The exchange's grant funds them while it decodes, and the requester's
/// pipeline owns them after that.
fn read_header_list(
    reader: &mut Cursor<&[u8]>,
) -> Result<Vec<zakura_node_services::block_memory::HeaderHandle>, LegacyGossipError> {
    let count = bounded_header_count(reader)?;
    let mut headers = Vec::with_capacity(count);
    for _ in 0..count {
        headers.push(
            block::CountedHeader::zcash_deserialize(&mut *reader)?
                .header
                .into(),
        );
    }
    Ok(headers)
}

fn bounded_header_count(reader: &mut Cursor<&[u8]>) -> Result<usize, LegacyGossipError> {
    let count = usize::from(CompactSizeMessage::zcash_deserialize(reader)?);
    ensure_header_count(count)?;
    Ok(count)
}

fn ensure_header_count(count: usize) -> Result<(), LegacyGossipError> {
    if count > MAX_HEADERS_PER_MESSAGE {
        return Err(LegacyGossipError::TooManyHeaders(count));
    }
    Ok(())
}

/// Tracks the cumulative size of an encoded legacy response so the inbound
/// responder aborts a single request's response early instead of buffering an
/// unbounded `Vec<Frame>` before the first byte is written. The outbound reader
/// enforces a symmetric per-response cap via `LegacyResponseBudget`.
#[derive(Default)]
struct ResponseEncodeBudget {
    bytes: usize,
    frames: usize,
}

impl ResponseEncodeBudget {
    /// Account for one buffered response frame's payload, rejecting the whole
    /// response once cumulative payload bytes exceed the responder aggregate
    /// budget.
    fn account(&mut self, payload_len: usize) -> Result<(), LegacyGossipError> {
        if self.frames >= LEGACY_RESPONSE_MAX_FRAMES {
            return Err(LegacyGossipError::ResponseFrameBudget);
        }
        self.frames += 1;
        self.bytes = self.bytes.saturating_add(payload_len);
        if self.bytes > COMPAT_RESPONSE_MAX_AGGREGATE_BYTES {
            return Err(LegacyGossipError::ResponseAggregateBudget(self.bytes));
        }
        Ok(())
    }
}

/// Push one fully-built response frame, charging it against the aggregate
/// budget first so an over-budget response aborts before it is retained.
fn push_response_frame(
    frames: &mut Vec<Frame>,
    budget: &mut ResponseEncodeBudget,
    frame: Frame,
) -> Result<(), LegacyGossipError> {
    budget.account(frame.payload.len())?;
    frames.push(frame);
    Ok(())
}

/// The object bytes each chunk frame carries under these caps, or `None` when the
/// caps leave no room for an object byte.
///
/// A chunk frame fits the *effective* outbound cap: the smaller of the negotiated
/// frame payload cap (`max_frame_bytes - FRAME_HEADER_BYTES`) and the peer's
/// negotiated `max_message_bytes`. The handshake clamps the two caps independently,
/// so sizing against the frame cap alone produces chunk frames whose payload exceeds
/// the peer's accepted message cap, which the peer (and our own
/// `write_response_frame`) reject as oversize.
pub(super) fn response_chunk_bytes(max_frame_bytes: u32, max_message_bytes: u32) -> Option<usize> {
    let max_payload_bytes = usize::try_from(max_frame_bytes)
        .ok()?
        .saturating_sub(FRAME_HEADER_BYTES)
        .min(usize::try_from(max_message_bytes).ok()?);
    let max_chunk_bytes = max_payload_bytes.checked_sub(RESPONSE_CHUNK_HEADER_BYTES)?;
    (max_chunk_bytes > 0).then(|| LEGACY_RESPONSE_CHUNK_BYTES.min(max_chunk_bytes))
}

fn push_chunked_response(
    frames: &mut Vec<Frame>,
    budget: &mut ResponseEncodeBudget,
    message_type: u16,
    request_id: u64,
    max_frame_bytes: u32,
    max_message_bytes: u32,
    bytes: &[u8],
) -> Result<(), LegacyGossipError> {
    if bytes.len() > MAX_PROTOCOL_MESSAGE_LEN {
        return Err(LegacyGossipError::OversizedResponse(bytes.len()));
    }

    let chunk_bytes = response_chunk_bytes(max_frame_bytes, max_message_bytes)
        .ok_or(LegacyGossipError::OversizedResponse(bytes.len()))?;

    debug_assert!(!bytes.is_empty());
    let chunk_count = bytes.len().div_ceil(chunk_bytes);

    for (index, chunk) in bytes.chunks(chunk_bytes).enumerate() {
        budget.account(RESPONSE_CHUNK_HEADER_BYTES + chunk.len())?;
        let mut payload = Vec::with_capacity(RESPONSE_CHUNK_HEADER_BYTES + chunk.len());
        // The stream prelude already has this id, but each response frame repeats it so
        // malformed peers are rejected at the frame boundary before decoding payload bytes.
        payload.extend_from_slice(&request_id.to_le_bytes());
        payload.push(u8::from(index + 1 == chunk_count));
        payload.extend_from_slice(chunk);
        frames.push(Frame {
            message_type,
            flags: 0,
            payload,
        });
    }
    Ok(())
}

struct ResponseReassembler {
    expected_id: u64,
    active: bool,
    buffer: Vec<u8>,
}

impl ResponseReassembler {
    fn new(expected_id: u64) -> Self {
        Self {
            expected_id,
            active: false,
            buffer: Vec::new(),
        }
    }

    fn accept(&mut self, payload: &[u8]) -> Result<Option<Vec<u8>>, LegacyGossipError> {
        let (response_id, is_last, bytes) = decode_response_chunk_header(payload)?;
        if response_id != self.expected_id {
            return Err(LegacyGossipError::WrongRequestId {
                expected: self.expected_id,
                actual: response_id,
            });
        }

        let new_len = self
            .buffer
            .len()
            .checked_add(bytes.len())
            .ok_or(LegacyGossipError::OversizedResponse(usize::MAX))?;
        if new_len > MAX_PROTOCOL_MESSAGE_LEN {
            return Err(LegacyGossipError::OversizedResponse(new_len));
        }
        self.active = true;
        self.buffer.extend_from_slice(bytes);

        if is_last {
            self.active = false;
            Ok(Some(std::mem::take(&mut self.buffer)))
        } else {
            Ok(None)
        }
    }

    fn reject_if_active(&self) -> Result<(), LegacyGossipError> {
        if self.active {
            Err(LegacyGossipError::IncompleteResponseChunk)
        } else {
            Ok(())
        }
    }

    fn finish(self) -> Result<(), LegacyGossipError> {
        if self.active {
            Err(LegacyGossipError::IncompleteResponseChunk)
        } else {
            Ok(())
        }
    }
}

fn decode_response_chunk_header(payload: &[u8]) -> Result<(u64, bool, &[u8]), LegacyGossipError> {
    if payload.len() < RESPONSE_CHUNK_HEADER_BYTES {
        return Err(LegacyGossipError::TruncatedResponse);
    }
    let (request_id, payload) = read_request_id(payload)?;
    Ok((request_id, payload[0] != 0, &payload[1..]))
}

fn missing_blocks_frame(
    request_id: u64,
    hashes: Vec<block::Hash>,
) -> Result<Frame, LegacyGossipError> {
    let mut payload = Vec::new();
    // Missing responses also repeat the id, keeping all response-frame validation local.
    payload.extend_from_slice(&request_id.to_le_bytes());
    write_hash_list(&mut payload, &hashes)?;
    Ok(Frame {
        message_type: MSG_RESPONSE_MISSING_BLOCKS,
        flags: 0,
        payload,
    })
}

fn missing_transactions_frame(
    request_id: u64,
    ids: Vec<UnminedTxId>,
) -> Result<Frame, LegacyGossipError> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&request_id.to_le_bytes());
    write_tx_id_list(&mut payload, &ids)?;
    Ok(Frame {
        message_type: MSG_RESPONSE_MISSING_TRANSACTIONS,
        flags: 0,
        payload,
    })
}

fn block_hashes_frame(
    request_id: u64,
    hashes: Vec<block::Hash>,
) -> Result<Frame, LegacyGossipError> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&request_id.to_le_bytes());
    write_hash_list(&mut payload, &hashes)?;
    Ok(Frame {
        message_type: MSG_RESPONSE_BLOCK_HASHES,
        flags: 0,
        payload,
    })
}

fn block_headers_frame(
    request_id: u64,
    headers: Vec<zakura_node_services::block_memory::HeaderHandle>,
) -> Result<Frame, LegacyGossipError> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&request_id.to_le_bytes());
    write_header_list(&mut payload, &headers)?;
    Ok(Frame {
        message_type: MSG_RESPONSE_BLOCK_HEADERS,
        flags: 0,
        payload,
    })
}

fn transaction_ids_frame(
    request_id: u64,
    ids: Vec<UnminedTxId>,
) -> Result<Frame, LegacyGossipError> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&request_id.to_le_bytes());
    write_tx_id_list(&mut payload, &ids)?;
    Ok(Frame {
        message_type: MSG_RESPONSE_TRANSACTION_IDS,
        flags: 0,
        payload,
    })
}

fn id_only_frame(message_type: u16, request_id: u64) -> Frame {
    Frame {
        message_type,
        flags: 0,
        payload: request_id.to_le_bytes().to_vec(),
    }
}

fn read_request_id(payload: &[u8]) -> Result<(u64, &[u8]), LegacyGossipError> {
    if payload.len() < REQUEST_ID_BYTES {
        return Err(LegacyGossipError::TruncatedResponse);
    }
    let mut id_bytes = [0; REQUEST_ID_BYTES];
    id_bytes.copy_from_slice(&payload[..REQUEST_ID_BYTES]);
    Ok((u64::from_le_bytes(id_bytes), &payload[REQUEST_ID_BYTES..]))
}

fn verify_response_id(request_id: u64, payload: &[u8]) -> Result<&[u8], LegacyGossipError> {
    let (response_id, payload) = read_request_id(payload)?;
    if response_id != request_id {
        return Err(LegacyGossipError::WrongRequestId {
            expected: request_id,
            actual: response_id,
        });
    }
    Ok(payload)
}

fn decode_hashes_response(
    request_id: u64,
    payload: Vec<u8>,
) -> Result<Vec<block::Hash>, LegacyGossipError> {
    let payload = verify_response_id(request_id, &payload)?;
    let mut reader = Cursor::new(payload);
    let hashes = read_hash_list(&mut reader)?;
    reject_trailing(&reader)?;
    Ok(hashes)
}

fn decode_tx_ids_response(
    request_id: u64,
    payload: Vec<u8>,
) -> Result<Vec<UnminedTxId>, LegacyGossipError> {
    let payload = verify_response_id(request_id, &payload)?;
    let mut reader = Cursor::new(payload);
    let ids = read_tx_id_list(&mut reader)?;
    reject_trailing(&reader)?;
    Ok(ids)
}

fn decode_block_headers(
    request_id: u64,
    payload: Vec<u8>,
) -> Result<Vec<zakura_node_services::block_memory::HeaderHandle>, LegacyGossipError> {
    let payload = verify_response_id(request_id, &payload)?;
    let mut reader = Cursor::new(payload);
    let headers = read_header_list(&mut reader)?;
    reject_trailing(&reader)?;
    Ok(headers)
}

fn decode_id_only_response(request_id: u64, payload: Vec<u8>) -> Result<(), LegacyGossipError> {
    let payload = verify_response_id(request_id, &payload)?;
    if !payload.is_empty() {
        return Err(LegacyGossipError::TrailingBytes);
    }
    Ok(())
}

fn outbound_tx_id_slice(ids: &[UnminedTxId]) -> Result<&[UnminedTxId], LegacyGossipError> {
    let max_tx_inv_in_message = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE)?;
    let ids = &ids[..ids.len().min(max_tx_inv_in_message)];
    if ids.is_empty() {
        return Err(LegacyGossipError::EmptyTransactionAdvertisement);
    }
    Ok(ids)
}

fn reject_trailing(reader: &Cursor<&[u8]>) -> Result<(), LegacyGossipError> {
    let len = u64::try_from(reader.get_ref().len())?;
    if reader.position() != len {
        return Err(LegacyGossipError::TrailingBytes);
    }
    Ok(())
}

/// Broadcasts legacy gossip frames to outbound-ready Zakura peers.
#[derive(Clone, Debug)]
pub struct ZakuraGossipBroadcast {
    first_seen: FirstSeenCache,
    outbound: LegacyGossipOutbound,
    switch: TxRelaySwitch,
}

impl ZakuraGossipBroadcast {
    /// Create a broadcaster from a Zakura supervisor.
    pub fn new(supervisor: ZakuraSupervisorHandle) -> Self {
        let first_seen = first_seen_for_supervisor(&supervisor);
        let outbound = outbound_for_supervisor(&supervisor);
        Self {
            first_seen,
            outbound,
            switch: TxRelaySwitch::for_supervisor(&supervisor),
        }
    }

    async fn broadcast(
        &self,
        frame: LegacyGossipFrame,
        exclude: Option<&ZakuraPeerId>,
    ) -> Result<(), BoxError> {
        self.outbound.remember_latest_block(&frame);
        self.outbound
            .send_to_peers(frame, exclude, &self.switch)
            .await
    }

    async fn record_first_seen(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        self.first_seen.record_first_seen(frame).await
    }

    async fn unseen(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        self.first_seen.unseen(frame).await
    }

    async fn mark_seen(&self, frame: &LegacyGossipFrame) {
        self.first_seen.record_seen(frame).await;
    }
}

/// Ownership claim held across the transport's ordered-stream reopen gap after a
/// gossip session exits while its connection stays up.
#[derive(Clone, Copy, Debug)]
struct GossipGapClaim {
    conn_id: ZakuraConnId,
}

/// Consecutive gossip sessions on one connection that ended without delivering a
/// single frame before the service retires the peer's gossip stream. Generous:
/// honest peers send frames, and transient stream errors do not repeat eight
/// times in a row on a healthy connection.
const MAX_GOSSIP_NO_FRAME_SESSIONS: u32 = 8;

/// Per-connection counter of consecutive zero-frame session exits, so a peer
/// cycling stream EOFs cannot convert endless reopen churn into a permanently
/// claim-pinned connection.
#[derive(Clone, Copy, Debug)]
struct GossipSessionChurn {
    conn_id: ZakuraConnId,
    no_frame_exits: u32,
    retired: bool,
}

/// Session and reopen-gap claim state, kept under one lock so a session removal
/// and its gap claim are always observed together.
#[derive(Debug, Default)]
struct LegacyGossipOutboundState {
    sessions: HashMap<ZakuraPeerId, LegacyGossipPeerSession>,
    gap_claims: HashMap<ZakuraPeerId, GossipGapClaim>,
    churn: HashMap<ZakuraPeerId, GossipSessionChurn>,
}

#[derive(Clone, Debug, Default)]
struct LegacyGossipOutbound {
    state: Arc<StdMutex<LegacyGossipOutboundState>>,
    latest_block: Arc<StdMutex<Option<block::Hash>>>,
}

impl LegacyGossipOutbound {
    fn insert(&self, session: LegacyGossipPeerSession) -> bool {
        let mut state = self
            .state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned");
        if state.sessions.get(session.peer_id()).is_some_and(|active| {
            active.conn_id() > session.conn_id()
                || (active.conn_id() == session.conn_id()
                    && active.session_id() >= session.session_id())
        }) {
            return false;
        }
        // A retired connection must not be resurrected by a new stream — the
        // remote initiates streams on inbound connections and could otherwise
        // churn sessions at its own pace.
        if state
            .churn
            .get(session.peer_id())
            .is_some_and(|churn| churn.conn_id == session.conn_id() && churn.retired)
        {
            return false;
        }
        state.gap_claims.remove(session.peer_id());
        state.sessions.insert(session.peer_id().clone(), session);
        true
    }

    /// Retire exactly one gossip session and claim its connection across the
    /// transport's reopen gap.
    ///
    /// The transport reopens gossip streams on the same connection, so a delayed
    /// teardown from an earlier stream session must not retire a reopened
    /// session: removal requires an exact `(conn_id, session_id)` match, and the
    /// gap claim is inserted only when that removal happened.
    ///
    /// `no_frame_exit` marks a session that ended without delivering a single
    /// frame; enough of those in a row retires the peer's gossip stream on this
    /// connection instead of claiming another reopen gap.
    fn finish_session(
        &self,
        peer: &ZakuraPeerId,
        conn_id: ZakuraConnId,
        session_id: u64,
        no_frame_exit: bool,
    ) {
        let mut state = self
            .state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned");
        let matches_exact = state.sessions.get(peer).is_some_and(|session| {
            session.conn_id() == conn_id && session.session_id() == session_id
        });
        if !matches_exact {
            return;
        }
        state.sessions.remove(peer);

        let churn = state
            .churn
            .entry(peer.clone())
            .and_modify(|churn| {
                // A newer connection starts a fresh churn record.
                if churn.conn_id != conn_id {
                    *churn = GossipSessionChurn {
                        conn_id,
                        no_frame_exits: 0,
                        retired: false,
                    };
                }
            })
            .or_insert(GossipSessionChurn {
                conn_id,
                no_frame_exits: 0,
                retired: false,
            });
        if no_frame_exit {
            churn.no_frame_exits = churn.no_frame_exits.saturating_add(1);
            if churn.no_frame_exits >= MAX_GOSSIP_NO_FRAME_SESSIONS {
                churn.retired = true;
            }
        } else {
            churn.no_frame_exits = 0;
        }

        if churn.retired {
            // No gap claim: the retired stream will not be reopened, so holding
            // connection ownership across a gap would pin the connection open
            // for a service that has given up on it.
            debug!(
                ?peer,
                conn_id, "retiring Zakura legacy-gossip stream after repeated zero-frame sessions"
            );
            state.gap_claims.remove(peer);
        } else {
            state
                .gap_claims
                .insert(peer.clone(), GossipGapClaim { conn_id });
        }
    }

    /// Whether the peer's gossip stream on this connection has been retired
    /// after repeated zero-frame sessions.
    fn is_retired(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) -> bool {
        self.state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned")
            .churn
            .get(peer)
            .is_some_and(|churn| churn.conn_id == conn_id && churn.retired)
    }

    /// Release all state for a closed connection: the active session (whatever
    /// its stream session id) and any reopen-gap claim.
    fn remove(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) {
        let mut state = self
            .state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned");
        if state
            .sessions
            .get(peer)
            .is_some_and(|session| session.conn_id() == conn_id)
        {
            state.sessions.remove(peer);
        }
        if state
            .gap_claims
            .get(peer)
            .is_some_and(|claim| claim.conn_id == conn_id)
        {
            state.gap_claims.remove(peer);
        }
        if state
            .churn
            .get(peer)
            .is_some_and(|churn| churn.conn_id == conn_id)
        {
            state.churn.remove(peer);
        }
    }

    fn owns_connection(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) -> bool {
        let state = self
            .state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned");
        state
            .sessions
            .get(peer)
            .is_some_and(|session| session.conn_id() == conn_id)
            || state
                .gap_claims
                .get(peer)
                .is_some_and(|claim| claim.conn_id == conn_id)
    }

    #[cfg(test)]
    fn contains(&self, peer: &ZakuraPeerId) -> bool {
        self.state
            .lock()
            .expect("legacy gossip outbound mutex is never poisoned")
            .sessions
            .contains_key(peer)
    }

    fn remember_latest_block(&self, frame: &LegacyGossipFrame) {
        if let LegacyGossipFrame::AdvertiseBlock(hash) = frame {
            *self
                .latest_block
                .lock()
                .expect("legacy gossip latest-block mutex is never poisoned") = Some(*hash);
        }
    }

    async fn replay_latest_block_to_peer(
        &self,
        session: LegacyGossipPeerSession,
    ) -> Result<(), BoxError> {
        let Some(hash) = *self
            .latest_block
            .lock()
            .expect("legacy gossip latest-block mutex is never poisoned")
        else {
            return Ok(());
        };

        session.try_send_advertise_block(hash).map_err(Into::into)
    }

    /// Queues `frame` to every session except `exclude`'s, and except peers
    /// whose transaction adverts `switch` leaves to `tx-relay`.
    async fn send_to_peers(
        &self,
        frame: LegacyGossipFrame,
        exclude: Option<&ZakuraPeerId>,
        switch: &TxRelaySwitch,
    ) -> Result<(), BoxError> {
        let mut sessions: Vec<_> = {
            let state = self
                .state
                .lock()
                .expect("legacy gossip outbound mutex is never poisoned");
            state
                .sessions
                .iter()
                .filter(|(peer_id, _)| !exclude.is_some_and(|exclude| exclude == *peer_id))
                .map(|(_peer_id, session)| session.clone())
                .collect()
        };
        // Checked outside the session lock, so the two locks never nest.
        sessions.retain(|session| !switch.drops_advert(session.peer_id(), &frame));

        send_to_sessions(sessions, frame)
    }
}

#[cfg(test)]
fn legacy_gossip_recv_loop_panic_target() -> &'static StdMutex<Option<ZakuraPeerId>> {
    static TARGET: OnceLock<StdMutex<Option<ZakuraPeerId>>> = OnceLock::new();
    TARGET.get_or_init(Default::default)
}

#[cfg(test)]
fn arm_legacy_gossip_recv_loop_panic(peer: ZakuraPeerId) {
    *legacy_gossip_recv_loop_panic_target()
        .lock()
        .expect("legacy gossip recv-loop panic target mutex is never poisoned") = Some(peer);
}

#[cfg(test)]
fn should_panic_legacy_gossip_recv_loop(peer: &ZakuraPeerId) -> bool {
    let mut target = legacy_gossip_recv_loop_panic_target()
        .lock()
        .expect("legacy gossip recv-loop panic target mutex is never poisoned");
    if target.as_ref() == Some(peer) {
        *target = None;
        true
    } else {
        false
    }
}

/// Typed ordered legacy gossip sender for one peer.
#[derive(Clone, Debug)]
pub struct LegacyGossipPeerSession {
    peer_id: ZakuraPeerId,
    conn_id: ZakuraConnId,
    session_id: u64,
    send: FramedSend,
}

impl LegacyGossipPeerSession {
    fn new(
        peer_id: ZakuraPeerId,
        conn_id: ZakuraConnId,
        session_id: u64,
        send: FramedSend,
    ) -> Self {
        Self {
            peer_id,
            conn_id,
            session_id,
            send,
        }
    }

    /// Authenticated peer identity for this legacy gossip stream.
    pub fn peer_id(&self) -> &ZakuraPeerId {
        &self.peer_id
    }

    fn conn_id(&self) -> ZakuraConnId {
        self.conn_id
    }

    fn session_id(&self) -> u64 {
        self.session_id
    }

    /// Send an explicit block advertisement.
    pub fn try_send_advertise_block(&self, hash: block::Hash) -> Result<(), OrderedSendError> {
        self.try_send_gossip_frame(LegacyGossipFrame::AdvertiseBlock(hash))
    }

    /// Send explicit transaction id advertisements.
    pub fn try_send_advertise_transaction_ids(
        &self,
        ids: Vec<UnminedTxId>,
    ) -> Result<(), OrderedSendError> {
        self.try_send_gossip_frame(LegacyGossipFrame::AdvertiseTransactionIds(ids))
    }

    fn try_send_gossip_frame(&self, frame: LegacyGossipFrame) -> Result<(), OrderedSendError> {
        let frame = frame
            .encode_frame()
            .map_err(|error| OrderedSendError::Encode(Box::new(error)))?;
        match self.send.try_send(frame) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_frame)) => Err(OrderedSendError::Full),
            Err(mpsc::error::TrySendError::Closed(_frame)) => Err(OrderedSendError::Closed),
        }
    }
}

static LEGACY_GOSSIP_OUTBOUND_BY_SUPERVISOR: OnceLock<
    std::sync::Mutex<HashMap<u64, LegacyGossipOutbound>>,
> = OnceLock::new();

fn outbound_for_supervisor(supervisor: &ZakuraSupervisorHandle) -> LegacyGossipOutbound {
    let registry = LEGACY_GOSSIP_OUTBOUND_BY_SUPERVISOR.get_or_init(Default::default);
    let mut registry = registry
        .lock()
        .expect("legacy gossip outbound registry mutex is never poisoned");
    registry.entry(supervisor.id()).or_default().clone()
}

fn first_seen_for_supervisor(supervisor: &ZakuraSupervisorHandle) -> FirstSeenCache {
    let registry = FIRST_SEEN_BY_SUPERVISOR.get_or_init(Default::default);
    let mut registry = registry
        .lock()
        .expect("legacy gossip first-seen registry mutex is never poisoned");
    registry
        .entry(supervisor.id())
        .or_insert_with(|| FirstSeenCache::new(DEFAULT_FIRST_SEEN_CAPACITY, DEFAULT_FIRST_SEEN_TTL))
        .clone()
}

fn send_to_sessions(
    sessions: Vec<LegacyGossipPeerSession>,
    frame: LegacyGossipFrame,
) -> Result<(), BoxError> {
    let mut first_error = None;
    for session in sessions {
        let result = match &frame {
            LegacyGossipFrame::AdvertiseBlock(hash) => session.try_send_advertise_block(*hash),
            LegacyGossipFrame::AdvertiseTransactionIds(ids) => {
                session.try_send_advertise_transaction_ids(ids.clone())
            }
        };

        if let Err(error) = result {
            debug!(
                peer = ?session.peer_id(),
                ?error,
                "failed to queue Zakura legacy gossip frame"
            );
            if first_error.is_none() {
                first_error = Some(error.into());
            }
        }
    }

    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(())
}

/// Tower service that adapts legacy Zebra gossip requests onto Zakura streams.
#[derive(Clone, Debug)]
pub struct LegacyGossipAdapter {
    broadcast: ZakuraGossipBroadcast,
}

impl LegacyGossipAdapter {
    /// Create an adapter backed by the given Zakura supervisor.
    pub fn new(supervisor: ZakuraSupervisorHandle) -> Self {
        Self {
            broadcast: ZakuraGossipBroadcast::new(supervisor),
        }
    }
}

impl Service<Request> for LegacyGossipAdapter {
    type Response = Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let broadcast = self.broadcast.clone();
        Box::pin(async move {
            let frame = LegacyGossipFrame::from_request(request)?;
            let Some(frame) = broadcast.record_first_seen(&frame).await else {
                return Ok(Response::Nil);
            };
            broadcast.broadcast(frame, None).await?;
            Ok(Response::Nil)
        })
    }
}

/// Tower service that adapts legacy request/response traffic onto Zakura streams.
///
/// Legacy `Peers` discovery is intentionally not adapted here. Native peers use
/// the signed Zakura discovery protocol, while legacy address discovery stays on
/// the legacy peer set, keeping this compatibility layer narrow.
#[derive(Clone, Debug)]
pub struct LegacyRequestAdapter {
    client: ZakuraRequestClient,
}

impl LegacyRequestAdapter {
    /// Create an adapter backed by the given Zakura supervisor.
    pub fn new(supervisor: ZakuraSupervisorHandle) -> Self {
        Self {
            client: ZakuraRequestClient::new(supervisor),
        }
    }

    /// Create an adapter backed by the given Zakura supervisor and trace emitter.
    pub fn new_with_trace(supervisor: ZakuraSupervisorHandle, trace: ZakuraTrace) -> Self {
        Self {
            client: ZakuraRequestClient::new_with_trace(supervisor, trace),
        }
    }

    fn new_with_trace_and_stream_rate(
        supervisor: ZakuraSupervisorHandle,
        trace: ZakuraTrace,
        stream_open_rate_per_second: u32,
    ) -> Self {
        Self {
            client: ZakuraRequestClient::new_with_trace_and_stream_rate(
                supervisor,
                trace,
                stream_open_rate_per_second,
            ),
        }
    }

    #[cfg(test)]
    fn new_with_timeout(supervisor: ZakuraSupervisorHandle, request_timeout: Duration) -> Self {
        Self {
            client: ZakuraRequestClient::new_with_timeout(supervisor, request_timeout),
        }
    }

    /// Request inventory, preferring the Zakura peer that advertised it when known.
    #[cfg(test)]
    async fn request_from_source(
        &self,
        request: Request,
        source: Option<PeerSource>,
    ) -> Result<Response, BoxError> {
        let frame = LegacyRequestFrame::from_request(request)?;
        self.client.request(frame, source, false).await
    }
}

impl Service<Request> for LegacyRequestAdapter {
    type Response = Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send + 'static>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let mut client = self.client.clone();
        if let Request::BlockByHashPrimary { attempt, .. } = &request {
            // Native peers now race the primary, whose legacy request may still be
            // running. Its legacy peer's score no longer predicts the arrival, so no
            // new hedge starts, but a hedge already sent can still win.
            attempt.close();
            client.block_attempt = Some(attempt.clone());
        }
        Box::pin(async move {
            let source = request.inventory_source();
            let retry_source_missing = source.is_some();
            let frame = LegacyRequestFrame::from_request(request)?;
            client.request(frame, source, retry_source_missing).await
        })
    }
}

/// Which transports a [`ZakuraDualStackService`] request fans out to.
#[derive(Copy, Clone)]
enum DualStackRoute {
    /// Block/transaction advertisements: fan out to both stacks, fire-and-forget.
    Advertise,
    /// Requests the Zakura adapter can serve (inventory fetches, chain-sync
    /// discovery, and mempool data): legacy peer set first, then Zakura fallback.
    ///
    /// This must cover every request a node needs to follow the chain, otherwise
    /// a node whose only peer was upgraded to Zakura sends them to its empty
    /// legacy peer set and stalls (its syncer can never obtain tips or fetch
    /// blocks). The set mirrors `LegacyRequestFrame::from_request`.
    LegacyFirstThenZakura,
    /// A second request for a slow legacy block download: legacy peer set only, because the
    /// peer set picks a legacy peer that announced the block. A block it returns counts as
    /// received over legacy.
    LegacyBlockHedge,
    /// Anything the Zakura adapter cannot serve (e.g. peer-address discovery):
    /// legacy peer set only.
    Passthrough,
}

/// Tower service that fans legacy gossip/inventory requests across both the
/// legacy TCP peer set and the Zakura P2P-v2 transport.
///
/// This is the production seam that turns the Zakura legacy-gossip adapters from
/// an isolated library into a live dual-stack: it wraps the legacy `peer_set`
/// returned by [`crate::init`] when `v2_p2p` is enabled, so the syncer, mempool,
/// and inbound downloads transparently gossip and fetch over Zakura too.
///
/// Routing (with `legacy_enabled` = `config.legacy_p2p()`):
/// - Advertisements fan out concurrently to the legacy peer set (when
///   `legacy_enabled`) and the Zakura gossip adapter. Advertise is
///   fire-and-forget, so per-path errors are logged and swallowed and the
///   composite always reports success — one stack failing never fails the local
///   advertisement.
/// - Inventory fetches hit the legacy peer set first and fall back to Zakura
///   when the legacy response is all-missing or errors. With `legacy_enabled`
///   false they route straight to Zakura.
/// - Every other request passes through to the legacy peer set.
///
/// The gossip and request adapters MUST be built from the same
/// [`ZakuraSupervisorHandle`] that backs the inbound [`LegacyGossipSink`], so the
/// per-supervisor first-seen cache (see [`first_seen_for_supervisor`]) dedups
/// locally originated gossip against echoes that peers send back to us.
#[derive(Clone)]
pub(crate) struct ZakuraDualStackService<L> {
    legacy: L,
    gossip: LegacyGossipAdapter,
    request: LegacyRequestAdapter,
    legacy_enabled: bool,
    trace: ZakuraTrace,
}

impl<L> ZakuraDualStackService<L> {
    /// Wrap `legacy` with Zakura gossip/request adapters backed by `supervisor`.
    ///
    /// `supervisor` must be the endpoint's supervisor so the first-seen cache is
    /// shared with the inbound sink.
    #[cfg(test)]
    pub(crate) fn new(legacy: L, supervisor: ZakuraSupervisorHandle, legacy_enabled: bool) -> Self {
        let trace = ZakuraTrace::noop();
        Self {
            legacy,
            gossip: LegacyGossipAdapter::new(supervisor.clone()),
            request: LegacyRequestAdapter::new_with_trace(supervisor, trace.clone()),
            legacy_enabled,
            trace,
        }
    }

    /// Wrap `legacy` with Zakura adapters and a trace emitter.
    pub(crate) fn new_with_trace(
        legacy: L,
        supervisor: ZakuraSupervisorHandle,
        legacy_enabled: bool,
        trace: ZakuraTrace,
        stream_open_rate_per_second: u32,
    ) -> Self {
        Self {
            legacy,
            gossip: LegacyGossipAdapter::new(supervisor.clone()),
            request: LegacyRequestAdapter::new_with_trace_and_stream_rate(
                supervisor,
                trace.clone(),
                stream_open_rate_per_second,
            ),
            legacy_enabled,
            trace,
        }
    }
}

impl<L> Service<Request> for ZakuraDualStackService<L>
where
    L: Service<Request, Response = Response, Error = BoxError> + Clone + Send + 'static,
    L::Future: Send + 'static,
{
    type Response = Response;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send + 'static>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // The route is request-dependent, so legacy readiness is awaited inside
        // the branches that actually use legacy. Source-aware Zakura requests
        // must not block behind an empty or unready legacy peer set.
        std::task::ready!(self.gossip.poll_ready(cx))?;
        std::task::ready!(self.request.poll_ready(cx))?;
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let route = match &request {
            Request::AdvertiseBlock(..)
            | Request::AdvertiseBlockToAll(..)
            | Request::AdvertiseMinedBlock(..)
            | Request::AdvertiseTransactionIds(..) => DualStackRoute::Advertise,
            Request::BlockByHashPrimary { .. }
            | Request::BlocksByHash(..)
            | Request::BlocksByHashFrom { .. }
            | Request::TransactionsById(..)
            | Request::TransactionsByIdFrom { .. }
            | Request::FindBlocks { .. }
            | Request::FindHeaders { .. }
            | Request::MempoolTransactionIds
            | Request::PushTransaction(..) => DualStackRoute::LegacyFirstThenZakura,
            Request::BlockByHashHedge { .. } => DualStackRoute::LegacyBlockHedge,
            _ => DualStackRoute::Passthrough,
        };

        let legacy_enabled = self.legacy_enabled;
        let requested_block_hashes = match &request {
            Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                Some(hashes.clone())
            }
            Request::BlockByHashHedge { hash, .. } | Request::BlockByHashPrimary { hash, .. } => {
                Some(IndexSet::from([*hash]))
            }
            _ => None,
        };
        let mut gossip = self.gossip.clone();
        let mut request_adapter = self.request.clone();
        let mut legacy = self.legacy.clone();
        let trace = self.trace.clone();

        Box::pin(async move {
            let record_source = |response, source| {
                record_block_response_source(
                    &trace,
                    response,
                    source,
                    requested_block_hashes.as_ref(),
                )
            };

            match route {
                DualStackRoute::Advertise => {
                    // Fan out concurrently so a slow/empty Zakura path can't delay
                    // legacy advertise, and vice versa. The gossip adapter bounds
                    // each peer send with its own per-peer fanout timeout.
                    let gossip_fut = gossip.call(request.clone());
                    let legacy_fut = async move {
                        if legacy_enabled {
                            Some(match legacy.ready().await {
                                Ok(service) => service.call(request).await,
                                Err(error) => Err(error),
                            })
                        } else {
                            None
                        }
                    };
                    let (legacy_res, gossip_res) = futures::join!(legacy_fut, gossip_fut);
                    if let Some(Err(error)) = legacy_res {
                        debug!(%error, "legacy advertise path failed; continuing");
                    }
                    if let Err(error) = gossip_res {
                        debug!(%error, "zakura advertise path failed; continuing");
                    }
                    Ok(Response::Nil)
                }
                DualStackRoute::LegacyFirstThenZakura => {
                    if matches!(request.inventory_source(), Some(PeerSource::Zakura(_))) {
                        return request_adapter
                            .call(request)
                            .await
                            .map(|response| record_source(response, BlockBodySource::Zakura));
                    }
                    if !legacy_enabled {
                        return request_adapter
                            .call(request)
                            .await
                            .map(|response| record_source(response, BlockBodySource::Zakura));
                    }
                    // The legacy peer set is buffered, so it queues this fetch
                    // even when it has no ready peer (e.g. every legacy peer was
                    // upgraded to Zakura). Bound the wait for a legacy peer so we
                    // fall back to the Zakura path instead of blocking forever. A
                    // block request that a legacy connection already owns keeps
                    // its transfer and races the Zakura path.
                    let (legacy_request, deadline) = match &request {
                        Request::BlockByHashPrimary { attempt, .. } => {
                            (request.clone(), Some(attempt.clone()))
                        }
                        Request::BlocksByHash(hashes)
                        | Request::BlocksByHashFrom { hashes, .. }
                            if hashes.len() == 1 =>
                        {
                            let attempt = crate::BlockHedge::new(tokio::time::Instant::now());
                            attempt.close();
                            (
                                Request::BlockByHashPrimary {
                                    hash: hashes[0],
                                    source: request.inventory_source(),
                                    attempt: attempt.clone(),
                                },
                                Some(attempt),
                            )
                        }
                        _ => (request.clone(), None),
                    };
                    let legacy_attempt = {
                        let pending = async { legacy.ready().await?.call(legacy_request).await };
                        tokio::pin!(pending);
                        let outcome =
                            timeout(DUAL_STACK_LEGACY_INVENTORY_TIMEOUT, &mut pending).await;
                        match deadline {
                            // A legacy connection owns the request. Dropping it would abandon
                            // a transfer in progress, but waiting on it alone lets a silent
                            // peer hold the block past the caller's timeout. Race the two
                            // paths and take the first block.
                            Some(deadline)
                                if outcome.is_err() && !deadline.expire_undispatched_legacy() =>
                            {
                                let zakura = request_adapter.call(request);
                                tokio::pin!(zakura);
                                return tokio::select! {
                                    biased;
                                    legacy = &mut pending => match legacy {
                                        Ok(response) if !all_inventory_missing(&response) => {
                                            Ok(record_source(response, BlockBodySource::Legacy))
                                        }
                                        legacy => {
                                            combine_legacy_then_zakura(
                                                legacy,
                                                zakura.await,
                                                record_source,
                                            )
                                        }
                                    },
                                    zakura = &mut zakura => match zakura {
                                        Ok(response) if !all_inventory_missing(&response) => {
                                            deadline.abandon_legacy();
                                            Ok(record_source(response, BlockBodySource::Zakura))
                                        }
                                        zakura => {
                                            combine_legacy_then_zakura(
                                                pending.await,
                                                zakura,
                                                record_source,
                                            )
                                        }
                                    },
                                };
                            }
                            _ => outcome,
                        }
                    };
                    match legacy_attempt {
                        Ok(Ok(response)) if !all_inventory_missing(&response) => {
                            Ok(record_source(response, BlockBodySource::Legacy))
                        }
                        Ok(legacy) => combine_legacy_then_zakura(
                            legacy,
                            request_adapter.call(request).await,
                            record_source,
                        ),
                        // No legacy peer took the request in time: use Zakura.
                        Err(_) => request_adapter
                            .call(request)
                            .await
                            .map(|response| record_source(response, BlockBodySource::Zakura)),
                    }
                }
                DualStackRoute::LegacyBlockHedge => legacy
                    .ready()
                    .await?
                    .call(request)
                    .await
                    .map(|response| record_source(response, BlockBodySource::Legacy)),
                DualStackRoute::Passthrough => legacy.ready().await?.call(request).await,
            }
        })
    }
}

fn record_block_response_source(
    trace: &ZakuraTrace,
    response: Response,
    source: BlockBodySource,
    requested_hashes: Option<&IndexSet<block::Hash>>,
) -> Response {
    if let (Response::Blocks(blocks), Some(requested_hashes)) = (&response, requested_hashes) {
        for block in blocks {
            match block {
                InventoryResponse::Available((block, _))
                    if requested_hashes.contains(&block.hash()) =>
                {
                    trace.record_block_body_received(block.hash(), source);
                }
                _ => {}
            }
        }
    }

    response
}

/// Outbound Zakura inventory request client.
#[derive(Clone, Debug)]
pub struct ZakuraRequestClient {
    supervisor: ZakuraSupervisorHandle,
    switch: TxRelaySwitch,
    request_timeout: Duration,
    slots: LegacyClientSlots,
    trace: ZakuraTrace,
    request_interval: Duration,
    next_request_at: Arc<Mutex<Instant>>,
    /// Set only on the per-call clone for a block with a competing download.
    block_attempt: Option<crate::BlockHedge>,
}

impl ZakuraRequestClient {
    /// Create a client from a Zakura supervisor.
    pub fn new(supervisor: ZakuraSupervisorHandle) -> Self {
        Self::new_with_trace(supervisor, ZakuraTrace::noop())
    }

    /// Create a client from a Zakura supervisor and trace emitter.
    pub fn new_with_trace(supervisor: ZakuraSupervisorHandle, trace: ZakuraTrace) -> Self {
        Self::new_with_trace_and_stream_rate(
            supervisor,
            trace,
            super::DEFAULT_ZAKURA_STREAM_OPEN_RATE_PER_SECOND,
        )
    }

    fn new_with_trace_and_stream_rate(
        supervisor: ZakuraSupervisorHandle,
        trace: ZakuraTrace,
        stream_open_rate_per_second: u32,
    ) -> Self {
        let request_rate = legacy_request_stream_rate(stream_open_rate_per_second);
        let interval_nanos = 1_000_000_000u64
            .checked_div(u64::from(request_rate))
            .unwrap_or(1)
            .max(1);
        Self {
            switch: TxRelaySwitch::for_supervisor(&supervisor),
            supervisor,
            request_timeout: LEGACY_REQUEST_TIMEOUT,
            slots: LegacyClientSlots::new(
                LEGACY_CLIENT_INVENTORY_SLOTS,
                LEGACY_CLIENT_CONTROL_SLOTS,
            ),
            trace,
            request_interval: Duration::from_nanos(interval_nanos),
            next_request_at: Arc::new(Mutex::new(Instant::now())),
            block_attempt: None,
        }
    }

    #[cfg(test)]
    fn new_with_timeout(supervisor: ZakuraSupervisorHandle, request_timeout: Duration) -> Self {
        let mut client = Self::new(supervisor);
        client.request_timeout = request_timeout;
        client
    }

    /// Waits for this client's next request slot.
    ///
    /// The lock is held while sleeping, so waiters take slots in order and a
    /// waiter that is cancelled gives up its turn without consuming a slot.
    async fn wait_for_request_slot(&self) {
        let mut next_request_at = self.next_request_at.lock().await;
        let request_at = (*next_request_at).max(Instant::now());
        tokio::time::sleep_until(request_at).await;
        *next_request_at = request_at + self.request_interval;
    }

    fn ensure_still_needed(&self) -> Result<(), BoxError> {
        if self
            .block_attempt
            .as_ref()
            .is_some_and(crate::BlockHedge::is_satisfied)
        {
            return Err("block already delivered".into());
        }
        Ok(())
    }

    async fn request(
        &self,
        frame: LegacyRequestFrame,
        source: Option<PeerSource>,
        retry_source_missing: bool,
    ) -> Result<Response, BoxError> {
        self.ensure_still_needed()?;
        let preferred = match source {
            Some(PeerSource::Zakura(peer_id)) => Some(peer_id),
            _ => None,
        };

        let request_kind = frame.kind();
        // One slot covers every attempt and source retry of this request.
        let _slot = timeout(self.request_timeout, self.slots.acquire(request_kind))
            .await
            .map_err(|_| -> BoxError { "Zakura legacy request client is at capacity".into() })?;
        let mut handles = self.ready_handles().await?;
        // A peer whose transactions belong to `tx-relay` is not asked.
        handles.retain(|handle| !self.switch.skips_request(handle.peer_id(), request_kind));
        let candidates = request_candidates(
            &handles,
            preferred.as_ref(),
            request_kind.max_attempts(),
            &mut rand_10::rng(),
        );

        let mut missing_response = None;
        let mut last_error = None;
        for handle in &candidates {
            match self
                .request_one(handle.clone(), frame.clone(), request_kind)
                .await
            {
                Ok(response) if !all_inventory_missing(&response) => return Ok(response),
                Ok(response) => missing_response = Some(response),
                Err(error) => last_error = Some(error),
            }
        }

        match (missing_response, last_error, candidates.as_slice()) {
            // Only retry the advertising peer itself, not an unrelated peer
            // that happened to be the sole candidate.
            (Some(response), _, [only])
                if retry_source_missing && preferred.as_ref() == Some(only.peer_id()) =>
            {
                self.retry_source_missing(only.clone(), frame, request_kind, response)
                    .await
            }
            (Some(response), _, _) => Ok(response),
            (None, Some(error), _) => Err(error),
            (None, None, _) => Err("no ready Zakura peer for legacy inventory request".into()),
        }
    }

    async fn retry_source_missing(
        &self,
        handle: ZakuraPeerHandle,
        frame: LegacyRequestFrame,
        request_kind: LegacyRequestKind,
        initial_response: Response,
    ) -> Result<Response, BoxError> {
        let mut last_response = initial_response;
        for _ in 0..SOURCE_INVENTORY_MISSING_RETRIES {
            self.ensure_still_needed()?;
            sleep(SOURCE_INVENTORY_MISSING_RETRY_DELAY).await;
            match self
                .request_one(handle.clone(), frame.clone(), request_kind)
                .await
            {
                Ok(response) if !all_inventory_missing(&response) => return Ok(response),
                Ok(response) => last_response = response,
                Err(error) => return Err(error),
            }
        }
        Ok(last_response)
    }

    async fn ready_handles(&self) -> Result<Vec<ZakuraPeerHandle>, BoxError> {
        let mut registered = self.supervisor.subscribe();

        timeout(LEGACY_REQUEST_READY_TIMEOUT, async {
            loop {
                let handles = self.supervisor.outbound_peer_handles().await;
                if !handles.is_empty() {
                    return Ok(handles);
                }

                if registered.changed().await.is_err() {
                    return Err("Zakura peer set closed before a peer was ready".into());
                }
            }
        })
        .await
        .map_err(|_| -> BoxError { "no ready Zakura peer for legacy inventory request".into() })?
    }

    async fn request_one(
        &self,
        handle: ZakuraPeerHandle,
        frame: LegacyRequestFrame,
        request_kind: LegacyRequestKind,
    ) -> Result<Response, BoxError> {
        self.ensure_still_needed()?;
        self.wait_for_request_slot().await;
        self.ensure_still_needed()?;
        let request_id = NEXT_LEGACY_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
        // Capture the requested inventory (if any) before consuming the frame,
        // so the response can be bound to IDs we actually asked for.
        let requested = match &frame {
            LegacyRequestFrame::BlocksByHash(hashes) => {
                Some(RequestedInventory::Blocks(hashes.iter().copied().collect()))
            }
            LegacyRequestFrame::TransactionsById(ids) => Some(RequestedInventory::Transactions(
                ids.iter().copied().collect(),
            )),
            _ => None,
        };
        let frame = frame.encode_frame()?;
        self.trace.emit_event(|| {
            LegacyRequestStart::new(
                "outbound.request",
                Some(handle.peer_id()),
                request_id,
                request_kind,
                frame.message_type,
            )
        });
        let started_at = Instant::now();
        let (started, exchange_started) = match request_kind {
            LegacyRequestKind::Transactions => {
                let (started, exchange_started) = oneshot::channel();
                (Some(started), Some(exchange_started))
            }
            _ => (None, None),
        };
        let exchange = handle.request_frame(
            ZAKURA_STREAM_LEGACY_REQUESTS,
            request_id,
            frame,
            started,
            self.block_attempt.as_ref(),
        );
        // A transaction attempt is also cut off `LEGACY_TRANSACTION_ATTEMPT_TIMEOUT`
        // after the connection starts its exchange. It yields `None` when that
        // cutoff fires.
        let attempt = async {
            let Some(exchange_started) = exchange_started else {
                return Some(exchange.await);
            };
            let mut exchange = std::pin::pin!(exchange);
            tokio::select! {
                result = &mut exchange => return Some(result),
                // If the sender is dropped unfired, the exchange ends at once.
                _ = exchange_started => {}
            }
            timeout(LEGACY_TRANSACTION_ATTEMPT_TIMEOUT, exchange)
                .await
                .ok()
        };
        let total_timeout = match request_kind {
            LegacyRequestKind::Transactions => self
                .request_timeout
                .min(LEGACY_TRANSACTION_ATTEMPT_TOTAL_TIMEOUT),
            _ => self.request_timeout,
        };
        let response = match timeout(total_timeout, attempt).await {
            Ok(Some(Ok(response))) => response,
            Ok(Some(Err(error))) => {
                self.trace.emit_event(|| {
                    LegacyRequestError::new(
                        "outbound.error",
                        Some(handle.peer_id()),
                        request_id,
                        request_kind.command(),
                        error.to_string(),
                    )
                });
                return Err(error);
            }
            Ok(None) | Err(_) => {
                let error: BoxError = format!(
                    "Zakura legacy request timed out for peer {:?}",
                    handle.peer_id()
                )
                .into();
                self.trace.emit_event(|| {
                    LegacyRequestError::new(
                        "outbound.error",
                        Some(handle.peer_id()),
                        request_id,
                        request_kind.command(),
                        error.to_string(),
                    )
                });
                return Err(error);
            }
        };
        // Keep the serialized-byte grant through response assembly, within this
        // request's client slot, even if its connection has closed. Completed
        // blocks and transactions already own their decoded payloads.
        let (items, _grant) = response.into_parts();
        let mut response = match LegacyResponseCodec::decode_response(
            request_id,
            request_kind,
            items,
            requested.as_ref(),
        ) {
            Ok(response) => response,
            Err(error) => {
                self.trace.emit_event(|| {
                    LegacyRequestError::new(
                        "outbound.decode_error",
                        Some(handle.peer_id()),
                        request_id,
                        request_kind.command(),
                        error.to_string(),
                    )
                });
                // Match the transport's `Fatal` handling, so source-attributed
                // retries cannot pick the same misbehaving peer again.
                if error.is_peer_fault() {
                    self.supervisor.disconnect_peer(handle.peer_id()).await;
                }
                return Err(error.into());
            }
        };
        if request_kind == LegacyRequestKind::Ping {
            // The responder can only acknowledge a Ping; the requester stamps the RTT.
            response = Response::Pong(started_at.elapsed());
        }
        self.trace.emit_event(|| {
            LegacyRequestResponse::new(
                "outbound.response",
                Some(handle.peer_id()),
                request_id,
                request_kind.command(),
                &response,
            )
        });
        Ok(response)
    }
}

/// The request client's two partitions of concurrent requests.
#[derive(Clone, Debug)]
struct LegacyClientSlots {
    inventory: Arc<Semaphore>,
    control: Arc<Semaphore>,
}

impl LegacyClientSlots {
    fn new(inventory: usize, control: usize) -> Self {
        Self {
            inventory: Arc::new(Semaphore::new(inventory)),
            control: Arc::new(Semaphore::new(control)),
        }
    }

    /// Wait for a slot in `kind`'s partition. Cancelling the wait takes nothing.
    async fn acquire(&self, kind: LegacyRequestKind) -> OwnedSemaphorePermit {
        let partition = match kind {
            LegacyRequestKind::Blocks | LegacyRequestKind::Transactions => &self.inventory,
            LegacyRequestKind::FindBlocks
            | LegacyRequestKind::FindHeaders
            | LegacyRequestKind::MempoolTransactionIds
            | LegacyRequestKind::Ping
            | LegacyRequestKind::PushTransaction => &self.control,
        };
        partition
            .clone()
            .acquire_owned()
            .await
            .expect("the client never closes its slot semaphores")
    }
}

impl LegacyGossipFrame {
    /// The heap bytes this decoded frame retains while it waits for a handler.
    fn retained_bytes(&self) -> u64 {
        match self {
            LegacyGossipFrame::AdvertiseBlock(_) => 0,
            LegacyGossipFrame::AdvertiseTransactionIds(ids) => vec_retained_bytes(ids),
        }
    }
}

impl LegacyRequestFrame {
    /// The heap bytes this decoded frame retains while it waits for a handler.
    fn retained_bytes(&self) -> u64 {
        match self {
            LegacyRequestFrame::BlocksByHash(hashes) => vec_retained_bytes(hashes),
            LegacyRequestFrame::TransactionsById(ids) => vec_retained_bytes(ids),
            LegacyRequestFrame::FindBlocks { known_blocks, .. }
            | LegacyRequestFrame::FindHeaders { known_blocks, .. } => {
                vec_retained_bytes(known_blocks)
            }
            LegacyRequestFrame::MempoolTransactionIds | LegacyRequestFrame::Ping => 0,
            LegacyRequestFrame::PushTransaction(transaction) => {
                transaction.transaction().retained_memory_size_bytes()
            }
        }
    }
}

fn legacy_request_stream_rate(stream_open_rate_per_second: u32) -> u32 {
    stream_open_rate_per_second
        .max(1)
        .div_ceil(LEGACY_REQUEST_STREAM_RATE_DIVISOR)
}

/// Orders the ready peers for one request: the preferred peer first, then the
/// others in random order, capped at `attempts`.
///
/// A fresh random order keeps a few unhelpful peers from always being tried
/// first, and unlike a shared rotation counter, other traffic cannot steer it.
fn request_candidates<R: Rng + ?Sized>(
    handles: &[ZakuraPeerHandle],
    preferred: Option<&ZakuraPeerId>,
    attempts: usize,
    rng: &mut R,
) -> Vec<ZakuraPeerHandle> {
    let (mut candidates, mut others): (Vec<_>, Vec<_>) = handles
        .iter()
        .cloned()
        .partition(|handle| Some(handle.peer_id()) == preferred);
    others.shuffle(rng);
    candidates.extend(others);
    candidates.truncate(attempts);
    candidates
}

/// Picks the dual stack's answer once both paths have replied: a legacy block, else a Zakura
/// block, else the legacy reply, except that a Zakura reply replaces a legacy error.
fn combine_legacy_then_zakura(
    legacy: Result<Response, BoxError>,
    zakura: Result<Response, BoxError>,
    record_source: impl Fn(Response, BlockBodySource) -> Response,
) -> Result<Response, BoxError> {
    match (legacy, zakura) {
        (Ok(legacy), _) if !all_inventory_missing(&legacy) => {
            Ok(record_source(legacy, BlockBodySource::Legacy))
        }
        (Ok(_) | Err(_), Ok(zakura)) if !all_inventory_missing(&zakura) => {
            Ok(record_source(zakura, BlockBodySource::Zakura))
        }
        (Ok(legacy), _) => Ok(legacy),
        (Err(_), Ok(zakura)) => Ok(record_source(zakura, BlockBodySource::Zakura)),
        (Err(legacy_error), Err(_)) => Err(legacy_error),
    }
}

fn all_inventory_missing(response: &Response) -> bool {
    match response {
        Response::Blocks(blocks) => {
            blocks.is_empty() || blocks.iter().all(|block| block.is_missing())
        }
        Response::Transactions(transactions) => {
            transactions.is_empty()
                || transactions
                    .iter()
                    .all(|transaction| transaction.is_missing())
        }
        Response::BlockHashes(hashes) => hashes.is_empty(),
        Response::BlockHeaders(headers) => headers.is_empty(),
        Response::TransactionIds(ids) => ids.is_empty(),
        _ => false,
    }
}

fn bounded_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

#[derive(Clone, Debug)]
struct LegacyGossipForwarder {
    broadcast: ZakuraGossipBroadcast,
    /// Short-lived dedup of inventory already handed to the inbound service but not
    /// yet confirmed `mark_seen`. Bounds duplicate work when the service is slow,
    /// not ready, or erroring (see [`LEGACY_GOSSIP_DUPLICATE_COOLDOWN`]).
    attempt_cooldown: FirstSeenCache,
}

impl LegacyGossipForwarder {
    fn new(supervisor: ZakuraSupervisorHandle) -> Self {
        Self {
            broadcast: ZakuraGossipBroadcast::new(supervisor),
            attempt_cooldown: FirstSeenCache::new(
                DEFAULT_FIRST_SEEN_CAPACITY,
                LEGACY_GOSSIP_DUPLICATE_COOLDOWN,
            ),
        }
    }

    async fn unseen(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        self.broadcast.unseen(frame).await
    }

    /// Return the subset of `frame`'s inventory not currently suppressed by a recent
    /// expensive failed attempt. Read-only: the cooldown is populated only by
    /// [`Self::note_failed_attempt`], so fast failures remain immediately retryable.
    async fn fresh_attempt(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        self.attempt_cooldown.unseen(frame).await
    }

    /// Record `frame`'s inventory in the cooldown when a failed attempt consumed at
    /// least [`LEGACY_GOSSIP_EXPENSIVE_ATTEMPT`], so queued duplicates skip re-paying
    /// a slow readiness/call. Cheap failures are left immediately retryable.
    async fn note_failed_attempt(&self, frame: &LegacyGossipFrame, elapsed: Duration) {
        if elapsed >= LEGACY_GOSSIP_EXPENSIVE_ATTEMPT {
            self.attempt_cooldown.record_seen(frame).await;
        }
    }

    async fn mark_seen(&self, frame: &LegacyGossipFrame) {
        self.broadcast.mark_seen(frame).await;
    }

    async fn forward(
        &self,
        peer_id: &ZakuraPeerId,
        frame: LegacyGossipFrame,
    ) -> Result<(), BoxError> {
        self.broadcast.broadcast(frame, Some(peer_id)).await
    }
}

/// Inbound sink that adapts Zakura gossip frames into Zebra's legacy inbound service.
#[derive(Debug)]
pub struct LegacyGossipSink {
    inbound_tx: mpsc::Sender<LegacyInboundWork>,
    gossip_slots: Arc<Semaphore>,
    /// Each peer's decoded-gossip slot pool, by peer. See `peer_gossip_slots`.
    peer_gossip_slots: StdMutex<HashMap<ZakuraPeerId, std::sync::Weak<Semaphore>>>,
    inbound_budget: InboundBudget,
    outbound: LegacyGossipOutbound,
    switch: TxRelaySwitch,
    trace: ZakuraTrace,
}

impl LegacyGossipSink {
    /// Spawn a bounded inbound worker around the existing legacy inbound service.
    pub fn spawn<Inbound>(inbound: Inbound, supervisor: ZakuraSupervisorHandle) -> Self
    where
        Inbound: Service<Request, Response = Response, Error = BoxError> + Send + Clone + 'static,
        Inbound::Future: Send + 'static,
    {
        // Boxed so callers with different inbound services share one compiled worker.
        Self::spawn_with_trace(
            tower::util::BoxCloneService::new(inbound),
            supervisor,
            ZakuraTrace::noop(),
        )
    }

    /// Spawn a bounded inbound worker with a trace emitter.
    pub fn spawn_with_trace<Inbound>(
        inbound: Inbound,
        supervisor: ZakuraSupervisorHandle,
        trace: ZakuraTrace,
    ) -> Self
    where
        Inbound: Service<Request, Response = Response, Error = BoxError> + Send + Clone + 'static,
        Inbound::Future: Send + 'static,
    {
        let (inbound_tx, inbound_rx) = mpsc::channel(LEGACY_GOSSIP_INBOUND_QUEUE);
        tokio::spawn(erased(legacy_gossip_worker(
            inbound,
            inbound_rx,
            LegacyGossipForwarder::new(supervisor.clone()),
            trace.clone(),
        )));
        let outbound = outbound_for_supervisor(&supervisor);
        Self {
            inbound_tx,
            gossip_slots: Arc::new(Semaphore::new(LEGACY_GOSSIP_DECODED_SLOTS)),
            peer_gossip_slots: StdMutex::default(),
            inbound_budget: InboundBudget::new(LEGACY_INBOUND_RETAINED_BYTES),
            outbound,
            switch: TxRelaySwitch::for_supervisor(&supervisor),
            trace,
        }
    }
}

impl LegacyGossipSink {
    /// `peer`'s share of the node's decoded-gossip slots. All of the peer's
    /// sessions draw on one pool while any session or queued item holds it,
    /// so reopening the gossip stream can't add slots.
    fn peer_gossip_slots(&self, peer: &ZakuraPeerId) -> Arc<Semaphore> {
        let mut pools = self
            .peer_gossip_slots
            .lock()
            .expect("the peer gossip slot mutex is never held across a panic");
        pools.retain(|_, pool| pool.strong_count() > 0);
        if let Some(pool) = pools.get(peer).and_then(std::sync::Weak::upgrade) {
            return pool;
        }
        let pool = Arc::new(Semaphore::new(LEGACY_GOSSIP_PEER_DECODED_SLOTS));
        pools.insert(peer.clone(), Arc::downgrade(&pool));
        pool
    }

    /// Decodes a gossip frame from `peer_id` and queues it for the worker.
    /// A frame is dropped before decoding when the peer's `peer_slots` or the
    /// node's `gossip_slots` are all held. A frame over the retained-byte
    /// budget or the queue is dropped, and a transaction advert from a peer
    /// `switch` leaves to `tx-relay` is dropped with no penalty.
    fn enqueue_gossip_frame(
        inbound_tx: &mpsc::Sender<LegacyInboundWork>,
        gossip_slots: &Arc<Semaphore>,
        peer_slots: &Arc<Semaphore>,
        inbound_budget: &InboundBudget,
        switch: &TxRelaySwitch,
        peer_id: ZakuraPeerId,
        frame: Frame,
    ) -> Result<(), SinkReject> {
        let Ok(peer_admission) = peer_slots.clone().try_acquire_owned() else {
            return Ok(());
        };
        let Ok(admission) = gossip_slots.clone().try_acquire_owned() else {
            return Ok(());
        };
        let frame = LegacyGossipFrame::decode_frame(frame)
            .map_err(|error| SinkReject::protocol(CloseRow::CONN_CLOSE_24, error))?;
        let message_type = frame.message_type();
        if message_type == MSG_ADVERTISE_TX_IDS {
            count_received_tx_messages(message_type, 1);
        }
        if switch.drops_advert(&peer_id, &frame) {
            return Ok(());
        }
        let Some(charge) = inbound_budget.try_charge(frame.retained_bytes()) else {
            metrics::counter!(
                "zakura.p2p.legacy.inbound.refused",
                "work" => "gossip",
                "type" => message_type_label(message_type),
            )
            .increment(1);
            debug!("legacy gossip inbound bytes exhausted: dropping frame");
            return Ok(());
        };
        match inbound_tx.try_send(LegacyInboundWork::Gossip(LegacyGossipInbound {
            peer_id,
            frame,
            _admission: (peer_admission, admission),
            _charge: charge,
        })) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                count_queue_full("gossip", message_type);
                debug!("legacy gossip inbound queue full: dropping frame");
                Ok(())
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                Err(SinkReject::local("legacy gossip inbound queue closed"))
            }
        }
    }

    fn deliver(
        &self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        frame: Frame,
    ) -> Result<(), SinkReject> {
        if stream_kind != ZAKURA_STREAM_GOSSIP {
            return Ok(());
        }

        Self::enqueue_gossip_frame(
            &self.inbound_tx,
            &self.gossip_slots,
            &self.peer_gossip_slots(&peer_id),
            &self.inbound_budget,
            &self.switch,
            peer_id,
            frame,
        )
    }

    /// Every protocol check a request meets before `request` does any work.
    /// `check_request` runs the same function, so the two can't disagree.
    fn decode_request(stream_kind: u16, frame: &Frame) -> Result<LegacyRequestFrame, SinkReject> {
        if stream_kind != ZAKURA_STREAM_LEGACY_REQUESTS {
            return Err(SinkReject::protocol(
                CloseRow::CONN_CLOSE_23,
                "unsupported legacy request stream kind",
            ));
        }
        LegacyRequestFrame::decode_borrowed(frame)
            .map_err(|error| SinkReject::protocol(CloseRow::CONN_CLOSE_23, error))
    }

    fn request<'a>(
        &'a self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        request_id: u64,
        max_frame_bytes: u32,
        max_message_bytes: u32,
        frame: Frame,
    ) -> BoxRunFuture<'a, Result<Vec<Frame>, SinkReject>> {
        Box::pin(async move {
            let request = Self::decode_request(stream_kind, &frame)?;
            // The block owns `frame` until the response, so free its payload now.
            drop(frame);
            let message_type = request.kind().message_type();
            if request.kind().is_transaction() {
                count_received_tx_messages(message_type, 1);
            }
            // `tx-relay` owns this peer's transactions, so answer it here
            // with no penalty.
            if let Some(answer) = self.switch.answer_for(&peer_id, &request) {
                return LegacyResponseCodec::encode_response(
                    request_id,
                    answer,
                    max_frame_bytes,
                    max_message_bytes,
                )
                .map_err(SinkReject::local);
            }
            let Some(charge) = self.inbound_budget.try_charge(request.retained_bytes()) else {
                metrics::counter!(
                    "zakura.p2p.legacy.inbound.refused",
                    "work" => "request",
                    "type" => message_type_label(message_type),
                )
                .increment(1);
                return Err(SinkReject::local("legacy request inbound bytes exhausted"));
            };
            let (response_tx, response_rx) = oneshot::channel();
            match self
                .inbound_tx
                .try_send(LegacyInboundWork::Request(LegacyRequestInbound {
                    peer_id: peer_id.clone(),
                    request_id,
                    frame: request,
                    response_tx,
                    _charge: charge,
                })) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    count_queue_full("request", message_type);
                    return Err(SinkReject::local("legacy request inbound queue full"));
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(SinkReject::local("legacy request inbound queue closed"));
                }
            }

            let response = timeout(LEGACY_REQUEST_TIMEOUT, response_rx)
                .await
                .map_err(|_| SinkReject::local("legacy request service timed out"))?
                .map_err(|_| SinkReject::local("legacy request response dropped"))?
                .map_err(SinkReject::local)?;
            self.trace.emit_event(|| {
                LegacyRequestResponse::new(
                    "inbound.response",
                    Some(&peer_id),
                    request_id,
                    response.command(),
                    &response,
                )
            });
            LegacyResponseCodec::encode_response(
                request_id,
                response,
                max_frame_bytes,
                max_message_bytes,
            )
            .map_err(SinkReject::local)
        })
    }
}

impl ZakuraService for LegacyGossipSink {
    fn name(&self) -> &'static str {
        "legacy-gossip"
    }

    fn streams(&self) -> &[Stream] {
        legacy_gossip_streams()
    }

    fn session_policy(&self) -> SessionPolicy {
        SessionPolicy {
            opening: SessionOpening::InitiatorOnly,
            reopen: true,
        }
    }

    fn owns_connection_for_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) -> bool {
        // A reopen-gap claim counts as ownership without any demand gating: for
        // a non-retired peer the demand below is unconditionally `OpenNow` and
        // the transport re-admits as soon as the reopen backoff elapses. A
        // retired peer holds no session and no claim, so ownership correctly
        // reads false.
        self.outbound.owns_connection(peer, conn_id)
    }

    fn session_demand(
        &self,
        conn_id: ZakuraConnId,
        peer: &ZakuraPeerId,
        _negotiated: u64,
        _direction: ServicePeerDirection,
    ) -> SessionDemand {
        if self.outbound.is_retired(peer, conn_id) {
            return SessionDemand::Retire;
        }
        SessionDemand::OpenNow
    }

    fn add_peer(&self, mut peer: Peer) {
        let Some((session_id, mut recv, send)) =
            peer.take_stream_with_session_id(ZAKURA_STREAM_GOSSIP)
        else {
            return;
        };
        let outbound = self.outbound.clone();
        let inbound_tx = self.inbound_tx.clone();
        let gossip_slots = self.gossip_slots.clone();
        let inbound_budget = self.inbound_budget.clone();
        let switch = self.switch.clone();
        let peer_id = peer.id.clone();
        let peer_slots = self.peer_gossip_slots(&peer_id);
        let conn_id = peer.conn_id;
        let cancel_token = peer.cancel_token();
        let session = LegacyGossipPeerSession::new(peer_id.clone(), conn_id, session_id, send);

        if !outbound.insert(session.clone()) {
            return;
        }
        let replay_task_peer_id = peer_id.clone();
        let replay_panic_peer_id = replay_task_peer_id.clone();
        let replay_panic_outbound = outbound.clone();
        let replay_panic_cancel = cancel_token.clone();
        spawn_supervised_peer_task(
            "legacy_gossip_replay",
            replay_task_peer_id,
            || {},
            move || {
                replay_panic_cancel.cancel();
                replay_panic_outbound.finish_session(
                    &replay_panic_peer_id,
                    conn_id,
                    session_id,
                    false,
                );
            },
            {
                let outbound = outbound.clone();
                let session = session.clone();
                async move {
                    if let Err(error) = outbound.replay_latest_block_to_peer(session).await {
                        debug!(?error, "latest Zakura block gossip replay failed");
                    }
                }
            },
        );

        let recv_task_peer_id = peer_id.clone();
        let recv_teardown_peer_id = recv_task_peer_id.clone();
        let recv_teardown_outbound = outbound.clone();
        let recv_panic_cancel = cancel_token.clone();
        spawn_supervised_peer_task(
            "legacy_gossip_recv",
            recv_task_peer_id,
            move || {
                recv_teardown_outbound.finish_session(
                    &recv_teardown_peer_id,
                    conn_id,
                    session_id,
                    false,
                )
            },
            move || {
                recv_panic_cancel.cancel();
            },
            async move {
                let mut received_frame = false;
                loop {
                    let frame = tokio::select! {
                        _ = cancel_token.cancelled() => {
                            outbound.finish_session(&peer_id, conn_id, session_id, false);
                            return;
                        }
                        frame = recv.recv() => {
                            let Some(frame) = frame else {
                                // A stream-only EOF without a single delivered
                                // frame counts toward the reopen-churn bound.
                                outbound.finish_session(
                                    &peer_id,
                                    conn_id,
                                    session_id,
                                    !received_frame,
                                );
                                return;
                            };
                            received_frame = true;
                            frame
                        }
                    };

                    #[cfg(test)]
                    if should_panic_legacy_gossip_recv_loop(&peer_id) {
                        panic!("injected legacy gossip recv-loop panic after state registration");
                    }

                    match Self::enqueue_gossip_frame(
                        &inbound_tx,
                        &gossip_slots,
                        &peer_slots,
                        &inbound_budget,
                        &switch,
                        peer_id.clone(),
                        frame,
                    ) {
                        Ok(()) => {}
                        Err(SinkReject::Protocol(_, error)) => {
                            debug!(
                                ?error,
                                ?peer_id,
                                "legacy gossip stream rejected protocol-invalid frame"
                            );
                            cancel_token.cancel();
                            outbound.finish_session(&peer_id, conn_id, session_id, false);
                            return;
                        }
                        Err(SinkReject::Local(error)) => {
                            debug!(?error, ?peer_id, "legacy gossip inbound queue closed");
                            return;
                        }
                    }
                }
            },
        );
    }

    fn remove_peer(&self, peer: &ZakuraPeerId, conn_id: ZakuraConnId) {
        self.outbound.remove(peer, conn_id);
    }

    fn deliver_frame(
        &self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        frame: Frame,
    ) -> Result<(), SinkReject> {
        self.deliver(peer_id, stream_kind, frame)
    }

    fn as_request_response(&self) -> Option<&dyn RequestResponseService> {
        Some(self)
    }
}

impl RequestResponseService for LegacyGossipSink {
    fn request_frame<'a>(
        &'a self,
        peer_id: ZakuraPeerId,
        stream_kind: u16,
        request_id: u64,
        max_frame_bytes: u32,
        max_message_bytes: u32,
        frame: Frame,
    ) -> BoxRunFuture<'a, Result<Vec<Frame>, SinkReject>> {
        self.request(
            peer_id,
            stream_kind,
            request_id,
            max_frame_bytes,
            max_message_bytes,
            frame,
        )
    }

    fn check_request(&self, stream_kind: u16, frame: &Frame) -> Result<(), SinkReject> {
        Self::decode_request(stream_kind, frame).map(drop)
    }
}

#[derive(Debug)]
enum LegacyInboundWork {
    Gossip(LegacyGossipInbound),
    Request(LegacyRequestInbound),
}

#[derive(Debug)]
struct LegacyGossipInbound {
    /// The sending peer's and the node's decoded-gossip slots, held until
    /// this item's handler ends.
    _admission: (OwnedSemaphorePermit, OwnedSemaphorePermit),
    peer_id: ZakuraPeerId,
    frame: LegacyGossipFrame,
    /// Funds `frame` until this item's handler ends.
    _charge: InboundCharge,
}

#[derive(Debug)]
struct LegacyRequestInbound {
    peer_id: ZakuraPeerId,
    request_id: u64,
    frame: LegacyRequestFrame,
    response_tx: oneshot::Sender<Result<Response, BoxError>>,
    /// Funds `frame` until this item's handler ends.
    _charge: InboundCharge,
}

async fn legacy_gossip_worker<Inbound>(
    mut inbound: Inbound,
    mut inbound_rx: mpsc::Receiver<LegacyInboundWork>,
    forwarder: LegacyGossipForwarder,
    trace: ZakuraTrace,
) where
    Inbound: Service<Request, Response = Response, Error = BoxError> + Send + Clone + 'static,
    Inbound::Future: Send + 'static,
{
    let request_permits = Arc::new(Semaphore::new(LEGACY_REQUEST_IN_FLIGHT_LIMIT));

    while let Some(work) = inbound_rx.recv().await {
        match work {
            LegacyInboundWork::Gossip(gossip) => {
                handle_legacy_gossip(&mut inbound, gossip, &forwarder).await;
            }
            LegacyInboundWork::Request(request) => {
                let Ok(permit) = request_permits.clone().try_acquire_owned() else {
                    let _ = request.response_tx.send(Err(
                        "legacy request inbound concurrency limit reached".into(),
                    ));
                    continue;
                };
                tokio::spawn(handle_legacy_request(
                    inbound.clone(),
                    request,
                    permit,
                    trace.clone(),
                ));
            }
        }
    }
}

async fn handle_legacy_gossip<Inbound>(
    inbound: &mut Inbound,
    gossip: LegacyGossipInbound,
    forwarder: &LegacyGossipForwarder,
) where
    Inbound: Service<Request, Response = Response, Error = BoxError> + Send + 'static,
    Inbound::Future: Send + 'static,
{
    let Some(unseen_frame) = forwarder.unseen(&gossip.frame).await else {
        return;
    };
    // Skip inventory whose recent service attempt was expensive but did not succeed.
    // The not-ready, call-error, and call-timeout paths below all return without
    // `mark_seen`, so without this an authenticated peer could replay the same valid
    // advertisement while the inbound service is slow/erroring and make the serial
    // worker re-pay the full 30s+30s readiness/call budget for every queued
    // duplicate. Fast failures are not recorded, so a transient blip stays retryable.
    let Some(unseen_frame) = forwarder.fresh_attempt(&unseen_frame).await else {
        debug!("legacy gossip duplicate suppressed after recent expensive attempt");
        return;
    };
    let request = unseen_frame.clone().into_request(gossip.peer_id.clone());

    let started = Instant::now();
    let ready = timeout(LEGACY_GOSSIP_SERVICE_TIMEOUT, inbound.ready()).await;
    let Ok(Ok(service)) = ready else {
        debug!("legacy gossip inbound service was not ready");
        forwarder
            .note_failed_attempt(&unseen_frame, started.elapsed())
            .await;
        return;
    };

    match timeout(LEGACY_GOSSIP_SERVICE_TIMEOUT, service.call(request)).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            debug!(?error, "legacy gossip inbound service call failed");
            forwarder
                .note_failed_attempt(&unseen_frame, started.elapsed())
                .await;
            return;
        }
        Err(_) => {
            debug!("legacy gossip inbound service call timed out");
            forwarder
                .note_failed_attempt(&unseen_frame, started.elapsed())
                .await;
            return;
        }
    }

    forwarder.mark_seen(&unseen_frame).await;
    if let Err(error) = forwarder.forward(&gossip.peer_id, unseen_frame).await {
        debug!(?error, "legacy gossip forward failed");
    }
}

async fn handle_legacy_request<Inbound>(
    mut inbound: Inbound,
    request: LegacyRequestInbound,
    _permit: OwnedSemaphorePermit,
    trace: ZakuraTrace,
) where
    Inbound: Service<Request, Response = Response, Error = BoxError> + Send + 'static,
    Inbound::Future: Send + 'static,
{
    let command = request.frame.to_string();
    let peer_id = request.peer_id.clone();
    let request_id = request.request_id;
    let request_kind = request.frame.kind();
    let mut response_tx = request.response_tx;
    let Some(legacy_request) = request.frame.into_service_request(peer_id.clone()) else {
        // Inbound legacy Ping is handled locally; the requester measures round-trip time.
        let _ = response_tx.send(Ok(Response::Pong(Duration::ZERO)));
        return;
    };
    trace.emit_event(|| {
        LegacyRequestStart::new(
            "inbound.request",
            Some(&peer_id),
            request_id,
            request_kind,
            request_kind.message_type(),
        )
    });

    let service_work = async move {
        let ready = timeout(LEGACY_REQUEST_TIMEOUT, inbound.ready()).await;
        match ready {
            Ok(Ok(service)) => timeout(LEGACY_REQUEST_TIMEOUT, service.call(legacy_request))
                .await
                .map_err(|_| -> BoxError { format!("{command} inbound service timed out").into() })
                .and_then(|response| response),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(format!("{command} inbound service readiness timed out").into()),
        }
    };

    // Tie the spawned handler's lifetime to the request stream. The request-stream
    // side (`LegacyGossipSink::request`) waits only LEGACY_REQUEST_TIMEOUT for the
    // oneshot result and then drops the receiver; the peer/connection going away
    // drops it too. In either case `closed()` resolves, so abort the in-flight
    // service work and release the permit instead of letting this orphaned handler
    // keep one of LEGACY_REQUEST_IN_FLIGHT_LIMIT permits (and keep doing backend
    // work) for up to another full readiness + service-call timeout.
    let result = tokio::select! {
        biased;
        () = response_tx.closed() => {
            debug!(
                ?peer_id,
                request_id,
                "legacy request handler aborted: response receiver dropped before service completed"
            );
            return;
        }
        result = service_work => result,
    };

    if let Err(error) = &result {
        trace.emit_event(|| {
            LegacyRequestError::new(
                "inbound.error",
                Some(&peer_id),
                request_id,
                request_kind.command(),
                error.to_string(),
            )
        });
    }

    if response_tx.send(result).is_err() {
        debug!(
            ?peer_id,
            request_id, "legacy request response receiver dropped before service completed"
        );
    }
}

#[derive(Clone, Debug)]
struct FirstSeenCache {
    inner: std::sync::Arc<Mutex<FirstSeenCacheInner>>,
}

impl FirstSeenCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            inner: std::sync::Arc::new(Mutex::new(FirstSeenCacheInner {
                capacity: capacity.max(1),
                ttl,
                entries: HashMap::new(),
                order: VecDeque::new(),
            })),
        }
    }

    async fn record_unseen(
        &self,
        keys: impl IntoIterator<Item = InventoryKey>,
    ) -> Vec<InventoryKey> {
        let mut inner = self.inner.lock().await;
        let now = Instant::now();
        inner.prune(now);
        let mut recorded = Vec::new();
        for key in keys {
            if inner.insert(key, now) {
                recorded.push(key);
            }
        }
        recorded
    }

    async fn record_first_seen(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        let unseen = self.unseen(frame).await?;
        self.record_seen(&unseen).await;
        Some(unseen)
    }

    async fn unseen(&self, frame: &LegacyGossipFrame) -> Option<LegacyGossipFrame> {
        match frame {
            LegacyGossipFrame::AdvertiseBlock(hash) => {
                (!self.contains(InventoryKey::Block(*hash)).await)
                    .then_some(LegacyGossipFrame::AdvertiseBlock(*hash))
            }
            LegacyGossipFrame::AdvertiseTransactionIds(ids) => {
                let unseen = self.unrecorded_transaction_ids(ids.iter().copied()).await;
                (!unseen.is_empty()).then_some(LegacyGossipFrame::AdvertiseTransactionIds(unseen))
            }
        }
    }

    async fn record_seen(&self, frame: &LegacyGossipFrame) {
        match frame {
            LegacyGossipFrame::AdvertiseBlock(hash) => {
                self.record_unseen([InventoryKey::Block(*hash)]).await;
            }
            LegacyGossipFrame::AdvertiseTransactionIds(ids) => {
                self.record_unseen(ids.iter().copied().map(InventoryKey::Transaction))
                    .await;
            }
        }
    }

    async fn contains(&self, key: InventoryKey) -> bool {
        let mut inner = self.inner.lock().await;
        let now = Instant::now();
        inner.prune(now);
        inner.entries.contains_key(&key)
    }

    async fn unrecorded_transaction_ids(
        &self,
        ids: impl IntoIterator<Item = UnminedTxId>,
    ) -> Vec<UnminedTxId> {
        let mut inner = self.inner.lock().await;
        inner.prune(Instant::now());
        let mut unseen = Vec::new();
        for tx_id in ids {
            if !inner
                .entries
                .contains_key(&InventoryKey::Transaction(tx_id))
            {
                unseen.push(tx_id);
            }
        }
        unseen
    }
}

#[derive(Debug)]
struct FirstSeenCacheInner {
    capacity: usize,
    ttl: Duration,
    entries: HashMap<InventoryKey, Instant>,
    order: VecDeque<InventoryKey>,
}

impl FirstSeenCacheInner {
    fn insert(&mut self, key: InventoryKey, now: Instant) -> bool {
        if self.entries.contains_key(&key) {
            return false;
        }
        self.entries.insert(key, now);
        self.order.push_back(key);
        while self.entries.len() > self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
        true
    }

    fn prune(&mut self, now: Instant) {
        while let Some(key) = self.order.front().copied() {
            let Some(seen_at) = self.entries.get(&key).copied() else {
                self.order.pop_front();
                continue;
            };
            if now.saturating_duration_since(seen_at) < self.ttl {
                break;
            }
            self.order.pop_front();
            self.entries.remove(&key);
        }
    }
}

#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq)]
enum InventoryKey {
    Block(block::Hash),
    Transaction(UnminedTxId),
}

/// Errors produced by the legacy gossip adapter.
#[derive(Debug, Error)]
pub enum LegacyGossipError {
    /// The request is intentionally outside this phase's gossip-only scope.
    #[error("unsupported legacy gossip request: {0}")]
    UnsupportedRequest(&'static str),
    /// A peer used nonzero flags before any flags are defined.
    #[error("unsupported legacy gossip flags: {0}")]
    UnsupportedFlags(u16),
    /// A peer sent an unknown gossip message type.
    #[error("unknown legacy gossip message type: {0}")]
    UnknownMessageType(u16),
    /// Transaction advertisements must not be empty.
    #[error("empty transaction-id advertisement")]
    EmptyTransactionAdvertisement,
    /// A peer requested or responded with too many inventory items.
    #[error("too many inventory items in legacy request/response: {0}")]
    TooManyInventoryItems(usize),
    /// A peer requested too many block locator hashes.
    #[error("too many block locator hashes in legacy request: {0}")]
    TooManyBlockLocatorHashes(usize),
    /// A peer responded with too many block headers.
    #[error("too many block headers in legacy response: {0}")]
    TooManyHeaders(usize),
    /// Transaction gossip payload included non-transaction inventory.
    #[error("transaction-id advertisement contained non-transaction inventory")]
    NonTransactionInventory,
    /// Payload had bytes after the decoded message.
    #[error("trailing bytes after legacy gossip payload")]
    TrailingBytes,
    /// A response frame echoed a different request id.
    #[error("wrong legacy request id in response: expected {expected}, got {actual}")]
    WrongRequestId {
        /// Expected request id.
        expected: u64,
        /// Actual request id in the response frame.
        actual: u64,
    },
    /// A chunked response ended before its final chunk.
    #[error("incomplete legacy response chunk")]
    IncompleteResponseChunk,
    /// A response payload was too short to contain its fixed header.
    #[error("truncated legacy response")]
    TruncatedResponse,
    /// A response exceeded the protocol message size.
    #[error("oversized legacy response: {0} bytes")]
    OversizedResponse(usize),
    /// The encoded response would exceed the responder-side aggregate budget.
    #[error("legacy response exceeded responder aggregate budget: {0} bytes")]
    ResponseAggregateBudget(usize),
    /// Peer-selected chunk sizes would require excessive frame allocations.
    #[error("legacy response exceeded local frame budget")]
    ResponseFrameBudget,
    /// The legacy service returned an unexpected response variant.
    #[error("unexpected legacy response: {0}")]
    UnexpectedResponse(&'static str),
    /// A request that requires an acknowledgement received none.
    #[error("missing legacy response: {0}")]
    MissingResponse(&'static str),
    /// A `FindBlocks` response listed the same block hash more than once.
    #[error("legacy block hash response repeated a hash: {0:?}")]
    DuplicateBlockHash(block::Hash),
    /// The peer returned a block we did not request, so the response is not bound
    /// to the requested hash. Treated as a peer fault.
    #[error("legacy block response contained an unrequested block: {0:?}")]
    UnsolicitedBlock(block::Hash),
    /// The peer returned an available or missing transaction ID we did not
    /// request. Treated as a peer fault.
    #[error("legacy transaction response contained an unrequested transaction: {0:?}")]
    UnsolicitedTransaction(UnminedTxId),
    /// Zcash serialization failed.
    #[error(transparent)]
    Serialization(#[from] SerializationError),
    /// Local buffer serialization failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Integer conversion failed while checking a peer-controlled bound.
    #[error(transparent)]
    Integer(#[from] std::num::TryFromIntError),
}

impl LegacyGossipError {
    /// Returns true if this error, from decoding a peer's response, proves the
    /// peer violated the protocol, so its connection should be closed.
    ///
    /// The transport already rejects the structural variants as `Fatal` before
    /// decoding; the live addition here is requested-item binding
    /// (`UnsolicitedBlock`, `UnsolicitedTransaction`). Missing or unexpected
    /// responses are not faults on their own: the caller falls back to another
    /// peer.
    pub(crate) fn is_peer_fault(&self) -> bool {
        match self {
            Self::UnsupportedFlags(_)
            | Self::UnknownMessageType(_)
            | Self::EmptyTransactionAdvertisement
            | Self::TooManyInventoryItems(_)
            | Self::TooManyBlockLocatorHashes(_)
            | Self::TooManyHeaders(_)
            | Self::NonTransactionInventory
            | Self::TrailingBytes
            | Self::WrongRequestId { .. }
            | Self::IncompleteResponseChunk
            | Self::TruncatedResponse
            | Self::OversizedResponse(_)
            | Self::UnsolicitedBlock(_)
            | Self::UnsolicitedTransaction(_)
            | Self::DuplicateBlockHash(_)
            | Self::Serialization(_) => true,
            Self::UnsupportedRequest(_)
            | Self::ResponseAggregateBudget(_)
            | Self::ResponseFrameBudget
            | Self::UnexpectedResponse(_)
            | Self::MissingResponse(_)
            | Self::Io(_)
            | Self::Integer(_) => false,
        }
    }
}

impl fmt::Display for LegacyGossipFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdvertiseBlock(_) => f.write_str("AdvertiseBlock"),
            Self::AdvertiseTransactionIds(ids) => {
                write!(f, "AdvertiseTransactionIds({})", ids.len())
            }
        }
    }
}

impl fmt::Display for LegacyRequestFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BlocksByHash(hashes) => write!(f, "BlocksByHash({})", hashes.len()),
            Self::TransactionsById(ids) => write!(f, "TransactionsById({})", ids.len()),
            Self::FindBlocks { known_blocks, stop } => write!(
                f,
                "FindBlocks {{ known_blocks: {}, stop: {} }}",
                known_blocks.len(),
                stop.is_some()
            ),
            Self::FindHeaders { known_blocks, stop } => write!(
                f,
                "FindHeaders {{ known_blocks: {}, stop: {} }}",
                known_blocks.len(),
                stop.is_some()
            ),
            Self::MempoolTransactionIds => f.write_str("MempoolTransactionIds"),
            Self::Ping => f.write_str("Ping"),
            Self::PushTransaction(_) => f.write_str("PushTransaction"),
        }
    }
}

#[cfg(test)]
pub(super) mod bounded_decoding;

#[cfg(test)]
/// Returns a handle that, like a connection, serves one request at a time:
/// it starts each exchange, then answers with `answer` after `delay`, or
/// leaves the exchange open when `answer` is `None`. As on a connection, an
/// exchange whose requester gives up ends and frees the handle.
pub(crate) fn scripted_peer_handle(delay: Duration, answer: Option<Response>) -> ZakuraPeerHandle {
    let peer = ZakuraPeerId::new(vec![1; 32]).expect("32-byte node id is valid");
    // `ZakuraPeerHandle` takes `zakura_rt`'s channel, which differs from
    // this module's tokio one under `--cfg zakura_sim`.
    let (sender, mut receiver) = zakura_rt::sync::mpsc::channel(8);
    tokio::spawn(async move {
        while let Some(frame) = receiver.recv().await {
            let crate::zakura::ZakuraOutboundFrame::Request {
                request_id,
                started,
                mut completion,
                ..
            } = frame;
            if let Some(started) = started {
                let _ = started.send(());
            }
            let answer = answer.clone();
            let exchange = async move {
                let Some(answer) = answer else {
                    return std::future::pending().await;
                };
                sleep(delay).await;
                let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)
                    .expect("the protocol message limit fits in u32");
                match LegacyResponseCodec::encode_response(request_id, answer, cap, cap) {
                    Ok(frames) => {
                        Ok(super::ResponseFrames::with_zero_grant_for_tests(frames).await)
                    }
                    Err(error) => Err(BoxError::from(error)),
                }
            };
            let frames = tokio::select! {
                biased;
                _ = completion.closed() => None,
                frames = exchange => Some(frames),
            };
            if let Some(frames) = frames {
                let _ = completion.send(frames);
            }
        }
    });
    ZakuraPeerHandle::new_for_tests(peer, sender)
}

#[cfg(all(test, not(zakura_sim)))]
mod tests {
    use super::*;
    use crate::zakura::ResponseFrames;
    use std::{
        collections::HashSet,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Poll},
    };

    use futures::FutureExt;
    use tokio::sync::mpsc::UnboundedReceiver;
    use tower::ServiceExt;
    use zakura_chain::{
        parameters::NetworkUpgrade,
        serialization::{ZcashDeserialize, ZcashSerialize},
        transaction::{self, LockTime, Transaction, WtxId},
    };
    use zakura_test::vectors::BLOCK_TESTNET_141042_BYTES;

    use crate::zakura::{
        framed_channel,
        testkit::{HostilePeer, ZakuraTestNode, TEST_NET_TIMEOUT},
        CloseCause, Peer, ServicePeerDirection, ServiceStream, ZAKURA_CAP_LEGACY_GOSSIP,
    };

    fn block_hash(byte: u8) -> block::Hash {
        block::Hash([byte; 32])
    }

    /// `check_request`, which runs when a requester stops its response stream
    /// before the call, rejects what `request` rejects as a protocol fault:
    /// another stream kind, flags, an unknown type, trailing bytes and a bad
    /// inventory list. It accepts a valid request.
    #[test]
    fn a_request_check_rejects_what_the_request_rejects() {
        let frame = |message_type, flags, payload: Vec<u8>| Frame {
            message_type,
            flags,
            payload,
        };
        let mut one_block = vec![1];
        one_block.extend_from_slice(&[7; 32]);
        let mut trailing = one_block.clone();
        trailing.push(0);
        let check = |kind, frame: &Frame| LegacyGossipSink::decode_request(kind, frame).map(drop);

        let valid = frame(MSG_REQUEST_BLOCKS_BY_HASH, 0, one_block.clone());
        assert!(check(ZAKURA_STREAM_LEGACY_REQUESTS, &valid).is_ok());
        assert!(matches!(
            check(ZAKURA_STREAM_GOSSIP, &valid),
            Err(SinkReject::Protocol(..))
        ));
        for invalid in [
            frame(MSG_REQUEST_BLOCKS_BY_HASH, 1, one_block),
            frame(0xfff0, 0, Vec::new()),
            frame(MSG_REQUEST_BLOCKS_BY_HASH, 0, trailing),
            frame(MSG_REQUEST_BLOCKS_BY_HASH, 0, vec![2, 7]),
            frame(MSG_REQUEST_PING, 0, vec![0]),
        ] {
            assert!(
                matches!(
                    check(ZAKURA_STREAM_LEGACY_REQUESTS, &invalid),
                    Err(SinkReject::Protocol(..))
                ),
                "{invalid:?}"
            );
        }
    }

    fn legacy_tx_id(byte: u8) -> UnminedTxId {
        UnminedTxId::from_legacy_id(transaction::Hash([byte; 32]))
    }

    fn witnessed_tx_id(byte: u8) -> UnminedTxId {
        UnminedTxId::from(WtxId {
            id: transaction::Hash([byte; 32]),
            auth_digest: transaction::AuthDigest::from([byte.wrapping_add(1); 32]),
        })
    }

    fn empty_v5_transaction(byte: u8) -> Transaction {
        Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu5,
            lock_time: LockTime::min_lock_time_timestamp(),
            expiry_height: block::Height(u32::from(byte)),
            inputs: Vec::new(),
            outputs: Vec::new(),
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        }
    }

    fn encoded_count(count: usize) -> Vec<u8> {
        CompactSizeMessage::try_from(count)
            .expect("test count is within CompactSizeMessage bounds")
            .zcash_serialize_to_vec()
            .expect("compact size serializes")
    }

    #[derive(Clone, Debug)]
    struct RequestRecorder {
        tx: tokio::sync::mpsc::UnboundedSender<Request>,
    }

    impl Service<Request> for RequestRecorder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            match self.tx.send(request) {
                Ok(()) => std::future::ready(Ok(Response::Nil)),
                Err(_) => std::future::ready(Err("request recorder receiver dropped".into())),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct FailsOnceRecorder {
        attempts: Arc<AtomicUsize>,
        tx: tokio::sync::mpsc::UnboundedSender<Request>,
    }

    impl Service<Request> for FailsOnceRecorder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                return std::future::ready(Err("intentional transient inbound failure".into()));
            }

            match self.tx.send(request) {
                Ok(()) => std::future::ready(Ok(Response::Nil)),
                Err(_) => std::future::ready(Err("request recorder receiver dropped".into())),
            }
        }
    }

    #[derive(Clone, Debug)]
    struct InventoryResponder {
        transaction: UnminedTx,
    }

    impl Service<Request> for InventoryResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            let response = match request {
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    Response::Blocks(hashes.into_iter().map(InventoryResponse::Missing).collect())
                }
                Request::TransactionsById(ids) | Request::TransactionsByIdFrom { ids, .. } => {
                    Response::Transactions(
                        ids.into_iter()
                            .map(|id| {
                                if id == self.transaction.id() {
                                    InventoryResponse::Available((self.transaction.clone(), None))
                                } else {
                                    InventoryResponse::Missing(id)
                                }
                            })
                            .collect(),
                    )
                }
                request => {
                    return std::future::ready(Err(format!(
                        "unexpected inventory request: {request:?}"
                    )
                    .into()));
                }
            };
            std::future::ready(Ok(response))
        }
    }

    #[derive(Clone, Debug)]
    struct BlockInventoryResponder {
        block: Arc<Block>,
    }

    impl Service<Request> for BlockInventoryResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            let response = match request {
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    Response::Blocks(
                        hashes
                            .into_iter()
                            .map(|hash| {
                                if hash == self.block.hash() {
                                    InventoryResponse::Available((self.block.clone().into(), None))
                                } else {
                                    InventoryResponse::Missing(hash)
                                }
                            })
                            .collect(),
                    )
                }
                // The legacy peer set answers a hedge with the block, like `BlocksByHash`.
                Request::BlockByHashHedge { hash, .. }
                | Request::BlockByHashPrimary { hash, .. }
                    if hash == self.block.hash() =>
                {
                    Response::Blocks(vec![InventoryResponse::Available((
                        self.block.clone().into(),
                        None,
                    ))])
                }
                request => {
                    return std::future::ready(Err(format!(
                        "unexpected block inventory request: {request:?}"
                    )
                    .into()));
                }
            };
            std::future::ready(Ok(response))
        }
    }

    /// Answers every block request with its block, whatever hash was requested.
    #[derive(Clone, Debug)]
    struct SubstitutingBlockResponder {
        block: Arc<Block>,
    }

    impl Service<Request> for SubstitutingBlockResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            std::future::ready(Ok(Response::Blocks(vec![InventoryResponse::Available((
                self.block.clone().into(),
                None,
            ))])))
        }
    }

    /// Answers the first request with `Nil`, like an inbound service still in
    /// setup, then answers block requests with its block.
    #[derive(Clone, Debug)]
    struct NilThenBlockResponder {
        block: Arc<Block>,
        calls: Arc<AtomicUsize>,
    }

    impl Service<Request> for NilThenBlockResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return std::future::ready(Ok(Response::Nil));
            }
            std::future::ready(Ok(Response::Blocks(vec![InventoryResponse::Available((
                self.block.clone().into(),
                None,
            ))])))
        }
    }

    /// Accepts every request and never answers it.
    #[derive(Clone, Debug)]
    struct SilentResponder;

    impl Service<Request> for SilentResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Pending<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            std::future::pending()
        }
    }

    /// A charge of no bytes, for a work item that a test builds by hand.
    fn free_charge() -> InboundCharge {
        InboundBudget::new(1)
            .try_charge(0)
            .expect("zero bytes always fit")
    }

    /// A decoded-gossip slot from a pool of its own, for a work item that a
    /// test builds by hand.
    fn free_slot() -> OwnedSemaphorePermit {
        Arc::new(Semaphore::new(1))
            .try_acquire_owned()
            .expect("a fresh one-slot pool has its slot")
    }

    /// A sink that sends its work to `inbound_tx` under the production budget.
    fn test_sink(
        inbound_tx: mpsc::Sender<LegacyInboundWork>,
        outbound: LegacyGossipOutbound,
    ) -> LegacyGossipSink {
        LegacyGossipSink {
            inbound_tx,
            gossip_slots: Arc::new(Semaphore::new(LEGACY_GOSSIP_DECODED_SLOTS)),
            peer_gossip_slots: StdMutex::default(),
            inbound_budget: InboundBudget::new(LEGACY_INBOUND_RETAINED_BYTES),
            outbound,
            switch: TxRelaySwitch::default(),
            trace: ZakuraTrace::noop(),
        }
    }

    /// A sink with a chosen inbound budget, whose queue the test drains itself.
    fn budgeted_sink(capacity: u64) -> (LegacyGossipSink, mpsc::Receiver<LegacyInboundWork>) {
        let (inbound_tx, inbound_rx) = mpsc::channel(8);
        let mut sink = test_sink(inbound_tx, LegacyGossipOutbound::default());
        sink.inbound_budget = InboundBudget::new(capacity);
        (sink, inbound_rx)
    }

    fn inbound_peer() -> ZakuraPeerId {
        ZakuraPeerId::new(vec![9; 32]).expect("32-byte node id is valid")
    }

    /// Each decoded frame charges its retained bytes from enqueue through its work
    /// item, and a frame over the budget drops like a frame over a full queue.
    #[tokio::test]
    async fn queued_gossip_charges_retained_bytes_until_its_item_drops() -> Result<(), BoxError> {
        let ids = vec![legacy_tx_id(1), legacy_tx_id(2)];
        let bytes = vec_retained_bytes(&ids);
        let frame = LegacyGossipFrame::AdvertiseTransactionIds(ids.clone()).encode_frame()?;
        let (sink, mut queue) = budgeted_sink(bytes);

        sink.deliver(inbound_peer(), ZAKURA_STREAM_GOSSIP, frame.clone())
            .map_err(|_| "a frame within the budget is accepted")?;
        assert_eq!(sink.inbound_budget.available(), 0);

        sink.deliver(inbound_peer(), ZAKURA_STREAM_GOSSIP, frame.clone())
            .map_err(|_| "a refusal drops the frame without faulting the peer")?;
        let queued = queue.try_recv().expect("the first frame is queued");
        assert!(
            queue.try_recv().is_err(),
            "the refused frame was not queued"
        );
        assert_eq!(sink.inbound_budget.available(), 0);

        drop(queued);
        assert_eq!(
            sink.inbound_budget.available(),
            bytes,
            "the charge ends with the work item"
        );
        Ok(())
    }

    /// A request over the budget fails locally, and a queue-full refusal returns
    /// the charge it took.
    #[tokio::test]
    async fn a_request_over_the_inbound_budget_fails_locally() -> Result<(), BoxError> {
        let request = LegacyRequestFrame::BlocksByHash(vec![block_hash(1)]).encode_frame()?;
        let (sink, _queue) = budgeted_sink(1);
        let _held = sink
            .inbound_budget
            .try_charge(1)
            .expect("the budget is idle");
        let refused = sink
            .request(
                inbound_peer(),
                ZAKURA_STREAM_LEGACY_REQUESTS,
                7,
                1 << 20,
                1 << 20,
                request.clone(),
            )
            .await;
        assert!(matches!(refused, Err(SinkReject::Local(_))));

        let (full_tx, _full_rx) = mpsc::channel(1);
        let held = LegacyRequestFrame::Ping;
        let (response_tx, _response_rx) = oneshot::channel();
        full_tx
            .try_send(LegacyInboundWork::Request(LegacyRequestInbound {
                peer_id: inbound_peer(),
                request_id: 1,
                frame: held,
                response_tx,
                _charge: InboundBudget::new(1).try_charge(0).expect("zero fits"),
            }))
            .expect("the queue has one slot");
        let mut sink = test_sink(full_tx, LegacyGossipOutbound::default());
        sink.inbound_budget = InboundBudget::new(1 << 20);
        let refused = sink
            .request(
                inbound_peer(),
                ZAKURA_STREAM_LEGACY_REQUESTS,
                8,
                1 << 20,
                1 << 20,
                request,
            )
            .await;
        assert!(matches!(refused, Err(SinkReject::Local(_))));
        assert_eq!(sink.inbound_budget.available(), 1 << 20);
        Ok(())
    }

    /// A request waiting for its response keeps no copy of its wire payload.
    #[tokio::test]
    async fn a_waiting_request_frees_its_wire_payload() {
        let hashes: Vec<_> = (0..=u8::MAX).map(block_hash).collect();
        let (sink, mut queue) = budgeted_sink(1 << 20);
        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        let ((call, payload), held) = zakura_test::allocations::measure(|| {
            let frame = LegacyRequestFrame::BlocksByHash(hashes.clone())
                .encode_frame()
                .expect("the request encodes");
            let payload = frame.payload.len();
            let mut call = sink.request(
                inbound_peer(),
                ZAKURA_STREAM_LEGACY_REQUESTS,
                7,
                1 << 20,
                1 << 20,
                frame,
            );
            assert!(call.as_mut().poll(&mut context).is_pending());
            // The decoded request lives in the queued item, not in the call.
            drop(queue.try_recv().expect("the request is queued"));
            (call, payload)
        });
        assert!(
            held.retained_bytes < payload,
            "the waiting call holds {} bytes, and the payload was {payload}",
            held.retained_bytes
        );
        drop(call);
    }

    /// A pushed transaction charges its decoded size, not its smaller wire size.
    #[test]
    fn a_pushed_transaction_charges_its_decoded_memory() -> Result<(), BoxError> {
        let block = Block::zcash_deserialize(BLOCK_TESTNET_141042_BYTES.as_slice())?;
        let transaction = block.transactions[0].clone();
        let unmined = UnminedTx::from(transaction.clone());
        let frame = LegacyRequestFrame::PushTransaction(unmined);
        assert_eq!(
            frame.retained_bytes(),
            transaction.retained_memory_size_bytes()
        );
        assert!(frame.retained_bytes() >= transaction.zcash_serialized_size() as u64);
        Ok(())
    }

    /// A header read from state keeps its read charge until its response is encoded,
    /// and it has the same wire form as a counted header.
    #[test]
    fn a_retained_header_response_holds_its_slot_through_encoding() -> Result<(), BoxError> {
        use zakura_node_services::block_memory::{HeaderHandle, ReadMemoryBudget};

        let block = Block::zcash_deserialize(BLOCK_TESTNET_141042_BYTES.as_slice())?;
        let pool = ReadMemoryBudget::new(std::num::NonZeroU64::MAX);
        let header = pool
            .try_reserve(
                zakura_node_services::block_memory::DecodedSize::decoded_size_bytes(&*block.header),
            )?
            .retain(*block.header)?;
        let response = Response::BlockHeaders(vec![HeaderHandle::from(header)]);
        assert!(pool.retained_bytes() > 0);

        let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let frames = LegacyResponseCodec::encode_response(5, response, cap, cap)?;
        assert_eq!(pool.retained_bytes(), 0, "encoding ends the read result");

        let counted = block::CountedHeader {
            header: block.header.clone(),
        };
        let mut expected = 5u64.to_le_bytes().to_vec();
        CompactSizeMessage::try_from(1usize)?.zcash_serialize(&mut expected)?;
        counted.zcash_serialize(&mut expected)?;
        assert_eq!(frames[0].payload, expected);

        let decoded =
            LegacyResponseCodec::decode_response(5, LegacyRequestKind::FindHeaders, frames, None)?;
        assert!(matches!(
            decoded,
            Response::BlockHeaders(headers)
                if matches!(&headers[..], [HeaderHandle::Shared(header)] if *header == block.header)
        ));
        Ok(())
    }

    /// Saturated inventory fetches never delay the control partition, and a waiter
    /// that gives up takes nothing.
    #[tokio::test]
    async fn client_partitions_are_independent() {
        let slots = LegacyClientSlots::new(1, 1);
        let _inventory = slots.acquire(LegacyRequestKind::Blocks).await;
        assert!(slots
            .acquire(LegacyRequestKind::Transactions)
            .now_or_never()
            .is_none());
        let control = slots
            .acquire(LegacyRequestKind::Ping)
            .now_or_never()
            .expect("the control partition has its own slot");
        assert_eq!(slots.inventory.available_permits(), 0);
        assert_eq!(slots.control.available_permits(), 0);
        drop(control);
        assert_eq!(slots.control.available_permits(), 1);
    }

    /// One slot covers a request's attempts and its source retries.
    #[tokio::test(start_paused = true)]
    async fn a_retried_request_holds_one_client_slot() -> Result<(), BoxError> {
        let hash = block_hash(1);
        let handle = scripted_peer_handle(
            Duration::ZERO,
            Some(Response::Blocks(vec![InventoryResponse::Missing(hash)])),
        );
        let peer = handle.peer_id().clone();
        let supervisor = ZakuraSupervisorHandle::new(8);
        supervisor.register_handle_for_tests(handle).await;
        let client = ZakuraRequestClient::new(supervisor);
        let inventory = client.slots.inventory.clone();
        let frame = LegacyRequestFrame::BlocksByHash(vec![hash]);
        let retried = tokio::spawn({
            let client = client.clone();
            async move {
                client
                    .request(frame, Some(PeerSource::Zakura(peer)), true)
                    .await
            }
        });
        let mut least_available = LEGACY_CLIENT_INVENTORY_SLOTS;
        while !retried.is_finished() {
            least_available = least_available.min(inventory.available_permits());
            tokio::time::sleep(SOURCE_INVENTORY_MISSING_RETRY_DELAY / 4).await;
        }
        assert_eq!(least_available, LEGACY_CLIENT_INVENTORY_SLOTS - 1);
        assert!(all_inventory_missing(&retried.await??));
        assert_eq!(inventory.available_permits(), LEGACY_CLIENT_INVENTORY_SLOTS);
        Ok(())
    }

    /// A native peer handoff competes with completion even after the client has
    /// selected the peer and is waiting for its outbound queue.
    #[tokio::test(start_paused = true)]
    async fn native_block_dispatch_rechecks_completion_after_queue_capacity() -> Result<(), BoxError>
    {
        let (sender, mut receiver) = mpsc::channel(1);
        let occupied = sender.clone().reserve_owned().await?;
        let handle = ZakuraPeerHandle::new_for_tests(ZakuraPeerId::new(vec![1; 32])?, sender);
        let mut client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
        let attempt = crate::BlockHedge::new(Instant::now());
        client.block_attempt = Some(attempt.clone());
        let request = client.request_one(
            handle,
            LegacyRequestFrame::BlocksByHash(vec![block_hash(1)]),
            LegacyRequestKind::Blocks,
        );
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        // Drive the pacing timer before checking the blocked send.
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert!(attempt.first_dispatch().is_none());
        attempt.mark_satisfied();
        drop(occupied);
        assert!(request
            .await
            .unwrap_err()
            .to_string()
            .contains("already delivered"));
        assert!(receiver.try_recv().is_err());
        assert!(attempt.first_dispatch().is_none());
        Ok(())
    }

    /// A native exchange already handed to a peer drains, but its missing reply
    /// cannot trigger another attempt once the legacy peer supplied the block.
    #[tokio::test(start_paused = true)]
    async fn completed_download_drains_native_exchange_without_retrying_source(
    ) -> Result<(), BoxError> {
        let hash = block_hash(1);
        let peer = ZakuraPeerId::new(vec![1; 32])?;
        let supervisor = ZakuraSupervisorHandle::new(8);
        let (sender, mut outbound) = mpsc::channel(2);
        supervisor
            .register_handle_for_tests(ZakuraPeerHandle::new_for_tests(peer.clone(), sender))
            .await;
        let attempt = crate::BlockHedge::new(Instant::now());
        let mut client = ZakuraRequestClient::new(supervisor);
        client.block_attempt = Some(attempt.clone());
        let result = tokio::spawn(async move {
            client
                .request(
                    LegacyRequestFrame::BlocksByHash(vec![hash]),
                    Some(PeerSource::Zakura(peer)),
                    true,
                )
                .await
        });
        let crate::zakura::ZakuraOutboundFrame::Request {
            request_id,
            completion,
            ..
        } = timeout(Duration::from_secs(1), outbound.recv())
            .await?
            .unwrap();
        assert!(attempt.first_dispatch().is_some());
        attempt.mark_satisfied();
        let missing = Response::Blocks(vec![InventoryResponse::Missing(hash)]);
        let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let frames = LegacyResponseCodec::encode_response(request_id, missing, cap, cap)?;
        assert!(
            completion
                .send(Ok(ResponseFrames::with_zero_grant_for_tests(frames).await))
                .is_ok(),
            "the exchange can still hand off its response"
        );
        assert!(timeout(Duration::from_secs(1), result).await??.is_err());
        assert!(outbound.try_recv().is_err());
        Ok(())
    }

    /// Dual-stack fallback enters the client's partition like any other request.
    /// A saturated partition returns the legacy result instead of an unbounded wait.
    #[tokio::test(start_paused = true)]
    async fn fallback_respects_the_client_partition() -> Result<(), BoxError> {
        let legacy = tower::service_fn(|_request: Request| async {
            Err::<Response, BoxError>("legacy peer set failed".into())
        });
        let legacy = tower::util::BoxCloneService::new(legacy);
        let mut service = ZakuraDualStackService::new(legacy, ZakuraSupervisorHandle::new(8), true);
        let slots = service.request.client.slots.clone();
        let _all = slots
            .inventory
            .clone()
            .acquire_many_owned(u32::try_from(LEGACY_CLIENT_INVENTORY_SLOTS)?)
            .await?;
        let response = service
            .ready()
            .await?
            .call(Request::BlocksByHash([block_hash(1)].into_iter().collect()))
            .await;
        assert_eq!(
            response.map_err(|error| error.to_string()),
            Err("legacy peer set failed".to_string())
        );
        Ok(())
    }

    /// The compatibility inventory: each of the 18 discriminators names the owner
    /// that bounds it, and every other value stops at its stream's decoder.
    #[test]
    fn every_compat_discriminator_has_an_owner() {
        use LegacyOwnerRow::*;
        let rows = [
            (MSG_ADVERTISE_BLOCK, InboundQueue),
            (MSG_ADVERTISE_TX_IDS, InboundQueue),
            (MSG_REQUEST_BLOCKS_BY_HASH, RequestStream),
            (MSG_REQUEST_TRANSACTIONS_BY_ID, RequestStream),
            (MSG_RESPONSE_BLOCK, ResponseExchange),
            (MSG_RESPONSE_TRANSACTION, ResponseExchange),
            (MSG_RESPONSE_MISSING_BLOCKS, ResponseExchange),
            (MSG_RESPONSE_MISSING_TRANSACTIONS, ResponseExchange),
            (MSG_REQUEST_FIND_BLOCKS, RequestStream),
            (MSG_REQUEST_FIND_HEADERS, RequestStream),
            (MSG_REQUEST_MEMPOOL_TRANSACTION_IDS, RequestStream),
            (MSG_REQUEST_PING, RequestStream),
            (MSG_REQUEST_PUSH_TRANSACTION, RequestStream),
            (MSG_RESPONSE_BLOCK_HASHES, ResponseExchange),
            (MSG_RESPONSE_BLOCK_HEADERS, ResponseExchange),
            (MSG_RESPONSE_TRANSACTION_IDS, ResponseExchange),
            (MSG_RESPONSE_PONG, ResponseExchange),
            (MSG_RESPONSE_NIL, ResponseExchange),
        ];
        let mut discriminators: Vec<u16> = rows.iter().map(|(message, _)| *message).collect();
        discriminators.sort_unstable();
        assert_eq!(discriminators, (1..=18).collect::<Vec<u16>>());

        let frame = |message_type| Frame {
            message_type,
            flags: 0,
            payload: 7u64.to_le_bytes().to_vec(),
        };
        for (message_type, owner) in rows {
            let gossip = LegacyGossipFrame::decode_frame(frame(message_type));
            let request = LegacyRequestFrame::decode_frame(frame(message_type));
            match owner {
                InboundQueue => assert!(
                    !matches!(gossip, Err(LegacyGossipError::UnknownMessageType(_))),
                    "the gossip decoder owns {message_type}"
                ),
                RequestStream => assert!(
                    !matches!(request, Err(LegacyGossipError::UnknownMessageType(_))),
                    "the request decoder owns {message_type}"
                ),
                ResponseExchange => {
                    assert!(matches!(
                        gossip,
                        Err(LegacyGossipError::UnknownMessageType(_))
                    ));
                    assert!(matches!(
                        request,
                        Err(LegacyGossipError::UnknownMessageType(_))
                    ));
                }
            }
        }
        for unknown in [0, 19, u16::MAX] {
            assert!(matches!(
                LegacyGossipFrame::decode_frame(frame(unknown)),
                Err(LegacyGossipError::UnknownMessageType(_))
            ));
            assert!(matches!(
                LegacyRequestFrame::decode_frame(frame(unknown)),
                Err(LegacyGossipError::UnknownMessageType(_))
            ));
            assert!(matches!(
                LegacyResponseCodec::decode_response(
                    7,
                    LegacyRequestKind::Ping,
                    vec![frame(unknown)],
                    None,
                ),
                Err(LegacyGossipError::UnknownMessageType(_))
            ));
        }
    }

    /// C.1 and C.2: first-seen state has a fixed capacity, whatever a peer advertises.
    #[tokio::test]
    async fn first_seen_state_evicts_at_its_capacity() {
        let cache = FirstSeenCache::new(2, Duration::from_secs(60));
        let hashes: Vec<_> = (1..=3).map(block_hash).collect();
        for hash in &hashes {
            assert!(cache
                .record_first_seen(&LegacyGossipFrame::AdvertiseBlock(*hash))
                .await
                .is_some());
        }
        assert_eq!(cache.inner.lock().await.entries.len(), 2);
        assert!(
            cache
                .unseen(&LegacyGossipFrame::AdvertiseBlock(hashes[0]))
                .await
                .is_some(),
            "the oldest entry left the cache"
        );
    }

    /// C.2: a transaction advertisement above the protocol's inventory limit stops at
    /// its count, before its vector exists.
    #[test]
    fn an_oversized_transaction_advertisement_stops_at_its_count() -> Result<(), BoxError> {
        let count = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE)? + 1;
        let mut payload = Vec::new();
        CompactSizeMessage::try_from(count)?.zcash_serialize(&mut payload)?;
        let frame = Frame {
            message_type: MSG_ADVERTISE_TX_IDS,
            flags: 0,
            payload,
        };
        assert!(LegacyGossipFrame::decode_frame(frame).is_err());
        Ok(())
    }

    #[derive(Clone, Copy)]
    enum LegacyOwnerRow {
        /// `InboundBudget` funds it from enqueue until its handler ends.
        InboundQueue,
        /// The request worker's raw grant and execution slot fund it, and
        /// `InboundBudget` funds its decoded copy.
        RequestStream,
        /// The requester's `CompatResponseGrant` funds it through decoding.
        ResponseExchange,
    }

    /// Encodes a request for the transaction `id`.
    fn transaction_request(id: UnminedTxId) -> LegacyRequestFrame {
        LegacyRequestFrame::from_request(Request::TransactionsById(HashSet::from([id])))
            .expect("a one-transaction request encodes")
    }

    /// Answers each requested transaction it holds, and reports the rest missing.
    #[derive(Clone, Debug)]
    struct StockedTransactionResponder {
        transactions: Vec<UnminedTx>,
    }

    impl Service<Request> for StockedTransactionResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            let Request::TransactionsById(ids) = request else {
                return std::future::ready(Err("only transaction requests are expected".into()));
            };
            std::future::ready(Ok(Response::Transactions(
                ids.into_iter()
                    .map(|id| {
                        match self
                            .transactions
                            .iter()
                            .find(|transaction| transaction.id() == id)
                        {
                            Some(transaction) => {
                                InventoryResponse::Available((transaction.clone(), None))
                            }
                            None => InventoryResponse::Missing(id),
                        }
                    })
                    .collect(),
            )))
        }
    }

    /// Declines every request, so the sink resets the stream and the requester
    /// sees a response with no frames.
    #[derive(Clone, Debug)]
    struct DecliningResponder;

    impl Service<Request> for DecliningResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            std::future::ready(Err("declined".into()))
        }
    }

    /// Answers every request with `Nil` and counts the requests it served.
    #[derive(Clone, Debug)]
    struct CountingNilResponder {
        calls: Arc<AtomicUsize>,
    }

    impl Service<Request> for CountingNilResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(Response::Nil))
        }
    }

    /// Answers every request with a block-hash list that repeats a hash.
    #[derive(Clone, Debug)]
    struct RepeatingHashResponder;

    impl Service<Request> for RepeatingHashResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            std::future::ready(Ok(Response::BlockHashes(vec![
                block_hash(1),
                block_hash(1),
            ])))
        }
    }

    #[derive(Clone, Debug)]
    struct SlowRequestThenRecorder {
        release: tokio::sync::watch::Receiver<bool>,
        tx: tokio::sync::mpsc::UnboundedSender<Request>,
    }

    impl Service<Request> for SlowRequestThenRecorder {
        type Response = Response;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            match request {
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    let mut release = self.release.clone();
                    async move {
                        while !*release.borrow() {
                            if release.changed().await.is_err() {
                                break;
                            }
                        }
                        Ok(Response::Blocks(
                            hashes.into_iter().map(InventoryResponse::Missing).collect(),
                        ))
                    }
                    .boxed()
                }
                request => {
                    let tx = self.tx.clone();
                    async move {
                        tx.send(request)?;
                        Ok(Response::Nil)
                    }
                    .boxed()
                }
            }
        }
    }

    /// Always ready, but every `call` future is pending forever. Models a slow or
    /// backpressured inbound service whose work outlives the request-stream timeout.
    #[derive(Clone, Debug)]
    struct NeverCompletesService;

    impl Service<Request> for NeverCompletesService {
        type Response = Response;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            std::future::pending().boxed()
        }
    }

    /// Always ready, but every `call` future is pending forever and counts
    /// invocations. Models a slow/backpressured inbound service whose calls hit
    /// `LEGACY_GOSSIP_SERVICE_TIMEOUT`, so `handle_legacy_gossip` returns without
    /// `mark_seen`, exposing how many times duplicate gossip frames reach the
    /// expensive readiness/call path.
    #[derive(Clone, Debug)]
    struct CountingPendingService {
        calls: Arc<AtomicUsize>,
    }

    impl Service<Request> for CountingPendingService {
        type Response = Response;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Response, BoxError>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: Request) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            std::future::pending().boxed()
        }
    }

    #[derive(Clone, Debug)]
    struct RecordingInventoryResponder {
        transaction: Option<UnminedTx>,
        tx: tokio::sync::mpsc::UnboundedSender<Request>,
    }

    impl Service<Request> for RecordingInventoryResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            if let Err(error) = self.tx.send(request.clone()) {
                return std::future::ready(Err(Box::new(error)));
            }

            let response = match request {
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    Response::Blocks(hashes.into_iter().map(InventoryResponse::Missing).collect())
                }
                Request::TransactionsById(ids) | Request::TransactionsByIdFrom { ids, .. } => {
                    Response::Transactions(
                        ids.into_iter()
                            .map(|id| match &self.transaction {
                                Some(transaction) if id == transaction.id() => {
                                    InventoryResponse::Available((transaction.clone(), None))
                                }
                                _ => InventoryResponse::Missing(id),
                            })
                            .collect(),
                    )
                }
                request => {
                    return std::future::ready(Err(format!(
                        "unexpected inventory request: {request:?}"
                    )
                    .into()));
                }
            };
            std::future::ready(Ok(response))
        }
    }

    #[derive(Clone, Debug)]
    struct NormalNetworkResponder {
        block: Arc<Block>,
        transaction: UnminedTx,
        pushed_tx: tokio::sync::mpsc::UnboundedSender<UnminedTxId>,
    }

    impl NormalNetworkResponder {
        fn header(&self) -> block::CountedHeader {
            block::CountedHeader {
                header: self.block.header.clone(),
            }
        }
    }

    impl Service<Request> for NormalNetworkResponder {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            let response = match request {
                Request::FindBlocks { .. } => Response::BlockHashes(vec![self.block.hash()]),
                Request::FindHeaders { .. } => {
                    Response::BlockHeaders(vec![self.header().header.into()])
                }
                Request::MempoolTransactionIds => {
                    Response::TransactionIds(vec![self.transaction.id()])
                }
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    Response::Blocks(
                        hashes
                            .into_iter()
                            .map(|hash| {
                                if hash == self.block.hash() {
                                    InventoryResponse::Available((self.block.clone().into(), None))
                                } else {
                                    InventoryResponse::Missing(hash)
                                }
                            })
                            .collect(),
                    )
                }
                Request::PushTransaction(transaction, _) => {
                    if let Err(error) = self.pushed_tx.send(transaction.id()) {
                        return std::future::ready(Err(Box::new(error)));
                    }
                    Response::Nil
                }
                request => {
                    return std::future::ready(Err(format!(
                        "unexpected normal-network request: {request:?}"
                    )
                    .into()));
                }
            };
            std::future::ready(Ok(response))
        }
    }

    async fn legacy_node(
        seed: u64,
    ) -> Result<(ZakuraTestNode, UnboundedReceiver<Request>), BoxError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let node = ZakuraTestNode::builder(seed)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(RequestRecorder { tx }, supervisor))
            })
            .spawn()
            .await?;
        Ok((node, rx))
    }

    async fn inventory_node(seed: u64, transaction: UnminedTx) -> Result<ZakuraTestNode, BoxError> {
        let node = ZakuraTestNode::builder(seed)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    InventoryResponder { transaction },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        Ok(node)
    }

    async fn block_inventory_node(
        seed: u64,
        block: Arc<Block>,
    ) -> Result<ZakuraTestNode, BoxError> {
        let node = ZakuraTestNode::builder(seed)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    BlockInventoryResponder { block },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        Ok(node)
    }

    async fn recording_inventory_node(
        seed: u64,
        transaction: Option<UnminedTx>,
    ) -> Result<(ZakuraTestNode, UnboundedReceiver<Request>), BoxError> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let node = ZakuraTestNode::builder(seed)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    RecordingInventoryResponder { transaction, tx },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        Ok((node, rx))
    }

    async fn normal_network_node(
        seed: u64,
        block: Arc<Block>,
        transaction: UnminedTx,
    ) -> Result<
        (
            ZakuraTestNode,
            tokio::sync::mpsc::UnboundedReceiver<UnminedTxId>,
        ),
        BoxError,
    > {
        let (pushed_tx, pushed_rx) = tokio::sync::mpsc::unbounded_channel();
        let node = ZakuraTestNode::builder(seed)
            // Multi-node gossip topologies dial several loopback peers from one
            // node, so raise the production Zakura per-IP cap that the default
            // test node enforces; these tests exercise gossip routing, not the
            // per-IP admission gate.
            .max_connections_per_ip(8)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    NormalNetworkResponder {
                        block,
                        transaction,
                        pushed_tx,
                    },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        Ok((node, pushed_rx))
    }

    async fn node_peer_id(node: &ZakuraTestNode) -> Result<ZakuraPeerId, BoxError> {
        Ok(ZakuraPeerId::new(
            node.node_addr().await.id.as_bytes().to_vec(),
        )?)
    }

    async fn recv_request(rx: &mut UnboundedReceiver<Request>) -> Result<Request, BoxError> {
        tokio::time::timeout(TEST_NET_TIMEOUT, rx.recv())
            .await
            .map_err(|_| -> BoxError { "timed out waiting for request".into() })?
            .ok_or_else(|| "request recorder closed".into())
    }

    async fn recv_pushed_tx_id(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<UnminedTxId>,
    ) -> Result<UnminedTxId, BoxError> {
        tokio::time::timeout(TEST_NET_TIMEOUT, rx.recv())
            .await
            .map_err(|_| -> BoxError { "timed out waiting for pushed transaction".into() })?
            .ok_or_else(|| "pushed transaction recorder closed".into())
    }

    fn legacy_gossip_peer(
        peer_id: ZakuraPeerId,
        cancel_token: tokio_util::sync::CancellationToken,
    ) -> (Peer, FramedSend) {
        legacy_gossip_peer_with_conn(peer_id, 0, cancel_token)
    }

    fn legacy_gossip_peer_with_conn(
        peer_id: ZakuraPeerId,
        conn_id: ZakuraConnId,
        cancel_token: tokio_util::sync::CancellationToken,
    ) -> (Peer, FramedSend) {
        let (peer_send, service_recv) = framed_channel(8);
        let (service_send, _peer_recv) = framed_channel(8);
        let peer = Peer::new_with_conn_id_and_direction(
            conn_id,
            peer_id,
            None,
            ZAKURA_CAP_LEGACY_GOSSIP,
            ServicePeerDirection::Inbound,
            HashMap::from([(ZAKURA_STREAM_GOSSIP, (service_recv, service_send))]),
            cancel_token,
        );
        (peer, peer_send)
    }

    fn legacy_gossip_peer_with_conn_and_session(
        peer_id: ZakuraPeerId,
        conn_id: ZakuraConnId,
        session_id: u64,
        cancel_token: tokio_util::sync::CancellationToken,
    ) -> (Peer, FramedSend) {
        let (peer_send, service_recv) = framed_channel(8);
        let (service_send, _peer_recv) = framed_channel(8);
        let stream = ServiceStream::new(
            session_id,
            LEGACY_GOSSIP_VERSION,
            service_recv,
            service_send,
            cancel_token.child_token(),
        );
        let peer = Peer::new_with_service_streams(
            conn_id,
            peer_id,
            None,
            ZAKURA_CAP_LEGACY_GOSSIP,
            ServicePeerDirection::Inbound,
            HashMap::from([(ZAKURA_STREAM_GOSSIP, stream)]),
            cancel_token,
            CloseCause::new(),
        );
        (peer, peer_send)
    }

    async fn wait_for_legacy_gossip_panic_cleanup(
        outbound: &LegacyGossipOutbound,
        peer_id: &ZakuraPeerId,
        cancel_token: &tokio_util::sync::CancellationToken,
    ) -> Result<(), BoxError> {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if cancel_token.is_cancelled() && !outbound.contains(peer_id) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| -> BoxError { "timed out waiting for legacy gossip panic cleanup".into() })
    }

    async fn wait_registered_count(node: &ZakuraTestNode, count: usize) -> Result<(), BoxError> {
        let result = tokio::time::timeout(TEST_NET_TIMEOUT, async {
            loop {
                let observed = node.supervisor().registered_ids().await.len();
                if observed == count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        if result.is_err() {
            let observed = node.supervisor().registered_ids().await.len();
            return Err(format!(
                "timed out waiting for {count} peer registrations; observed {observed}"
            )
            .into());
        }

        Ok(())
    }

    /// C.1 to C.4, C.9 to C.11, and L.mempool: the real worker runs one backend call per
    /// request permit, refuses the next request locally, and adds one serial gossip
    /// call. `inbound_resources` derives its static bound from this boundary.
    #[tokio::test]
    async fn the_compat_worker_holds_its_caller_bound() -> Result<(), BoxError> {
        let calls = Arc::new(AtomicUsize::new(0));
        let (inbound_tx, inbound_rx) = mpsc::channel(1);
        let worker = tokio::spawn(legacy_gossip_worker(
            CountingPendingService {
                calls: calls.clone(),
            },
            inbound_rx,
            LegacyGossipForwarder::new(ZakuraSupervisorHandle::new(1)),
            ZakuraTrace::noop(),
        ));
        let calls_reach = |expected| {
            let calls = calls.clone();
            tokio::time::timeout(TEST_NET_TIMEOUT, async move {
                while calls.load(Ordering::SeqCst) != expected {
                    tokio::task::yield_now().await;
                }
            })
        };

        let mut responses = Vec::new();
        for request_id in 0..=u64::try_from(LEGACY_REQUEST_IN_FLIGHT_LIMIT)? {
            let (response_tx, response_rx) = oneshot::channel();
            inbound_tx
                .send(LegacyInboundWork::Request(LegacyRequestInbound {
                    peer_id: inbound_peer(),
                    request_id,
                    frame: LegacyRequestFrame::MempoolTransactionIds,
                    response_tx,
                    _charge: free_charge(),
                }))
                .await?;
            responses.push(response_rx);
        }
        let refused = responses.pop().ok_or("the loop sent a request")?;
        let refused = tokio::time::timeout(TEST_NET_TIMEOUT, refused)
            .await??
            .expect_err("every permit is held");
        assert!(refused.to_string().contains("concurrency limit"));
        calls_reach(LEGACY_REQUEST_IN_FLIGHT_LIMIT).await?;

        for byte in [1, 2] {
            inbound_tx
                .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                    _admission: (free_slot(), free_slot()),
                    peer_id: inbound_peer(),
                    frame: LegacyGossipFrame::AdvertiseBlock(block_hash(byte)),
                    _charge: free_charge(),
                }))
                .await?;
        }
        calls_reach(LEGACY_REQUEST_IN_FLIGHT_LIMIT + 1).await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            LEGACY_REQUEST_IN_FLIGHT_LIMIT + 1,
            "the second gossip item waits for the first call"
        );

        worker.abort();
        Ok(())
    }

    /// Regression for `claude-legacy-request-orphaned-handler-permits`.
    ///
    /// The request-stream side (`LegacyGossipSink::request`) waits only
    /// `LEGACY_REQUEST_TIMEOUT` for the oneshot result and then drops the receiver;
    /// the peer disconnecting drops it too. The spawned `handle_legacy_request` task
    /// must not keep its in-flight permit (one of `LEGACY_REQUEST_IN_FLIGHT_LIMIT`)
    /// or its backend service work alive after that. Before the fix it stayed blocked
    /// in `service.call` for up to another full `LEGACY_REQUEST_TIMEOUT`, so an
    /// attacker driving slow inbound work could occupy all 64 permits.
    #[tokio::test(start_paused = true)]
    async fn legacy_request_handler_releases_permit_when_request_stream_drops_receiver() {
        let permits = Arc::new(Semaphore::new(LEGACY_REQUEST_IN_FLIGHT_LIMIT));
        let permit = permits
            .clone()
            .try_acquire_owned()
            .expect("a permit is available");
        assert_eq!(
            permits.available_permits(),
            LEGACY_REQUEST_IN_FLIGHT_LIMIT - 1,
            "one permit is held while the handler runs"
        );

        let (response_tx, response_rx) = oneshot::channel();
        let request = LegacyRequestInbound {
            peer_id: ZakuraPeerId::new(vec![7u8; 32]).expect("valid peer id"),
            request_id: 1,
            // A non-Ping request so the handler drives the inbound service.
            frame: LegacyRequestFrame::MempoolTransactionIds,
            response_tx,
            _charge: free_charge(),
        };

        let handler = tokio::spawn(handle_legacy_request(
            NeverCompletesService,
            request,
            permit,
            ZakuraTrace::noop(),
        ));

        // Let the handler enter the (never-completing) service call, then model the
        // request-stream side giving up: it drops the oneshot receiver.
        tokio::task::yield_now().await;
        drop(response_rx);

        // The handler must observe the dropped receiver, abort the service work, and
        // release the permit promptly. Without the fix this times out because the
        // handler stays blocked in `service.call` until `LEGACY_REQUEST_TIMEOUT`.
        tokio::time::timeout(TEST_NET_TIMEOUT, handler)
            .await
            .expect("handler aborts promptly after the request stream drops the receiver")
            .expect("handler task does not panic");

        assert_eq!(
            permits.available_permits(),
            LEGACY_REQUEST_IN_FLIGHT_LIMIT,
            "the in-flight permit must be released once the handler aborts"
        );
    }

    #[test]
    fn block_gossip_round_trips_and_rejects_trailing_bytes() {
        let frame = LegacyGossipFrame::AdvertiseBlock(block_hash(1));
        let mut encoded = frame.encode_frame().expect("frame encodes");
        assert_eq!(
            LegacyGossipFrame::decode_frame(encoded.clone()).expect("frame decodes"),
            frame
        );

        encoded.payload.push(0);
        assert!(matches!(
            LegacyGossipFrame::decode_frame(encoded),
            Err(LegacyGossipError::TrailingBytes)
        ));
    }

    #[tokio::test]
    async fn adapter_gossips_block_and_tx_ids_between_two_nodes() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let (node_a, mut rx_a) = legacy_node(11).await?;
        let (node_b, mut rx_b) = legacy_node(12).await?;
        node_a.connect_native(&node_b, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let mut adapter = LegacyGossipAdapter::new(node_a.supervisor());
        let block_hash = block_hash(9);
        adapter
            .ready()
            .await?
            .call(Request::AdvertiseBlockToAll(block_hash.into()))
            .await?;

        match recv_request(&mut rx_b).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(peer_id)),
            ) => {
                assert_eq!(hash, block_hash);
                assert_eq!(peer_id, a_peer_id);
            }
            request => panic!("unexpected request: {request:?}"),
        }
        assert!(rx_a.try_recv().is_err());

        let ids = HashSet::from([legacy_tx_id(10), witnessed_tx_id(11)]);
        adapter
            .ready()
            .await?
            .call(Request::AdvertiseTransactionIds(ids.clone(), None))
            .await?;

        match recv_request(&mut rx_b).await? {
            Request::AdvertiseTransactionIds(received, Some(PeerSource::Zakura(peer_id))) => {
                assert_eq!(received, ids);
                assert_eq!(peer_id, a_peer_id);
            }
            request => panic!("unexpected request: {request:?}"),
        }

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_adapter_fetches_missing_block_from_advertiser() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let transaction = UnminedTx::from(empty_v5_transaction(1));
        let node_a = inventory_node(61, transaction).await?;
        let node_b = ZakuraTestNode::builder(62).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;
        let hash = block_hash(90);

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let response = adapter
            .request_from_source(
                Request::BlocksByHash(IndexSet::from([hash])),
                Some(PeerSource::Zakura(a_peer_id)),
            )
            .await?;

        match response {
            Response::Blocks(blocks) => {
                assert_eq!(blocks, vec![InventoryResponse::Missing(hash)]);
            }
            response => panic!("unexpected response: {response:?}"),
        }

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_adapter_fetches_available_multi_chunk_block() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let serialized_len = block.zcash_serialize_to_vec()?.len();
        assert!(
            serialized_len > LEGACY_RESPONSE_CHUNK_BYTES,
            "test block must span multiple response chunks"
        );

        let node_a = block_inventory_node(68, block.clone()).await?;
        let node_b = ZakuraTestNode::builder(69).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let response = adapter
            .request_from_source(
                Request::BlocksByHash(IndexSet::from([block.hash()])),
                Some(PeerSource::Zakura(a_peer_id)),
            )
            .await?;

        let Response::Blocks(blocks) = response else {
            panic!("unexpected response: {response:?}");
        };
        assert!(matches!(
            blocks.as_slice(),
            [InventoryResponse::Available((received, None))] if received.hash() == block.hash()
        ));

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    /// F-45: a `FindBlocks` answer that repeats a hash is a peer fault, so the
    /// requester disconnects the responder instead of keeping it eligible.
    #[tokio::test]
    async fn request_adapter_disconnects_peer_on_repeated_find_blocks_hash() -> Result<(), BoxError>
    {
        let _guard = zakura_test::init();
        let node_a = ZakuraTestNode::builder(84)
            .service_from_supervisor(|supervisor| {
                Arc::new(LegacyGossipSink::spawn(RepeatingHashResponder, supervisor))
            })
            .spawn()
            .await?;
        let node_b = ZakuraTestNode::builder(85).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        wait_registered_count(&node_b, 1).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let result = adapter
            .request_from_source(
                Request::FindBlocks {
                    known_blocks: vec![block_hash(9)],
                    stop: None,
                },
                None,
            )
            .await;

        assert!(result.is_err(), "a repeated hash must not be returned");
        wait_registered_count(&node_b, 0).await?;

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    /// F-38: an unsolicited block response is a peer fault, so the requester
    /// disconnects the peer instead of leaving it eligible for source-attributed
    /// retries.
    #[tokio::test]
    async fn request_adapter_disconnects_peer_on_unsolicited_block() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let node_a = ZakuraTestNode::builder(70)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    SubstitutingBlockResponder { block },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        let node_b = ZakuraTestNode::builder(71).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        wait_registered_count(&node_b, 1).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let result = adapter
            .request_from_source(
                Request::BlocksByHash(IndexSet::from([block_hash(90)])),
                Some(PeerSource::Zakura(a_peer_id)),
            )
            .await;

        assert!(result.is_err(), "an unsolicited block must not be returned");
        wait_registered_count(&node_b, 0).await?;

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    /// A peer still in inbound setup answers a block request with NIL. That
    /// fails the request without disconnecting the peer, so it serves the block
    /// once setup completes.
    #[tokio::test]
    async fn request_adapter_keeps_peer_after_nil_inventory_response() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let hash = block.hash();
        let node_a = ZakuraTestNode::builder(72)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    NilThenBlockResponder {
                        block,
                        calls: Arc::new(AtomicUsize::new(0)),
                    },
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        let node_b = ZakuraTestNode::builder(73).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        wait_registered_count(&node_b, 1).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        // Any disconnect, including one followed by a quick re-registration,
        // changes the registered peer set.
        let mut peer_set = node_b.supervisor().subscribe();
        peer_set.borrow_and_update();

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let request = || Request::BlocksByHash(IndexSet::from([hash]));
        let source = Some(PeerSource::Zakura(a_peer_id));
        assert!(
            adapter
                .request_from_source(request(), source.clone())
                .await
                .is_err(),
            "a NIL answer to a block request must not return blocks"
        );

        let response = adapter.request_from_source(request(), source).await?;
        assert!(
            matches!(
                &response,
                Response::Blocks(blocks)
                    if matches!(blocks.as_slice(), [InventoryResponse::Available((received, _))] if received.hash() == hash)
            ),
            "the same peer must still serve the block; got {response:?}"
        );
        assert!(
            !peer_set.has_changed()?,
            "the NIL answer must not disconnect the peer"
        );

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_adapter_fetches_available_and_missing_transactions() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let transaction = UnminedTx::from(empty_v5_transaction(2));
        let available_id = transaction.id();
        let missing_id = witnessed_tx_id(99);
        let node_a = inventory_node(63, transaction.clone()).await?;
        let node_b = ZakuraTestNode::builder(64).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let response = adapter
            .request_from_source(
                Request::TransactionsById(HashSet::from([available_id, missing_id])),
                Some(PeerSource::Zakura(a_peer_id)),
            )
            .await?;

        let Response::Transactions(transactions) = response else {
            panic!("unexpected response: {response:?}");
        };
        assert!(transactions.iter().any(|response| {
            matches!(
                response,
                InventoryResponse::Available((tx, None)) if tx.id() == transaction.id()
            )
        }));
        assert!(transactions.iter().any(
            |response| matches!(response, InventoryResponse::Missing(id) if *id == missing_id)
        ));

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_adapter_drives_mock_chain_sync_progress_over_zakura() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(4));
        let (node_a, _pushed_rx) = normal_network_node(81, block.clone(), transaction).await?;
        let node_b = ZakuraTestNode::builder(82).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let mut local_chain = vec![block_hash(1)];
        let find_headers = adapter
            .request_from_source(
                Request::FindHeaders {
                    known_blocks: local_chain.clone(),
                    stop: Some(block.hash()),
                },
                Some(PeerSource::Zakura(a_peer_id.clone())),
            )
            .await?;
        let Response::BlockHeaders(headers) = find_headers else {
            panic!("unexpected FindHeaders response: {find_headers:?}");
        };
        assert!(matches!(
            headers.as_slice(),
            [header] if *header == block.header.clone().into()
        ));

        let find_blocks = adapter
            .request_from_source(
                Request::FindBlocks {
                    known_blocks: local_chain.clone(),
                    stop: Some(block.hash()),
                },
                Some(PeerSource::Zakura(a_peer_id.clone())),
            )
            .await?;
        let Response::BlockHashes(remote_hashes) = find_blocks else {
            panic!("unexpected FindBlocks response: {find_blocks:?}");
        };
        assert_eq!(remote_hashes, vec![block.hash()]);

        let block_response = adapter
            .request_from_source(
                Request::BlocksByHashFrom {
                    hashes: remote_hashes.into_iter().collect(),
                    source: PeerSource::Zakura(a_peer_id),
                },
                None,
            )
            .await?;
        let Response::Blocks(blocks) = block_response else {
            panic!("unexpected block response: {block_response:?}");
        };
        for response in blocks {
            let received = response
                .available()
                .expect("mock sync peer serves the advertised block")
                .0;
            local_chain.push(received.hash());
        }
        assert_eq!(local_chain.last(), Some(&block.hash()));
        assert_eq!(local_chain.len(), 2);

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn controlled_three_node_network_gossips_fetches_and_advances_mock_chain(
    ) -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(14));
        let (node_a, _pushed_rx) = normal_network_node(85, block.clone(), transaction).await?;
        let (node_b, mut rx_b) = legacy_node(86).await?;
        let (node_c, mut rx_c) = legacy_node(87).await?;

        node_a.connect_native(&node_b, TEST_NET_TIMEOUT).await?;
        node_a.connect_native(&node_c, TEST_NET_TIMEOUT).await?;
        node_b.connect_native(&node_c, TEST_NET_TIMEOUT).await?;
        wait_registered_count(&node_a, 2).await?;
        wait_registered_count(&node_b, 2).await?;
        wait_registered_count(&node_c, 2).await?;

        let a_peer_id = node_peer_id(&node_a).await?;
        let b_peer_id = node_peer_id(&node_b).await?;
        let c_peer_id = node_peer_id(&node_c).await?;
        let mut gossip = LegacyGossipAdapter::new(node_a.supervisor());
        gossip
            .ready()
            .await?
            .call(Request::AdvertiseBlockToAll(block.hash().into()))
            .await?;

        match recv_request(&mut rx_b).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(peer_id)),
            ) => {
                assert_eq!(hash, block.hash());
                // C may forward the announcement before the direct A-to-B stream arrives.
                assert!(peer_id == a_peer_id || peer_id == c_peer_id);
            }
            request => panic!("unexpected B request: {request:?}"),
        }
        match recv_request(&mut rx_c).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(peer_id)),
            ) => {
                assert_eq!(hash, block.hash());
                assert!(peer_id == a_peer_id || peer_id == b_peer_id);
            }
            request => panic!("unexpected C request: {request:?}"),
        }

        let adapter = LegacyRequestAdapter::new(node_c.supervisor());
        let mut local_chain = vec![block_hash(1)];
        let headers = adapter
            .request_from_source(
                Request::FindHeaders {
                    known_blocks: local_chain.clone(),
                    stop: Some(block.hash()),
                },
                Some(PeerSource::Zakura(a_peer_id.clone())),
            )
            .await?;
        assert!(matches!(
            headers,
            Response::BlockHeaders(headers) if matches!(
                headers.as_slice(),
                [header] if *header == block.header.clone().into()
            )
        ));

        let hashes = adapter
            .request_from_source(
                Request::FindBlocks {
                    known_blocks: local_chain.clone(),
                    stop: Some(block.hash()),
                },
                Some(PeerSource::Zakura(a_peer_id.clone())),
            )
            .await?;
        let Response::BlockHashes(hashes) = hashes else {
            panic!("unexpected FindBlocks response: {hashes:?}");
        };
        assert_eq!(hashes, vec![block.hash()]);

        let blocks = adapter
            .request_from_source(
                Request::BlocksByHashFrom {
                    hashes: hashes.into_iter().collect(),
                    source: PeerSource::Zakura(a_peer_id),
                },
                None,
            )
            .await?;
        let Response::Blocks(blocks) = blocks else {
            panic!("unexpected block response: {blocks:?}");
        };
        for response in blocks {
            let received = response
                .available()
                .expect("mock sync peer serves the gossiped block")
                .0;
            local_chain.push(received.hash());
        }
        assert_eq!(local_chain.last(), Some(&block.hash()));
        assert_eq!(local_chain.len(), 2);

        node_a.shutdown().await;
        node_b.shutdown().await;
        node_c.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_adapter_supports_mempool_ping_and_push_transaction() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(5));
        let pushed_transaction = UnminedTx::from(empty_v5_transaction(6));
        let pushed_id = pushed_transaction.id();
        let (node_a, mut pushed_rx) = normal_network_node(83, block, transaction.clone()).await?;
        let node_b = ZakuraTestNode::builder(84).spawn().await?;
        node_b.connect_native(&node_a, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let adapter = LegacyRequestAdapter::new(node_b.supervisor());
        let mempool = adapter
            .request_from_source(
                Request::MempoolTransactionIds,
                Some(PeerSource::Zakura(a_peer_id.clone())),
            )
            .await?;
        assert_eq!(mempool, Response::TransactionIds(vec![transaction.id()]));

        let ping = adapter
            .request_from_source(
                Request::Ping(Default::default()),
                Some(PeerSource::Zakura(a_peer_id)),
            )
            .await?;
        assert!(matches!(ping, Response::Pong(_)));

        let push_response = adapter
            .request_from_source(Request::PushTransaction(pushed_transaction, None), None)
            .await?;
        assert_eq!(push_response, Response::Nil);
        assert_eq!(recv_pushed_tx_id(&mut pushed_rx).await?, pushed_id);

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn slow_request_does_not_block_gossip_worker() -> Result<(), BoxError> {
        let (request_tx, request_rx) = oneshot::channel();
        let (gossip_tx, mut gossip_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let (inbound_tx, inbound_rx) = mpsc::channel(4);
        let supervisor = ZakuraSupervisorHandle::new(1);
        let peer_id = ZakuraPeerId::new(vec![6; 32]).expect("test peer id is within bounds");

        let worker = tokio::spawn(legacy_gossip_worker(
            SlowRequestThenRecorder {
                release: release_rx,
                tx: gossip_tx,
            },
            inbound_rx,
            LegacyGossipForwarder::new(supervisor),
            ZakuraTrace::noop(),
        ));

        inbound_tx
            .send(LegacyInboundWork::Request(LegacyRequestInbound {
                peer_id: peer_id.clone(),
                request_id: 1,
                frame: LegacyRequestFrame::BlocksByHash(vec![block_hash(11)]),
                response_tx: request_tx,
                _charge: free_charge(),
            }))
            .await?;
        inbound_tx
            .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                _admission: (free_slot(), free_slot()),
                peer_id: peer_id.clone(),
                frame: LegacyGossipFrame::AdvertiseBlock(block_hash(12)),
                _charge: free_charge(),
            }))
            .await?;

        match recv_request(&mut gossip_rx).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(source)),
            ) => {
                assert_eq!(hash, block_hash(12));
                assert_eq!(source, peer_id);
            }
            request => panic!("unexpected request: {request:?}"),
        }

        release_tx.send(true)?;
        match tokio::time::timeout(Duration::from_secs(1), request_rx).await??? {
            Response::Blocks(blocks) => {
                assert_eq!(blocks, vec![InventoryResponse::Missing(block_hash(11))]);
            }
            response => panic!("unexpected request response: {response:?}"),
        }

        drop(inbound_tx);
        worker.await?;
        Ok(())
    }

    /// Regression: while the legacy inbound service is slow/timing out,
    /// `handle_legacy_gossip` returns without `mark_seen`, so an authenticated peer
    /// could replay the same valid advertisement and make the serial worker re-pay
    /// the full readiness/call timeout for every queued duplicate. After one
    /// expensive failed attempt the cooldown must suppress identical duplicates.
    ///
    /// Paused time auto-advances the `LEGACY_GOSSIP_SERVICE_TIMEOUT` so the first
    /// call's timeout fires without a real wall-clock wait.
    #[tokio::test(start_paused = true)]
    async fn duplicate_gossip_does_not_repeat_expensive_attempts_while_service_is_slow(
    ) -> Result<(), BoxError> {
        let calls = Arc::new(AtomicUsize::new(0));
        let (inbound_tx, inbound_rx) = mpsc::channel(16);
        let supervisor = ZakuraSupervisorHandle::new(1);
        let peer_id = ZakuraPeerId::new(vec![7; 32]).expect("test peer id is within bounds");

        let worker = tokio::spawn(legacy_gossip_worker(
            CountingPendingService {
                calls: calls.clone(),
            },
            inbound_rx,
            LegacyGossipForwarder::new(supervisor),
            ZakuraTrace::noop(),
        ));

        // The call never completes, so the permanent first-seen cache is never
        // updated; only the post-timeout cooldown can suppress these duplicates.
        let frame = LegacyGossipFrame::AdvertiseBlock(block_hash(99));
        for _ in 0..4 {
            inbound_tx
                .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                    _admission: (free_slot(), free_slot()),
                    peer_id: peer_id.clone(),
                    frame: frame.clone(),
                    _charge: free_charge(),
                }))
                .await?;
        }

        drop(inbound_tx);
        worker.await?;

        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "duplicate gossip frames must not each re-pay the inbound readiness/call \
             timeout while the service is slow; expected one expensive attempt with \
             the rest suppressed by the cooldown"
        );

        Ok(())
    }

    #[tokio::test]
    async fn service_request_routes_to_advertiser_then_fallback_after_missing(
    ) -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let transaction = UnminedTx::from(empty_v5_transaction(3));
        let txid = transaction.id();
        let (advertiser, mut advertiser_rx) = recording_inventory_node(65, None).await?;
        let (fallback, mut fallback_rx) =
            recording_inventory_node(66, Some(transaction.clone())).await?;
        // The requester dials two loopback peers (advertiser + fallback), so it
        // raises the production Zakura per-IP cap that the default test node
        // enforces; this test exercises service routing, not per-IP admission.
        let requester = ZakuraTestNode::builder(67)
            .max_connections_per_ip(8)
            .spawn()
            .await?;
        requester
            .connect_native(&advertiser, TEST_NET_TIMEOUT)
            .await?;
        requester
            .connect_native(&fallback, TEST_NET_TIMEOUT)
            .await?;
        wait_registered_count(&requester, 2).await?;
        let advertiser_id = node_peer_id(&advertiser).await?;

        let mut adapter = LegacyRequestAdapter::new(requester.supervisor());
        let response = adapter
            .ready()
            .await?
            .call(Request::TransactionsByIdFrom {
                ids: HashSet::from([txid]),
                source: PeerSource::Zakura(advertiser_id),
            })
            .await?;

        match recv_request(&mut advertiser_rx).await? {
            Request::TransactionsById(ids) => assert_eq!(ids, HashSet::from([txid])),
            request => panic!("unexpected advertiser request: {request:?}"),
        }
        match recv_request(&mut fallback_rx).await? {
            Request::TransactionsById(ids) => assert_eq!(ids, HashSet::from([txid])),
            request => panic!("unexpected fallback request: {request:?}"),
        }

        let Response::Transactions(transactions) = response else {
            panic!("unexpected response: {response:?}");
        };
        assert!(matches!(
            transactions.as_slice(),
            [InventoryResponse::Available((tx, None))] if tx.id() == transaction.id()
        ));

        advertiser.shutdown().await;
        fallback.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    /// The preferred peer goes first, the rest come in random order, the list is
    /// capped at the attempt limit, and every peer gets a turn across requests.
    #[test]
    fn request_candidates_prefer_source_and_randomize_the_rest() {
        use rand_10::{rngs::StdRng, SeedableRng};

        let handles: Vec<_> = (1..=5)
            .map(|byte| {
                let peer = ZakuraPeerId::new(vec![byte; 32]).expect("32-byte node id is valid");
                let (sender, _receiver) = tokio::sync::mpsc::channel(1);
                ZakuraPeerHandle::new_for_tests(peer, sender)
            })
            .collect();
        let ids = |candidates: Vec<ZakuraPeerHandle>| -> Vec<ZakuraPeerId> {
            candidates
                .iter()
                .map(|handle| handle.peer_id().clone())
                .collect()
        };
        let peer = |index: usize| handles[index].peer_id().clone();
        let unknown = ZakuraPeerId::new(vec![9; 32]).expect("32-byte node id is valid");
        let mut rng = StdRng::seed_from_u64(1350);

        let mut first_seen = HashSet::new();
        for _ in 0..64 {
            let candidates = ids(request_candidates(
                &handles,
                Some(&peer(2)),
                LEGACY_INVENTORY_REQUEST_ATTEMPTS,
                &mut rng,
            ));
            assert_eq!(candidates.len(), LEGACY_INVENTORY_REQUEST_ATTEMPTS);
            assert_eq!(candidates[0], peer(2), "the preferred peer goes first");
            assert_eq!(
                candidates.iter().collect::<HashSet<_>>().len(),
                candidates.len(),
                "candidates are distinct"
            );

            let candidates = ids(request_candidates(
                &handles,
                Some(&unknown),
                LEGACY_INVENTORY_REQUEST_ATTEMPTS,
                &mut rng,
            ));
            assert_eq!(candidates.len(), LEGACY_INVENTORY_REQUEST_ATTEMPTS);
            first_seen.insert(candidates[0].clone());
        }
        assert_eq!(
            first_seen.len(),
            handles.len(),
            "every peer is tried first on some request"
        );

        assert_eq!(
            ids(request_candidates(
                &handles[..1],
                Some(&peer(0)),
                LEGACY_INVENTORY_REQUEST_ATTEMPTS,
                &mut rng
            )),
            vec![peer(0)]
        );
    }

    /// F-46: two peers that answer with no frames cannot keep a request from
    /// reaching an honest peer, and they stay connected.
    #[tokio::test]
    async fn request_adapter_routes_around_peers_that_return_no_frames() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let hash = block.hash();
        let mut responders = Vec::new();
        for seed in [74, 75] {
            responders.push(
                ZakuraTestNode::builder(seed)
                    .service_from_supervisor(|supervisor| {
                        Arc::new(LegacyGossipSink::spawn(DecliningResponder, supervisor))
                    })
                    .spawn()
                    .await?,
            );
        }
        responders.push(
            ZakuraTestNode::builder(76)
                .service_from_supervisor(move |supervisor| {
                    Arc::new(LegacyGossipSink::spawn(
                        SubstitutingBlockResponder { block },
                        supervisor,
                    ))
                })
                .spawn()
                .await?,
        );
        let requester = ZakuraTestNode::builder(77)
            .max_connections_per_ip(8)
            .spawn()
            .await?;
        for responder in &responders {
            requester
                .connect_native(responder, TEST_NET_TIMEOUT)
                .await?;
        }
        wait_registered_count(&requester, 3).await?;
        let declining = node_peer_id(&responders[0]).await?;

        let mut peer_set = requester.supervisor().subscribe();
        peer_set.borrow_and_update();
        let adapter = LegacyRequestAdapter::new(requester.supervisor());
        for source in [None, Some(PeerSource::Zakura(declining))] {
            for _ in 0..3 {
                let response = adapter
                    .request_from_source(
                        Request::BlocksByHash(IndexSet::from([hash])),
                        source.clone(),
                    )
                    .await?;
                assert!(
                    matches!(
                        &response,
                        Response::Blocks(blocks)
                            if matches!(blocks.as_slice(), [InventoryResponse::Available((received, _))] if received.hash() == hash)
                    ),
                    "the honest peer must serve the block; got {response:?}"
                );
            }
        }
        assert!(
            !peer_set.has_changed()?,
            "declining peers are routed around, not disconnected"
        );

        for responder in responders {
            responder.shutdown().await;
        }
        requester.shutdown().await;
        Ok(())
    }

    /// F-47: three transactions advertised by one silent peer are downloaded
    /// at once, each under a mempool-style 20 s deadline. The silent connection
    /// starts their exchanges one at a time, but each attempt gives up by the
    /// total attempt timeout, so all three reach the fallback in time, and the
    /// silent peer stays connected.
    #[tokio::test]
    async fn silent_source_downloads_reach_the_fallback_in_time() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        // `TRANSACTION_DOWNLOAD_TIMEOUT` in `zakurad`.
        let mempool_deadline = Duration::from_secs(20);
        let transactions: Vec<_> = (10..13)
            .map(|byte| UnminedTx::from(empty_v5_transaction(byte)))
            .collect();
        let silent = ZakuraTestNode::builder(105)
            .service_from_supervisor(|supervisor| {
                Arc::new(LegacyGossipSink::spawn(SilentResponder, supervisor))
            })
            .spawn()
            .await?;
        let honest = ZakuraTestNode::builder(106)
            .service_from_supervisor({
                let transactions = transactions.clone();
                move |supervisor| {
                    Arc::new(LegacyGossipSink::spawn(
                        StockedTransactionResponder { transactions },
                        supervisor,
                    ))
                }
            })
            .spawn()
            .await?;
        let requester = ZakuraTestNode::builder(107)
            .max_connections_per_ip(8)
            .spawn()
            .await?;
        requester.connect_native(&silent, TEST_NET_TIMEOUT).await?;
        requester.connect_native(&honest, TEST_NET_TIMEOUT).await?;
        wait_registered_count(&requester, 2).await?;
        let silent_id = node_peer_id(&silent).await?;
        let mut peer_set = requester.supervisor().subscribe();
        peer_set.borrow_and_update();

        let adapter = LegacyRequestAdapter::new(requester.supervisor());
        let download = |txid: UnminedTxId| {
            let request = adapter.request_from_source(
                Request::TransactionsById(HashSet::from([txid])),
                Some(PeerSource::Zakura(silent_id.clone())),
            );
            async move { (txid, timeout(mempool_deadline, request).await) }
        };
        let downloads = futures::join!(
            download(transactions[0].id()),
            download(transactions[1].id()),
            download(transactions[2].id()),
        );

        for (txid, result) in [downloads.0, downloads.1, downloads.2] {
            let response = result.map_err(|_| -> BoxError {
                format!("the download of {txid:?} missed the mempool deadline").into()
            })??;
            assert!(
                matches!(
                    &response,
                    Response::Transactions(transactions)
                        if matches!(transactions.as_slice(), [InventoryResponse::Available((received, _))] if received.id() == txid)
                ),
                "the fallback must serve {txid:?}; got {response:?}"
            );
        }
        assert!(
            !peer_set.has_changed()?,
            "a silent peer is skipped, not disconnected"
        );

        silent.shutdown().await;
        honest.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    /// Complete inventory items and missing records do not need stream FIN.
    /// Each successive request also proves that stopping one response leaves
    /// the connection available for the next exchange.
    #[tokio::test]
    async fn singleton_inventory_completes_without_fin() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(300).spawn().await?;
        let mut hostile = HostilePeer::connect_native(&node, 301).await?;
        wait_registered_count(&node, 1).await?;
        let source = Some(PeerSource::Zakura(hostile.id()?));
        let adapter = LegacyRequestAdapter::new(node.supervisor());
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(7));
        let cases = [
            (
                Request::BlocksByHash(IndexSet::from([block.hash()])),
                Response::Blocks(vec![InventoryResponse::Available((
                    block.clone().into(),
                    None,
                ))]),
                Some(BLOCK_TESTNET_141042_BYTES.len()),
            ),
            (
                Request::TransactionsById(HashSet::from([transaction.id()])),
                Response::Transactions(vec![InventoryResponse::Available((
                    transaction.clone(),
                    None,
                ))]),
                Some(transaction.size()),
            ),
            (
                Request::BlocksByHash(IndexSet::from([block_hash(99)])),
                Response::Blocks(vec![InventoryResponse::Missing(block_hash(99))]),
                None,
            ),
            (
                Request::TransactionsById(HashSet::from([witnessed_tx_id(99)])),
                Response::Transactions(vec![InventoryResponse::Missing(witnessed_tx_id(99))]),
                None,
            ),
        ];
        for (request, expected, item_bytes) in cases {
            let download = timeout(
                Duration::from_secs(3),
                adapter.request_from_source(request, source.clone()),
            );
            let reply =
                hostile.trickle_next_request_without_finishing(Duration::ZERO, |request_id| {
                    // Force available items to span multiple frames.
                    let message_cap = item_bytes.map_or(MAX_PROTOCOL_MESSAGE_LEN, |bytes| {
                        RESPONSE_CHUNK_HEADER_BYTES + bytes.div_ceil(2)
                    });
                    let frames = LegacyResponseCodec::encode_response(
                        request_id,
                        expected.clone(),
                        u32::try_from(MAX_PROTOCOL_MESSAGE_LEN).unwrap(),
                        u32::try_from(message_cap).unwrap(),
                    )
                    .unwrap();
                    if item_bytes.is_some() {
                        assert!(frames.len() > 1);
                    }
                    frames
                });
            let (result, sent) = futures::join!(download, reply);
            sent?;
            let mut actual = result.expect("a complete singleton must not wait for FIN")?;
            // This regression compares inventory, independently of attribution.
            match &mut actual {
                Response::Blocks(items) => {
                    for item in items {
                        if let InventoryResponse::Available((_, source)) = item {
                            *source = None;
                        }
                    }
                }
                Response::Transactions(items) => {
                    for item in items {
                        if let InventoryResponse::Available((_, source)) = item {
                            *source = None;
                        }
                    }
                }
                _ => panic!("inventory requests return inventory"),
            }
            assert_eq!(actual, expected);
            wait_registered_count(&node, 1).await?;
        }
        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    /// Returning before FIN must preserve both requested-inventory binding and
    /// the decoder's rejection of bytes trailing within an item.
    #[tokio::test]
    async fn singleton_inventory_rejects_invalid_items_without_fin() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(7));
        let block_response = Response::Blocks(vec![InventoryResponse::Available((
            block.clone().into(),
            None,
        ))]);
        let tx_response = Response::Transactions(vec![InventoryResponse::Available((
            transaction.clone(),
            None,
        ))]);
        let cases = [
            (
                Request::BlocksByHash(IndexSet::from([block_hash(99)])),
                block_response.clone(),
                false,
            ),
            (
                Request::TransactionsById(HashSet::from([witnessed_tx_id(99)])),
                tx_response.clone(),
                false,
            ),
            (
                Request::BlocksByHash(IndexSet::from([block_hash(99)])),
                Response::Blocks(vec![InventoryResponse::Missing(block_hash(98))]),
                false,
            ),
            (
                Request::TransactionsById(HashSet::from([witnessed_tx_id(99)])),
                Response::Transactions(vec![InventoryResponse::Missing(witnessed_tx_id(98))]),
                false,
            ),
            (
                Request::BlocksByHash(IndexSet::from([block.hash()])),
                block_response,
                true,
            ),
            (
                Request::TransactionsById(HashSet::from([transaction.id()])),
                tx_response,
                true,
            ),
        ];
        for (request, response, padded) in cases {
            let node = ZakuraTestNode::builder(302).spawn().await?;
            let mut hostile = HostilePeer::connect_native(&node, 303).await?;
            wait_registered_count(&node, 1).await?;
            let adapter = LegacyRequestAdapter::new(node.supervisor());
            let download = timeout(
                Duration::from_secs(3),
                adapter.request_from_source(request, Some(PeerSource::Zakura(hostile.id()?))),
            );
            let reply =
                hostile.trickle_next_request_without_finishing(Duration::ZERO, |request_id| {
                    let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN).unwrap();
                    let mut frames =
                        LegacyResponseCodec::encode_response(request_id, response, cap, cap)
                            .unwrap();
                    if padded {
                        frames.last_mut().unwrap().payload.push(0);
                    }
                    frames
                });
            let (result, sent) = futures::join!(download, reply);
            sent?;
            let error = result
                .expect("invalid inventory must be rejected before FIN")
                .expect_err("invalid inventory cannot complete successfully");
            let expected = if padded {
                "trailing bytes"
            } else {
                "unrequested"
            };
            assert!(
                error.to_string().contains(expected),
                "unexpected error: {error}"
            );
            wait_registered_count(&node, 0).await?;
            hostile.shutdown().await;
            node.shutdown().await;
        }
        Ok(())
    }

    /// Multi-item inventory still uses FIN to delimit the complete response.
    #[tokio::test]
    async fn multi_item_inventory_still_waits_for_fin() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(304).spawn().await?;
        let mut hostile = HostilePeer::connect_native(&node, 305).await?;
        wait_registered_count(&node, 1).await?;
        let transactions = [
            UnminedTx::from(empty_v5_transaction(1)),
            UnminedTx::from(empty_v5_transaction(2)),
        ];
        let adapter =
            LegacyRequestAdapter::new_with_timeout(node.supervisor(), Duration::from_millis(200));
        let download = adapter.request_from_source(
            Request::TransactionsById(transactions.iter().map(UnminedTx::id).collect()),
            Some(PeerSource::Zakura(hostile.id()?)),
        );
        let reply = hostile.trickle_next_request_without_finishing(Duration::ZERO, |request_id| {
            let response = Response::Transactions(
                transactions
                    .into_iter()
                    .map(|tx| InventoryResponse::Available((tx, None)))
                    .collect(),
            );
            let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN).unwrap();
            LegacyResponseCodec::encode_response(request_id, response, cap, cap).unwrap()
        });
        let (result, sent) = futures::join!(download, reply);
        sent?;
        let error = result.expect_err("multi-item responses still require FIN");
        assert!(
            error.to_string().contains("timed out"),
            "unexpected error: {error}"
        );
        wait_registered_count(&node, 1).await?;
        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    /// Sends the first `chunks` chunk frames of a transaction `gap` apart in
    /// answer to a request for it, never finishing the response, and returns
    /// how long the request took to fail.
    async fn partial_transaction_response_duration(
        seed: u64,
        chunks: usize,
        gap: Duration,
    ) -> Result<Duration, BoxError> {
        let node = ZakuraTestNode::builder(seed).spawn().await?;
        let mut hostile = HostilePeer::connect_native(&node, seed + 1).await?;
        wait_registered_count(&node, 1).await?;
        let transaction = UnminedTx::from(empty_v5_transaction(7));
        let txid = transaction.id();
        let hostile_id = hostile.id()?;

        let adapter = LegacyRequestAdapter::new(node.supervisor());
        let started = Instant::now();
        let request = async {
            let result = adapter
                .request_from_source(
                    Request::TransactionsById(HashSet::from([txid])),
                    Some(PeerSource::Zakura(hostile_id)),
                )
                .await;
            (result, started.elapsed())
        };
        let trickle = hostile.trickle_next_request_without_finishing(gap, |request_id| {
            // Tiny chunks, so the transaction spans more frames than are sent.
            let frames = LegacyResponseCodec::encode_response(
                request_id,
                Response::Transactions(vec![InventoryResponse::Available((transaction, None))]),
                u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)
                    .expect("the protocol message limit fits in u32"),
                u32::try_from(RESPONSE_CHUNK_HEADER_BYTES + 2)
                    .expect("a small chunk size fits in u32"),
            )
            .expect("a small transaction encodes");
            assert!(frames.len() > chunks, "the response stays unfinished");
            frames.into_iter().take(chunks).collect()
        });
        let (request, trickle) = futures::join!(request, trickle);
        trickle?;
        let (result, elapsed) = request;
        let error = result.expect_err("an unfinished response cannot succeed");
        assert!(
            error.to_string().contains("timed out"),
            "unexpected error: {error}"
        );

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(elapsed)
    }

    /// A transaction source that sends one frame and withholds the rest, or
    /// keeps trickling frames, is cut off at the attempt timeout, which covers
    /// the whole exchange and not just its first frame.
    #[tokio::test]
    async fn partial_transaction_responses_are_cut_off() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let (withheld, trickled) = futures::join!(
            partial_transaction_response_duration(100, 1, Duration::ZERO),
            partial_transaction_response_duration(102, 6, Duration::from_secs(1)),
        );
        for elapsed in [withheld?, trickled?] {
            assert!(
                elapsed >= LEGACY_TRANSACTION_ATTEMPT_TIMEOUT
                    && elapsed < LEGACY_TRANSACTION_ATTEMPT_TIMEOUT + Duration::from_secs(3),
                "a partial response held the request for {elapsed:?}"
            );
        }
        Ok(())
    }

    /// An empty discovery answer is normal at the tip, so it keeps a single
    /// fallback, while a block request that finds nothing tries three peers.
    #[tokio::test]
    async fn empty_discovery_answers_keep_one_fallback() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut responders = Vec::new();
        for seed in [80, 81, 82] {
            let calls = calls.clone();
            responders.push(
                ZakuraTestNode::builder(seed)
                    .service_from_supervisor(move |supervisor| {
                        Arc::new(LegacyGossipSink::spawn(
                            CountingNilResponder { calls },
                            supervisor,
                        ))
                    })
                    .spawn()
                    .await?,
            );
        }
        let requester = ZakuraTestNode::builder(83)
            .max_connections_per_ip(8)
            .spawn()
            .await?;
        for responder in &responders {
            requester
                .connect_native(responder, TEST_NET_TIMEOUT)
                .await?;
        }
        wait_registered_count(&requester, 3).await?;
        let adapter = LegacyRequestAdapter::new(requester.supervisor());

        let response = adapter
            .request_from_source(
                Request::FindBlocks {
                    known_blocks: vec![block_hash(1)],
                    stop: None,
                },
                None,
            )
            .await?;
        assert!(all_inventory_missing(&response), "got {response:?}");
        assert_eq!(calls.swap(0, Ordering::SeqCst), LEGACY_REQUEST_ATTEMPTS);

        assert!(adapter
            .request_from_source(Request::BlocksByHash(IndexSet::from([block_hash(2)])), None)
            .await
            .is_err());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            LEGACY_INVENTORY_REQUEST_ATTEMPTS
        );

        for responder in responders {
            responder.shutdown().await;
        }
        requester.shutdown().await;
        Ok(())
    }

    /// When the advertising peer is not ready and an unrelated peer is the only
    /// candidate, a missing answer is not retried against that unrelated peer.
    #[tokio::test]
    async fn source_missing_retries_skip_an_unrelated_sole_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let txid = UnminedTx::from(empty_v5_transaction(4)).id();
        let (unrelated, mut unrelated_rx) = recording_inventory_node(78, None).await?;
        let requester = ZakuraTestNode::builder(79).spawn().await?;
        requester
            .connect_native(&unrelated, TEST_NET_TIMEOUT)
            .await?;
        wait_registered_count(&requester, 1).await?;
        let absent_source = ZakuraPeerId::new(vec![0xab; 32])?;

        let mut adapter = LegacyRequestAdapter::new(requester.supervisor());
        let response = adapter
            .ready()
            .await?
            .call(Request::TransactionsByIdFrom {
                ids: HashSet::from([txid]),
                source: PeerSource::Zakura(absent_source),
            })
            .await?;
        assert!(all_inventory_missing(&response), "got {response:?}");

        match recv_request(&mut unrelated_rx).await? {
            Request::TransactionsById(ids) => assert_eq!(ids, HashSet::from([txid])),
            request => panic!("unexpected request: {request:?}"),
        }
        assert!(
            unrelated_rx.try_recv().is_err(),
            "the unrelated peer must not receive source-missing retries"
        );

        unrelated.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn first_seen_gossip_forwards_across_line_and_drops_duplicates() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let (node_a, mut rx_a) = legacy_node(21).await?;
        let (node_b, mut rx_b) = legacy_node(22).await?;
        let (node_c, mut rx_c) = legacy_node(23).await?;

        node_a.connect_native(&node_b, TEST_NET_TIMEOUT).await?;
        node_b.connect_native(&node_c, TEST_NET_TIMEOUT).await?;

        wait_registered_count(&node_b, 2).await?;

        let a_peer_id = node_peer_id(&node_a).await?;
        let b_peer_id = node_peer_id(&node_b).await?;
        let block_hash = block_hash(42);
        let mut adapter = LegacyGossipAdapter::new(node_a.supervisor());
        adapter
            .ready()
            .await?
            .call(Request::AdvertiseBlockToAll(block_hash.into()))
            .await?;

        match recv_request(&mut rx_b).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(peer_id)),
            ) => {
                assert_eq!(hash, block_hash);
                assert_eq!(peer_id, a_peer_id);
            }
            request => panic!("unexpected B request: {request:?}"),
        }
        match recv_request(&mut rx_c).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(peer_id)),
            ) => {
                assert_eq!(hash, block_hash);
                assert_eq!(peer_id, b_peer_id);
            }
            request => panic!("unexpected C request: {request:?}"),
        }
        assert!(rx_a.try_recv().is_err());

        adapter
            .ready()
            .await?
            .call(Request::AdvertiseBlockToAll(block_hash.into()))
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rx_c.try_recv().is_err());

        node_a.shutdown().await;
        node_b.shutdown().await;
        node_c.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn local_origin_echo_is_dropped_by_shared_first_seen_cache() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let (node_a, mut rx_a) = legacy_node(51).await?;
        let (node_b, mut rx_b) = legacy_node(52).await?;
        node_a.connect_native(&node_b, TEST_NET_TIMEOUT).await?;
        let hostile = HostilePeer::connect_native(&node_a, 53).await?;
        wait_registered_count(&node_a, 2).await?;

        let block_hash = block_hash(88);
        let mut adapter = LegacyGossipAdapter::new(node_a.supervisor());
        adapter
            .ready()
            .await?
            .call(Request::AdvertiseBlockToAll(block_hash.into()))
            .await?;
        let _ = recv_request(&mut rx_b).await?;

        let echo_payload = LegacyGossipFrame::AdvertiseBlock(block_hash)
            .encode_frame()?
            .payload;
        hostile
            .send_frame(ZAKURA_STREAM_GOSSIP, echo_payload)
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            rx_a.try_recv().is_err(),
            "origin must not accept its own echo"
        );
        assert!(
            rx_b.try_recv().is_err(),
            "origin must not re-forward its own echo"
        );

        hostile.shutdown().await;
        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn saturated_peer_does_not_block_honest_fanout() -> Result<(), BoxError> {
        let saturated_peer = ZakuraPeerId::new(vec![1; 32]).expect("test peer id is within bounds");
        let honest_peer = ZakuraPeerId::new(vec![2; 32]).expect("test peer id is within bounds");
        let (saturated, _saturated_rx) = framed_channel(1);
        saturated.try_send(Frame {
            message_type: MSG_ADVERTISE_BLOCK,
            flags: 0,
            payload: vec![1],
        })?;

        let (honest, mut honest_rx) = framed_channel(1);
        let block_hash = block_hash(7);

        let result = send_to_sessions(
            vec![
                LegacyGossipPeerSession::new(saturated_peer, 0, 0, saturated),
                LegacyGossipPeerSession::new(honest_peer, 0, 0, honest),
            ],
            LegacyGossipFrame::AdvertiseBlock(block_hash),
        );
        let outbound = tokio::time::timeout(Duration::from_secs(1), honest_rx.recv())
            .await?
            .expect("honest peer receives fanout");
        assert_eq!(
            LegacyGossipFrame::decode_frame(outbound)?,
            LegacyGossipFrame::AdvertiseBlock(block_hash)
        );

        assert!(
            result.is_err(),
            "saturated peer failure is reported after honest peer is attempted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn new_peer_receives_latest_block_advertised_before_gossip_stream_ready(
    ) -> Result<(), BoxError> {
        let supervisor = ZakuraSupervisorHandle::new(991);
        let broadcast = ZakuraGossipBroadcast::new(supervisor);
        let block_hash = block_hash(91);

        broadcast
            .broadcast(LegacyGossipFrame::AdvertiseBlock(block_hash), None)
            .await?;

        let peer_id = ZakuraPeerId::new(vec![91; 32]).expect("test peer id is within bounds");
        let (sender, mut receiver) = framed_channel(1);
        let session = LegacyGossipPeerSession::new(peer_id, 0, 0, sender);
        broadcast.outbound.insert(session.clone());
        broadcast
            .outbound
            .replay_latest_block_to_peer(session)
            .await?;

        let replayed = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
            .await?
            .expect("new peer receives latest block replay");
        assert_eq!(
            LegacyGossipFrame::decode_frame(replayed)?,
            LegacyGossipFrame::AdvertiseBlock(block_hash)
        );
        Ok(())
    }

    #[tokio::test]
    async fn legacy_gossip_replay_panic_cancels_peer_and_removes_outbound_session(
    ) -> Result<(), BoxError> {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![92; 32]).expect("test peer id is within bounds");
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let (peer, _peer_send) = legacy_gossip_peer(peer_id.clone(), cancel_token.clone());

        let poisoned_latest_block = outbound.latest_block.clone();
        let _ = std::panic::catch_unwind(move || {
            let _guard = poisoned_latest_block
                .lock()
                .expect("latest-block mutex starts unpoisoned");
            panic!("poison latest-block mutex before replay");
        });

        sink.add_peer(peer);
        wait_for_legacy_gossip_panic_cleanup(&outbound, &peer_id, &cancel_token).await
    }

    #[tokio::test]
    async fn legacy_gossip_recv_loop_panic_cancels_peer_and_removes_outbound_session(
    ) -> Result<(), BoxError> {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![93; 32]).expect("test peer id is within bounds");
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let (peer, peer_send) = legacy_gossip_peer(peer_id.clone(), cancel_token.clone());

        arm_legacy_gossip_recv_loop_panic(peer_id.clone());
        sink.add_peer(peer);
        peer_send
            .send(LegacyGossipFrame::AdvertiseBlock(block_hash(93)).encode_frame()?)
            .await
            .map_err(|_| -> BoxError { "failed to send test gossip frame".into() })?;

        wait_for_legacy_gossip_panic_cleanup(&outbound, &peer_id, &cancel_token).await
    }

    #[tokio::test]
    async fn stale_legacy_gossip_teardown_keeps_replacement_session() {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![94; 32]).expect("test peer id is within bounds");
        let old_conn_id = 1;
        let new_conn_id = 2;
        let old_cancel = tokio_util::sync::CancellationToken::new();
        let new_cancel = tokio_util::sync::CancellationToken::new();
        let (old_peer, _old_peer_send) =
            legacy_gossip_peer_with_conn(peer_id.clone(), old_conn_id, old_cancel);
        let (new_peer, _new_peer_send) =
            legacy_gossip_peer_with_conn(peer_id.clone(), new_conn_id, new_cancel);

        sink.add_peer(old_peer);
        assert!(
            outbound.contains(&peer_id),
            "old legacy gossip session is registered",
        );
        sink.add_peer(new_peer);
        assert!(
            outbound.contains(&peer_id),
            "replacement legacy gossip session is registered",
        );
        assert!(!sink.owns_connection_for_peer(&peer_id, old_conn_id));
        assert!(sink.owns_connection_for_peer(&peer_id, new_conn_id));

        let (stale_peer, _stale_peer_send) = legacy_gossip_peer_with_conn(
            peer_id.clone(),
            old_conn_id,
            tokio_util::sync::CancellationToken::new(),
        );
        sink.add_peer(stale_peer);

        sink.remove_peer(&peer_id, old_conn_id);
        assert!(
            outbound.contains(&peer_id),
            "stale cleanup must not remove the replacement legacy gossip session",
        );

        sink.remove_peer(&peer_id, new_conn_id);
        assert!(
            !outbound.contains(&peer_id),
            "live cleanup removes the replacement legacy gossip session",
        );
    }

    #[tokio::test]
    async fn stale_gossip_teardown_cannot_retire_a_reopened_session() {
        let outbound = LegacyGossipOutbound::default();
        let peer_id = ZakuraPeerId::new(vec![96; 32]).expect("test peer id is within bounds");
        let conn_id = 7;
        let (first_send, _first_rx) = framed_channel(1);
        let (second_send, _second_rx) = framed_channel(1);

        assert!(outbound.insert(LegacyGossipPeerSession::new(
            peer_id.clone(),
            conn_id,
            1,
            first_send
        )));
        // The transport reopened the gossip stream on the same connection.
        assert!(outbound.insert(LegacyGossipPeerSession::new(
            peer_id.clone(),
            conn_id,
            2,
            second_send
        )));

        // A delayed teardown from the first stream session must not retire the
        // reopened session.
        outbound.finish_session(&peer_id, conn_id, 1, false);
        assert!(
            outbound.contains(&peer_id),
            "stale teardown must not retire the reopened gossip session",
        );
        assert!(outbound.owns_connection(&peer_id, conn_id));

        // A replayed older stream session must not replace the live one.
        let (stale_send, _stale_rx) = framed_channel(1);
        assert!(!outbound.insert(LegacyGossipPeerSession::new(
            peer_id.clone(),
            conn_id,
            2,
            stale_send
        )));

        // The owning session's teardown retires it and claims the reopen gap.
        outbound.finish_session(&peer_id, conn_id, 2, false);
        assert!(!outbound.contains(&peer_id));
        assert!(
            outbound.owns_connection(&peer_id, conn_id),
            "reopen gap keeps the connection owned",
        );
    }

    #[tokio::test]
    async fn repeated_no_frame_gossip_sessions_retire_the_service() {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![98; 32]).expect("test peer id is within bounds");
        let conn_id = 7;

        for session_id in 1..=u64::from(MAX_GOSSIP_NO_FRAME_SESSIONS) {
            let (send, _rx) = framed_channel(1);
            assert!(
                outbound.insert(LegacyGossipPeerSession::new(
                    peer_id.clone(),
                    conn_id,
                    session_id,
                    send
                )),
                "session {session_id} is admitted before the churn bound"
            );
            outbound.finish_session(&peer_id, conn_id, session_id, true);
        }

        assert!(
            !outbound.owns_connection(&peer_id, conn_id),
            "a retired gossip stream must not hold a reopen-gap claim"
        );
        assert!(matches!(
            sink.session_demand(conn_id, &peer_id, 0, ServicePeerDirection::Outbound),
            SessionDemand::Retire,
        ));
        let (send, _rx) = framed_channel(1);
        assert!(
            !outbound.insert(LegacyGossipPeerSession::new(
                peer_id.clone(),
                conn_id,
                u64::from(MAX_GOSSIP_NO_FRAME_SESSIONS) + 1,
                send
            )),
            "a retired connection must refuse new gossip sessions"
        );

        // A fresh connection starts a fresh churn record.
        let new_conn_id = conn_id + 1;
        let (send, _rx) = framed_channel(1);
        assert!(outbound.insert(LegacyGossipPeerSession::new(
            peer_id.clone(),
            new_conn_id,
            1,
            send
        )));
    }

    #[tokio::test]
    async fn a_received_frame_resets_gossip_churn() {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let sink = test_sink(inbound_tx, LegacyGossipOutbound::default());
        let outbound = sink.outbound.clone();
        let peer_id = ZakuraPeerId::new(vec![99; 32]).expect("test peer id is within bounds");
        let conn_id = 7;
        let mut session_id = 0;
        let mut run_session = |no_frame_exit: bool| {
            session_id += 1;
            let (send, _rx) = framed_channel(1);
            assert!(outbound.insert(LegacyGossipPeerSession::new(
                peer_id.clone(),
                conn_id,
                session_id,
                send
            )));
            outbound.finish_session(&peer_id, conn_id, session_id, no_frame_exit);
        };

        for _ in 1..MAX_GOSSIP_NO_FRAME_SESSIONS {
            run_session(true);
        }
        // A session that delivered a frame resets the churn counter.
        run_session(false);
        for _ in 1..MAX_GOSSIP_NO_FRAME_SESSIONS {
            run_session(true);
        }

        assert!(
            outbound.owns_connection(&peer_id, conn_id),
            "a reset churn counter must keep the reopen-gap claim"
        );
        assert!(matches!(
            sink.session_demand(conn_id, &peer_id, 0, ServicePeerDirection::Outbound),
            SessionDemand::OpenNow,
        ));
    }

    #[tokio::test]
    async fn gossip_session_exit_keeps_connection_owned_across_reopen_gap() -> Result<(), BoxError>
    {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![97; 32]).expect("test peer id is within bounds");
        let conn_id = 5;
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let (peer, peer_send) = legacy_gossip_peer_with_conn_and_session(
            peer_id.clone(),
            conn_id,
            1,
            cancel_token.clone(),
        );
        sink.add_peer(peer);
        assert!(sink.owns_connection_for_peer(&peer_id, conn_id));

        // The remote closes only the gossip stream: the recv loop exits while
        // the connection stays up, and the transport backs off before reopening.
        drop(peer_send);
        tokio::time::timeout(Duration::from_secs(1), async {
            while outbound.contains(&peer_id) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| -> BoxError { "gossip session exit did not retire the session".into() })?;
        assert!(
            sink.owns_connection_for_peer(&peer_id, conn_id),
            "connection must stay owned across the stream-reopen gap",
        );

        // The transport reopens the stream: re-admission replaces the claim.
        let (reopened, _reopened_send) = legacy_gossip_peer_with_conn_and_session(
            peer_id.clone(),
            conn_id,
            2,
            cancel_token.clone(),
        );
        sink.add_peer(reopened);
        assert!(outbound.contains(&peer_id));
        assert!(sink.owns_connection_for_peer(&peer_id, conn_id));

        // Connection close releases the session and any claim for good.
        sink.remove_peer(&peer_id, conn_id);
        assert!(!sink.owns_connection_for_peer(&peer_id, conn_id));
        Ok(())
    }

    #[tokio::test]
    async fn local_legacy_gossip_exit_releases_connection_ownership() -> Result<(), BoxError> {
        let (inbound_tx, inbound_rx) = mpsc::channel(1);
        drop(inbound_rx);
        let outbound = LegacyGossipOutbound::default();
        let sink = test_sink(inbound_tx, outbound.clone());
        let peer_id = ZakuraPeerId::new(vec![95; 32]).expect("test peer id is within bounds");
        let cancel_token = tokio_util::sync::CancellationToken::new();
        let (peer, peer_send) = legacy_gossip_peer(peer_id.clone(), cancel_token);
        sink.add_peer(peer);
        peer_send
            .send(LegacyGossipFrame::AdvertiseBlock(block_hash(95)).encode_frame()?)
            .await
            .map_err(|_| -> BoxError { "failed to send test gossip frame".into() })?;

        tokio::time::timeout(Duration::from_secs(1), async {
            while outbound.contains(&peer_id) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| -> BoxError { "local gossip exit kept stale ownership".into() })?;
        Ok(())
    }

    #[tokio::test]
    async fn disconnected_peer_send_returns_error() -> Result<(), BoxError> {
        let peer_id = ZakuraPeerId::new(vec![9; 32]).expect("test peer id is within bounds");
        let (disconnected, rx) = framed_channel(1);
        drop(rx);

        let error = send_to_sessions(
            vec![LegacyGossipPeerSession::new(peer_id, 0, 0, disconnected)],
            LegacyGossipFrame::AdvertiseBlock(block_hash(8)),
        )
        .expect_err("closed outbound queue reports an adapter error");
        assert!(
            error
                .to_string()
                .contains("ordered stream send queue is closed"),
            "unexpected error: {error}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn transient_inbound_failure_does_not_poison_first_seen_cache() -> Result<(), BoxError> {
        let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
        let attempts = Arc::new(AtomicUsize::new(0));
        let (inbound_tx, inbound_rx) = mpsc::channel(4);
        let supervisor = ZakuraSupervisorHandle::new(1);
        let peer_id = ZakuraPeerId::new(vec![3; 32]).expect("test peer id is within bounds");
        let frame = LegacyGossipFrame::AdvertiseBlock(block_hash(5));

        let worker = tokio::spawn(legacy_gossip_worker(
            FailsOnceRecorder {
                attempts: attempts.clone(),
                tx: request_tx,
            },
            inbound_rx,
            LegacyGossipForwarder::new(supervisor),
            ZakuraTrace::noop(),
        ));

        inbound_tx
            .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                _admission: (free_slot(), free_slot()),
                peer_id: peer_id.clone(),
                frame: frame.clone(),
                _charge: free_charge(),
            }))
            .await?;
        inbound_tx
            .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                _admission: (free_slot(), free_slot()),
                peer_id: peer_id.clone(),
                frame: frame.clone(),
                _charge: free_charge(),
            }))
            .await?;

        match recv_request(&mut request_rx).await? {
            Request::AdvertiseBlock(
                crate::AdvertisedBlock { hash, .. },
                Some(PeerSource::Zakura(source)),
            ) => {
                assert_eq!(hash, block_hash(5));
                assert_eq!(source, peer_id);
            }
            request => panic!("unexpected request: {request:?}"),
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 2);

        inbound_tx
            .send(LegacyInboundWork::Gossip(LegacyGossipInbound {
                _admission: (free_slot(), free_slot()),
                peer_id,
                frame,
                _charge: free_charge(),
            }))
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "successful delivery marks the inventory seen"
        );

        drop(inbound_tx);
        worker.await?;
        Ok(())
    }

    #[test]
    fn inbound_queue_full_drops_without_rejecting_peer_but_malformed_rejects() {
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let sink = test_sink(inbound_tx, LegacyGossipOutbound::default());
        let peer_id = ZakuraPeerId::new(vec![4; 32]).expect("test peer id is within bounds");
        let frame = LegacyGossipFrame::AdvertiseBlock(block_hash(6))
            .encode_frame()
            .expect("frame encodes");

        assert!(sink
            .deliver(peer_id.clone(), ZAKURA_STREAM_GOSSIP, frame.clone())
            .is_ok());
        assert!(
            sink.deliver(peer_id.clone(), ZAKURA_STREAM_GOSSIP, frame)
                .is_ok(),
            "queue-full overload is shed without disconnecting the peer"
        );
        assert!(sink
            .deliver(
                peer_id,
                ZAKURA_STREAM_GOSSIP,
                Frame {
                    message_type: MSG_ADVERTISE_BLOCK,
                    flags: 1,
                    payload: Vec::new(),
                },
            )
            .is_err());
    }

    #[test]
    fn tx_gossip_round_trips_legacy_and_witnessed_ids() {
        let frame =
            LegacyGossipFrame::AdvertiseTransactionIds(vec![legacy_tx_id(2), witnessed_tx_id(3)]);

        assert_eq!(
            LegacyGossipFrame::decode_frame(frame.encode_frame().expect("frame encodes"))
                .expect("frame decodes"),
            frame
        );
    }

    #[test]
    fn inventory_request_frames_round_trip_and_enforce_bounds() {
        let block_request = LegacyRequestFrame::BlocksByHash(vec![block_hash(1), block_hash(2)]);
        assert_eq!(
            LegacyRequestFrame::decode_frame(block_request.encode_frame().expect("frame encodes"))
                .expect("frame decodes"),
            block_request
        );

        let requested_hashes = vec![block_hash(2), block_hash(1), block_hash(2)];
        let peer_id = ZakuraPeerId::new(vec![1; 32]).expect("test peer id is within bounds");
        let Request::BlocksByHash(hashes) = LegacyRequestFrame::BlocksByHash(requested_hashes)
            .into_service_request(peer_id)
            .expect("block request has a service request")
        else {
            panic!("block request must produce BlocksByHash");
        };
        assert_eq!(
            hashes.into_iter().collect::<Vec<_>>(),
            vec![block_hash(2), block_hash(1)],
            "block request conversion must preserve first-seen hash order",
        );

        let tx_request =
            LegacyRequestFrame::TransactionsById(vec![legacy_tx_id(3), witnessed_tx_id(4)]);
        assert_eq!(
            LegacyRequestFrame::decode_frame(tx_request.encode_frame().expect("frame encodes"))
                .expect("frame decodes"),
            tx_request
        );

        let find_blocks = LegacyRequestFrame::FindBlocks {
            known_blocks: vec![block_hash(5)],
            stop: Some(block_hash(6)),
        };
        assert_eq!(
            LegacyRequestFrame::decode_frame(find_blocks.encode_frame().expect("frame encodes"))
                .expect("frame decodes"),
            find_blocks
        );

        let find_headers = LegacyRequestFrame::FindHeaders {
            known_blocks: vec![block_hash(7)],
            stop: None,
        };
        assert_eq!(
            LegacyRequestFrame::decode_frame(find_headers.encode_frame().expect("frame encodes"))
                .expect("frame decodes"),
            find_headers
        );

        for request in [
            LegacyRequestFrame::MempoolTransactionIds,
            LegacyRequestFrame::Ping,
            LegacyRequestFrame::PushTransaction(UnminedTx::from(empty_v5_transaction(8))),
        ] {
            assert_eq!(
                LegacyRequestFrame::decode_frame(request.encode_frame().expect("frame encodes"))
                    .expect("frame decodes"),
                request
            );
        }

        let max = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE).expect("test cap fits usize");
        let oversized = Frame {
            message_type: MSG_REQUEST_BLOCKS_BY_HASH,
            flags: 0,
            payload: encoded_count(max + 1),
        };
        assert!(matches!(
            LegacyRequestFrame::decode_frame(oversized),
            Err(LegacyGossipError::TooManyInventoryItems(count)) if count == max + 1
        ));

        let max_locator =
            usize::try_from(MAX_BLOCK_LOCATOR_LENGTH).expect("test locator cap fits usize");
        let oversized_locator = Frame {
            message_type: MSG_REQUEST_FIND_HEADERS,
            flags: 0,
            payload: encoded_count(max_locator + 1),
        };
        assert!(matches!(
            LegacyRequestFrame::decode_frame(oversized_locator),
            Err(LegacyGossipError::TooManyBlockLocatorHashes(count)) if count == max_locator + 1
        ));
    }

    #[test]
    fn response_codec_rejects_wrong_request_id_and_oversized_chunks() {
        let mut wrong_id_payload = Vec::new();
        wrong_id_payload.extend_from_slice(&2_u64.to_le_bytes());
        wrong_id_payload.push(1);
        let wrong_id = Frame {
            message_type: MSG_RESPONSE_BLOCK,
            flags: 0,
            payload: wrong_id_payload,
        };
        assert!(matches!(
            LegacyResponseCodec::decode_response(
                1,
                LegacyRequestKind::Blocks,
                vec![wrong_id],
                None
            ),
            Err(LegacyGossipError::WrongRequestId {
                expected: 1,
                actual: 2
            })
        ));

        let mut oversized_payload = Vec::new();
        oversized_payload.extend_from_slice(&1_u64.to_le_bytes());
        oversized_payload.push(0);
        oversized_payload.resize(
            MAX_PROTOCOL_MESSAGE_LEN + RESPONSE_CHUNK_HEADER_BYTES + 1,
            0,
        );
        let oversized = Frame {
            message_type: MSG_RESPONSE_BLOCK,
            flags: 0,
            payload: oversized_payload,
        };
        assert!(matches!(
            LegacyResponseCodec::decode_response(
                1,
                LegacyRequestKind::Blocks,
                vec![oversized],
                None
            ),
            Err(LegacyGossipError::OversizedResponse(_))
        ));
    }

    #[test]
    fn response_codec_rejects_empty_inventory_frame_sets() {
        for kind in [LegacyRequestKind::Blocks, LegacyRequestKind::Transactions] {
            assert!(matches!(
                LegacyResponseCodec::decode_response(1, kind, Vec::<Frame>::new(), None),
                Err(LegacyGossipError::MissingResponse(_))
            ));
        }
    }

    /// A silent transaction attempt ends at the attempt timeout, while block,
    /// discovery and mempool-listing attempts keep the full request timeout.
    #[tokio::test(start_paused = true)]
    async fn attempt_timeout_depends_on_the_request_kind() -> Result<(), BoxError> {
        for (request, expected) in [
            (
                Request::TransactionsById(HashSet::from([legacy_tx_id(1)])),
                LEGACY_TRANSACTION_ATTEMPT_TIMEOUT,
            ),
            (
                Request::BlocksByHash(IndexSet::from([block_hash(2)])),
                LEGACY_REQUEST_TIMEOUT,
            ),
            (
                Request::FindBlocks {
                    known_blocks: vec![block_hash(3)],
                    stop: None,
                },
                LEGACY_REQUEST_TIMEOUT,
            ),
            (Request::MempoolTransactionIds, LEGACY_REQUEST_TIMEOUT),
        ] {
            let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
            let frame = LegacyRequestFrame::from_request(request)?;
            let kind = frame.kind();
            let started = Instant::now();
            let result = client
                .request_one(scripted_peer_handle(Duration::ZERO, None), frame, kind)
                .await;
            assert!(
                result.is_err_and(|error| error.to_string().contains("timed out")),
                "a silent {kind:?} attempt times out"
            );
            assert_eq!(started.elapsed(), expected, "{kind:?} attempt timeout");
        }
        Ok(())
    }

    /// Requests queued on one connection each get the full attempt timeout
    /// from when their exchange starts, so three 4 s answers, inside a Zakura
    /// server's 5 s inbound limit, all arrive at 4, 8 and 12 s.
    #[tokio::test(start_paused = true)]
    async fn queued_transaction_attempts_time_from_their_own_start() -> Result<(), BoxError> {
        let delay = Duration::from_secs(4);
        let transaction = UnminedTx::from(empty_v5_transaction(5));
        let txid = transaction.id();
        let handle = scripted_peer_handle(
            delay,
            Some(Response::Transactions(vec![InventoryResponse::Available(
                (transaction, None),
            )])),
        );
        let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
        let started = Instant::now();
        let request = || async {
            client
                .request_one(
                    handle.clone(),
                    transaction_request(txid),
                    LegacyRequestKind::Transactions,
                )
                .await?;
            Ok::<_, BoxError>(started.elapsed())
        };

        let (first, second, third) = futures::join!(request(), request(), request());
        let mut elapsed = vec![first?, second?, third?];
        elapsed.sort();
        assert_eq!(elapsed, vec![delay, delay * 2, delay * 3]);
        Ok(())
    }

    /// A transaction request that never starts fails at once if its
    /// connection closes, and gives up at the total attempt timeout while
    /// queued behind a stalled block exchange.
    #[tokio::test(start_paused = true)]
    async fn transaction_request_that_never_starts_gives_up_in_time() -> Result<(), BoxError> {
        let peer = ZakuraPeerId::new(vec![1; 32]).expect("32-byte node id is valid");
        let (sender, mut receiver) = mpsc::channel(1);
        tokio::spawn(async move { drop(receiver.recv().await) });
        let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
        let started = Instant::now();
        let result = client
            .request_one(
                ZakuraPeerHandle::new_for_tests(peer, sender),
                transaction_request(legacy_tx_id(1)),
                LegacyRequestKind::Transactions,
            )
            .await;
        assert!(
            result.is_err_and(|error| !error.to_string().contains("timed out")),
            "a closed connection fails the request"
        );
        assert_eq!(started.elapsed(), Duration::ZERO);

        let handle = scripted_peer_handle(Duration::ZERO, None);
        let stalled = tokio::spawn({
            let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
            let handle = handle.clone();
            let frame = LegacyRequestFrame::from_request(Request::BlocksByHash(IndexSet::from([
                block_hash(1),
            ])))?;
            async move {
                client
                    .request_one(handle, frame, LegacyRequestKind::Blocks)
                    .await
            }
        });
        tokio::task::yield_now().await;
        let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
        let started = Instant::now();
        let result = client
            .request_one(
                handle,
                transaction_request(legacy_tx_id(2)),
                LegacyRequestKind::Transactions,
            )
            .await;
        assert!(result.is_err_and(|error| error.to_string().contains("timed out")));
        assert_eq!(started.elapsed(), LEGACY_TRANSACTION_ATTEMPT_TOTAL_TIMEOUT);
        assert!(
            !stalled.is_finished(),
            "the block exchange is still stalled"
        );
        stalled.abort();
        Ok(())
    }

    /// The transaction attempt timeout starts once the attempt has passed the
    /// client's pacing wait, so a pacing backlog does not use it up.
    #[tokio::test(start_paused = true)]
    async fn transaction_attempt_timeout_starts_after_the_pacing_wait() -> Result<(), BoxError> {
        let client = ZakuraRequestClient::new(ZakuraSupervisorHandle::new(1));
        let backlog = Duration::from_secs(5);
        *client.next_request_at.lock().await = Instant::now() + backlog;

        let started = Instant::now();
        let result = client
            .request_one(
                scripted_peer_handle(Duration::ZERO, None),
                transaction_request(legacy_tx_id(1)),
                LegacyRequestKind::Transactions,
            )
            .await;

        assert!(result.is_err(), "a silent peer cannot answer");
        assert_eq!(
            started.elapsed(),
            backlog + LEGACY_TRANSACTION_ATTEMPT_TIMEOUT
        );
        Ok(())
    }

    /// A request cancelled while waiting for its slot gives the slot back
    /// instead of pushing every later request back.
    #[tokio::test(start_paused = true)]
    async fn cancelled_slot_wait_does_not_delay_later_requests() {
        let client = ZakuraRequestClient::new_with_trace_and_stream_rate(
            ZakuraSupervisorHandle::new(1),
            ZakuraTrace::noop(),
            4,
        );
        let started = Instant::now();
        client.wait_for_request_slot().await;

        let cancelled = tokio::spawn({
            let client = client.clone();
            async move { client.wait_for_request_slot().await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancelled.abort();
        let _ = cancelled.await;

        client.wait_for_request_slot().await;
        assert_eq!(
            Instant::now().duration_since(started),
            Duration::from_millis(500),
            "the cancelled wait must not consume the second slot"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn request_client_paces_stream_opens_below_the_connection_limit() {
        let client = ZakuraRequestClient::new_with_trace_and_stream_rate(
            ZakuraSupervisorHandle::new(1),
            ZakuraTrace::noop(),
            4,
        );
        let started = Instant::now();

        client.wait_for_request_slot().await;
        assert_eq!(
            Instant::now(),
            started,
            "the first request uses the open slot"
        );

        client.wait_for_request_slot().await;
        assert_eq!(
            Instant::now().duration_since(started),
            Duration::from_millis(500),
            "compatibility requests use half the configured stream-open rate"
        );

        client.wait_for_request_slot().await;
        assert_eq!(
            Instant::now().duration_since(started),
            Duration::from_secs(1),
            "successive request slots stay evenly spaced"
        );
    }

    /// The inbound service returns `Response::Nil` (a lone nil frame) for an empty
    /// FindBlocks/FindHeaders/MempoolTransactionIds result, so the codec must
    /// decode that into each kind's empty response rather than rejecting it.
    #[test]
    fn nil_response_decodes_as_each_kinds_empty_result() {
        let request_id = 7;
        let nil = || id_only_frame(MSG_RESPONSE_NIL, request_id);

        assert_eq!(
            LegacyResponseCodec::decode_response(
                request_id,
                LegacyRequestKind::FindBlocks,
                vec![nil()],
                None,
            )
            .expect("nil is a valid empty FindBlocks response"),
            Response::BlockHashes(vec![]),
        );
        assert_eq!(
            LegacyResponseCodec::decode_response(
                request_id,
                LegacyRequestKind::FindHeaders,
                vec![nil()],
                None,
            )
            .expect("nil is a valid empty FindHeaders response"),
            Response::BlockHeaders(vec![]),
        );
        assert_eq!(
            LegacyResponseCodec::decode_response(
                request_id,
                LegacyRequestKind::MempoolTransactionIds,
                vec![nil()],
                None,
            )
            .expect("nil is a valid empty mempool response"),
            Response::TransactionIds(vec![]),
        );
        assert_eq!(
            LegacyResponseCodec::decode_response(
                request_id,
                LegacyRequestKind::PushTransaction,
                vec![nil()],
                None,
            )
            .expect("nil acknowledges a pushed transaction"),
            Response::Nil,
        );

        // Inventory fetches and Ping must NOT accept a bare nil: for those it
        // means the peer has nothing, so the codec rejects it and the caller
        // falls back to another peer instead of returning an empty fetch.
        for kind in [
            LegacyRequestKind::Blocks,
            LegacyRequestKind::Transactions,
            LegacyRequestKind::Ping,
        ] {
            assert!(
                matches!(
                    LegacyResponseCodec::decode_response(request_id, kind, vec![nil()], None),
                    Err(LegacyGossipError::UnexpectedResponse(_)),
                ),
                "nil must be rejected for {kind:?} so the caller can fall back",
            );
        }
    }

    #[test]
    fn response_codec_chunks_to_negotiated_frame_limit() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let max_frame_bytes =
            u32::try_from(FRAME_HEADER_BYTES + RESPONSE_CHUNK_HEADER_BYTES + 256)?;
        let frames = LegacyResponseCodec::encode_response(
            7,
            Response::Blocks(vec![InventoryResponse::Available((
                block.clone().into(),
                None,
            ))]),
            max_frame_bytes,
            max_frame_bytes,
        )?;

        assert!(frames.len() > 1, "large block response must be chunked");
        for frame in &frames {
            frame.encode(max_frame_bytes)?;
        }

        let response =
            LegacyResponseCodec::decode_response(7, LegacyRequestKind::Blocks, frames, None)?;
        let Response::Blocks(blocks) = response else {
            panic!("unexpected response: {response:?}");
        };
        assert!(matches!(
            blocks.as_slice(),
            [InventoryResponse::Available((received, None))] if received.hash() == block.hash()
        ));

        Ok(())
    }

    /// Regression test for `claude-outbound-write-ignores-message-cap` (legacy
    /// response chunking facet).
    ///
    /// The handshake clamps `max_frame_bytes` and `max_message_bytes`
    /// independently, so a peer can negotiate a message cap well below the frame
    /// cap. `push_chunked_response` sized chunk frames against the frame cap
    /// alone, so each chunk frame's payload could exceed the peer's accepted
    /// `max_message_bytes`. The request-response writer (`write_response_frame`)
    /// and the peer both reject such a frame as oversize, wasting the encode and
    /// causing avoidable disconnects/interop loss. Chunking must size against the
    /// effective cap `min(frame cap, message cap)` so every emitted chunk frame
    /// fits the negotiated message cap while still round-tripping.
    #[test]
    fn encode_response_chunks_respect_message_cap() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);

        // Large frame cap, small message cap: the divergence the handshake
        // permits. The message cap allows a 256-byte chunk payload plus the
        // per-chunk response header.
        let max_frame_bytes = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let max_message_bytes = u32::try_from(RESPONSE_CHUNK_HEADER_BYTES + 256)?;

        let frames = LegacyResponseCodec::encode_response(
            7,
            Response::Blocks(vec![InventoryResponse::Available((
                block.clone().into(),
                None,
            ))]),
            max_frame_bytes,
            max_message_bytes,
        )?;

        assert!(
            frames.len() > 1,
            "a block larger than the negotiated message cap must be chunked, not emitted as one \
             over-cap frame"
        );
        for frame in &frames {
            assert!(
                frame.payload.len() <= max_message_bytes as usize,
                "chunk frame payload {} exceeds the negotiated max_message_bytes {}; the peer \
                 (and write_response_frame) would reject it as oversize",
                frame.payload.len(),
                max_message_bytes,
            );
            // Each chunk must still fit the frame cap so the transport encodes it.
            frame.encode(max_frame_bytes)?;
        }

        // The smaller chunking must still round-trip back to the original block.
        let response =
            LegacyResponseCodec::decode_response(7, LegacyRequestKind::Blocks, frames, None)?;
        let Response::Blocks(blocks) = response else {
            panic!("unexpected response: {response:?}");
        };
        assert!(matches!(
            blocks.as_slice(),
            [InventoryResponse::Available((received, None))] if received.hash() == block.hash()
        ));

        Ok(())
    }

    /// The v2 compatibility adapter applies the same withdrawal as legacy TCP: a temporary body
    /// whose submission failed before encoding is reported missing, while a committed one is sent.
    #[test]
    fn encode_response_reports_withdrawn_pending_bodies_missing() -> Result<(), BoxError> {
        use zakura_node_services::block_relay::{
            PendingBlockSendPermit, PendingBlockStatus, ServedBlock,
        };

        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let encode = |permit: PendingBlockSendPermit| {
            LegacyResponseCodec::encode_response(
                9,
                Response::Blocks(vec![InventoryResponse::Available((
                    ServedBlock {
                        block: block.clone().into(),
                        pending_send: Some(permit),
                    }
                    .into(),
                    None,
                ))]),
                cap,
                cap,
            )
        };

        let (status, withdrawn) = PendingBlockSendPermit::channel();
        status.send_replace(PendingBlockStatus::Failed);
        let frames = encode(withdrawn)?;
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.message_type)
                .collect::<Vec<_>>(),
            vec![MSG_RESPONSE_MISSING_BLOCKS],
            "a withdrawn body is never encoded"
        );
        let Response::Blocks(blocks) =
            LegacyResponseCodec::decode_response(9, LegacyRequestKind::Blocks, frames, None)?
        else {
            panic!("a block request decodes as a block response");
        };
        assert_eq!(blocks, vec![InventoryResponse::Missing(block.hash())]);

        let (status, committed) = PendingBlockSendPermit::channel();
        status.send_replace(PendingBlockStatus::Committed);
        // A same-hash retry has its own permit, unaffected by the withdrawn attempt.
        let (_retry_status, retry) = PendingBlockSendPermit::channel();
        for permit in [committed, retry] {
            let frames = encode(permit)?;
            assert!(frames
                .iter()
                .all(|frame| frame.message_type == MSG_RESPONSE_BLOCK));
        }

        Ok(())
    }

    /// A prepared body is chunked from its exact bytes instead of a serialization of the block,
    /// and is withdrawn like any other temporary body.
    #[test]
    fn encode_response_sends_prepared_bytes_verbatim_and_withholds_them_once_withdrawn(
    ) -> Result<(), BoxError> {
        use zakura_node_services::block_relay::{
            PendingBlockSendPermit, PendingBlockStatus, ServedBlock,
        };

        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        // Bytes no serialization of `block` produces, so an adapter that serialized it would
        // differ.
        let mut prepared = block.zcash_serialize_to_vec()?;
        prepared.extend_from_slice(b"prepared, not serialized");
        let (status, permit) = PendingBlockSendPermit::prepared_channel(prepared.clone().into());
        let encode = |max_frame_bytes: u32| {
            LegacyResponseCodec::encode_response(
                9,
                Response::Blocks(vec![InventoryResponse::Available((
                    ServedBlock {
                        block: block.clone().into(),
                        pending_send: Some(permit.clone()),
                    }
                    .into(),
                    None,
                ))]),
                max_frame_bytes,
                u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            )
        };

        // A frame limit far below the body forces several chunks.
        let frames = encode(256)?;
        assert!(frames.len() > 1);
        let mut received = Vec::new();
        for (index, frame) in frames.iter().enumerate() {
            assert_eq!(frame.message_type, MSG_RESPONSE_BLOCK);
            assert_eq!(frame.payload[..8], 9u64.to_le_bytes());
            assert_eq!(
                frame.payload[8],
                u8::from(index + 1 == frames.len()),
                "only the last chunk is marked final"
            );
            received.extend_from_slice(&frame.payload[RESPONSE_CHUNK_HEADER_BYTES..]);
        }
        assert_eq!(received, prepared);

        status.send_replace(PendingBlockStatus::Failed);
        let frames = encode(256)?;
        assert_eq!(
            frames
                .iter()
                .map(|frame| frame.message_type)
                .collect::<Vec<_>>(),
            vec![MSG_RESPONSE_MISSING_BLOCKS],
            "withdrawn prepared bytes are never encoded"
        );

        Ok(())
    }

    /// A legacy block response must be bound to a hash we actually requested.
    ///
    /// Block responses are correlated only by request id and request kind, so
    /// without binding, a peer can substitute any other valid block for the one
    /// requested. The decoder must reject a delivered block whose hash is not in
    /// the requested set, and accept it when it is.
    /// A `FindBlocks` answer above the responder limit, or one that repeats a
    /// hash, is a peer fault.
    #[test]
    fn decode_response_rejects_oversized_or_repeated_find_blocks_answers() -> Result<(), BoxError> {
        let frame_cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let decode = |hashes: Vec<block::Hash>| -> Result<Response, LegacyGossipError> {
            let frames = LegacyResponseCodec::encode_response(
                7,
                Response::BlockHashes(hashes),
                frame_cap,
                frame_cap,
            )?;
            LegacyResponseCodec::decode_response(7, LegacyRequestKind::FindBlocks, frames, None)
        };
        let distinct = |count: usize| -> Vec<block::Hash> {
            (0..count)
                .map(|index| {
                    let mut hash = [0; 32];
                    hash[..8].copy_from_slice(
                        &u64::try_from(index)
                            .expect("at most 501 hashes, so the index fits u64")
                            .to_le_bytes(),
                    );
                    block::Hash(hash)
                })
                .collect()
        };

        assert!(matches!(
            decode(distinct(MAX_FIND_BLOCKS_RESPONSE_HASHES))?,
            Response::BlockHashes(hashes) if hashes.len() == MAX_FIND_BLOCKS_RESPONSE_HASHES
        ));

        let oversized = decode(distinct(MAX_FIND_BLOCKS_RESPONSE_HASHES + 1));
        assert!(
            matches!(&oversized, Err(error @ LegacyGossipError::TooManyInventoryItems(_)) if error.is_peer_fault()),
            "got {oversized:?}"
        );

        let repeated = decode(vec![block_hash(1), block_hash(2), block_hash(1)]);
        assert!(
            matches!(&repeated, Err(error @ LegacyGossipError::DuplicateBlockHash(hash)) if *hash == block_hash(1) && error.is_peer_fault()),
            "got {repeated:?}"
        );
        Ok(())
    }

    #[test]
    fn decode_response_binds_blocks_to_requested_hashes() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let frame_cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let frames = LegacyResponseCodec::encode_response(
            7,
            Response::Blocks(vec![InventoryResponse::Available((
                block.clone().into(),
                None,
            ))]),
            frame_cap,
            frame_cap,
        )?;

        // A peer substitutes a real block we never asked for. Bound against a
        // requested-hash set that does not contain it, the codec rejects it
        // instead of correlating the response by request id and kind alone.
        let unrelated = RequestedInventory::Blocks(HashSet::from([block_hash(99)]));
        assert!(
            matches!(
                LegacyResponseCodec::decode_response(
                    7,
                    LegacyRequestKind::Blocks,
                    frames.clone(),
                    Some(&unrelated),
                ),
                Err(LegacyGossipError::UnsolicitedBlock(_)),
            ),
            "a block whose hash was not requested must be rejected",
        );

        // The same response is accepted when its hash is among those requested.
        let requested = RequestedInventory::Blocks(HashSet::from([block.hash()]));
        let response = LegacyResponseCodec::decode_response(
            7,
            LegacyRequestKind::Blocks,
            frames,
            Some(&requested),
        )?;
        assert!(matches!(
            response,
            Response::Blocks(blocks)
                if matches!(
                    blocks.as_slice(),
                    [InventoryResponse::Available((received, None))]
                        if received.hash() == block.hash()
                )
        ));

        Ok(())
    }

    /// F-36: transaction responses, available or missing, must be bound to the
    /// requested IDs, as block responses are.
    #[test]
    fn decode_response_binds_transactions_to_requested_ids() -> Result<(), BoxError> {
        let transaction = UnminedTx::from(empty_v5_transaction(21));
        let missing_id = witnessed_tx_id(22);
        let frame_cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let frames = LegacyResponseCodec::encode_response(
            7,
            Response::Transactions(vec![
                InventoryResponse::Available((transaction.clone(), None)),
                InventoryResponse::Missing(missing_id),
            ]),
            frame_cap,
            frame_cap,
        )?;

        // Each delivered ID is rejected when it is the one we did not request.
        for unrequested in [transaction.id(), missing_id] {
            let partial = RequestedInventory::Transactions(
                [transaction.id(), missing_id]
                    .into_iter()
                    .filter(|id| *id != unrequested)
                    .collect(),
            );
            assert!(
                matches!(
                    LegacyResponseCodec::decode_response(
                        7,
                        LegacyRequestKind::Transactions,
                        frames.clone(),
                        Some(&partial),
                    ),
                    Err(LegacyGossipError::UnsolicitedTransaction(id)) if id == unrequested,
                ),
                "an unrequested transaction ID must be rejected",
            );
        }

        let requested =
            RequestedInventory::Transactions(HashSet::from([transaction.id(), missing_id]));
        let response = LegacyResponseCodec::decode_response(
            7,
            LegacyRequestKind::Transactions,
            frames,
            Some(&requested),
        )?;
        assert!(matches!(
            response,
            Response::Transactions(transactions)
                if matches!(
                    transactions.as_slice(),
                    [
                        InventoryResponse::Available((received, None)),
                        InventoryResponse::Missing(missing),
                    ] if received.id() == transaction.id() && *missing == missing_id
                )
        ));

        Ok(())
    }

    /// F-37: a valid transaction padded with junk bytes is rejected.
    #[test]
    fn decode_response_rejects_padded_transaction() -> Result<(), BoxError> {
        let frame_cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;
        let mut frames = LegacyResponseCodec::encode_response(
            7,
            Response::Transactions(vec![InventoryResponse::Available((
                UnminedTx::from(empty_v5_transaction(23)),
                None,
            ))]),
            frame_cap,
            frame_cap,
        )?;
        let [frame] = frames.as_mut_slice() else {
            panic!("a small transaction encodes as one frame");
        };
        frame.payload.extend_from_slice(&[0; 16]);

        assert!(matches!(
            LegacyResponseCodec::decode_response(7, LegacyRequestKind::Transactions, frames, None),
            Err(LegacyGossipError::TrailingBytes),
        ));

        Ok(())
    }

    /// Regression test for `claude-legacy-responder-response-aggregation-unbounded`.
    ///
    /// An authenticated peer can name up to `MAX_TX_INV_IN_SENT_MESSAGE`
    /// block/transaction hashes on one request. Without a responder-side
    /// aggregate budget, `encode_response` serializes and retains the entire
    /// multi-frame `Vec<Frame>` for every available item before the first byte
    /// is written (worst case `MAX_TX_INV_IN_SENT_MESSAGE *
    /// MAX_PROTOCOL_MESSAGE_LEN`, tens of GiB). The outbound reader already
    /// enforces a symmetric `LegacyResponseBudget`; the responder must too, and
    /// must abort encoding early rather than buffering an over-budget response.
    #[test]
    fn encode_response_aborts_when_aggregation_exceeds_budget() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let block_bytes = block.zcash_serialize_to_vec()?.len();
        let frame_cap = u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?;

        // A single available block is well within budget and still encodes.
        LegacyResponseCodec::encode_response(
            1,
            Response::Blocks(vec![InventoryResponse::Available((
                block.clone().into(),
                None,
            ))]),
            frame_cap,
            frame_cap,
        )?;

        // Enough available blocks to overflow the cumulative byte budget must be
        // rejected, not fully materialized as a `Vec<Frame>`.
        let block_copies = COMPAT_RESPONSE_MAX_AGGREGATE_BYTES / block_bytes + 2;
        let many_blocks = Response::Blocks(
            (0..block_copies)
                .map(|_| InventoryResponse::Available((block.clone().into(), None)))
                .collect(),
        );
        assert!(
            matches!(
                LegacyResponseCodec::encode_response(2, many_blocks, frame_cap, frame_cap),
                Err(LegacyGossipError::ResponseAggregateBudget(_)),
            ),
            "an over-budget BlocksByHash response must abort encoding early",
        );

        // The same cumulative budget guards the transaction responder path,
        // which shares `push_chunked_response`.
        let tx_copies = 2 * COMPAT_RESPONSE_MAX_AGGREGATE_BYTES / block_bytes + 2;
        let many_transactions = Response::Transactions(
            (0..tx_copies)
                .flat_map(|_| {
                    block
                        .transactions
                        .iter()
                        .map(|tx| InventoryResponse::Available((UnminedTx::from(tx.clone()), None)))
                })
                .collect(),
        );
        assert!(
            matches!(
                LegacyResponseCodec::encode_response(3, many_transactions, frame_cap, frame_cap),
                Err(LegacyGossipError::ResponseAggregateBudget(_)),
            ),
            "an over-budget TransactionsById response must abort encoding early",
        );

        Ok(())
    }

    #[test]
    fn response_codec_round_trips_chain_sync_and_mempool_responses() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let header = block::CountedHeader {
            header: block.header.clone(),
        };

        let block_hash_response = Response::BlockHashes(vec![block.hash(), block_hash(10)]);
        let frames = LegacyResponseCodec::encode_response(
            8,
            block_hash_response.clone(),
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
        )?;
        assert_eq!(
            LegacyResponseCodec::decode_response(8, LegacyRequestKind::FindBlocks, frames, None)?,
            block_hash_response
        );

        let header_response = Response::BlockHeaders(vec![header.header.clone().into()]);
        let frames = LegacyResponseCodec::encode_response(
            9,
            header_response.clone(),
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
        )?;
        assert_eq!(
            LegacyResponseCodec::decode_response(9, LegacyRequestKind::FindHeaders, frames, None)?,
            header_response
        );

        let tx_ids_response = Response::TransactionIds(vec![legacy_tx_id(11), witnessed_tx_id(12)]);
        let frames = LegacyResponseCodec::encode_response(
            10,
            tx_ids_response.clone(),
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
        )?;
        assert_eq!(
            LegacyResponseCodec::decode_response(
                10,
                LegacyRequestKind::MempoolTransactionIds,
                frames,
                None,
            )?,
            tx_ids_response
        );

        let frames = LegacyResponseCodec::encode_response(
            11,
            Response::Pong(Duration::ZERO),
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
        )?;
        assert!(matches!(
            LegacyResponseCodec::decode_response(11, LegacyRequestKind::Ping, frames, None)?,
            Response::Pong(_)
        ));

        let frames = LegacyResponseCodec::encode_response(
            12,
            Response::Nil,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN)?,
        )?;
        assert_eq!(
            LegacyResponseCodec::decode_response(
                12,
                LegacyRequestKind::PushTransaction,
                frames,
                None
            )?,
            Response::Nil
        );

        Ok(())
    }

    #[test]
    fn malformed_frames_are_rejected() {
        assert!(matches!(
            LegacyGossipFrame::decode_frame(Frame {
                message_type: MSG_ADVERTISE_BLOCK,
                flags: 1,
                payload: Vec::new(),
            }),
            Err(LegacyGossipError::UnsupportedFlags(1))
        ));
        assert!(matches!(
            LegacyGossipFrame::decode_frame(Frame {
                message_type: 99,
                flags: 0,
                payload: Vec::new(),
            }),
            Err(LegacyGossipError::UnknownMessageType(99))
        ));
        assert!(matches!(
            LegacyGossipFrame::decode_frame(Frame {
                message_type: MSG_ADVERTISE_TX_IDS,
                flags: 0,
                payload: vec![0],
            }),
            Err(LegacyGossipError::EmptyTransactionAdvertisement)
        ));
    }

    #[test]
    fn tx_id_limits_are_enforced_before_allocation() {
        let max = usize::try_from(MAX_TX_INV_IN_SENT_MESSAGE).expect("test cap fits usize");
        let oversized = Frame {
            message_type: MSG_ADVERTISE_TX_IDS,
            flags: 0,
            payload: encoded_count(max + 1),
        };
        assert!(matches!(
            LegacyGossipFrame::decode_frame(oversized),
            Err(LegacyGossipError::TooManyInventoryItems(count)) if count == max + 1
        ));

        let ids: HashSet<_> = (0..max + 3)
            .map(|index| {
                let mut bytes = [0; 32];
                bytes[..8].copy_from_slice(
                    &u64::try_from(index)
                        .expect("test index fits u64")
                        .to_le_bytes(),
                );
                UnminedTxId::from_legacy_id(transaction::Hash(bytes))
            })
            .collect();
        let frame = LegacyGossipFrame::from_request(Request::AdvertiseTransactionIds(ids, None))
            .expect("non-empty tx gossip converts");
        let LegacyGossipFrame::AdvertiseTransactionIds(ids) = frame else {
            panic!("expected tx id frame");
        };
        assert!(ids.len() <= max);
    }

    #[test]
    fn unsupported_requests_fail_loudly() {
        let unsupported = [
            (
                Request::BlocksByHash(IndexSet::from([block_hash(1)])),
                "BlocksByHash",
            ),
            (
                Request::TransactionsById(HashSet::from([legacy_tx_id(1)])),
                "TransactionsById",
            ),
            (
                Request::FindBlocks {
                    known_blocks: vec![block_hash(2)],
                    stop: None,
                },
                "FindBlocks",
            ),
            (
                Request::FindHeaders {
                    known_blocks: vec![block_hash(3)],
                    stop: None,
                },
                "FindHeaders",
            ),
            (
                Request::PushTransaction(
                    Transaction::V5 {
                        network_upgrade: NetworkUpgrade::Nu5,
                        lock_time: LockTime::min_lock_time_timestamp(),
                        expiry_height: block::Height(0),
                        inputs: Vec::new(),
                        outputs: Vec::new(),
                        sapling_shielded_data: None,
                        orchard_shielded_data: None,
                    }
                    .into(),
                    None,
                ),
                "PushTransaction",
            ),
            (Request::MempoolTransactionIds, "MempoolTransactionIds"),
            (Request::Peers, "Peers"),
        ];

        for (request, command) in unsupported {
            let error =
                LegacyGossipFrame::from_request(request).expect_err("request is unsupported");
            assert!(matches!(
                error,
                LegacyGossipError::UnsupportedRequest(unsupported) if unsupported == command
            ));
        }
    }

    #[test]
    fn legacy_peers_request_is_deferred_to_native_bootstrap_configuration() {
        let error =
            LegacyRequestFrame::from_request(Request::Peers).expect_err("Peers is deferred");
        assert!(matches!(
            error,
            LegacyGossipError::UnsupportedRequest("Peers")
        ));
        assert!(
            error
                .to_string()
                .contains("unsupported legacy gossip request"),
            "unexpected error: {error}"
        );
    }

    #[tokio::test]
    async fn first_seen_cache_is_bounded_and_expires() {
        let cache = FirstSeenCache::new(1, Duration::from_millis(20));
        assert_eq!(
            cache
                .record_unseen([InventoryKey::Block(block_hash(1))])
                .await,
            vec![InventoryKey::Block(block_hash(1))]
        );
        assert!(cache
            .record_unseen([InventoryKey::Block(block_hash(1))])
            .await
            .is_empty());
        assert_eq!(
            cache
                .record_unseen([InventoryKey::Block(block_hash(2))])
                .await,
            vec![InventoryKey::Block(block_hash(2))]
        );
        assert_eq!(
            cache
                .record_unseen([InventoryKey::Block(block_hash(1))])
                .await,
            vec![InventoryKey::Block(block_hash(1))]
        );

        let cache = FirstSeenCache::new(8, Duration::from_millis(1));
        assert_eq!(
            cache
                .record_unseen([InventoryKey::Block(block_hash(3))])
                .await,
            vec![InventoryKey::Block(block_hash(3))]
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(
            cache
                .record_unseen([InventoryKey::Block(block_hash(3))])
                .await,
            vec![InventoryKey::Block(block_hash(3))]
        );
    }

    #[tokio::test]
    async fn malformed_inbound_gossip_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let (node, _rx) = legacy_node(31).await?;
        let hostile =
            HostilePeer::connect_native_with_capabilities(&node, 32, ZAKURA_CAP_LEGACY_GOSSIP)
                .await?;
        wait_registered_count(&node, 1).await?;

        hostile.send_frame(ZAKURA_STREAM_GOSSIP, vec![1]).await?;
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn gossip_stream_with_request_id_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(41).spawn().await?;
        let hostile = HostilePeer::connect_native(&node, 42).await?;
        wait_registered_count(&node, 1).await?;

        let frame = LegacyGossipFrame::AdvertiseBlock(block_hash(77)).encode_frame()?;
        hostile
            .send_frame_with_request_id(ZAKURA_STREAM_GOSSIP, 99, frame)
            .await?;
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn request_stream_without_request_id_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(71).spawn().await?;
        let hostile = HostilePeer::connect_native(&node, 72).await?;
        wait_registered_count(&node, 1).await?;

        let frame = LegacyRequestFrame::BlocksByHash(vec![block_hash(1)]).encode_frame()?;
        hostile
            .send_frame(ZAKURA_STREAM_LEGACY_REQUESTS, frame.payload)
            .await?;
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn malformed_outbound_response_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(73).spawn().await?;
        let hostile = HostilePeer::connect_native(&node, 74).await?;
        wait_registered_count(&node, 1).await?;
        let hostile_id = hostile.id()?;

        let mut wrong_id_payload = Vec::new();
        wrong_id_payload.extend_from_slice(&0_u64.to_le_bytes());
        wrong_id_payload.push(1);
        let response = Frame {
            message_type: MSG_RESPONSE_BLOCK,
            flags: 0,
            payload: wrong_id_payload,
        };

        let adapter = LegacyRequestAdapter::new(node.supervisor());
        let request = adapter.request_from_source(
            Request::BlocksByHash(IndexSet::from([block_hash(1)])),
            Some(PeerSource::Zakura(hostile_id)),
        );
        let responder = hostile.respond_to_next_request(vec![response]);
        let (request_result, responder_result) = futures::join!(request, responder);

        responder_result?;
        let error = request_result.expect_err("wrong request id is a request error");
        assert!(
            error
                .to_string()
                .contains("wrong legacy response request id"),
            "unexpected error: {error}"
        );
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn outbound_request_timeout_releases_peer_for_next_request() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(79).spawn().await?;
        let mut hostile = HostilePeer::connect_native(&node, 80).await?;
        wait_registered_count(&node, 1).await?;
        let hostile_id = hostile.id()?;

        let adapter =
            LegacyRequestAdapter::new_with_timeout(node.supervisor(), Duration::from_millis(100));
        let first_request = adapter.request_from_source(
            Request::BlocksByHash(IndexSet::from([block_hash(1)])),
            Some(PeerSource::Zakura(hostile_id.clone())),
        );
        let hold_first = hostile.accept_next_request_without_response();
        let (request_result, hold_result) = futures::join!(first_request, hold_first);

        hold_result?;
        let error = request_result.expect_err("silent peer should time out the request");
        assert!(
            error.to_string().contains("timed out"),
            "unexpected error: {error}"
        );
        wait_registered_count(&node, 1).await?;

        let second_hash = block_hash(2);
        let second_request = adapter.request_from_source(
            Request::BlocksByHash(IndexSet::from([second_hash])),
            Some(PeerSource::Zakura(hostile_id)),
        );
        let second_response = hostile.respond_to_next_request_with(|request_id| {
            vec![missing_blocks_frame(request_id, vec![second_hash])
                .expect("one missing block hash fits in a response frame")]
        });
        let (request_result, response_result) = futures::join!(second_request, second_response);

        response_result?;
        assert_eq!(
            request_result?,
            Response::Blocks(vec![InventoryResponse::Missing(second_hash)])
        );

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn excessive_outbound_response_frames_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(75).spawn().await?;
        let hostile = HostilePeer::connect_native(&node, 76).await?;
        wait_registered_count(&node, 1).await?;
        let hostile_id = hostile.id()?;

        let adapter = LegacyRequestAdapter::new(node.supervisor());
        let request = adapter.request_from_source(
            Request::BlocksByHash(IndexSet::from([block_hash(1)])),
            Some(PeerSource::Zakura(hostile_id)),
        );
        let responder = hostile.respond_to_next_request_with(|request_id| {
            let mut frames = Vec::new();
            for _ in 0..10 {
                let mut payload = Vec::new();
                payload.extend_from_slice(&request_id.to_le_bytes());
                payload.extend_from_slice(&encoded_count(0));
                frames.push(Frame {
                    message_type: MSG_RESPONSE_MISSING_BLOCKS,
                    flags: 0,
                    payload,
                });
            }
            frames
        });
        let (request_result, responder_result) = futures::join!(request, responder);

        responder_result?;
        let error = request_result.expect_err("excessive response frames are rejected");
        assert!(
            matches!(
                error.downcast_ref::<crate::zakura::handler::ZakuraHandlerError>(),
                Some(crate::zakura::handler::ZakuraHandlerError::RejectedFrame {
                    rejection: crate::zakura::FrameRejection::Unsolicited,
                    ..
                })
            ),
            "unexpected error: {error}"
        );
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn invalid_outbound_block_response_disconnects_peer() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(77).spawn().await?;
        let hostile = HostilePeer::connect_native(&node, 78).await?;
        wait_registered_count(&node, 1).await?;
        let hostile_id = hostile.id()?;

        let adapter = LegacyRequestAdapter::new(node.supervisor());
        let request = adapter.request_from_source(
            Request::BlocksByHash(IndexSet::from([block_hash(1)])),
            Some(PeerSource::Zakura(hostile_id)),
        );
        let responder = hostile.respond_to_next_request_with(|request_id| {
            let mut payload = Vec::new();
            payload.extend_from_slice(&request_id.to_le_bytes());
            payload.push(1);
            payload.extend_from_slice(b"not a serialized block");
            vec![Frame {
                message_type: MSG_RESPONSE_BLOCK,
                flags: 0,
                payload,
            }]
        });
        let (request_result, responder_result) = futures::join!(request, responder);

        responder_result?;
        request_result.expect_err("invalid block bytes are rejected");
        wait_registered_count(&node, 0).await?;

        hostile.shutdown().await;
        node.shutdown().await;
        Ok(())
    }

    /// How the legacy stub answers inventory fetches in dual-stack tests.
    #[derive(Clone)]
    enum StubInventory {
        /// Return every requested id as missing (triggers Zakura fallback).
        Missing,
        /// Error on inventory (used to prove the legacy path is bypassed).
        Error,
    }

    /// Stand-in for the legacy peer set inside a [`ZakuraDualStackService`]. It
    /// records every request it is handed and answers inventory per `inventory`.
    #[derive(Clone)]
    struct DualStackLegacyStub {
        tx: tokio::sync::mpsc::UnboundedSender<Request>,
        inventory: StubInventory,
    }

    impl Service<Request> for DualStackLegacyStub {
        type Response = Response;
        type Error = BoxError;
        type Future = std::future::Ready<Result<Response, BoxError>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request) -> Self::Future {
            let _ = self.tx.send(request.clone());
            let response = match request {
                Request::TransactionsById(ids) | Request::TransactionsByIdFrom { ids, .. } => {
                    match &self.inventory {
                        StubInventory::Error => {
                            return std::future::ready(Err("legacy inventory unavailable".into()))
                        }
                        StubInventory::Missing => Response::Transactions(
                            ids.into_iter().map(InventoryResponse::Missing).collect(),
                        ),
                    }
                }
                Request::BlocksByHash(hashes) | Request::BlocksByHashFrom { hashes, .. } => {
                    if let StubInventory::Error = self.inventory {
                        return std::future::ready(Err("legacy inventory unavailable".into()));
                    }
                    Response::Blocks(hashes.into_iter().map(InventoryResponse::Missing).collect())
                }
                Request::BlockByHashPrimary { hash, .. } => match self.inventory {
                    StubInventory::Error => {
                        return std::future::ready(Err("legacy inventory unavailable".into()))
                    }
                    StubInventory::Missing => {
                        Response::Blocks(vec![InventoryResponse::Missing(hash)])
                    }
                },
                _ => Response::Nil,
            };
            std::future::ready(Ok(response))
        }
    }

    #[tokio::test]
    async fn dual_stack_advertise_fans_out_to_legacy_and_zakura() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        // node_a originates; node_b records gossip delivered over Zakura.
        let (node_a, _rx_a) = legacy_node(201).await?;
        let (node_b, mut rx_b) = legacy_node(202).await?;
        node_a.connect_native(&node_b, TEST_NET_TIMEOUT).await?;
        let a_peer_id = node_peer_id(&node_a).await?;

        let (legacy_tx, mut rx_legacy) = tokio::sync::mpsc::unbounded_channel();
        let mut composite = ZakuraDualStackService::new(
            DualStackLegacyStub {
                tx: legacy_tx,
                inventory: StubInventory::Missing,
            },
            node_a.supervisor(),
            true,
        );

        for request in [
            Request::AdvertiseBlockToAll(block_hash(9).into()),
            Request::AdvertiseMinedBlock(block_hash(10).into()),
        ] {
            let hash = match &request {
                Request::AdvertiseBlockToAll(block) | Request::AdvertiseMinedBlock(block) => {
                    block.hash
                }
                _ => unreachable!(),
            };
            composite.ready().await?.call(request.clone()).await?;
            // The legacy peer set retains the local mining classification.
            assert_eq!(recv_request(&mut rx_legacy).await?, request);
            // The native wire frame remains ordinary block inventory.
            match recv_request(&mut rx_b).await? {
                Request::AdvertiseBlock(
                    crate::AdvertisedBlock { hash: received, .. },
                    Some(PeerSource::Zakura(peer_id)),
                ) => {
                    assert_eq!(received, hash);
                    assert_eq!(peer_id, a_peer_id);
                }
                request => panic!("unexpected zakura request: {request:?}"),
            }
        }

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_inventory_falls_back_to_zakura_when_legacy_missing() -> Result<(), BoxError>
    {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let hash = block.hash();
        let transaction = UnminedTx::from(empty_v5_transaction(7));
        let (advertiser, _pushed_rx) = normal_network_node(203, block, transaction).await?;
        let requester = ZakuraTestNode::builder(204).spawn().await?;
        requester
            .connect_native(&advertiser, TEST_NET_TIMEOUT)
            .await?;

        let (legacy_tx, _rx_legacy) = tokio::sync::mpsc::unbounded_channel();
        let trace = ZakuraTrace::noop();
        let mut composite = ZakuraDualStackService::new_with_trace(
            DualStackLegacyStub {
                tx: legacy_tx,
                inventory: StubInventory::Missing,
            },
            requester.supervisor(),
            true,
            trace.clone(),
            1,
        );

        let response = composite
            .ready()
            .await?
            .call(Request::BlocksByHash(IndexSet::from([hash])))
            .await?;
        assert!(matches!(
            response,
            Response::Blocks(ref blocks)
                if matches!(blocks.as_slice(), [InventoryResponse::Available(_)])
        ));
        assert_eq!(
            trace.first_block_body_source(hash),
            Some(BlockBodySource::Zakura)
        );

        advertiser.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_inventory_uses_legacy_when_available() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let hash = block.hash();
        // No Zakura advertiser is connected, so any fallback would fail; the
        // legacy-available short-circuit is what makes this succeed.
        let requester = ZakuraTestNode::builder(205).spawn().await?;

        let trace = ZakuraTrace::noop();
        let mut composite = ZakuraDualStackService::new_with_trace(
            BlockInventoryResponder { block },
            requester.supervisor(),
            true,
            trace.clone(),
            1,
        );

        let response = composite
            .ready()
            .await?
            .call(Request::BlocksByHash(IndexSet::from([hash])))
            .await?;
        assert!(matches!(
            response,
            Response::Blocks(ref blocks)
                if matches!(blocks.as_slice(), [InventoryResponse::Available(_)])
        ));
        assert_eq!(
            trace.first_block_body_source(hash),
            Some(BlockBodySource::Legacy)
        );

        requester.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_block_hedge_counts_its_block_as_received_over_legacy(
    ) -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let hash = block.hash();
        let requester = ZakuraTestNode::builder(9221).spawn().await?;

        let trace = ZakuraTrace::noop();
        let mut composite = ZakuraDualStackService::new_with_trace(
            BlockInventoryResponder { block },
            requester.supervisor(),
            true,
            trace.clone(),
            1,
        );

        let response = composite
            .ready()
            .await?
            .call(Request::BlockByHashHedge {
                hash,
                attempt: crate::BlockHedge::new(tokio::time::Instant::now()),
            })
            .await?;
        assert!(matches!(
            response,
            Response::Blocks(ref blocks)
                if matches!(blocks.as_slice(), [InventoryResponse::Available(_)])
        ));
        assert_eq!(
            trace.first_block_body_source(hash),
            Some(BlockBodySource::Legacy),
            "a later answer to the first request must not count as the first arrival"
        );

        requester.shutdown().await;
        Ok(())
    }

    #[test]
    fn block_source_ignores_unrequested_body() -> Result<(), BoxError> {
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let received_hash = block.hash();
        let requested_hashes = IndexSet::from([block_hash(250)]);
        assert!(!requested_hashes.contains(&received_hash));
        let trace = ZakuraTrace::noop();

        record_block_response_source(
            &trace,
            Response::Blocks(vec![InventoryResponse::Available((block.into(), None))]),
            BlockBodySource::Legacy,
            Some(&requested_hashes),
        );

        assert_eq!(trace.first_block_body_source(received_hash), None);
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_zakura_only_bypasses_legacy_for_inventory() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let transaction = UnminedTx::from(empty_v5_transaction(9));
        let advertiser = inventory_node(206, transaction.clone()).await?;
        let requester = ZakuraTestNode::builder(207).spawn().await?;
        requester
            .connect_native(&advertiser, TEST_NET_TIMEOUT)
            .await?;

        // legacy_enabled = false; the stub errors if it is ever consulted.
        let (legacy_tx, mut rx_legacy) = tokio::sync::mpsc::unbounded_channel();
        let mut composite = ZakuraDualStackService::new(
            DualStackLegacyStub {
                tx: legacy_tx,
                inventory: StubInventory::Error,
            },
            requester.supervisor(),
            false,
        );

        let response = composite
            .ready()
            .await?
            .call(Request::TransactionsById(HashSet::from([transaction.id()])))
            .await?;
        match response {
            Response::Transactions(items) => {
                assert!(matches!(items[0], InventoryResponse::Available(_)));
            }
            other => panic!("unexpected response: {other:?}"),
        }
        // The legacy peer set was never consulted in Zakura-only mode.
        assert!(rx_legacy.try_recv().is_err());

        advertiser.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_zakura_only_routes_chain_sync_and_mempool_requests() -> Result<(), BoxError>
    {
        let _guard = zakura_test::init();
        let block = Arc::new(Block::zcash_deserialize(
            BLOCK_TESTNET_141042_BYTES.as_slice(),
        )?);
        let transaction = UnminedTx::from(empty_v5_transaction(33));
        let (responder, mut pushed_rx) =
            normal_network_node(220, block.clone(), transaction.clone()).await?;
        let requester = ZakuraTestNode::builder(221).spawn().await?;
        requester
            .connect_native(&responder, TEST_NET_TIMEOUT)
            .await?;

        // legacy_enabled = false; the stub errors if the legacy peer set is ever
        // consulted. Chain-sync discovery and mempool data used to be routed to
        // the legacy peer set (`Passthrough`), so a node whose only peer is over
        // Zakura could never obtain tips, fetch blocks, or push transactions.
        let (legacy_tx, mut rx_legacy) = tokio::sync::mpsc::unbounded_channel();
        let mut composite = ZakuraDualStackService::new(
            DualStackLegacyStub {
                tx: legacy_tx,
                inventory: StubInventory::Error,
            },
            requester.supervisor(),
            false,
        );

        let find_blocks = composite
            .ready()
            .await?
            .call(Request::FindBlocks {
                known_blocks: vec![block_hash(1)],
                stop: Some(block.hash()),
            })
            .await?;
        match find_blocks {
            Response::BlockHashes(hashes) => assert_eq!(hashes, vec![block.hash()]),
            other => panic!("unexpected FindBlocks response: {other:?}"),
        }

        let find_headers = composite
            .ready()
            .await?
            .call(Request::FindHeaders {
                known_blocks: vec![block_hash(1)],
                stop: Some(block.hash()),
            })
            .await?;
        assert!(
            matches!(find_headers, Response::BlockHeaders(ref headers) if headers.len() == 1),
            "FindHeaders should be served over Zakura, got {find_headers:?}",
        );

        let mempool_ids = composite
            .ready()
            .await?
            .call(Request::MempoolTransactionIds)
            .await?;
        assert!(
            matches!(mempool_ids, Response::TransactionIds(ref ids) if *ids == vec![transaction.id()]),
            "MempoolTransactionIds should be served over Zakura, got {mempool_ids:?}",
        );

        composite
            .ready()
            .await?
            .call(Request::PushTransaction(transaction.clone(), None))
            .await?;
        let pushed = pushed_rx
            .recv()
            .await
            .expect("transaction pushed over Zakura");
        assert_eq!(pushed, transaction.id());

        // None of these requests consulted the legacy peer set.
        assert!(
            rx_legacy.try_recv().is_err(),
            "Zakura-only mode must not consult the legacy peer set for serviceable requests",
        );

        responder.shutdown().await;
        requester.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn dual_stack_passthrough_request_reaches_legacy() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let node = ZakuraTestNode::builder(208).spawn().await?;
        let (legacy_tx, mut rx_legacy) = tokio::sync::mpsc::unbounded_channel();
        let mut composite = ZakuraDualStackService::new(
            DualStackLegacyStub {
                tx: legacy_tx,
                inventory: StubInventory::Missing,
            },
            node.supervisor(),
            true,
        );

        composite.ready().await?.call(Request::Peers).await?;
        match recv_request(&mut rx_legacy).await? {
            Request::Peers => {}
            request => panic!("unexpected passthrough request: {request:?}"),
        }

        node.shutdown().await;
        Ok(())
    }
    /// Decode eight maximum-size serialized blocks under the default frame and response limits.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn maximum_block_responses_decode_under_default_limits() -> Result<(), BoxError> {
        let _guard = zakura_test::init();
        let mut block = Block::zcash_deserialize(BLOCK_TESTNET_141042_BYTES.as_slice())?;
        let size = block.zcash_serialize_to_vec()?.len();
        // Expand one output script without changing its CompactSize width unexpectedly.
        // These are wire-valid blocks. Consensus validity is outside the response decoder.
        let output = &mut Arc::make_mut(&mut block.transactions[0]).outputs_mut()[0];
        let script_size = output.lock_script.as_raw_bytes().len() + 2_000_000 - size - 4;
        output.lock_script = zakura_chain::transparent::Script::new(&vec![0; script_size]);
        assert_eq!(block.zcash_serialize_to_vec()?.len(), 2_000_000);
        let blocks: Vec<_> = (0..8_u8)
            .map(|index| {
                let mut block = block.clone();
                Arc::make_mut(&mut block.header).nonce.0[0] = index;
                Arc::new(block)
            })
            .collect();
        let requested = blocks
            .iter()
            .map(|block| block.hash())
            .collect::<IndexSet<_>>();
        let server = ZakuraTestNode::builder(95200)
            .service_from_supervisor(move |supervisor| {
                Arc::new(LegacyGossipSink::spawn(
                    tower::service_fn(move |request: Request| {
                        let response = match request {
                            Request::BlocksByHash(hashes)
                            | Request::BlocksByHashFrom { hashes, .. } => Response::Blocks(
                                hashes
                                    .into_iter()
                                    .map(|hash| {
                                        InventoryResponse::Available((
                                            blocks
                                                .iter()
                                                .find(|block| block.hash() == hash)
                                                .unwrap()
                                                .clone()
                                                .into(),
                                            None,
                                        ))
                                    })
                                    .collect(),
                            ),
                            _ => Response::Nil,
                        };
                        std::future::ready(Ok::<_, BoxError>(response))
                    }),
                    supervisor,
                ))
            })
            .spawn()
            .await?;
        let receiver = ZakuraTestNode::builder(95201).spawn().await?;
        receiver.connect_native(&server, TEST_NET_TIMEOUT).await?;
        let response = tokio::time::timeout(
            TEST_NET_TIMEOUT,
            LegacyRequestAdapter::new(receiver.supervisor())
                .request_from_source(Request::BlocksByHash(requested), None),
        )
        .await??;
        let Response::Blocks(received) = response else {
            panic!("block response")
        };
        assert_eq!(received.len(), 8);
        for item in received {
            let InventoryResponse::Available((block, _)) = item else {
                panic!("available block")
            };
            assert_eq!(block.zcash_serialize_to_vec()?.len(), 2_000_000);
        }
        receiver.shutdown().await;
        server.shutdown().await;
        Ok(())
    }
    /// One-byte chunks cannot multiply a legal block into millions of allocations.
    #[test]
    fn tiny_response_caps_stop_at_local_frame_budget() {
        let mut frames = Vec::new();
        let mut budget = ResponseEncodeBudget::default();
        let error = push_chunked_response(
            &mut frames,
            &mut budget,
            MSG_RESPONSE_BLOCK,
            1,
            u32::try_from(FRAME_HEADER_BYTES + RESPONSE_CHUNK_HEADER_BYTES + 1).unwrap(),
            u32::try_from(MAX_PROTOCOL_MESSAGE_LEN).unwrap(),
            &vec![0; MAX_PROTOCOL_MESSAGE_LEN],
        )
        .unwrap_err();
        assert!(matches!(error, LegacyGossipError::ResponseFrameBudget));
        assert!(!error.is_peer_fault());
        assert_eq!(frames.len(), LEGACY_RESPONSE_MAX_FRAMES);
        assert!(frames
            .iter()
            .all(|frame| frame.payload.capacity() == RESPONSE_CHUNK_HEADER_BYTES + 1));
    }
    /// Decoded gossip holds at most its peer's share of the node's slots, over
    /// every session of that peer, and the node's eight, each until its item's
    /// handler ends. So neither one peer nor all gossip together can fill the
    /// queue it shares with requests.
    #[test]
    fn decoded_gossip_keeps_request_queue_capacity() -> Result<(), BoxError> {
        let (tx, mut rx) = mpsc::channel(LEGACY_GOSSIP_INBOUND_QUEUE);
        let sink = test_sink(tx.clone(), LegacyGossipOutbound::default());
        let peer = |byte: u8| ZakuraPeerId::new(vec![byte; 32]);
        let frame = LegacyGossipFrame::AdvertiseTransactionIds(vec![
            legacy_tx_id(1);
            usize::try_from(
                MAX_TX_INV_IN_SENT_MESSAGE
            )?
        ])
        .encode_frame()?;
        // Each peer floods the queue with as many adverts as get in.
        let flood_from = |byte: u8| -> Result<(), BoxError> {
            for _ in 0..LEGACY_GOSSIP_INBOUND_QUEUE {
                sink.deliver(peer(byte)?, ZAKURA_STREAM_GOSSIP, frame.clone())?;
            }
            Ok(())
        };
        flood_from(1)?;
        assert_eq!(
            rx.len(),
            LEGACY_GOSSIP_PEER_DECODED_SLOTS,
            "one peer takes only its share of the node's slots"
        );
        assert_eq!(
            sink.peer_gossip_slots(&peer(1)?).available_permits(),
            0,
            "a reopened session draws on its peer's held pool"
        );
        // One peer more than the node's slots fit at each peer's share.
        let peers = u8::try_from(LEGACY_GOSSIP_DECODED_SLOTS / LEGACY_GOSSIP_PEER_DECODED_SLOTS)?;
        for byte in 2..=peers + 1 {
            flood_from(byte)?;
        }
        assert_eq!(rx.len(), LEGACY_GOSSIP_DECODED_SLOTS);
        let slots = &sink.gossip_slots;
        assert_eq!(slots.available_permits(), 0);
        let running = rx.try_recv()?;
        assert_eq!(slots.available_permits(), 0);
        let (response_tx, _) = oneshot::channel();
        tx.try_send(LegacyInboundWork::Request(LegacyRequestInbound {
            peer_id: peer(1)?,
            request_id: 1,
            frame: LegacyRequestFrame::Ping,
            response_tx,
            _charge: free_charge(),
        }))?;
        drop(running);
        assert_eq!(slots.available_permits(), 1);
        drop(rx);
        assert_eq!(slots.available_permits(), LEGACY_GOSSIP_DECODED_SLOTS);
        Ok(())
    }

    /// Reconnect churn holds compatibility grants only within the node's exchange
    /// allowance, which the node's envelope counts (F-900). Each exchange here runs
    /// on a fresh connection, as after a reconnect, and keeps a full grant after
    /// that connection's resources drop, until its requester gives up. The client
    /// has 256 inventory slots, but the live grants stop at the allowance and the
    /// other requests wait.
    #[tokio::test(start_paused = true)]
    async fn reconnect_churn_keeps_compat_grants_within_the_envelope() -> Result<(), BoxError> {
        let grant_bytes = crate::zakura::COMPAT_EXCHANGE_BUDGET.receive_total();
        let node = crate::zakura::transport::NodeResources::new(
            crate::zakura::ReactorShares::from_quic(&zakura_quic::QuicConfig::default()),
            legacy_gossip_streams().iter().copied(),
            u32::MAX,
        );
        let (sender, mut receiver) = mpsc::channel(8);
        let churn = node.clone();
        tokio::spawn(async move {
            while let Some(frame) = receiver.recv().await {
                let crate::zakura::ZakuraOutboundFrame::Request { mut completion, .. } = frame;
                let connection = churn.connection(ZAKURA_CAP_LEGACY_GOSSIP);
                tokio::spawn(async move {
                    let _grant = connection.admit_compat_response(grant_bytes).await;
                    drop(connection);
                    completion.closed().await;
                });
            }
        });
        let peer = ZakuraPeerId::new(vec![1; 32])?;
        let supervisor = ZakuraSupervisorHandle::new(8);
        supervisor
            .register_handle_for_tests(ZakuraPeerHandle::new_for_tests(peer, sender))
            .await;
        let client = ZakuraRequestClient::new_with_trace_and_stream_rate(
            supervisor,
            ZakuraTrace::noop(),
            u32::MAX,
        );
        let requests: Vec<_> = (0..LEGACY_CLIENT_INVENTORY_SLOTS + 8)
            .map(|_| {
                let client = client.clone();
                tokio::spawn(async move {
                    client
                        .request(
                            LegacyRequestFrame::BlocksByHash(vec![block_hash(1)]),
                            None,
                            false,
                        )
                        .await
                })
            })
            .collect();
        let installed = || node.owners().counts().installed;
        // Widening u64 to usize is lossless on supported targets.
        let allowed = (crate::zakura::transport::COMPAT_NODE_EXCHANGE_BYTES / grant_bytes) as usize;
        timeout(TEST_NET_TIMEOUT, async {
            while installed() < allowed {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        sleep(Duration::from_secs(1)).await;
        assert_eq!(
            installed(),
            allowed,
            "the other requests wait for the node's exchange allowance"
        );

        let mut limits =
            crate::zakura::ZakuraLocalLimits::from_config(&crate::config::Config::default());
        limits.max_connections = 8;
        let (inbound_tx, _inbound_rx) = mpsc::channel(1);
        let registry = crate::zakura::transport::ServiceRegistry::new(vec![Arc::new(test_sink(
            inbound_tx,
            LegacyGossipOutbound::default(),
        ))])?;
        let envelope = limits.resource_envelope(&registry);
        // Widening usize to u64 is lossless on supported targets.
        assert!(installed() as u64 * grant_bytes <= envelope.compat_response_bytes);

        for request in &requests {
            request.abort();
        }
        timeout(TEST_NET_TIMEOUT, async {
            while installed() > 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(())
    }

    /// The node-wide gossip queue's 256 slots, filled with 25,000-ID advertisements,
    /// retain no more decoded bytes than the compatibility inbound budget. The budget
    /// refuses an advertisement before the queue fills.
    #[tokio::test]
    async fn full_transaction_advertisements_stay_within_the_inbound_budget() -> Result<(), BoxError>
    {
        let ids: Vec<UnminedTxId> = (0..u32::try_from(MAX_TX_INV_IN_SENT_MESSAGE)?)
            .map(|n| {
                let mut hash = [0; 32];
                hash[..4].copy_from_slice(&n.to_le_bytes());
                UnminedTxId::from_legacy_id(transaction::Hash(hash))
            })
            .collect();
        let frame = LegacyGossipFrame::AdvertiseTransactionIds(ids).encode_frame()?;
        let item_bytes = LegacyGossipFrame::decode_frame(frame.clone())?.retained_bytes();
        let (inbound_tx, mut queue) = mpsc::channel(LEGACY_GOSSIP_INBOUND_QUEUE);
        let sink = test_sink(inbound_tx, LegacyGossipOutbound::default());

        for _ in 0..LEGACY_GOSSIP_INBOUND_QUEUE {
            sink.deliver(inbound_peer(), ZAKURA_STREAM_GOSSIP, frame.clone())
                .map_err(|_| "a refused advertisement drops without faulting the peer")?;
        }
        let used = sink.inbound_budget.used();
        assert!(used <= LEGACY_INBOUND_RETAINED_BYTES);
        let mut queued = Vec::new();
        while let Ok(work) = queue.try_recv() {
            queued.push(work);
        }
        // Widening usize to u64 is lossless on supported targets.
        assert_eq!(used, queued.len() as u64 * item_bytes);
        assert!(
            queued.len() < LEGACY_GOSSIP_INBOUND_QUEUE,
            "the budget refuses before the queue fills"
        );
        drop(queued);
        assert_eq!(sink.inbound_budget.used(), 0);
        Ok(())
    }

    /// The compatibility budgets have their derived values at the default caps.
    #[test]
    fn compatibility_budgets_have_their_derived_values() {
        const MIB: u64 = 1 << 20;
        assert_eq!(
            LEGACY_GOSSIP_BUDGET,
            ReactorBudget {
                receive: ReceiveBudget::unsolicited_only(2 * MIB),
                output: 4 * MIB,
            }
        );
        assert_eq!(
            LEGACY_REQUESTS_BUDGET,
            ReactorBudget {
                receive: ReceiveBudget {
                    unsolicited: MIB,
                    per_request: 16 * MIB,
                },
                output: 20 * MIB,
            }
        );
        assert_eq!(
            TCP_INGRESS_BUDGET,
            ReactorBudget {
                receive: ReceiveBudget::unsolicited_only(2 * MIB + 24),
                output: 0,
            }
        );
        assert_eq!(
            crate::zakura::COMPAT_EXCHANGE_BUDGET,
            ReactorBudget {
                receive: ReceiveBudget::unsolicited_only(20 * MIB),
                output: 0,
            }
        );
    }

    /// The legacy kinds' budgets fit their streams' frames, so a node that names
    /// them as reactor shares starts, and a connection's window adds them.
    #[test]
    fn legacy_budgets_are_valid_reactor_shares() {
        let shares = crate::zakura::ReactorShares {
            control_receive_bytes: 1 << 20,
            kinds: vec![
                (ZAKURA_STREAM_GOSSIP, LEGACY_GOSSIP_BUDGET),
                (ZAKURA_STREAM_LEGACY_REQUESTS, LEGACY_REQUESTS_BUDGET),
            ],
            other: ReactorBudget::ZERO,
        };
        let node = crate::zakura::transport::NodeResources::new(
            shares,
            legacy_gossip_streams().iter().copied(),
            u32::MAX,
        );
        assert_eq!(
            node.connection(ZAKURA_CAP_LEGACY_GOSSIP).receive_window(),
            (1 << 20)
                + LEGACY_GOSSIP_BUDGET.receive_total()
                + LEGACY_REQUESTS_BUDGET.receive_total()
        );
        for stream in legacy_gossip_streams() {
            assert!(LEGACY_GOSSIP_BUDGET.output >= u64::from(stream.frame_cap));
            assert!(LEGACY_REQUESTS_BUDGET.output >= u64::from(stream.frame_cap));
        }
    }
}

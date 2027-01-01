//! Pure, total startup memory sizing plan (`02 §4`, `02 §8`, `mem-1`, `03 §5`).
//!
//! [`MemoryPlan::size`] accounts every byte that Zakura v2 P2P can hold:
//! fixed non-leased terms, per-connection transport base `t`, per-reactor
//! session bases `b_r`, proof-of-work-bounded reserves (`Control`,
//! `Propagation`, `Consensus`), bulk consumer floors, and the remaining shared
//! space `S`, shared equally by the bulk consumers.

use std::{fmt, num::NonZeroU64};

use thiserror::Error;
use zakura_chain::{
    block::MAX_BLOCK_BYTES,
    parameters::{testnet::Parameters as TestnetParameters, Network, NetworkKind},
};
use zakura_node_services::block_memory::{MAX_DECODED_BLOCK_BYTES, READ_RESULT_BLOCKS_PER_PEER};
use zakura_quic::{NodeId, SOCKET_DATAGRAM_QUEUE_BYTES};
use zakura_rt::collections::HashMap;

use super::{
    config::ByteSize,
    draft::{
        BudgetDerivation, ADMISSION_CHARGE_PER_MAX_BLOCK, WORST_CHECKPOINT_RANGE_CHARGE_BYTES,
    },
    Consumer, ConsumerSpec, MemoryPool, PoolConfig, Priority,
};
use crate::{
    config::{Config, P2pStack},
    zakura::{
        block_sync::{
            BLOCK_SYNC_REACTOR_BUDGET, BLOCK_SYNC_SERVE_NODE_EXECUTION,
            BLOCK_SYNC_SESSION_BOOKKEEPING_BYTES, BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES,
            DEFAULT_BS_BBR_MIN_CWND_BYTES, LARGEST_SERVED_BLOCK_RESPONSE_BYTES,
        },
        bpv1::{
            wire::{ZAKURA_CAP_BPV1_PARITY, ZAKURA_CAP_BPV1_SECTIONS, ZAKURA_CAP_BPV1_SPLIT},
            PropagationReserve, SessionBase as Bpv1SessionBase, ZakuraBpv1Config, NODE_PROFILE,
            ZAKURA_CAP_BPV1,
        },
        discovery::{discovery_serving_output_bytes, DISCOVERY_BUDGET},
        handler::{
            remote_bootstrap_peer_count, BASE_SEND_WINDOW_BYTES,
            DEFAULT_ZAKURA_MAX_PENDING_HANDSHAKES, DEFAULT_ZAKURA_RECEIVE_WINDOW,
            DEFAULT_ZAKURA_SEND_WINDOW,
        },
        header_sync::v9::{
            self as header_sync_v9, HEADER_SYNC_SERVE_NODE_EXECUTION, SERVE_PEER_OUTPUT_BYTES,
        },
        peer_memory::min_budgeted_connections,
        tx_relay::{
            machine::body_lease,
            wire::{
                MAX_TX_BYTES, SESSION_HELD_OUTPUT_BYTES, TX_RELAY_DATA_BUDGET,
                TX_RELAY_STATE_BUDGET, ZAKURA_CAP_TX_RELAY,
            },
        },
        ServicePeerDirection, ZakuraConnId, ZakuraLocalLimits, MAX_BS_FRAME_BYTES,
        ZAKURA_CAP_BLOCK_SYNC_REGULATED, ZAKURA_CAP_HEADER_SYNC,
    },
};

const MIB: u64 = 1024 * 1024;

/// Default mempool cost limit (`80_000_000 B`, matching `zakurad`'s `[mempool] tx_cost_limit`).
pub const DEFAULT_MEMPOOL_TX_COST_LIMIT_BYTES: u64 = 80_000_000;

/// Default state read parser allowance: `zakura-state`'s 64 data and 4
/// control read workers plus its 4 chain-tip blocks, each parsing one
/// maximum-size block (`2 × MAX_BLOCK_BYTES` of raw rows and its decoded
/// result). `zakurad` passes the state's own value
/// (`zakura_state::Config::read_parser_bytes`).
pub const DEFAULT_STATE_READ_PARSER_BYTES: u64 =
    (64 + 4 + 4) * (2 * MAX_BLOCK_BYTES + MAX_DECODED_BLOCK_BYTES);

/// The default `[state] read_result_byte_limit` on the v2 stack, derived from
/// read concurrency rather than peer count (`02 §4`, decision-10):
///
/// - v2 serving: every `NODE_EXECUTION` slot holding one largest response;
/// - legacy serving in `Dual` mode: one largest `getdata` response, which
///   legacy reads may not pass ([`legacy_read_result_share`]);
/// - RPC: one largest decoded block.
pub fn derived_read_result_byte_limit(config: &Config, network: &Network) -> u64 {
    let legacy_serving = if config.p2p_stack.resolve(network) == P2pStack::Dual {
        READ_RESULT_BLOCKS_PER_PEER.saturating_mul(MAX_DECODED_BLOCK_BYTES)
    } else {
        0
    };
    non_legacy_read_result_bytes(network).saturating_add(legacy_serving)
}

/// The part of the read limit `limit` that legacy peers' reads may hold in
/// `Dual` mode: `limit` less the other readers' terms in
/// [`derived_read_result_byte_limit`]. Only the legacy connection count bounds
/// legacy reads, so without this share they could take every other reader's
/// term. A legacy read past the share is refused, and legacy `getdata` answers
/// it with `notfound`. The share is at least one byte, which still admits a
/// lone legacy read.
///
/// `None` on the other stacks: `Zakura` has no legacy reads, and `Legacy`
/// keeps one limit for every reader.
pub fn legacy_read_result_share(
    config: &Config,
    network: &Network,
    limit: NonZeroU64,
) -> Option<NonZeroU64> {
    (config.p2p_stack.resolve(network) == P2pStack::Dual).then(|| {
        NonZeroU64::new(
            limit
                .get()
                .saturating_sub(non_legacy_read_result_bytes(network)),
        )
        .unwrap_or(NonZeroU64::MIN)
    })
}

/// The read limit's terms for every reader but legacy serving: v2 serving and RPC.
fn non_legacy_read_result_bytes(network: &Network) -> u64 {
    let v2_serving = (BLOCK_SYNC_SERVE_NODE_EXECUTION as u64)
        .saturating_mul(MAX_BS_FRAME_BYTES as u64)
        .saturating_add(
            (HEADER_SYNC_SERVE_NODE_EXECUTION as u64)
                .saturating_mul(header_sync_v9::largest_header_page_bytes(network)),
        );
    v2_serving.saturating_add(MAX_DECODED_BLOCK_BYTES)
}

/// Fixed non-leased memory for discovery's peer book and dial-backoff tables:
/// a full book's encoded records at the largest record size
/// (`DEFAULT_MAX_DISCOVERY_BOOK_RECORDS` × `MAX_NODE_RECORD_BYTES`,
/// 96,010,000 B), plus `01 §1`'s 25 MiB estimate for the entries' dial
/// metadata and the 32k dial-backoff entries. That estimate dates from
/// records of at most 753 B, so it also counts those bytes again.
// Widening usize to u64 is lossless on supported targets.
pub const DISCOVERY_TABLES_FIXED_BYTES: u64 = (crate::zakura::DEFAULT_MAX_DISCOVERY_BOOK_RECORDS
    as u64)
    * (crate::zakura::MAX_NODE_RECORD_BYTES as u64)
    + 25 * MIB;

/// Fixed non-leased memory for `tx-relay`'s `WantedIds` and `PendingSet` maps
/// (`01 §1`, `#2623`: ~150 MiB when `tx-relay` is enabled).
pub const TX_RELAY_MAPS_FIXED_BYTES: u64 = 150 * MIB;

/// Maximum concurrent tip blocks reserved for propagation paths with BPv1 off.
const MAX_CONCURRENT_TIP_BLOCKS: u64 = 4;

/// Proof-of-work-bounded propagation reserve covering tip-block paths with
/// BPv1 off (`goal-impl.md`: `4 × 4 × MAX_BLOCK_BYTES = 32 MB`). With BPv1 on,
/// [`PropagationReserve`] sizes the reserve from BPv1's own bounds.
pub const PROPAGATION_RESERVE_BYTES: u64 = MAX_CONCURRENT_TIP_BLOCKS * 4 * MAX_BLOCK_BYTES;

/// Non-leased fixed memory terms accounted in the startup plan (`02 §4`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FixedTerms {
    /// Bound QUIC socket datagram queues (`bound_sockets × 256 MiB`).
    pub socket_queues: u64,
    /// Pre-handshake incoming packet buffers (`bound_sockets × incoming_buffer_total_bytes`).
    pub incoming_buffers: u64,
    /// Pending handshakes (`max_pending_handshakes × (control_recv + handshake_send)`).
    /// A connection holds its pending-handshake permit until its session
    /// lease is granted or refused, so this term funds its windows until then.
    pub handshakes: u64,
    /// Header-chain retained DAG and reference envelope (`RETAINED_HEADER_MEMORY_ENVELOPE_V1_BYTES`).
    pub header_chain: u64,
    /// Discovery peer book and dial-backoff tables.
    pub discovery_tables: u64,
    /// `tx-relay` maps (`WantedIds` and `PendingSet`s; 0 when `tx-relay` is disabled).
    pub tx_relay_maps: u64,
    /// State reads (`02 §4`): the retained read limit that `zakurad` passes to
    /// `zakura-state`, plus the state's parser allowance.
    pub state_reads: u64,
    /// Mempool storage pool (`tx_cost_limit`).
    pub mempool_pool: u64,
    /// Legacy TCP ingress buffers (`Dual` mode only; 0 in `Zakura`-only mode).
    pub legacy_tcp_ingress: u64,
}

impl FixedTerms {
    /// Every fixed term by its metric and trace label (`03 §5`).
    pub const fn entries(&self) -> [(&'static str, u64); 9] {
        [
            ("socket_queues", self.socket_queues),
            ("incoming_buffers", self.incoming_buffers),
            ("handshakes", self.handshakes),
            ("header_chain", self.header_chain),
            ("discovery_tables", self.discovery_tables),
            ("tx_relay_maps", self.tx_relay_maps),
            ("state_reads", self.state_reads),
            ("mempool_pool", self.mempool_pool),
            ("legacy_tcp_ingress", self.legacy_tcp_ingress),
        ]
    }

    /// Sum of every fixed non-leased memory term.
    pub fn total(&self) -> u64 {
        self.entries()
            .into_iter()
            .fold(0, |total, (_, bytes)| total.saturating_add(bytes))
    }
}

/// One reactor's session base `b_r` (`02 §3`, `02 §8`), split by what holds it.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReactorBase {
    /// Unsolicited receive bytes and frame slack. A connection's receive
    /// credit grants them for every kind it negotiated, whether or not the
    /// reactor's service admits a session.
    pub receive: u64,
    /// The serving floor and per-session bookkeeping. The node holds them only
    /// while the reactor's service runs a session on the connection.
    pub session: u64,
}

impl ReactorBase {
    /// The whole session base `b_r`.
    pub const fn total(&self) -> u64 {
        self.receive.saturating_add(self.session)
    }
}

/// Per-connection transport base `t` and per-reactor session bases `b_r` (`02 §8`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionBases {
    /// Transport base `t` held by every admitted connection regardless of
    /// reactors: control receive share + base send window + discovery unsolicited receive.
    pub transport_base: u64,
    /// Header-sync session base `b_header_sync`: unsolicited receive and frame
    /// slack, plus one largest served page.
    pub header_sync: ReactorBase,
    /// Block-sync session base `b_block_sync`: unsolicited receive and frame
    /// slack, plus the per-session serving bookkeeping slot.
    pub block_sync: ReactorBase,
    /// `tx-relay` session base `b_tx_relay` (0 when disabled): data and state
    /// unsolicited receive, plus `SESSION_HELD_OUTPUT_BYTES`.
    pub tx_relay: ReactorBase,
    /// BPv1 session base `b_bpv1` (0 when disabled): control and data
    /// unsolicited receive, plus the output gates, held frames and early
    /// records of one session ([`Bpv1SessionBase`]).
    pub bpv1: ReactorBase,
    /// Sum of unsolicited receive shares for any embedder custom stream kinds.
    pub custom_kinds: ReactorBase,
}

/// The label of the embedder custom kinds' base in [`SessionBases::entries`].
/// It has no capability bit, and no metric (`03 §5`).
const CUSTOM_KINDS: &str = "custom_kinds";

impl SessionBases {
    /// Every base besides `t`, with its label and its reactor's capability
    /// mask (0 for [`CUSTOM_KINDS`]). Sizing, admission, metrics, traces and
    /// refusals read the bases from this one table, so a new reactor joins
    /// them here (BP-pt-3).
    pub const fn entries(&self) -> [(&'static str, u64, ReactorBase); 5] {
        [
            ("header_sync", ZAKURA_CAP_HEADER_SYNC, self.header_sync),
            (
                "block_sync",
                ZAKURA_CAP_BLOCK_SYNC_REGULATED,
                self.block_sync,
            ),
            ("tx_relay", ZAKURA_CAP_TX_RELAY, self.tx_relay),
            (
                "bpv1",
                ZAKURA_CAP_BPV1
                    | ZAKURA_CAP_BPV1_SPLIT
                    | ZAKURA_CAP_BPV1_PARITY
                    | ZAKURA_CAP_BPV1_SECTIONS,
                self.bpv1,
            ),
            (CUSTOM_KINDS, 0, self.custom_kinds),
        ]
    }

    /// Cost of one connection carrying the reactors required to follow the chain:
    /// discovery (in `t`), header sync, and block sync.
    pub const fn required_chain_connection_bytes(&self) -> u64 {
        self.transport_base
            .saturating_add(self.header_sync.total())
            .saturating_add(self.block_sync.total())
    }

    /// Cost of one connection carrying every supported reactor on this node
    /// (`t + Σ_r b_r`, `02 §8` rule 3).
    pub fn full_connection_bytes(&self) -> u64 {
        self.entries()
            .into_iter()
            .fold(self.transport_base, |total, (_, _, base)| {
                total.saturating_add(base.total())
            })
    }

    /// The bases that `Consumer::Sessions` funds when it admits a connection
    /// (`02 §8` rule 3): every reactor in `negotiated` adds its `receive` and
    /// `session` parts, and `custom_kinds_negotiated` adds the custom kinds'
    /// part. Funding every negotiated session at admission means a session
    /// that opens later never needs a lease that could be refused.
    pub fn connection_cost(
        &self,
        negotiated: u64,
        custom_kinds_negotiated: bool,
    ) -> ConnectionSessionCost {
        let [header_sync, block_sync, tx_relay, bpv1, _] =
            self.entries().map(|(_, capability, base)| {
                if negotiated & capability != 0 {
                    base.total()
                } else {
                    0
                }
            });
        ConnectionSessionCost {
            transport_base: self.transport_base,
            header_sync,
            block_sync,
            tx_relay,
            bpv1,
            custom_kinds: if custom_kinds_negotiated {
                self.custom_kinds.total()
            } else {
                0
            },
        }
    }
}

/// Exact transport base `t` and reactor session bases `b_r` required to admit
/// one connection (`02 §8`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ConnectionSessionCost {
    /// Transport base `t`.
    pub transport_base: u64,
    /// Header-sync base (0 if not negotiated).
    pub header_sync: u64,
    /// Block-sync base (0 if not negotiated).
    pub block_sync: u64,
    /// `tx-relay` base (0 if not negotiated or disabled).
    pub tx_relay: u64,
    /// BPv1 base (0 if not negotiated or disabled).
    pub bpv1: u64,
    /// Embedder custom kinds base (0 if none negotiated).
    pub custom_kinds: u64,
}

impl ConnectionSessionCost {
    /// Total bytes (`t + Σ_r b_r`) that `Consumer::Sessions` must fund together
    /// before admitting the connection (`02 §8` rule 3).
    pub const fn total(&self) -> u64 {
        self.transport_base
            .saturating_add(self.header_sync)
            .saturating_add(self.block_sync)
            .saturating_add(self.tx_relay)
            .saturating_add(self.bpv1)
            .saturating_add(self.custom_kinds)
    }
}

/// Bytes of `Consumer::Sessions`' protected share that inbound connections may
/// lease: all but a quarter, which stays for this node's dials (`02 §8` rule
/// 1). The transport keeps the same quarter of its connection slots
/// ([`crate::zakura::ZakuraLocalLimits::max_inbound_connections`]).
pub const fn inbound_sessions_share(sessions_share: u64) -> u64 {
    sessions_share - sessions_share / 4
}

/// The part of `Consumer::Sessions`' protected share a connection leases
/// from (`02 §8` rule 1): its direction, or the places held for preferred
/// gateways.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionSide {
    /// A connection the remote peer dialed.
    Inbound,
    /// A connection this node dialed.
    Outbound,
    /// A connection to a preferred mining gateway, in either direction.
    Gateway,
}

impl SessionSide {
    /// The side of a connection in `direction`, to a preferred gateway when
    /// `gateway` is set.
    pub const fn new(direction: ServicePeerDirection, gateway: bool) -> Self {
        match (gateway, direction) {
            (true, _) => Self::Gateway,
            (false, ServicePeerDirection::Inbound) => Self::Inbound,
            (false, ServicePeerDirection::Outbound) => Self::Outbound,
        }
    }
}

/// Bytes `Consumer::Sessions` has leased, by the [`SessionSide`] of the
/// connection that holds them (`02 §8` rule 1).
///
/// It mirrors the connection-slot checks. Ordinary connections leave
/// [`Self::gateway_reserve`] bytes free for the places held for preferred
/// gateways, and inbound ones also leave a quarter of the rest for dials. A
/// gateway may lease anything left in the share.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SessionDirections {
    /// Bytes leased for ordinary connections the remote peer dialed.
    pub inbound: u64,
    /// Bytes leased for ordinary connections this node dialed.
    pub outbound: u64,
    /// Bytes leased for connections to preferred gateways.
    pub gateways: u64,
    /// Bytes that ordinary connections leave for the held gateway places
    /// ([`MemoryPlan::gateway_reserve`]).
    pub gateway_reserve: u64,
}

impl SessionDirections {
    /// Whether a connection on `side` may lease `cost` more bytes of
    /// `sessions_share`, the sessions consumer's protected share.
    ///
    /// Every side stays within the share (`02 §5` rule 4). Ordinary
    /// connections also stop short of the gateway reserve, and inbound ones
    /// at [`inbound_sessions_share`] of what that leaves, so inbound peers
    /// can't take the dial reserve.
    pub const fn admits(&self, side: SessionSide, cost: u64, sessions_share: u64) -> bool {
        let ordinary = self.inbound.saturating_add(self.outbound);
        if ordinary.saturating_add(self.gateways).saturating_add(cost) > sessions_share {
            return false;
        }
        let ordinary_share = sessions_share.saturating_sub(self.gateway_reserve);
        match side {
            SessionSide::Gateway => true,
            SessionSide::Outbound => ordinary.saturating_add(cost) <= ordinary_share,
            SessionSide::Inbound => {
                ordinary.saturating_add(cost) <= ordinary_share
                    && self.inbound.saturating_add(cost) <= inbound_sessions_share(ordinary_share)
            }
        }
    }

    /// Record `cost` bytes leased on `side` if [`Self::admits`] allows them.
    pub fn try_charge(&mut self, side: SessionSide, cost: u64, sessions_share: u64) -> bool {
        if !self.admits(side, cost, sessions_share) {
            return false;
        }
        let held = self.side_mut(side);
        *held = held.saturating_add(cost);
        true
    }

    /// Return `cost` bytes that a connection on `side` released.
    pub fn release(&mut self, side: SessionSide, cost: u64) {
        let held = self.side_mut(side);
        debug_assert!(*held >= cost, "a connection releases only bytes it charged");
        *held = held.saturating_sub(cost);
    }

    /// How many more connections of `cost` bytes each [`Self::admits`] on
    /// `side`, one after another.
    pub fn fundable(&self, side: SessionSide, cost: u64, sessions_share: u64) -> usize {
        let ordinary = self.inbound.saturating_add(self.outbound);
        let ordinary_share = sessions_share.saturating_sub(self.gateway_reserve);
        let share_room = sessions_share.saturating_sub(ordinary.saturating_add(self.gateways));
        let ordinary_room = ordinary_share.saturating_sub(ordinary);
        let room = match side {
            SessionSide::Gateway => share_room,
            SessionSide::Outbound => share_room.min(ordinary_room),
            SessionSide::Inbound => share_room
                .min(ordinary_room)
                .min(inbound_sessions_share(ordinary_share).saturating_sub(self.inbound)),
        };
        usize::try_from(room / cost.max(1)).unwrap_or(usize::MAX)
    }

    fn side_mut(&mut self, side: SessionSide) -> &mut u64 {
        match side {
            SessionSide::Inbound => &mut self.inbound,
            SessionSide::Outbound => &mut self.outbound,
            SessionSide::Gateway => &mut self.gateways,
        }
    }
}

/// One live connection's charge in the [`SessionLedger`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FundedConnection {
    /// The node the connection reached, if it proved one.
    pub node: Option<NodeId>,
    /// Which side dialed the connection.
    pub direction: ServicePeerDirection,
    /// The side its charge sits on now.
    pub side: SessionSide,
    /// The bytes it charged.
    pub charged: u64,
}

/// `Consumer::Sessions`' direction ledger, with each live connection whose
/// charge makes it up (`02 §8` rule 1).
///
/// A connection's side follows the preferred gateway set. When the set
/// changes, [`Self::rerank`] moves each charge to its new side and never
/// refuses one, so no connection closes. Only the next admission sees the
/// moved bytes.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SessionLedger {
    directions: SessionDirections,
    connections: HashMap<ZakuraConnId, FundedConnection>,
}

impl SessionLedger {
    /// The bytes leased on each side.
    pub const fn directions(&self) -> &SessionDirections {
        &self.directions
    }

    /// The live connection `conn_id`'s charge, if it holds one.
    pub fn connection(&self, conn_id: ZakuraConnId) -> Option<&FundedConnection> {
        self.connections.get(&conn_id)
    }

    /// Sets the bytes that ordinary connections leave for the held gateway
    /// places ([`MemoryPlan::gateway_reserve`]).
    pub fn set_gateway_reserve(&mut self, bytes: u64) {
        self.directions.gateway_reserve = bytes;
    }

    /// Charges `cost` bytes for connection `conn_id` if
    /// [`SessionDirections::admits`] allows them on its side: a preferred
    /// gateway's when `gateway` is set, its direction's otherwise.
    pub fn try_fund(
        &mut self,
        conn_id: ZakuraConnId,
        node: Option<NodeId>,
        direction: ServicePeerDirection,
        gateway: bool,
        cost: u64,
        sessions_share: u64,
    ) -> bool {
        debug_assert!(
            !self.connections.contains_key(&conn_id),
            "a connection is funded once"
        );
        let side = SessionSide::new(direction, gateway);
        if !self.directions.try_charge(side, cost, sessions_share) {
            return false;
        }
        self.connections.insert(
            conn_id,
            FundedConnection {
                node,
                direction,
                side,
                charged: cost,
            },
        );
        true
    }

    /// Returns connection `conn_id`'s charge from the side it sits on now.
    /// Later calls do nothing.
    pub fn release(&mut self, conn_id: ZakuraConnId) {
        if let Some(funded) = self.connections.remove(&conn_id) {
            self.directions.release(funded.side, funded.charged);
        }
    }

    /// Moves each live connection's charge to the side that `is_gateway`
    /// gives it now. A moved charge may leave its new side over what
    /// [`SessionDirections::admits`] would allow, which only refuses later
    /// connections there.
    pub fn rerank(&mut self, is_gateway: impl Fn(&NodeId) -> bool) {
        for funded in self.connections.values_mut() {
            let side = SessionSide::new(
                funded.direction,
                funded.node.as_ref().is_some_and(&is_gateway),
            );
            if side != funded.side {
                self.directions.release(funded.side, funded.charged);
                let held = self.directions.side_mut(side);
                *held = held.saturating_add(funded.charged);
                funded.side = side;
            }
        }
    }
}

/// Why a plan needs more than `B`: its terms, and the raised settings that add
/// to them (`02 §8`). [`MemoryPlan::shortfall`] carries it, and startup logs
/// it as one warning.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BudgetTooSmall {
    /// Host-to-P2P derivation breakdown (`budget`, `base`, `sidecar`, `ρ`, `B`).
    pub derivation: BudgetDerivation,
    /// Resolved P2P logical budget `B`.
    pub budget_b: u64,
    /// Minimum required bytes (`fixed + reserves + Σ bulk_floors`).
    pub required_bytes: u64,
    /// Breakdown of fixed non-leased terms.
    pub fixed: FixedTerms,
    /// Per-connection/session base costs.
    pub bases: SessionBases,
    /// Each consumer's reserve or floor, by [`Consumer::index`].
    pub floors: [u64; Consumer::COUNT],
    /// Minimum budgeted connections required for discovery + chain following.
    pub min_connections: usize,
    /// Operator settings raised above their defaults that add to a fixed
    /// term or a reserve.
    pub raised_settings: Vec<RaisedSetting>,
}

/// One operator setting above its default that a [`BudgetTooSmall`] names.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RaisedSetting {
    /// TOML setting path.
    pub setting: &'static str,
    /// Operator-configured value.
    pub configured_value: String,
    /// Default value.
    pub default_value: String,
}

impl fmt::Display for BudgetTooSmall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let derivation = &self.derivation;
        let floors_of = |consumers: &[Consumer]| {
            consumers
                .iter()
                .fold(0u64, |sum, c| sum.saturating_add(self.floors[c.index()]))
        };
        write!(
            f,
            "insufficient [memory] budget: host budget={} B, base={} B, sidecar={} B, rho={}/{}, \
             resolved P2P budget B={} B, but the minimum plan needs {} B (fixed={} B [",
            derivation.host_budget_bytes,
            derivation.base_bytes,
            derivation.sidecar_bytes,
            derivation.rho_numerator,
            derivation.rho_denominator,
            self.budget_b,
            self.required_bytes,
            self.fixed.total(),
        )?;
        write_terms(f, self.fixed.entries())?;
        write!(f, "], reserves={} B [", floors_of(&Consumer::RESERVED))?;
        write_terms(
            f,
            Consumer::RESERVED.map(|c| (c.label(), self.floors[c.index()])),
        )?;
        write!(f, "], floors={} B [", floors_of(&Consumer::BULK))?;
        for (index, consumer) in Consumer::BULK.into_iter().enumerate() {
            let separator = if index == 0 { "" } else { ", " };
            write!(
                f,
                "{separator}{}={} B",
                consumer.label(),
                self.floors[consumer.index()]
            )?;
            if consumer == Consumer::Sessions {
                write!(
                    f,
                    " ({} min conns × {} B)",
                    self.min_connections,
                    self.bases.full_connection_bytes()
                )?;
            }
        }
        write!(f, "], connection bases [t={} B", self.bases.transport_base)?;
        for (name, _, base) in self.bases.entries() {
            write!(f, ", {name}={} B", base.total())?;
        }
        f.write_str("]); ")?;
        for raised in &self.raised_settings {
            write!(
                f,
                "{} = {} adds to it (default {}); ",
                raised.setting, raised.configured_value, raised.default_value
            )?;
        }
        write!(
            f,
            "the node runs with no shared space and can hold {} B more than B; \
             raise [memory] budget or add host RAM",
            self.required_bytes.saturating_sub(self.budget_b),
        )?;
        if !self.raised_settings.is_empty() {
            f.write_str(", or lower the raised settings")?;
        }
        Ok(())
    }
}

/// Writes `terms` as `name=bytes B`, separated by commas.
fn write_terms(
    f: &mut fmt::Formatter<'_>,
    terms: impl IntoIterator<Item = (&'static str, u64)>,
) -> fmt::Result {
    for (index, (name, bytes)) in terms.into_iter().enumerate() {
        let separator = if index == 0 { "" } else { ", " };
        write!(f, "{separator}{name}={bytes} B")?;
    }
    Ok(())
}

/// Why [`MemoryPlan::size`] refused a configuration (`02 §8`).
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum MemoryPlanError {
    /// A reactor's unsolicited receive base cannot hold one maximal frame (`mem-1`).
    #[error("stream kind {kind} fails frame-cap check: {reason}")]
    InvalidFrameCap {
        /// Stream kind whose unsolicited base is too small.
        kind: u16,
        /// Validation failure description.
        reason: String,
    },
}

/// Complete, pure startup memory sizing plan (`02 §8`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryPlan {
    /// Derivation of `B` from host/configured budget (`budget`, `base`, `sidecar`, `ρ`, `B`).
    pub derivation: BudgetDerivation,
    /// Source label (`"auto"` or `"config"`).
    pub source: &'static str,
    /// Network label (`"mainnet"`, `"testnet"`, `"regtest"`).
    pub network_name: &'static str,
    /// Non-leased fixed terms.
    pub fixed: FixedTerms,
    /// Per-connection transport base `t` and per-reactor session bases `b_r`.
    pub bases: SessionBases,
    /// Embedder custom stream kinds that [`SessionBases::custom_kinds`] covers.
    pub custom_kinds: Vec<u16>,
    /// The most `Consumer::Sessions`' leases may hold: its protected share
    /// (`02 §5` rule 4), or its cap when that is lower.
    pub sessions_share: u64,
    /// Resulting pool configuration passed directly to [`MemoryPool::new`].
    pub pool_config: PoolConfig,
    /// Minimum chain-following connections funded by the sessions floor.
    pub min_connections: usize,
    /// Effective connection policy ceiling `N_cap`.
    pub connection_cap: usize,
    /// Full-reactor connections funded by the sessions consumer's protected share
    /// (`min(N_cap, sessions_share / (t + Σ b_r))`, `02 §8`).
    pub planned_full_connections: usize,
    /// Required-chain-reactor connections funded by the sessions consumer's
    /// protected share (`min(N_cap, sessions_share / (t + b_hsync + b_bsync))`).
    pub planned_required_connections: usize,
    /// Look-ahead cap: `[network.zakura.block_sync] max_reorder_lookahead_bytes`.
    pub look_ahead_cap: u64,
    /// Per-peer serving cap: one default send window plus queued serve
    /// output, lowered to serving's protected share less one largest
    /// response.
    pub serving_per_peer_cap: u64,
    /// Tx pending-bytes cap: the mempool cost limit.
    pub tx_cap: u64,
    /// The consumer caps that set legacy byte settings give. Startup warns
    /// for each one the plan raised to its consumer's floor.
    pub operator_caps: Vec<OperatorCap>,
    /// Set when the minimum plan needs more than `B`. The node then runs with
    /// no shared space `S` while every floor and reserve stays funded, so it
    /// can hold more than `B` and the pool reports the live overrun. Startup
    /// warns rather than refuses while the base constants in `draft.rs` are
    /// unmeasured.
    pub shortfall: Option<Box<BudgetTooSmall>>,
}

impl MemoryPlan {
    /// Pure, total sizing function (`02 §8`): computes the complete memory plan
    /// for logical P2P budget `budget_b`, `config`, and `network`.
    pub fn size(
        budget_b: u64,
        config: &Config,
        network: &Network,
    ) -> Result<Self, MemoryPlanError> {
        Self::size_for_node(budget_b, config, network, None, &[])
    }

    /// Like [`Self::size`], excluding `local_node_id` from the bootstrap peer
    /// count and accounting for any embedder `custom_kinds`.
    pub fn size_for_node(
        budget_b: u64,
        config: &Config,
        network: &Network,
        local_node_id: Option<NodeId>,
        custom_kinds: &[u16],
    ) -> Result<Self, MemoryPlanError> {
        let memory = &config.zakura.memory_budget;
        let shares = config.zakura.reactor_shares(network);
        validate_reactor_unsolicited_frame_caps(config, network, &shares)?;

        let terms = PlanTerms::compute(config, network, local_node_id, custom_kinds);

        let mut derivation = memory.derivation;
        derivation.p2p_budget_b = budget_b;

        let required = terms.required_bytes();
        let shortfall = (required > budget_b)
            .then(|| Box::new(terms.budget_too_small(config, network, derivation, budget_b)));

        let pool_config = terms.pool_config(budget_b);
        let sessions_protected =
            super::MemoryPoolMachine::new(pool_config).protected_share(Consumer::Sessions);
        let connections = |cost: u64| {
            usize::try_from(sessions_protected / cost.max(1))
                .unwrap_or(usize::MAX)
                .min(terms.connection_cap)
        };

        let network_name = match network.kind() {
            NetworkKind::Mainnet => "mainnet",
            NetworkKind::Testnet => "testnet",
            NetworkKind::Regtest => "regtest",
        };

        Ok(Self {
            derivation,
            source: memory.source,
            network_name,
            fixed: terms.fixed,
            bases: terms.bases,
            custom_kinds: custom_kinds.to_vec(),
            sessions_share: sessions_protected.min(terms.cap(Consumer::Sessions)),
            pool_config,
            min_connections: terms.min_connections,
            connection_cap: terms.connection_cap,
            planned_full_connections: connections(terms.bases.full_connection_bytes()),
            planned_required_connections: connections(
                terms.bases.required_chain_connection_bytes(),
            ),
            look_ahead_cap: terms.look_ahead_cap,
            serving_per_peer_cap: pool_config.serving_per_peer_cap,
            tx_cap: terms.cap(Consumer::Tx),
            operator_caps: terms.operator_caps,
            shortfall,
        })
    }

    /// Shared pool capacity `S = B - fixed - reserves - Σ bulk_floors`.
    #[inline]
    pub const fn shared_capacity(&self) -> u64 {
        self.pool_config.shared_capacity()
    }

    /// Minimum bytes required by fixed terms, reserves, and bulk floors.
    #[inline]
    pub fn required_minimum_bytes(&self) -> u64 {
        self.fixed
            .total()
            .saturating_add(self.pool_config.total_floors())
    }

    /// Consumer specification stored in this plan.
    #[inline]
    pub const fn consumer_spec(&self, consumer: Consumer) -> ConsumerSpec {
        self.pool_config.consumers[consumer.index()]
    }

    /// Consumer's weighted share of `S` (bytes above its floor).
    pub fn consumer_share_of_s(&self, consumer: Consumer) -> u64 {
        super::MemoryPoolMachine::new(self.pool_config).share_of_s(consumer)
    }

    /// Consumer's protected total (`floor + share_of_S`).
    pub fn consumer_protected_share(&self, consumer: Consumer) -> u64 {
        super::MemoryPoolMachine::new(self.pool_config).protected_share(consumer)
    }

    /// The endpoint's local limits under this plan: the configured limits with
    /// the connection cap `N_cap`, lowered to the required-chain connections
    /// the sessions share funds (`02 §8`). `Consumer::Sessions` decides how
    /// many connections memory funds below that cap.
    pub fn local_limits(&self, config: &Config) -> ZakuraLocalLimits {
        let mut limits = ZakuraLocalLimits::from_config(config);
        // No connection costs less than the required chain reactors, so
        // slots past what the share funds for them would only take
        // handshakes that admission then refuses.
        limits.max_connections = self
            .connection_cap
            .min(self.planned_required_connections)
            .max(1);
        limits
    }

    /// Bytes of the sessions share that ordinary connections leave for
    /// `hold` places held for preferred gateways: one full connection each,
    /// but never so much that the share funds fewer than `min_connections`
    /// ordinary ones.
    pub fn gateway_reserve(&self, hold: usize) -> u64 {
        let floor = self.consumer_spec(Consumer::Sessions).floor;
        (hold as u64)
            .saturating_mul(self.bases.full_connection_bytes())
            .min(self.sessions_share.saturating_sub(floor))
    }

    /// Preferred gateway places the sessions share can fund at once: whole
    /// connections in [`Self::gateway_reserve`], at most
    /// [`MAX_PREFERRED_GATEWAYS`](crate::zakura::MAX_PREFERRED_GATEWAYS).
    pub fn funded_gateway_places(&self) -> usize {
        let max = crate::zakura::MAX_PREFERRED_GATEWAYS;
        let funded = self
            .gateway_reserve(max)
            .checked_div(self.bases.full_connection_bytes())
            .unwrap_or(u64::MAX);
        // The minimum is at most `max`, a usize, so the narrowing is lossless.
        funded.min(max as u64) as usize
    }

    /// Construct a live [`MemoryPool`] sized from this plan.
    pub fn build_pool(&self) -> MemoryPool {
        MemoryPool::new(self.pool_config)
    }

    /// Publish `zakura.memory.plan_bytes{term}` startup gauges (`03 §5`).
    pub fn publish_metrics(&self) {
        let mut terms = vec![
            ("budget_b".to_owned(), self.pool_config.budget_b),
            ("fixed_total".to_owned(), self.fixed.total()),
        ];
        terms.extend(
            self.fixed
                .entries()
                .map(|(name, bytes)| (format!("fixed_{name}"), bytes)),
        );
        terms.extend(Consumer::ALL.map(|consumer| {
            let prefix = match consumer.priority() {
                Priority::Reserved => "reserve",
                Priority::Bulk => "floor",
            };
            (
                format!("{prefix}_{}", consumer.label()),
                self.consumer_spec(consumer).floor,
            )
        }));
        terms.push(("shared_s".to_owned(), self.shared_capacity()));
        terms.push(("transport_base".to_owned(), self.bases.transport_base));
        terms.extend(
            self.bases
                .entries()
                .into_iter()
                .filter(|(name, ..)| *name != CUSTOM_KINDS)
                .map(|(name, _, base)| (format!("session_{name}"), base.total())),
        );
        terms.push((
            "full_connection_base".to_owned(),
            self.bases.full_connection_bytes(),
        ));
        for (term, bytes) in terms {
            metrics::gauge!("zakura.memory.plan_bytes", "term" => term).set(bytes as f64);
        }
    }
}

impl fmt::Display for MemoryPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MemoryPlan(network={}, B={} B, fixed={} B, floors+reserves={} B, \
             propagation={} B, S={} B, t={} B, bpv1_session={} B, full_conn={} B, \
             planned_full_conns={}/{})",
            self.network_name,
            self.pool_config.budget_b,
            self.fixed.total(),
            self.pool_config.total_floors(),
            self.consumer_spec(Consumer::Propagation).floor,
            self.shared_capacity(),
            self.bases.transport_base,
            self.bases.bpv1.total(),
            self.bases.full_connection_bytes(),
            self.planned_full_connections,
            self.connection_cap,
        )
    }
}

/// Every term [`MemoryPlan::size_for_node`] derives from one config (`02 §4`,
/// `02 §8`).
#[derive(Clone, Debug)]
struct PlanTerms {
    connection_cap: usize,
    min_connections: usize,
    fixed: FixedTerms,
    bases: SessionBases,
    /// Each consumer's floor and cap, by [`Consumer::index`].
    consumers: [ConsumerSpec; Consumer::COUNT],
    look_ahead_cap: u64,
    /// The larger of the largest served block response and header page.
    largest_serving_response: u64,
    serving_per_peer_cap: u64,
    operator_caps: Vec<OperatorCap>,
}

/// A bulk consumer's cap that an operator's legacy byte setting sets (`02
/// §8`). Where several set one consumer's cap, the smallest applies.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperatorCap {
    /// TOML setting path.
    pub setting: &'static str,
    /// The consumer the setting caps.
    pub consumer: Consumer,
    /// The value the operator set.
    pub configured: u64,
    /// The cap the setting gives: the set value, raised to the consumer's
    /// floor.
    pub cap: u64,
}

impl OperatorCap {
    /// Whether the plan raised the set value to the consumer's floor.
    pub const fn raised(&self) -> bool {
        self.cap > self.configured
    }
}

/// The consumer caps that `config`'s set legacy byte settings give, each
/// raised to its consumer's floor: `node_serve_output_bytes` caps
/// `Consumer::Serving`, and `max_inflight_block_bytes` caps
/// `Consumer::BlockSync`. Neither brings back a static node gate (#1888).
fn operator_caps(config: &Config, floor_block_sync: u64, floor_serving: u64) -> Vec<OperatorCap> {
    let zakura = &config.zakura;
    [
        (
            "[network.zakura.block_sync] node_serve_output_bytes",
            zakura.block_sync.node_serve_output_bytes,
            Consumer::Serving,
            floor_serving,
        ),
        (
            "[network.zakura.header_sync] node_serve_output_bytes",
            zakura.header_sync.node_serve_output_bytes,
            Consumer::Serving,
            floor_serving,
        ),
        (
            "[network.zakura.block_sync] max_inflight_block_bytes",
            zakura.block_sync.max_inflight_block_bytes,
            Consumer::BlockSync,
            floor_block_sync,
        ),
    ]
    .into_iter()
    .filter_map(|(setting, configured, consumer, floor)| {
        configured.map(|configured| OperatorCap {
            setting,
            consumer,
            configured,
            cap: configured.max(floor),
        })
    })
    .collect()
}

impl PlanTerms {
    fn compute(
        config: &Config,
        network: &Network,
        local_node_id: Option<NodeId>,
        custom_kinds: &[u16],
    ) -> Self {
        let memory = &config.zakura.memory_budget;
        let shares = config.zakura.reactor_shares(network);

        let connection_cap = config.zakura.effective_max_connections();
        let bootstrap_peers =
            remote_bootstrap_peer_count(&config.zakura.bootstrap_peers, local_node_id);
        let min_connections = min_budgeted_connections(bootstrap_peers).min(connection_cap);
        // Preferred gateways connect above `N_cap`, so the caps that scale
        // with connections count their held places too.
        let admitted_cap = connection_cap.saturating_add(super::super::MAX_PREFERRED_GATEWAYS);

        let bound_sockets = config.zakura.bound_socket_count();
        let handshakes_count =
            u64::try_from(config.zakura.max_pending_handshakes.max(1)).unwrap_or(u64::MAX);
        let handshake_cost = shares
            .control_receive_bytes
            .saturating_add(config.zakura.handshake_send_window_bytes());

        let largest_header_page = header_sync_v9::largest_header_page_bytes(network);
        let state_reads = memory
            .read_result_byte_limit
            .unwrap_or_else(|| derived_read_result_byte_limit(config, network))
            .saturating_add(memory.state_read_parser_bytes);

        let legacy_tcp_ingress = if config.p2p_stack.resolve(network) == P2pStack::Dual {
            config.tcp_ingress_bound_bytes()
        } else {
            0
        };

        let fixed = FixedTerms {
            socket_queues: bound_sockets.saturating_mul(SOCKET_DATAGRAM_QUEUE_BYTES),
            incoming_buffers: bound_sockets
                .saturating_mul(config.zakura.quic.incoming_buffer_total_bytes),
            handshakes: handshakes_count.saturating_mul(handshake_cost),
            header_chain: zakura_header_chain::RETAINED_HEADER_MEMORY_ENVELOPE_V1_BYTES,
            discovery_tables: DISCOVERY_TABLES_FIXED_BYTES,
            tx_relay_maps: if config.zakura.tx_relay.enabled {
                TX_RELAY_MAPS_FIXED_BYTES
            } else {
                0
            },
            state_reads,
            mempool_pool: memory.mempool_tx_cost_limit,
            legacy_tcp_ingress,
        };

        // Per-connection transport base `t` and per-reactor session bases `b_r` (`02 §8`).
        let header_sync_budget = header_sync_v9::budget(network);
        let block_sync_budget = super::super::block_sync_reactor_budget(
            config.zakura.block_sync.bbr_max_cwnd_bytes,
            config.zakura.block_sync.floor_bypass_slots,
        )
        .unwrap_or(BLOCK_SYNC_REACTOR_BUDGET);

        let custom_kinds_receive = custom_kinds
            .iter()
            .map(|&kind| shares.share(kind).receive.unsolicited)
            .fold(0u64, u64::saturating_add);

        let bases = SessionBases {
            transport_base: shares
                .control_receive_bytes
                .saturating_add(BASE_SEND_WINDOW_BYTES)
                .saturating_add(DISCOVERY_BUDGET.receive.unsolicited),
            header_sync: ReactorBase {
                receive: header_sync_budget.receive.unsolicited,
                session: largest_header_page,
            },
            // Serving leases each response it queues, so the base holds only
            // the per-session bookkeeping slot, not a served block.
            block_sync: ReactorBase {
                receive: block_sync_budget.receive.unsolicited,
                session: BLOCK_SYNC_SESSION_BOOKKEEPING_BYTES,
            },
            tx_relay: if config.zakura.tx_relay.enabled {
                ReactorBase {
                    receive: TX_RELAY_DATA_BUDGET
                        .receive
                        .unsolicited
                        .saturating_add(TX_RELAY_STATE_BUDGET.receive.unsolicited),
                    session: SESSION_HELD_OUTPUT_BYTES,
                }
            } else {
                ReactorBase::default()
            },
            bpv1: if config.zakura.bpv1.enabled {
                let base = Bpv1SessionBase::new(&config.zakura.bpv1);
                ReactorBase {
                    receive: base.receive,
                    session: base.session,
                }
            } else {
                ReactorBase::default()
            },
            custom_kinds: ReactorBase {
                receive: custom_kinds_receive,
                session: 0,
            },
        };

        // Bulk consumers (`Priority::Bulk`, `02 §4` & `02 §8`).
        let floor_block_sync = DEFAULT_BS_BBR_MIN_CWND_BYTES;
        let look_ahead_cap = config
            .zakura
            .block_sync
            .max_reorder_lookahead_bytes
            .max(floor_block_sync);
        let block_sync_inflight_cap =
            (admitted_cap as u64).saturating_mul(config.zakura.block_sync.bbr_max_cwnd_bytes);

        // Serving queues block responses and header pages. Its floor holds
        // two of the larger even when `S` is 0: one that a peer that stops
        // reading may hold, and one that the other peers share
        // (`Self::pool_config`).
        let largest_serving_response = LARGEST_SERVED_BLOCK_RESPONSE_BYTES.max(largest_header_page);
        let floor_serving = largest_serving_response.saturating_mul(2);
        let serving_per_peer_cap = DEFAULT_ZAKURA_SEND_WINDOW
            .saturating_add(SERVE_PEER_OUTPUT_BYTES)
            .max(largest_serving_response);

        // A legacy byte setting the operator set caps its consumer instead
        // of the derived cap (`02 §8`: operator overrides win).
        let operator_caps = operator_caps(config, floor_block_sync, floor_serving);
        let operator_cap = |consumer| {
            operator_caps
                .iter()
                .filter(|cap| cap.consumer == consumer)
                .map(|cap| cap.cap)
                .min()
        };
        let cap_block_sync = operator_cap(Consumer::BlockSync)
            .unwrap_or_else(|| block_sync_inflight_cap.saturating_add(look_ahead_cap));
        let cap_serving = operator_cap(Consumer::Serving)
            .unwrap_or_else(|| (admitted_cap as u64).saturating_mul(serving_per_peer_cap));

        // The floor funds `min_connections` connections that each run every
        // reactor, because admission funds every reactor a peer supports
        // together (`02 §8` rules 3 and 4). Reactor caps and `N_cap` are
        // ceilings, not reservations, so they never raise the floor.
        let floor_sessions = (min_connections as u64).saturating_mul(bases.full_connection_bytes());
        // Admission charges every negotiated reactor's whole base, whatever
        // the reactor caps, so the cap counts every admitted connection at
        // the full cost too (`SessionBases::connection_cost`). Widening usize
        // to u64 is lossless on supported targets.
        let cap_sessions = (admitted_cap as u64).saturating_mul(bases.full_connection_bytes());

        // A fixed Tx budget keeps block sync independent of relay retries.
        let tx_cap = memory.mempool_tx_cost_limit.max(body_lease(MAX_TX_BYTES));

        // Reserved consumers (`Priority::Reserved`, `floor == cap`, `02 §4`).
        let reserve_propagation = if config.zakura.bpv1.enabled {
            PropagationReserve::new(&config.zakura.bpv1, NODE_PROFILE, memory.coding_threads)
                .total()
        } else {
            PROPAGATION_RESERVE_BYTES
        };
        let reserve_consensus = consensus_reserve(config, network);
        let mut consumers = [ConsumerSpec::default(); Consumer::COUNT];
        for (consumer, floor, cap) in [
            (
                Consumer::Control,
                discovery_serving_output_bytes(admitted_cap),
                0,
            ),
            (Consumer::Propagation, reserve_propagation, 0),
            (Consumer::Consensus, reserve_consensus, 0),
            (Consumer::BlockSync, floor_block_sync, cap_block_sync),
            (Consumer::Serving, floor_serving, cap_serving),
            (Consumer::Sessions, floor_sessions, cap_sessions),
            (Consumer::Tx, tx_cap, tx_cap),
        ] {
            consumers[consumer.index()] = match consumer.priority() {
                Priority::Reserved => ConsumerSpec::reserved(floor),
                Priority::Bulk => ConsumerSpec::bulk(floor, cap, 0),
            };
        }

        Self {
            connection_cap,
            min_connections,
            fixed,
            bases,
            consumers,
            look_ahead_cap,
            largest_serving_response,
            serving_per_peer_cap,
            operator_caps,
        }
    }

    const fn cap(&self, consumer: Consumer) -> u64 {
        self.consumers[consumer.index()].cap
    }

    /// `fixed + reserves + Σ floors`, which must fit in `B` (`02 §8`).
    fn required_bytes(&self) -> u64 {
        self.consumers
            .iter()
            .fold(self.fixed.total(), |total, spec| {
                total.saturating_add(spec.floor)
            })
    }

    /// The pool these terms size under `budget_b`. The bulk consumers share
    /// `S` equally, and the reserved ones take no share.
    ///
    /// One serving peer holds at most serving's protected share less one
    /// largest response. One peer that stops reading therefore leaves room
    /// for another peer's response, even when the plan gives serving only
    /// its floor.
    fn pool_config(&self, budget_b: u64) -> PoolConfig {
        let pool = Consumer::ALL.into_iter().fold(
            PoolConfig::new(budget_b, self.fixed.total()),
            |pool, consumer| {
                let ConsumerSpec { floor, cap, .. } = self.consumers[consumer.index()];
                let weight = u64::from(consumer.priority() == Priority::Bulk);
                pool.with_consumer(consumer, ConsumerSpec::bulk(floor, cap, weight))
            },
        );
        let serving = super::MemoryPoolMachine::new(pool).protected_share(Consumer::Serving);
        pool.with_serving_per_peer_cap(
            self.serving_per_peer_cap
                .min(serving.saturating_sub(self.largest_serving_response)),
        )
    }

    /// Why these terms need more than `budget_b`.
    fn budget_too_small(
        &self,
        config: &Config,
        network: &Network,
        derivation: BudgetDerivation,
        budget_b: u64,
    ) -> BudgetTooSmall {
        BudgetTooSmall {
            derivation,
            budget_b,
            required_bytes: self.required_bytes(),
            fixed: self.fixed,
            bases: self.bases,
            floors: self.consumers.map(|spec| spec.floor),
            min_connections: self.min_connections,
            raised_settings: raised_settings(config, network),
        }
    }
}

/// The `Consumer::Consensus` reserve: the most the commit window holds
/// (`block_sync::CommitWindow`). Below the last checkpoint the window holds
/// one checkpoint range, and above it the semantic window, which the decoded
/// submission bound sizes.
fn consensus_reserve(config: &Config, network: &Network) -> u64 {
    configured_checkpoint_range_charge(config, network)
        .unwrap_or(WORST_CHECKPOINT_RANGE_CHARGE_BYTES)
        .max(BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES)
}

/// Admission's charge for the widest range of `network`'s checkpoint list,
/// or `None` when the checkpoint generator made the list.
///
/// The generator closes a range at `MAX_CHECKPOINT_BYTE_COUNT`, so a range
/// of the Mainnet or Testnet list charges at most
/// `WORST_CHECKPOINT_RANGE_CHARGE_BYTES`. A configured list has no byte
/// bound, so every height of its widest range may hold a maximal block.
/// Block sync submits at most `submitted_apply_limit` bodies at once, and a
/// wider range never commits, so the charge counts at most that many heights.
fn configured_checkpoint_range_charge(config: &Config, network: &Network) -> Option<u64> {
    let checkpoints = match network {
        Network::Mainnet => return None,
        // A Testnet configured with `checkpoints = true` shares the built-in
        // list, and `Arc` equality compares the pointers first.
        Network::Testnet(params)
            if params.checkpoints() == TestnetParameters::default().checkpoints() =>
        {
            return None
        }
        Network::Testnet(params) => params.checkpoints(),
    };
    let widest = checkpoints
        .iter()
        .zip(checkpoints.iter().skip(1))
        .map(|((low, _), (high, _))| high.0.saturating_sub(low.0))
        .max()
        .unwrap_or(0);
    let submitted =
        u64::try_from(config.zakura.block_sync.submitted_apply_limit()).unwrap_or(u64::MAX);
    Some(
        u64::from(widest)
            .min(submitted)
            .saturating_mul(ADMISSION_CHARGE_PER_MAX_BLOCK),
    )
}

/// The settings in `config` above their defaults that add to a fixed term or
/// a reserve. With BPv1 on, its part buffer, its concurrent blocks and its
/// decode workers size the `Propagation` reserve ([`PropagationReserve`]). A
/// configured checkpoint list sizes the `Consensus` reserve
/// ([`consensus_reserve`]).
fn raised_settings(config: &Config, network: &Network) -> Vec<RaisedSetting> {
    let zakura = &config.zakura;
    let memory = &zakura.memory_budget;
    let default_quic = zakura_quic::QuicConfig::default();
    let default_bpv1 = ZakuraBpv1Config::default();
    let bytes = |bytes: u64| ByteSize(bytes).to_string();
    let derived_reads = derived_read_result_byte_limit(config, network);
    let mut raised = Vec::new();
    let mut push = |setting, configured_value, default_value| {
        raised.push(RaisedSetting {
            setting,
            configured_value,
            default_value,
        });
    };
    if zakura.max_pending_handshakes > DEFAULT_ZAKURA_MAX_PENDING_HANDSHAKES {
        push(
            "[network.zakura] max_pending_handshakes",
            zakura.max_pending_handshakes.to_string(),
            DEFAULT_ZAKURA_MAX_PENDING_HANDSHAKES.to_string(),
        );
    }
    if zakura.quic.incoming_buffer_total_bytes > default_quic.incoming_buffer_total_bytes {
        push(
            "[network.zakura.quic] incoming_buffer_total_bytes",
            bytes(zakura.quic.incoming_buffer_total_bytes),
            bytes(default_quic.incoming_buffer_total_bytes),
        );
    }
    if zakura.quic.receive_window() > DEFAULT_ZAKURA_RECEIVE_WINDOW {
        push(
            "[network.zakura.quic] receive_window_bytes",
            bytes(u64::from(zakura.quic.receive_window())),
            bytes(u64::from(DEFAULT_ZAKURA_RECEIVE_WINDOW)),
        );
    }
    if zakura.quic.send_window_bytes > DEFAULT_ZAKURA_SEND_WINDOW {
        push(
            "[network.zakura.quic] send_window_bytes",
            bytes(zakura.quic.send_window_bytes),
            bytes(DEFAULT_ZAKURA_SEND_WINDOW),
        );
    }
    if memory.mempool_tx_cost_limit > DEFAULT_MEMPOOL_TX_COST_LIMIT_BYTES {
        push(
            "[mempool] tx_cost_limit",
            bytes(memory.mempool_tx_cost_limit),
            bytes(DEFAULT_MEMPOOL_TX_COST_LIMIT_BYTES),
        );
    }
    if let Some(limit) = memory
        .read_result_byte_limit
        .filter(|&limit| limit > derived_reads)
    {
        push(
            "[state] read_result_byte_limit",
            bytes(limit),
            bytes(derived_reads),
        );
    }
    let bpv1 = &zakura.bpv1;
    if bpv1.enabled && bpv1.part_retention_budget_bytes > default_bpv1.part_retention_budget_bytes {
        push(
            "[network.zakura.bpv1] part_retention_budget_bytes",
            bytes(bpv1.part_retention_budget_bytes),
            bytes(default_bpv1.part_retention_budget_bytes),
        );
    }
    if bpv1.enabled && bpv1.max_concurrent_blocks > default_bpv1.max_concurrent_blocks {
        push(
            "[network.zakura.bpv1] max_concurrent_blocks",
            bpv1.max_concurrent_blocks.to_string(),
            default_bpv1.max_concurrent_blocks.to_string(),
        );
    }
    if bpv1.enabled && bpv1.decode_concurrency > default_bpv1.decode_concurrency {
        push(
            "[network.zakura.bpv1] decode_concurrency",
            bpv1.decode_concurrency.to_string(),
            default_bpv1.decode_concurrency.to_string(),
        );
    }
    let generated_reserve =
        WORST_CHECKPOINT_RANGE_CHARGE_BYTES.max(BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES);
    let reserve = consensus_reserve(config, network);
    if reserve > generated_reserve {
        push(
            "[network] network checkpoints",
            format!("a configured list ({} reserved)", bytes(reserve)),
            format!("a generated list, {} reserved", bytes(generated_reserve)),
        );
    }
    raised
}

/// Verify that every native reactor passes `check_frame_cap` using its
/// unsolicited receive base alone (`02 §3`, `mem-1`).
fn validate_reactor_unsolicited_frame_caps(
    config: &Config,
    network: &Network,
    shares: &crate::zakura::ReactorShares,
) -> Result<(), MemoryPlanError> {
    use crate::zakura::{
        block_sync::BLOCK_SYNC_SERVICE_STREAMS, discovery::DISCOVERY_SERVICE_STREAMS,
        header_sync::v9 as hs_v9, tx_relay::wire::TX_RELAY_STREAMS,
    };

    let check_streams = |streams: &[crate::zakura::Stream]| -> Result<(), MemoryPlanError> {
        for stream in streams {
            let budget = shares.share(stream.kind);
            if let Err(err) = budget.check_frame_cap(stream.frame_cap) {
                return Err(MemoryPlanError::InvalidFrameCap {
                    kind: stream.kind,
                    reason: err.to_string(),
                });
            }
        }
        Ok(())
    };

    check_streams(&DISCOVERY_SERVICE_STREAMS)?;
    check_streams(hs_v9::layout(network))?;
    check_streams(&BLOCK_SYNC_SERVICE_STREAMS)?;
    if config.zakura.tx_relay.enabled {
        check_streams(&TX_RELAY_STREAMS)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zakura::memory::draft::derive_p2p_budget;

    const GIB: u64 = 1024 * MIB;

    fn bases() -> SessionBases {
        let base = |receive, session| ReactorBase { receive, session };
        SessionBases {
            transport_base: 320 * KIB,
            header_sync: base(256 * KIB, 256 * KIB),
            block_sync: base(MIB, 4 * KIB),
            tx_relay: base(64 * KIB, 32 * KIB),
            bpv1: base(512 * KIB, 96 * KIB),
            custom_kinds: base(256 * KIB, 0),
        }
    }

    const KIB: u64 = 1024;

    /// The P2P budget `B` that `host_budget_bytes` derives without a sidecar.
    fn host_b(host_budget_bytes: u64) -> u64 {
        derive_p2p_budget(host_budget_bytes, false).p2p_budget_b
    }

    /// A Zakura-only config on `network`.
    fn zakura_cfg(network: &Network) -> Config {
        Config {
            network: network.clone(),
            p2p_stack: P2pStack::Zakura,
            ..Config::default()
        }
    }

    /// The smallest `B` that `config` starts on Mainnet.
    fn minimum(config: &Config) -> u64 {
        MemoryPlan::size(256 * GIB, config, &Network::Mainnet)
            .expect("256 GiB fits")
            .required_minimum_bytes()
    }

    /// On a host that funds fewer connections than `N_cap`, the slot cap
    /// stops at what the sessions share funds, so the node doesn't complete
    /// handshakes only to refuse them at admission.
    #[test]
    fn local_limits_stop_at_the_funded_connections() {
        let config = zakura_cfg(&Network::Mainnet);
        let plan = MemoryPlan::size(host_b(16 * GIB), &config, &Network::Mainnet).expect("sizes");
        assert!(plan.planned_required_connections < plan.connection_cap);
        assert_eq!(
            plan.local_limits(&config).max_connections,
            plan.planned_required_connections
        );
        let large = MemoryPlan::size(512 * GIB, &config, &Network::Mainnet).expect("sizes");
        assert_eq!(
            large.local_limits(&config).max_connections,
            large.connection_cap
        );
    }

    /// fix-37: a negotiated reactor adds its receive and session parts at
    /// admission, an unnegotiated one adds nothing, and custom kinds count
    /// only when negotiated.
    #[test]
    fn connection_cost_charges_every_negotiated_reactor() {
        let bases = bases();
        // Every capability bit, so every reactor counts as negotiated.
        let all = u64::MAX;

        assert_eq!(
            bases.connection_cost(0, false).total(),
            bases.transport_base
        );

        let chain = ZAKURA_CAP_HEADER_SYNC | ZAKURA_CAP_BLOCK_SYNC_REGULATED;
        let cost = bases.connection_cost(chain, false);
        assert_eq!(cost.header_sync, bases.header_sync.total());
        assert_eq!(cost.block_sync, bases.block_sync.total());
        assert_eq!(cost.tx_relay, 0);
        assert_eq!(cost.bpv1, 0);
        assert_eq!(cost.custom_kinds, 0);
        assert_eq!(cost.total(), bases.required_chain_connection_bytes());

        // All stream versions share one BPv1 session.
        for mask in [
            ZAKURA_CAP_BPV1,
            ZAKURA_CAP_BPV1_SPLIT,
            ZAKURA_CAP_BPV1 | ZAKURA_CAP_BPV1_SPLIT,
            ZAKURA_CAP_BPV1_PARITY,
            ZAKURA_CAP_BPV1
                | ZAKURA_CAP_BPV1_SPLIT
                | ZAKURA_CAP_BPV1_PARITY
                | ZAKURA_CAP_BPV1_SECTIONS,
        ] {
            let cost = bases.connection_cost(chain | mask, false);
            assert_eq!(cost.bpv1, bases.bpv1.total());
            assert_eq!(
                cost.total(),
                bases.required_chain_connection_bytes() + bases.bpv1.total()
            );
        }

        let everything = bases.connection_cost(all, true);
        assert_eq!(everything.total(), bases.full_connection_bytes());
    }

    /// fix-32: inbound connections stop at three quarters of the sessions
    /// share, so the last quarter stays for dials; both directions stay within
    /// the share.
    #[test]
    fn session_directions_keep_the_dial_reserve() {
        let share = 400;
        let mut directions = SessionDirections::default();
        assert!(directions.try_charge(SessionSide::Inbound, 300, share));
        assert!(!directions.try_charge(SessionSide::Inbound, 1, share));
        assert!(directions.try_charge(SessionSide::Outbound, 100, share));
        assert!(!directions.try_charge(SessionSide::Outbound, 1, share));
        assert_eq!(directions.inbound + directions.outbound, share);

        directions.release(SessionSide::Inbound, 300);
        // Outbound connections may use the inbound part too.
        assert!(directions.try_charge(SessionSide::Outbound, 300, share));
        assert!(!directions.try_charge(SessionSide::Inbound, 1, share));
        assert_eq!(
            directions,
            SessionDirections {
                outbound: 400,
                ..SessionDirections::default()
            }
        );
    }

    /// Ordinary connections leave the gateway reserve free, as ordinary
    /// slots leave the held places, and inbound ones keep their quarter for
    /// dials out of what remains. A gateway may lease all that is left in
    /// the share, in either direction.
    #[test]
    fn session_directions_keep_the_gateway_reserve() {
        let share = 400;
        let mut directions = SessionDirections {
            gateway_reserve: 200,
            ..SessionDirections::default()
        };
        assert!(directions.try_charge(SessionSide::Inbound, 150, share));
        assert!(!directions.try_charge(SessionSide::Inbound, 1, share));
        assert!(directions.try_charge(SessionSide::Outbound, 50, share));
        assert!(!directions.try_charge(SessionSide::Outbound, 1, share));
        assert!(directions.try_charge(SessionSide::Gateway, 200, share));
        assert!(!directions.try_charge(SessionSide::Gateway, 1, share));

        // A smaller hold frees its reserve to ordinary connections, but the
        // gateways already admitted keep their bytes.
        directions.gateway_reserve = 0;
        assert!(!directions.try_charge(SessionSide::Outbound, 1, share));
        directions.release(SessionSide::Gateway, 200);
        assert!(directions.try_charge(SessionSide::Outbound, 200, share));
    }

    /// `fundable` counts the connections that `try_charge` then admits one
    /// after another, on every side and with every reserve.
    #[test]
    fn fundable_counts_the_connections_each_side_admits() {
        let share = 1_000;
        for gateway_reserve in [0, 150, 1_000] {
            for side in [
                SessionSide::Inbound,
                SessionSide::Outbound,
                SessionSide::Gateway,
            ] {
                let mut directions = SessionDirections {
                    inbound: 120,
                    outbound: 40,
                    gateways: 30,
                    gateway_reserve,
                };
                let fundable = directions.fundable(side, 70, share);
                let mut charged = 0;
                while directions.try_charge(side, 70, share) {
                    charged += 1;
                }
                assert_eq!(fundable, charged, "{side:?} with reserve {gateway_reserve}");
                assert_eq!(directions.fundable(side, 70, share), 0);
            }
        }
    }

    /// A ranking change moves each live charge to its new side, even past
    /// what that side admits, and a release returns it from there.
    #[test]
    fn rerank_moves_charges_and_release_follows_them() {
        let gateway = NodeId::from_bytes(&[7; 32]);
        let mut ledger = SessionLedger::default();
        assert!(ledger.try_fund(
            1,
            Some(gateway),
            ServicePeerDirection::Inbound,
            true,
            300,
            400
        ));
        assert!(ledger.try_fund(2, None, ServicePeerDirection::Inbound, false, 100, 400));
        assert_eq!(ledger.directions().gateways, 300);

        ledger.rerank(|_| false);
        assert_eq!(ledger.directions().gateways, 0);
        assert_eq!(ledger.directions().inbound, 400);
        assert_eq!(
            ledger.connection(1).map(|funded| funded.side),
            Some(SessionSide::Inbound)
        );

        ledger.rerank(|node| *node == gateway);
        assert_eq!(ledger.directions().gateways, 300);
        ledger.release(1);
        ledger.release(1);
        ledger.release(2);
        assert_eq!(ledger, SessionLedger::default());
    }

    /// Review 4982016539: an explicit reactor cap doesn't lower the sessions
    /// cap, because admission charges every negotiated reactor whatever the
    /// caps. The cap counts each admitted connection at the cost of every
    /// reactor, so a large host funds every connection.
    #[test]
    fn the_sessions_cap_counts_every_admitted_connection_in_full() {
        let mut config = zakura_cfg(&Network::Mainnet);
        config.zakura.bpv1.max_sessions = Some(1);
        let plan = MemoryPlan::size(512 * GIB, &config, &Network::Mainnet).expect("sizes");
        let admitted = plan.connection_cap + crate::zakura::MAX_PREFERRED_GATEWAYS;
        let connection_cost = plan.bases.connection_cost(u64::MAX, true).total();
        // Test connection counts fit in u64.
        let admitted_cost = admitted as u64 * connection_cost;
        assert_eq!(plan.consumer_spec(Consumer::Sessions).cap, admitted_cost);
        assert_eq!(plan.sessions_share, admitted_cost);
        assert_eq!(plan.planned_full_connections, plan.connection_cap);
    }

    /// Decision D3: a set `node_serve_output_bytes` caps `Consumer::Serving`
    /// and a set `max_inflight_block_bytes` caps `Consumer::BlockSync`. A
    /// value below the consumer's floor caps it at the floor, and the plan
    /// says so for startup to warn. Unset settings leave the derived caps.
    #[test]
    fn set_legacy_byte_settings_cap_their_consumers_at_or_above_the_floor() {
        let budget = 64 * GIB;
        let unset = zakura_cfg(&Network::Mainnet);
        let derived = MemoryPlan::size(budget, &unset, &Network::Mainnet).expect("sizes");
        assert!(derived.operator_caps.is_empty());

        for (consumer, set) in [
            (
                Consumer::Serving,
                (|config: &mut Config, bytes| {
                    config.zakura.block_sync.node_serve_output_bytes = Some(bytes);
                }) as fn(&mut Config, u64),
            ),
            (Consumer::Serving, |config, bytes| {
                config.zakura.header_sync.node_serve_output_bytes = Some(bytes);
            }),
            (Consumer::BlockSync, |config, bytes| {
                config.zakura.block_sync.max_inflight_block_bytes = Some(bytes);
            }),
        ] {
            let spec = derived.consumer_spec(consumer);
            let between = spec.floor + (spec.cap - spec.floor) / 2;
            for (configured, cap, raised) in [
                (between, between, false),
                (spec.floor / 2, spec.floor, true),
            ] {
                let mut config = unset.clone();
                set(&mut config, configured);
                let plan = MemoryPlan::size(budget, &config, &Network::Mainnet).expect("sizes");
                assert_eq!(plan.consumer_spec(consumer).cap, cap, "{consumer:?}");
                let [operator_cap] = plan.operator_caps.as_slice() else {
                    panic!("one set setting gives one cap");
                };
                assert_eq!(operator_cap.consumer, consumer);
                assert_eq!(operator_cap.configured, configured);
                assert_eq!(operator_cap.raised(), raised);
                for other in Consumer::BULK.into_iter().filter(|c| *c != consumer) {
                    assert_eq!(
                        plan.consumer_spec(other).cap,
                        derived.consumer_spec(other).cap,
                        "{other:?}"
                    );
                }
            }
        }

        // Both serving settings cap one consumer, and the smaller applies.
        let floor = derived.consumer_spec(Consumer::Serving).floor;
        let mut config = unset;
        config.zakura.block_sync.node_serve_output_bytes = Some(floor * 3);
        config.zakura.header_sync.node_serve_output_bytes = Some(floor * 2);
        let plan = MemoryPlan::size(budget, &config, &Network::Mainnet).expect("sizes");
        assert_eq!(plan.consumer_spec(Consumer::Serving).cap, floor * 2);
    }

    /// The reserve funds one full connection per held place, but never
    /// takes the floor that funds `min_connections` ordinary connections.
    #[test]
    fn the_gateway_reserve_keeps_the_sessions_floor() {
        let config = zakura_cfg(&Network::Mainnet);
        for budget in [8 * GIB, 16 * GIB, 64 * GIB] {
            let plan = MemoryPlan::size(budget, &config, &Network::Mainnet).expect("fits");
            let floor = plan.consumer_spec(Consumer::Sessions).floor;
            let full = plan.bases.full_connection_bytes();
            assert_eq!(plan.gateway_reserve(0), 0);
            for hold in 1..=crate::zakura::MAX_PREFERRED_GATEWAYS {
                let reserve = plan.gateway_reserve(hold);
                assert!(reserve <= hold as u64 * full, "{budget}");
                assert!(plan.sessions_share - reserve >= floor, "{budget}");
            }
        }
        let large = if MAX_BLOCK_BYTES == 128_000_000 {
            320
        } else if MAX_BLOCK_BYTES == 64_000_000 {
            160
        } else {
            64
        };
        let plan = MemoryPlan::size(large * GIB, &config, &Network::Mainnet).expect("fits");
        assert_eq!(
            plan.gateway_reserve(crate::zakura::MAX_PREFERRED_GATEWAYS),
            crate::zakura::MAX_PREFERRED_GATEWAYS as u64 * plan.bases.full_connection_bytes()
        );
    }

    /// fix-34: without a node ID every bootstrap peer is remote, as production
    /// counts them.
    #[test]
    fn size_counts_every_bootstrap_peer_without_a_node_id() {
        let config = zakura_cfg(&Network::Mainnet);
        let outsider = zakura_quic::NodeSecretKey::generate().public();
        let without_id = MemoryPlan::size(64 * GIB, &config, &Network::Mainnet).expect("fits");
        let outside_node =
            MemoryPlan::size_for_node(64 * GIB, &config, &Network::Mainnet, Some(outsider), &[])
                .expect("fits");
        assert_eq!(without_id.min_connections, outside_node.min_connections);
    }

    /// The floor counts distinct parseable bootstrap identities other than
    /// this node's own, exactly as discovery does.
    #[test]
    fn the_bootstrap_floor_counts_each_remote_identity_once() {
        use zakura_quic::NodeSecretKey;

        let ids: Vec<NodeId> = (1..=16)
            .map(|seed| NodeSecretKey::from_bytes(&[seed; 32]).public())
            .collect();
        let entry = |id: &NodeId, port: u16| format!("{id}@192.0.2.1:{port}");
        let min_connections = |bootstrap_peers: Vec<String>, local_node_id: NodeId| {
            let mut config = zakura_cfg(&Network::Mainnet);
            config.zakura.bootstrap_peers = bootstrap_peers;
            MemoryPlan::size_for_node(
                256 * GIB,
                &config,
                &Network::Mainnet,
                Some(local_node_id),
                &[],
            )
            .expect("256 GiB fits")
            .min_connections
        };
        let outsider = NodeSecretKey::from_bytes(&[99; 32]).public();
        let listed: Vec<String> = ids.iter().map(|id| entry(id, 8234)).collect();

        // 16 remote identities need 33 connections.
        assert_eq!(min_connections(listed.clone(), outsider), 33);
        // Leaving this node's own entry out lowers the floor to match discovery.
        assert_eq!(min_connections(listed, ids[0]), 31);
        // Extra addresses of one identity and unparsable entries don't count.
        let repeated = ids
            .iter()
            .flat_map(|id| [entry(id, 8234), entry(id, 8235)])
            .chain(["not a bootstrap peer".to_owned()])
            .collect();
        assert_eq!(min_connections(repeated, outsider), 33);
    }

    /// fix-35 and fix-36: a plan below its minimum runs with no shared space
    /// and names the raised settings, and an explicit connection cap keeps the
    /// base sessions floor.
    #[test]
    fn a_short_plan_names_raised_settings_and_keeps_the_floor() {
        let config = zakura_cfg(&Network::Mainnet);
        let default_minimum = minimum(&config);

        let mut raised = config.clone();
        raised.zakura.max_connections = Some(2_000);
        raised.zakura.max_pending_handshakes = 50_000;
        let plan = MemoryPlan::size(default_minimum, &raised, &Network::Mainnet).expect("sizes");
        let shortfall = plan
            .shortfall
            .as_ref()
            .expect("the raised handshakes don't fit");
        assert_eq!(plan.shared_capacity(), 0);
        assert!(shortfall
            .raised_settings
            .iter()
            .any(|raised| raised.setting == "[network.zakura] max_pending_handshakes"));

        // A lower connection cap lowers the reserves that scale with it, but
        // the sessions floor still funds `min_connections` full connections.
        let mut lowered = config.clone();
        lowered.zakura.max_connections = Some(64);
        let lowered_minimum = minimum(&lowered);
        let short =
            MemoryPlan::size(lowered_minimum - 1, &lowered, &Network::Mainnet).expect("sizes");
        assert!(short.shortfall.is_some());
        let lowered_plan =
            MemoryPlan::size(lowered_minimum, &lowered, &Network::Mainnet).expect("sizes");
        let default_plan =
            MemoryPlan::size(default_minimum, &config, &Network::Mainnet).expect("sizes");
        assert!(lowered_plan.shortfall.is_none() && default_plan.shortfall.is_none());
        assert_eq!(
            lowered_plan.consumer_spec(Consumer::Sessions).floor,
            default_plan.consumer_spec(Consumer::Sessions).floor
        );
    }

    /// F-1161: a configured checkpoint list has no byte bound, so the
    /// `Consensus` reserve funds a maximal block at every height of its
    /// widest range, up to the submission window. Generated lists keep the
    /// default reserve, and a short plan names the configured list.
    #[test]
    fn a_configured_checkpoint_list_reserves_its_widest_range() {
        use zakura_chain::{
            block,
            parameters::testnet::{ConfiguredCheckpoints, RegtestParameters},
        };

        let regtest = |heights: &[u32]| {
            let genesis = Network::new_regtest(Default::default()).genesis_hash();
            let checkpoints = std::iter::once((block::Height(0), genesis))
                .chain(heights.iter().map(|&height| {
                    // Any distinct non-null hash will do; only heights size the reserve.
                    let mut hash = [0xAB; 32];
                    hash[..4].copy_from_slice(&height.to_le_bytes());
                    (block::Height(height), block::Hash(hash))
                }))
                .collect();
            Network::new_regtest(RegtestParameters {
                checkpoints: Some(ConfiguredCheckpoints::HeightsAndHashes(checkpoints)),
                ..Default::default()
            })
        };
        // A fork with `checkpoints = true` uses the generated Testnet list.
        let fork = TestnetParameters::build()
            .with_network_name("ReserveFork")
            .expect("the name is valid")
            .with_checkpoints(ConfiguredCheckpoints::Default(true))
            .expect("the built-in list is valid")
            .to_network()
            .expect("the fork's parameters are valid");
        let reserve = |network: &Network| {
            MemoryPlan::size(256 * GIB, &zakura_cfg(network), network)
                .expect("sizes")
                .consumer_spec(Consumer::Consensus)
                .floor
        };

        for network in [
            Network::Mainnet,
            Network::new_default_testnet(),
            fork,
            Network::new_regtest(Default::default()),
        ] {
            assert_eq!(
                reserve(&network),
                default_consensus_floor(&network),
                "{network:?}"
            );
        }

        // 60 maximal blocks charge more than the decoded submission bound.
        let wide = regtest(&[10, 70]);
        assert_eq!(reserve(&wide), 60 * ADMISSION_CHARGE_PER_MAX_BLOCK);
        assert!(reserve(&wide) > BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES);
        // A range wider than the submission window never commits.
        let limit = u64::try_from(Config::default().zakura.block_sync.submitted_apply_limit())
            .expect("the default limit fits u64");
        assert_eq!(
            reserve(&regtest(&[1_000])),
            limit * ADMISSION_CHARGE_PER_MAX_BLOCK
        );

        let narrow = regtest(&[10, 20]);
        assert_eq!(
            reserve(&narrow),
            BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES.max(10 * ADMISSION_CHARGE_PER_MAX_BLOCK)
        );
        let narrow_minimum = MemoryPlan::size(256 * GIB, &zakura_cfg(&narrow), &narrow)
            .expect("sizes")
            .required_minimum_bytes();
        let shortfall = MemoryPlan::size(narrow_minimum, &zakura_cfg(&wide), &wide)
            .expect("sizes")
            .shortfall
            .expect("the wider reserve doesn't fit the narrow list's minimum");
        assert_eq!(
            shortfall
                .raised_settings
                .iter()
                .map(|raised| raised.setting)
                .collect::<Vec<_>>(),
            ["[network] network checkpoints"]
        );
    }

    /// A node with no shared space still serves a full header page, which is
    /// larger than the largest block response on Mainnet.
    #[test]
    fn serving_floor_holds_a_full_header_page_at_the_minimum() {
        use crate::zakura::memory::MemoryPoolMachine;

        let config = zakura_cfg(&Network::Mainnet);
        let page = header_sync_v9::largest_header_page_bytes(&Network::Mainnet);
        let largest = page.max(LARGEST_SERVED_BLOCK_RESPONSE_BYTES);
        let plan = MemoryPlan::size(minimum(&config), &config, &Network::Mainnet).expect("sizes");
        assert_eq!(plan.shared_capacity(), 0);
        MemoryPoolMachine::new(plan.pool_config)
            .try_lease(Consumer::Serving, largest)
            .expect("the serving floor holds the larger of a page and block response");
    }

    /// A stalled peer can hold one maximum response at the minimum budget.
    /// Another peer can still acquire a second maximum response.
    #[test]
    fn a_stalled_serving_peer_leaves_a_header_page_at_the_minimum() {
        use crate::zakura::{memory::LeaseDenied, ZakuraPeerId};

        let config = zakura_cfg(&Network::Mainnet);
        let largest = header_sync_v9::largest_header_page_bytes(&Network::Mainnet)
            .max(LARGEST_SERVED_BLOCK_RESPONSE_BYTES);
        let plan = MemoryPlan::size(minimum(&config), &config, &Network::Mainnet).expect("sizes");
        assert_eq!(plan.shared_capacity(), 0);
        let pool = plan.build_pool();
        let peer = |n| ZakuraPeerId::new(vec![n; 32]).expect("32 bytes is a valid peer id");
        let (stalled, other) = (peer(1), peer(2));

        let _held = pool
            .try_acquire_serving(&stalled, None, largest, largest)
            .expect("one peer holds one maximum response");
        assert_eq!(
            pool.try_acquire_serving(&stalled, None, largest, 1)
                .unwrap_err(),
            LeaseDenied::CapExceeded,
            "one maximum response is all one peer may hold"
        );
        let _second = pool
            .try_acquire_serving(&other, None, largest, largest)
            .expect("the serving floor holds a second maximum response");
    }

    /// One serving peer holds at most serving's protected share less one
    /// largest response (F-102). The cap binds when serving holds only its
    /// floor: under an operator cap, at the minimum plan, and below it.
    /// Hosts with enough shared capacity keep the derived per-peer cap.
    #[test]
    fn one_serving_peer_leaves_one_largest_response_for_the_others() {
        let config = zakura_cfg(&Network::Mainnet);
        let largest = header_sync_v9::largest_header_page_bytes(&Network::Mainnet)
            .max(LARGEST_SERVED_BLOCK_RESPONSE_BYTES);
        let derived = (DEFAULT_ZAKURA_SEND_WINDOW + SERVE_PEER_OUTPUT_BYTES).max(largest);
        let mut capped = config.clone();
        capped.zakura.block_sync.node_serve_output_bytes = Some(1);

        let [small, large] = if matches!(MAX_BLOCK_BYTES, 32_000_000 | 64_000_000 | 128_000_000) {
            if MAX_BLOCK_BYTES == 128_000_000 {
                [320, 384]
            } else if MAX_BLOCK_BYTES == 64_000_000 {
                [160, 192]
            } else {
                [80, 96]
            }
        } else {
            [12, 16]
        };
        for (budget, config, per_peer_cap) in [
            (host_b(small * GIB), &config, derived),
            (host_b(large * GIB), &config, derived),
            (host_b(large * GIB), &capped, largest),
            (minimum(&config), &config, largest),
            (host_b(8 * GIB), &config, largest),
        ] {
            let plan = MemoryPlan::size(budget, config, &Network::Mainnet).expect("sizes");
            assert_eq!(plan.consumer_spec(Consumer::Serving).floor, 2 * largest);
            assert_eq!(plan.serving_per_peer_cap, per_peer_cap, "B = {budget}");
            assert_eq!(plan.pool_config.serving_per_peer_cap, per_peer_cap);
            assert!(
                plan.serving_per_peer_cap + largest
                    <= plan.consumer_protected_share(Consumer::Serving)
            );
        }
    }

    /// fix-63: state reads are one fixed term, the derived read limit plus the
    /// state's parser allowance. `Dual` mode adds one legacy response.
    #[test]
    fn state_reads_count_the_derived_read_limit_and_parser_allowance() {
        let plan_for = |stack| {
            let config = Config {
                network: Network::Mainnet,
                p2p_stack: stack,
                ..Config::default()
            };
            let plan = MemoryPlan::size(256 * GIB, &config, &Network::Mainnet).expect("fits");
            assert_eq!(
                plan.fixed.state_reads,
                derived_read_result_byte_limit(&config, &Network::Mainnet)
                    + DEFAULT_STATE_READ_PARSER_BYTES
            );
            plan.fixed.state_reads
        };
        assert_eq!(
            plan_for(P2pStack::Dual) - plan_for(P2pStack::Zakura),
            READ_RESULT_BLOCKS_PER_PEER * MAX_DECODED_BLOCK_BYTES
        );
    }

    /// fix-63: an operator-set read limit above the derived one is named once
    /// the plan passes `B`; a lower one lowers the requirement.
    #[test]
    fn an_operator_read_limit_is_named_when_it_does_not_fit() {
        let config = zakura_cfg(&Network::Mainnet);
        let default_minimum = minimum(&config);

        let mut raised = config.clone();
        raised.zakura.memory_budget.read_result_byte_limit = Some(64 * GIB);
        let plan = MemoryPlan::size(default_minimum, &raised, &Network::Mainnet).expect("sizes");
        assert!(plan
            .shortfall
            .expect("the raised limit doesn't fit")
            .raised_settings
            .iter()
            .any(|raised| raised.setting == "[state] read_result_byte_limit"));

        let mut lowered = config.clone();
        lowered.zakura.memory_budget.read_result_byte_limit = Some(MAX_DECODED_BLOCK_BYTES);
        let plan = MemoryPlan::size(default_minimum, &lowered, &Network::Mainnet).expect("sizes");
        assert!(plan.shortfall.is_none());
        assert!(plan.required_minimum_bytes() < default_minimum);
    }

    /// mem-1 (`plan-fits`):
    /// Pure sweep from 256 MiB to 256 GiB on every network (Mainnet, Testnet,
    /// Regtest). Verifies:
    /// - For every accepted `B`, `fixed + reserves + floors <= B`.
    /// - `N` (both full and required connection counts) never decreases as `B` grows.
    /// - Every reactor passes `check_frame_cap`.
    /// - Below the smallest fitting `B`, the plan has no shared space and its
    ///   shortfall names `budget`, `base`, `ρ`, `B`, and every term.
    fn default_consensus_floor(network: &Network) -> u64 {
        // Default Regtest has no multi-block checkpoint range.
        if network.is_regtest() {
            BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES
        } else {
            WORST_CHECKPOINT_RANGE_CHARGE_BYTES.max(BS_MAX_DECODED_SUBMISSION_WINDOW_BYTES)
        }
    }

    #[test]
    fn mem1_plan_fits_sweep_all_networks() {
        // 64 MiB steps up to 8 GiB, 512 MiB steps up to 32 GiB, then 4 GiB
        // steps up to 256 GiB.
        let sweep_points: Vec<u64> = (256 * MIB..=8 * GIB)
            .step_by(64 * MIB as usize)
            .chain((8 * GIB + 512 * MIB..=32 * GIB).step_by(512 * MIB as usize))
            .chain((36 * GIB..=256 * GIB).step_by(4 * GIB as usize))
            .collect();

        let networks = [
            Network::Mainnet,
            Network::new_default_testnet(),
            Network::new_regtest(Default::default()),
        ];

        for network in networks {
            for (stack, tx_relay, bpv1) in [
                (P2pStack::Zakura, false, false),
                (P2pStack::Zakura, true, false),
                (P2pStack::Zakura, false, true),
                (P2pStack::Zakura, true, true),
                (P2pStack::Dual, false, false),
            ] {
                let mut config = Config {
                    network: network.clone(),
                    p2p_stack: stack,
                    ..Config::default()
                };
                config.zakura.apply_network_defaults(&network);
                config.zakura.tx_relay.enabled = tx_relay;
                config.zakura.bpv1.enabled = bpv1;

                let mut first_accepted: Option<MemoryPlan> = None;
                let mut prev_full_n = 0usize;
                let mut prev_req_n = 0usize;

                for &budget_b in &sweep_points {
                    let plan = MemoryPlan::size(budget_b, &config, &network)
                        .unwrap_or_else(|err| panic!("plan error on {network:?}: {err}"));
                    match &plan.shortfall {
                        None => {
                            assert!(
                                plan.fixed.total() + plan.pool_config.total_floors() <= budget_b,
                                "fixed + reserves + floors exceeded B for {network:?}"
                            );
                            assert_eq!(
                                plan.fixed.total()
                                    + plan.pool_config.total_floors()
                                    + plan.shared_capacity(),
                                budget_b
                            );
                            assert!(
                                plan.planned_full_connections >= prev_full_n,
                                "full N decreased as B grew on {network:?}: {} < {}",
                                plan.planned_full_connections,
                                prev_full_n
                            );
                            assert!(
                                plan.planned_required_connections >= prev_req_n,
                                "required N decreased as B grew on {network:?}: {} < {}",
                                plan.planned_required_connections,
                                prev_req_n
                            );
                            assert!(
                                plan.planned_required_connections >= plan.min_connections,
                                "required N below min_connections on {network:?}"
                            );
                            assert!(
                                plan.planned_full_connections >= plan.min_connections,
                                "full N below min_connections on {network:?}"
                            );
                            prev_full_n = plan.planned_full_connections;
                            prev_req_n = plan.planned_required_connections;
                            if first_accepted.is_none() {
                                first_accepted = Some(plan);
                            }
                        }
                        Some(shortfall) => {
                            assert!(
                                first_accepted.is_none(),
                                "plan fell short after an earlier smaller B fit on {network:?}"
                            );
                            assert!(shortfall.required_bytes > shortfall.budget_b);
                            assert_eq!(plan.shared_capacity(), 0);
                        }
                    }
                }

                let first = first_accepted.expect("plan must fit 256 GiB");
                let exact_min = first.required_minimum_bytes();
                let plan = MemoryPlan::size(exact_min, &config, &network).expect("sizes");
                assert!(
                    plan.shortfall.is_none(),
                    "exact minimum {exact_min} must fit on {network:?}"
                );
                // fix-33: the smallest accepted budget funds `min_connections`
                // connections carrying every reactor.
                assert_eq!(
                    plan.consumer_spec(Consumer::Sessions).floor,
                    plan.min_connections as u64 * plan.bases.full_connection_bytes(),
                    "{network:?} {stack:?} tx_relay={tx_relay} bpv1={bpv1}"
                );
                assert_eq!(
                    plan.consumer_spec(Consumer::Consensus).floor,
                    default_consensus_floor(&network)
                );
                let err = MemoryPlan::size(exact_min - 1, &config, &network)
                    .expect("sizes")
                    .shortfall
                    .expect("one byte below minimum falls short")
                    .to_string();
                for needle in [
                    "host budget=",
                    "base=",
                    "rho=",
                    "resolved P2P budget B=",
                    "socket_queues=",
                    "header_chain=",
                    "consensus=",
                    "sessions=",
                ] {
                    assert!(
                        err.contains(needle),
                        "shortfall message missing {needle:?}: {err}"
                    );
                }
            }
        }
    }

    /// Sanity check the Mainnet host budgets listed in `03 §2` (4, 8, 16, 32, 64 GiB)
    /// under draft Stage 0 values and D2 (chain sets minimum host), with BPv1
    /// off and on.
    #[test]
    fn mainnet_host_budget_progression_matches_d2() {
        for bpv1 in [false, true] {
            let mut config = zakura_cfg(&Network::Mainnet);
            config.zakura.bpv1.enabled = bpv1;
            host_budget_progression(&config);
        }
    }

    fn host_budget_progression(config: &Config) {
        let config = config.clone();

        // 4 GiB and 8 GiB fall short under the draft base (~4.6 GiB), the
        // connection floor and the consensus reserve (512 MiB).
        for small_gib in [4u64, 8] {
            let b = host_b(small_gib * GIB);
            let plan = MemoryPlan::size(b, &config, &Network::Mainnet).expect("sizes");
            assert!(
                plan.shortfall.is_some(),
                "{small_gib} GiB should fall short under draft values (D2)"
            );
        }

        // The private profile needs a larger budget for block responses.
        let budgets = if matches!(MAX_BLOCK_BYTES, 32_000_000 | 64_000_000 | 128_000_000) {
            let plan = MemoryPlan::size(host_b(16 * GIB), &config, &Network::Mainnet)
                .expect("the planner reports a shortfall");
            assert!(plan.shortfall.is_some());
            if MAX_BLOCK_BYTES == 128_000_000 {
                [320, 384, 512]
            } else if MAX_BLOCK_BYTES == 64_000_000 {
                [160, 192, 256]
            } else {
                [80, 96, 128]
            }
        } else {
            [16, 32, 64]
        };
        let mut prev_s = 0u64;
        let mut prev_n = 0usize;
        for host_gib in budgets {
            let b = host_b(host_gib * GIB);
            let plan = MemoryPlan::size(b, &config, &Network::Mainnet).expect("sizes");
            assert!(plan.shortfall.is_none(), "{host_gib} GiB must fit");
            let tx = plan.consumer_spec(Consumer::Tx);
            assert_eq!(tx.floor, tx.cap);
            assert_eq!(plan.consumer_share_of_s(Consumer::Tx), 0);
            assert!(plan.shared_capacity() >= prev_s);
            assert!(plan.planned_full_connections >= prev_n);
            prev_s = plan.shared_capacity();
            prev_n = plan.planned_full_connections;
        }
    }

    #[test]
    fn private_scale12_capacity() {
        if !matches!(MAX_BLOCK_BYTES, 64_000_000 | 128_000_000 | 256_000_000) {
            return;
        }
        let mut config = zakura_cfg(&Network::Mainnet);
        let z = &mut config.zakura;
        z.max_connections = Some(88);
        z.bpv1.max_sessions = Some(96);
        z.bpv1.compact_proposals = true;
        z.bpv1.compact_reuse = true;
        z.bpv1.part_retention_budget_bytes = if MAX_BLOCK_BYTES == 256_000_000 {
            2 * GIB
        } else {
            GIB
        };
        z.memory_budget.mempool_tx_cost_limit = 1_280_000_000;
        z.memory_budget.coding_threads = 8;
        z.memory_budget.read_result_byte_limit = Some(if MAX_BLOCK_BYTES == 256_000_000 {
            4 * GIB
        } else {
            2 * GIB
        });
        z.memory_budget.state_read_parser_bytes = 10 * 14 * MAX_BLOCK_BYTES;
        z.bpv1.max_concurrent_blocks = 4;
        z.quic.stream_receive_window_bytes = if MAX_BLOCK_BYTES == 64_000_000 {
            68 << 20
        } else {
            128 << 20
        };
        z.quic.send_window_bytes = if MAX_BLOCK_BYTES == 64_000_000 {
            88 << 20
        } else {
            176 << 20
        };
        if MAX_BLOCK_BYTES == 256_000_000 {
            z.quic.stream_receive_window_bytes = 256 << 20;
            z.quic.send_window_bytes = 352 << 20;
        }
        z.validate_stream_receive_window().unwrap();
        // The two halves of the balanced dial plan have 39 and 40 remote bootstrap peers.
        for count in [39, 40] {
            config.zakura.bootstrap_peers = (1..=count)
                .map(|seed| {
                    let id = zakura_quic::NodeSecretKey::from_bytes(&[seed; 32]).public();
                    format!("{id}@192.0.2.{seed}:48233")
                })
                .collect();
            let plan = MemoryPlan::size(
                host_b(match MAX_BLOCK_BYTES {
                    256_000_000 => 176 * GIB,
                    128_000_000 => 88 * GIB,
                    _ => 80 * GIB,
                }),
                &config,
                &Network::Mainnet,
            )
            .unwrap();
            eprintln!("{plan}");
            assert!(plan.shortfall.is_none() && plan.planned_full_connections >= 79);
        }
    }

    /// With BPv1 on, the `Propagation` reserve is BPv1's retained
    /// bound and each BPv1 session funds `b_bpv1`. The base send window
    /// already holds one block's BPv1 parts. With BPv1 off, every term stays
    /// as before.
    #[test]
    fn bpv1_sizes_its_reserve_session_base_and_send_window() {
        use crate::zakura::bpv1::block_push_bytes;

        let on = zakura_cfg(&Network::Mainnet);
        assert!(on.zakura.bpv1.enabled, "BPv1 is on by default");
        let mut off = on.clone();
        off.zakura.bpv1.enabled = false;
        // These plans use default state and connection limits. The fleet test
        // checks the reduced limits against its own logical budget.
        if matches!(MAX_BLOCK_BYTES, 32_000_000 | 64_000_000 | 128_000_000) {
            let small = MemoryPlan::size(host_b(16 * GIB), &on, &Network::Mainnet)
                .expect("the planner reports insufficient capacity");
            assert!(small.shortfall.is_some());
        }
        let budget_b = host_b(match MAX_BLOCK_BYTES {
            32_000_000 => 80 * GIB,
            64_000_000 => 160 * GIB,
            128_000_000 => 320 * GIB,
            4_000_000 => 32 * GIB,
            _ => 16 * GIB,
        });
        let off_plan =
            MemoryPlan::size(budget_b, &off, &Network::Mainnet).expect("host budget fits");
        let on_plan = MemoryPlan::size(budget_b, &on, &Network::Mainnet).expect("host budget fits");

        assert_eq!(
            off_plan.consumer_spec(Consumer::Propagation),
            ConsumerSpec::reserved(PROPAGATION_RESERVE_BYTES)
        );
        assert_eq!(off_plan.bases.bpv1, ReactorBase::default());
        assert_eq!(
            on_plan.consumer_spec(Consumer::Propagation),
            ConsumerSpec::reserved(
                PropagationReserve::new(
                    &on.zakura.bpv1,
                    NODE_PROFILE,
                    on.zakura.memory_budget.coding_threads
                )
                .total()
            )
        );
        let base = Bpv1SessionBase::new(&on.zakura.bpv1);
        assert_eq!(
            on_plan.bases.bpv1,
            ReactorBase {
                receive: base.receive,
                session: base.session,
            }
        );
        assert!(BASE_SEND_WINDOW_BYTES >= block_push_bytes(NODE_PROFILE));
        assert_eq!(on_plan.bases.transport_base, off_plan.bases.transport_base);
        assert!(on_plan.shortfall.is_none() && off_plan.shortfall.is_none());
    }

    /// BP-pt-2: a raised BPv1 setting that grows the `Propagation` reserve past
    /// `B` makes the plan fall short, and the shortfall names the setting and
    /// its value. A default BPv1 shortfall names none.
    #[test]
    fn a_raised_bpv1_reserve_falls_short_and_names_its_setting() {
        let mut on = zakura_cfg(&Network::Mainnet);
        on.zakura.bpv1.enabled = true;
        let budget_b = host_b(16 * GIB);
        MemoryPlan::size(budget_b, &on, &Network::Mainnet).expect("the default reserve fits");

        let refusal = |config: &Config, budget_b| {
            MemoryPlan::size(budget_b, config, &Network::Mainnet)
                .expect("sizes")
                .shortfall
                .expect("the plan falls short")
        };
        let mut part_buffer = on.clone();
        part_buffer.zakura.bpv1.part_retention_budget_bytes = 12 * GIB;
        let mut blocks = on.clone();
        blocks.zakura.bpv1.max_concurrent_blocks = 2_000;
        let mut decodes = on.clone();
        decodes.zakura.bpv1.decode_concurrency = 2_000;
        for (config, setting, value) in [
            (
                &part_buffer,
                "[network.zakura.bpv1] part_retention_budget_bytes",
                "12 GiB",
            ),
            (
                &blocks,
                "[network.zakura.bpv1] max_concurrent_blocks",
                "2000",
            ),
            (&decodes, "[network.zakura.bpv1] decode_concurrency", "2000"),
        ] {
            let refusal = refusal(config, budget_b);
            assert_eq!(
                refusal
                    .raised_settings
                    .iter()
                    .map(|raised| (raised.setting, raised.configured_value.as_str()))
                    .collect::<Vec<_>>(),
                [(setting, value)]
            );
            let message = refusal.to_string();
            assert!(
                message.contains(&format!("{setting} = {value} adds to it")),
                "{message}"
            );
        }
        assert!(refusal(&on, GIB).raised_settings.is_empty());
    }

    /// mem-14 (`overrides-warn`):
    /// - Default settings fit with no shortfall and never overrun live.
    /// - A lower connection cap fits with no shortfall.
    /// - Raised settings that push the minimum past `B` start anyway with one
    ///   shortfall naming them, `S` saturates at 0, and the pool this plan
    ///   sizes reports a live overrun. `memory::tests` checks the overrun
    ///   warning's rate limit.
    #[test]
    fn mem14_a_short_plan_starts_names_its_settings_and_overruns_live() {
        use zakura_rt::time::Instant;

        use crate::zakura::memory::MemoryPoolMachine;

        let budget = if MAX_BLOCK_BYTES == 128_000_000 {
            host_b(320 * GIB)
        } else if MAX_BLOCK_BYTES == 64_000_000 {
            host_b(160 * GIB)
        } else if MAX_BLOCK_BYTES == 32_000_000 {
            host_b(80 * GIB)
        } else {
            host_b(16 * GIB)
        };

        // 1. Default settings fit with no shortfall and never overrun live.
        let default_cfg = zakura_cfg(&Network::Mainnet);
        let default_plan =
            MemoryPlan::size(budget, &default_cfg, &Network::Mainnet).expect("sizes");
        assert!(default_plan.shortfall.is_none());
        let mut default_machine = MemoryPoolMachine::new(default_plan.pool_config);
        let now = Instant::now();
        default_machine
            .try_lease(
                Consumer::Sessions,
                default_plan.consumer_protected_share(Consumer::Sessions),
            )
            .expect("default sessions protected share fits");
        assert!(
            default_machine.check_overrun(now).is_none(),
            "default settings must never produce a live overrun"
        );

        // 2. A lower connection cap fits.
        let mut modest_cfg = default_cfg.clone();
        modest_cfg.zakura.max_connections = Some(64);
        let modest_plan = MemoryPlan::size(budget, &modest_cfg, &Network::Mainnet).expect("sizes");
        assert!(modest_plan.shortfall.is_none());

        // 3. Raised settings past B start anyway and name themselves.
        let mut overrun_cfg = default_cfg.clone();
        overrun_cfg.zakura.max_connections = Some(2_000);
        overrun_cfg.zakura.max_pending_handshakes = if MAX_BLOCK_BYTES == 128_000_000 {
            1_000_000
        } else if matches!(MAX_BLOCK_BYTES, 32_000_000 | 64_000_000) {
            500_000
        } else {
            50_000
        };
        let overrun_plan =
            MemoryPlan::size(budget, &overrun_cfg, &Network::Mainnet).expect("sizes");
        assert_eq!(
            overrun_plan.shared_capacity(),
            0,
            "S saturates at 0 so short-lived leases stay bounded by remaining B"
        );
        let shortfall = overrun_plan
            .shortfall
            .as_ref()
            .expect("raised handshakes push the minimum past B");
        assert!(shortfall
            .raised_settings
            .iter()
            .any(|raised| raised.setting == "[network.zakura] max_pending_handshakes"));

        // 4. The short plan hands the pool a live overrun.
        assert!(
            overrun_plan.fixed.total() + overrun_plan.pool_config.total_floors() > budget,
            "the raised fixed terms and floors exceed B"
        );
        let mut live_machine = MemoryPoolMachine::new(overrun_plan.pool_config);
        for consumer in Consumer::ALL {
            let floor = overrun_plan.consumer_spec(consumer).floor;
            if floor > 0 {
                live_machine
                    .try_lease(consumer, floor)
                    .expect("every consumer's floor is respected");
            }
        }
        let first = live_machine
            .check_overrun(Instant::now())
            .expect("live total above B produces an overrun warning");
        assert!(first.excess_bytes > 0);
    }
}

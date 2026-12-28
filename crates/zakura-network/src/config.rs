//! Configuration for Zakura's network communication.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    io::{self, ErrorKind, Write},
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use indexmap::IndexSet;
use rand_10::seq::SliceRandom;
use serde::{
    de::{self, value::MapAccessDeserializer, IntoDeserializer, MapAccess, Visitor},
    Deserialize, Deserializer, Serialize, Serializer,
};
use tokio::fs;
use zakura_quic::NodeSecretKey;

use tracing::Span;
use zakura_chain::{
    amount::Amount,
    common::{atomic_write, TempFile},
    parameters::{
        constants::magics,
        testnet::{
            self, ConfiguredActivationHeights, ConfiguredCheckpoints, ConfiguredFundingStreams,
            ConfiguredLockboxDisbursement, RegtestParameters,
        },
        Magic, Network, NetworkKind,
    },
    work::difficulty::U256,
};

use crate::{
    constants::{
        DEFAULT_ADVERT_DELAY, DEFAULT_ADVERT_WINDOW_FULL_BLOCK,
        DEFAULT_ADVERT_WINDOW_FULL_SIZE_BYTES, DEFAULT_ADVERT_WINDOW_SMALL_BLOCK,
        DEFAULT_ADVERT_WINDOW_SMALL_SIZE_BYTES, DEFAULT_CRAWL_NEW_PEER_INTERVAL,
        DEFAULT_MAX_CONNS_PER_IP, DEFAULT_PEERSET_INITIAL_TARGET_SIZE, DNS_LOOKUP_TIMEOUT,
        INBOUND_PEER_LIMIT_MULTIPLIER, MAX_PEER_DISK_CACHE_SIZE, OUTBOUND_PEER_LIMIT_DIVISOR,
        OUTBOUND_PEER_LIMIT_MULTIPLIER,
    },
    peer::address_is_valid_for_outbound_connections,
    protocol::external::{canonical_peer_addr, canonical_socket_addr, types::PeerServices},
    zakura::ZakuraConfig,
    BoxError, PeerSocketAddr,
};

mod block_download_score_and_hedge;
mod cache_dir;
mod tcp_warmup;
mod unconditional_peers;

#[cfg(test)]
mod tests;

pub use block_download_score_and_hedge::BlockDownloadScoreAndHedgeConfig;
pub use cache_dir::CacheDir;
pub use tcp_warmup::TcpWarmupConfig;
pub use unconditional_peers::{UnconditionalPeerName, UnconditionalPeers};

pub(crate) use cache_dir::{
    default_network_identity_dir, move_legacy_zakura_discovery_sequence_file,
    zakura_discovery_sequence_file_path,
    zakura_node_secret_key_file_path as zakura_secret_key_file_path,
};

/// A sensitive secret-key override for Zakura P2P node identity.
#[derive(Clone, Deserialize, Eq, PartialEq)]
#[serde(transparent)]
pub struct ZakuraNodeSecretKey(String);

impl ZakuraNodeSecretKey {
    /// Returns the secret-key override.
    ///
    /// Callers should only expose this value to node identity construction or
    /// controlled persistence paths.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl From<&NodeSecretKey> for ZakuraNodeSecretKey {
    fn from(key: &NodeSecretKey) -> Self {
        Self(key.to_hex())
    }
}

impl fmt::Debug for ZakuraNodeSecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ZakuraNodeSecretKey([redacted])")
    }
}

impl serde::Serialize for ZakuraNodeSecretKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str("[redacted]")
    }
}

/// An error that can occur while resolving the Zakura node secret key.
#[derive(Clone, Debug, thiserror::Error)]
pub enum ZakuraSecretKeyError {
    /// The configured `zakura_node_secret_key` is not a valid node secret key.
    #[error("configured zakura_node_secret_key is not a valid node secret key")]
    InvalidConfigured,
}

/// Why this node could get a different Zakura node ID the next time it starts.
#[derive(Debug, thiserror::Error)]
pub enum UnstableZakuraIdentityError {
    /// The configured key cannot be used.
    #[error(transparent)]
    Configured(#[from] ZakuraSecretKeyError),

    /// The key file exists but cannot be read.
    #[error("could not read the Zakura node secret key file {path:?}: {source}")]
    Unreadable {
        /// The key file.
        path: PathBuf,
        /// Why the read failed.
        #[source]
        source: io::Error,
    },

    /// The key file does not hold a node secret key.
    #[error("the Zakura node secret key file {path:?} does not hold a node secret key")]
    Unparsable {
        /// The key file.
        path: PathBuf,
    },

    /// There was no key file, and a new key could not be saved to one.
    #[error("could not save a new Zakura node secret key to {path:?}: {source}")]
    NotSaved {
        /// The key file.
        path: PathBuf,
        /// Why the write failed.
        #[source]
        source: io::Error,
    },
}

/// The number of times Zakura will retry each initial peer's DNS resolution,
/// before checking if any other initial peers have returned addresses.
///
/// After doing this number of retries of a failed single peer, Zakura will
/// check if it has enough peer addresses from other seed peers. If it has
/// enough addresses, it won't retry this peer again.
///
/// If the number of retries is `0`, other peers are checked after every successful
/// or failed DNS attempt.
const MAX_SINGLE_SEED_PEER_DNS_RETRIES: usize = 0;

/// The peer-to-peer stack Zakura runs, selected by `network.p2p_stack` in `zakurad.toml`.
///
/// [`P2pStack::Default`] is a placeholder for the configured network's binary default; it is
/// turned into one of the three real stacks by [`P2pStack::resolve`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum P2pStack {
    /// Follow the configured network's binary default, which can change between releases.
    #[default]
    Default,

    /// The legacy TCP Zcash P2P stack only.
    Legacy,

    /// The experimental native Zakura P2P v2 stack only.
    Zakura,

    /// Both stacks: mutually capable peers are upgraded to the experimental Zakura P2P v2
    /// stack, and the legacy stack stays available for peers that can't upgrade.
    Dual,
}

impl P2pStack {
    /// Resolves [`P2pStack::Default`] to the binary default for `network`, and returns every
    /// other stack unchanged.
    ///
    /// Mainnet defaults to [`P2pStack::Legacy`] until Zakura P2P v2 is proven there. Every other
    /// network defaults to [`P2pStack::Dual`], so Zakura P2P v2 gets exercised while legacy
    /// peers stay reachable.
    pub fn resolve(self, network: &Network) -> P2pStack {
        match self {
            P2pStack::Default if matches!(network, Network::Mainnet) => P2pStack::Legacy,
            P2pStack::Default => P2pStack::Dual,
            resolved => resolved,
        }
    }

    /// Returns `true` if this stack runs the legacy TCP Zcash P2P listener, dialer, and crawler.
    ///
    /// [`P2pStack::Default`] runs neither stack: resolve it with [`P2pStack::resolve`] first.
    fn runs_legacy(self) -> bool {
        matches!(self, P2pStack::Legacy | P2pStack::Dual)
    }

    /// Returns `true` if this stack runs the native Zakura P2P v2 endpoint.
    ///
    /// [`P2pStack::Default`] runs neither stack: resolve it with [`P2pStack::resolve`] first.
    fn runs_zakura(self) -> bool {
        matches!(self, P2pStack::Zakura | P2pStack::Dual)
    }
}

/// Configuration for networking code.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields, default, into = "DConfig")]
pub struct Config {
    /// The address on which this node should listen for connections.
    ///
    /// Can be `address:port` or just `address`. If there is no configured
    /// port, Zakura will use the default port for the configured `network`.
    ///
    /// `address` can be an IP address or a DNS name. DNS names are
    /// only resolved once, when Zakura starts up.
    ///
    /// By default, Zakura listens on `[::]` (all IPv6 and IPv4 addresses).
    /// This enables dual-stack support, accepting both IPv4 and IPv6 connections.
    ///
    /// If a specific listener address is configured, Zakura will advertise
    /// it to other nodes. But by default, Zakura uses an unspecified address
    /// ("\[::\]:port"), which is not advertised to other nodes.
    ///
    /// Zakura does not currently support:
    /// - [Advertising a different external IP address #1890](https://github.com/ZcashFoundation/zebra/issues/1890), or
    /// - [Auto-discovering its own external IP address #1893](https://github.com/ZcashFoundation/zebra/issues/1893).
    ///
    /// However, other Zakura instances compensate for unspecified or incorrect
    /// listener addresses by adding the external IP addresses of peers to
    /// their address books.
    pub listen_addr: SocketAddr,

    /// The external address of this node if any.
    ///
    /// Zakura binds to `listen_addr`, but this can be an internal address if the node
    /// is behind a firewall, load balancer or NAT. This field can be used to
    /// advertise a different address to peers making it possible to receive inbound
    /// connections and contribute to the P2P network from behind a firewall, load balancer, or NAT.
    pub external_addr: Option<SocketAddr>,

    /// The network to connect to.
    pub network: Network,

    /// A list of initial peers for the peerset when operating on
    /// mainnet.
    pub initial_mainnet_peers: IndexSet<String>,

    /// A list of initial peers for the peerset when operating on
    /// testnet.
    pub initial_testnet_peers: IndexSet<String>,

    /// An optional root directory for storing cached peer address data.
    ///
    /// # Configuration
    ///
    /// Set to:
    /// - `true` to read and write peer addresses to disk using the default cache path,
    /// - `false` to disable reading and writing peer addresses to disk,
    /// - `'/custom/cache/directory'` to read and write peer addresses to a custom directory.
    ///
    /// By default, all Zakura instances run by the same user will share a single peer cache.
    /// If you use a custom cache path, you might also want to change `state.cache_dir`.
    ///
    /// # Functionality
    ///
    /// The peer cache is a list of the addresses of some recently useful peers.
    ///
    /// Line order preserves measured RTT preference; unmeasured peers are shuffled.
    /// The legacy peer list stores neither RTT measurements nor connection timestamps, but
    /// cooperating endpoints can observe their relative startup dial order.
    ///
    /// Deleting or modifying the peer cache can impact your node's:
    /// - reliability: if DNS or the Zcash DNS seeders are unavailable or broken
    /// - security: if DNS is compromised with malicious peers
    ///
    /// If you delete it, Zakura will replace it with a fresh set of peers from the DNS seeders.
    ///
    /// # Defaults
    ///
    /// The default directory is platform dependent, based on
    /// [`zakura_chain::common::default_cache_dir`]:
    ///
    /// |Platform | Value                                           | Example                              |
    /// | ------- | ----------------------------------------------- | ------------------------------------ |
    /// | Linux   | `$XDG_CACHE_HOME/zakura` or `$HOME/.cache/zakura` | `/home/alice/.cache/zakura`           |
    /// | macOS   | `$HOME/Library/Caches/zakura`                    | `/Users/Alice/Library/Caches/zakura`  |
    /// | Windows | `{FOLDERID_LocalAppData}\zakura`                 | `C:\Users\Alice\AppData\Local\zakura` |
    /// | Other   | `std::env::current_dir()/cache/zakura`           | `/cache/zakura`                       |
    ///
    /// # Security
    ///
    /// If you are running Zakura with elevated permissions ("root"), create the
    /// directory for this file before running Zakura, and make sure the Zakura user
    /// account has exclusive access to that directory, and other users can't modify
    /// its parent directories.
    ///
    /// # Implementation Details
    ///
    /// Each network has a separate peer list, which is updated regularly from the current
    /// address book. These lists are stored in `network/mainnet.peers` and
    /// `network/testnet.peers` files, underneath the `cache_dir` path.
    ///
    /// Native discovery stores signed records and their dial history, including
    /// timestamps, in `network/<network>.<node_id>.zakura-discovery-book`.
    ///
    /// Previous peer lists are automatically loaded at startup, and used to populate the
    /// initial peer set and address book.
    pub cache_dir: CacheDir,

    /// The directory for long-term network identity secrets.
    ///
    /// The auto-generated Zakura iroh identity key is stored under this
    /// directory as `<network>.zakura-iroh-secret-key`. Keep this directory
    /// outside state or cache snapshot paths, or snapshots can clone the node's
    /// long-term P2P identity.
    ///
    /// The default is `~/.zakura`.
    pub identity_dir: PathBuf,

    /// An optional persistent secret key for Zakura P2P identity.
    ///
    /// This is reserved for Zakura endpoint construction. If unset, a future Zakura endpoint
    /// implementation will generate an ed25519 [`NodeSecretKey`] on first use
    /// and persist it under [`identity_dir`](Self::identity_dir), outside Zakura's
    /// cache and state directories by default.
    ///
    /// This value is not used by the legacy TCP peer set.
    pub zakura_node_secret_key: Option<ZakuraNodeSecretKey>,

    /// The peer-to-peer stack Zakura runs.
    ///
    /// | `zakura.toml` value | Stack |
    /// |---|---|
    /// | `"default"` | The configured network's binary default |
    /// | `"legacy"` | The legacy TCP Zcash P2P stack only |
    /// | `"zakura"` | The experimental native Zakura P2P v2 stack only |
    /// | `"dual"` | Both stacks, enabling experimental v2 with legacy fallback |
    ///
    /// Leave this at `"default"` so Zakura can change the per-network default during upgrades.
    /// See [`P2pStack::resolve`] for the current defaults, and [`legacy_p2p`](Self::legacy_p2p)
    /// and [`v2_p2p`](Self::v2_p2p) for the resolved stack.
    pub p2p_stack: P2pStack,

    /// Native Zakura endpoint, connection, and bootstrap settings.
    ///
    /// When [`v2_p2p`](Self::v2_p2p) is false, these settings are parsed but no iroh endpoint is
    /// started. The total intended connection budget is roughly
    /// `peerset_initial_target_size + zakura.max_connections`; tune both together.
    pub zakura: ZakuraConfig,

    /// The initial target size for the peer set.
    ///
    /// Also used to limit the number of inbound and outbound connections made by Zakura,
    /// and the size of the cached peer list.
    ///
    /// If you have a slow network connection, and Zakura is having trouble
    /// syncing, try reducing the peer set size. You can also reduce the peer
    /// set size to reduce Zakura's bandwidth usage.
    pub peerset_initial_target_size: usize,

    /// How frequently we attempt to crawl the network to discover new peer
    /// addresses.
    ///
    /// Zakura asks its connected peers for more peer addresses:
    /// - regularly, every time `crawl_new_peer_interval` elapses, and
    /// - if the peer set is busy, and there aren't any peer addresses for the
    ///   next connection attempt.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub crawl_new_peer_interval: Duration,

    /// The maximum number of legacy TCP peer connections Zakura will keep for a given IP address
    /// before it drops any additional legacy peer connections with that IP.
    ///
    /// The default and minimum value are 1.
    ///
    /// Zakura uses [`ZakuraConfig::max_connections_per_ip`] for native v2 admission.
    ///
    /// # Security
    ///
    /// Increasing this config above 1 reduces Zakura's network security.
    ///
    /// If this config is greater than 1, Zakura can initiate multiple outbound handshakes to the same
    /// IP address.
    ///
    /// This config does not currently limit the number of inbound connections that Zakura will accept
    /// from the same IP address.
    ///
    /// If Zakura makes multiple inbound or outbound connections to the same IP, they will be dropped
    /// after the handshake, but before adding them to the peer set. The total numbers of inbound and
    /// outbound connections are also limited to a multiple of `peerset_initial_target_size`.
    pub max_connections_per_ip: usize,

    /// Exposes legacy peer IP addresses in peer activity logs and structured trace files.
    /// This includes connected peers and candidate or address book entries.
    /// The `zcash.net.peers.initial` Prometheus metric also uses this setting for its
    /// `remote_ip` labels.
    ///
    /// Literal addresses supplied in the node configuration can appear in startup logs and
    /// `seed` labels regardless of this setting.
    /// If `trace_dir` is configured in `[network.zakura]`, legacy sync diagnostics can write
    /// unredacted addresses to `legacy_sync.jsonl`, and every legacy block and header request
    /// is written with its peer's address to `legacy_peer_request.jsonl`.
    ///
    /// # Security
    ///
    /// Enabling this setting reveals peer topology in logs and trace files. Restrict access
    /// to logs, trace directories, and downstream monitoring systems.
    pub expose_peer_addresses: bool,

    /// Peers that Zakura never scores or bans, and keeps connected where it can.
    ///
    /// Each entry is an IP address, such as `"192.0.2.1"`, an IP address and port, such
    /// as `"192.0.2.1:8233"` or `"[2001:db8::1]:8233"`, a DNS name and port, such as
    /// `"peer.example.com:8233"`, a DNS name and port pinned to the peer's node ID, such
    /// as `"<node id>@peer.example.com:8233"`, or a CIDR range, such as `"2001:db8::/32"`.
    /// CIDR ranges with host bits set are rejected, and a DNS name needs a port.
    /// Use this setting for peers you operate, such as your own nodes, miners, or
    /// sidecars.
    ///
    /// Zakura ignores misbehavior reports for these peers, so their
    /// misbehavior score stays at zero and Zakura never bans their IP address. Tip lag,
    /// upgrade boundaries, or bugs cannot get them banned. This also exempts them from
    /// mempool cooldowns and their disconnects.
    ///
    /// Zakura also dials every entry that names one address, and dials it again whenever
    /// no connection to that peer is open, in either direction. An entry without a port
    /// is dialed on the network's default port. A CIDR range is only dialed when it
    /// covers a single address, such as `"192.0.2.1/32"`. A dial to a peer that accepts
    /// no connections fails quietly, and each failure doubles the delay before the next
    /// dial, up to ten minutes. Zakura keeps at most `max_connections_per_ip` connections
    /// to one IP, so it does not dial further entries on that IP.
    ///
    /// Zakura dials a DNS name in the same way. It looks the name up before each dial,
    /// and never while that peer is connected, so it follows a peer that comes back at a
    /// new address. It dials one address from the answer at a time, starting with the
    /// first it can dial and moving to the next on each later attempt, so list each peer
    /// under a name of its own. The address it dialed last is treated like a listed
    /// address in everything this setting does.
    /// When a lookup fails, Zakura dials the last address again. A ban from before the
    /// name resolved to an address stays until Zakura restarts, and a mempool cooldown
    /// from before then stays until it ends. The startup dials do not wait for the first
    /// lookup, so they keep no room for a name's address.
    ///
    /// A DNS name pinned to a node ID, the 64 hex characters that `zakura.bootstrap_peers`
    /// entries start with, is dialed in the same way. While a P2P v2 connection proves
    /// that the peer holds that node ID, the IP that connection was opened from is treated
    /// like a listed address, and the peer counts as connected, wherever it is. Otherwise
    /// the name has no such address. So a changed DNS answer, or someone else at the
    /// peer's old address, gets nothing. Only a peer that upgrades to P2P v2 can prove its
    /// node ID, so Zakura closes a connection to the name's address that stays on the
    /// legacy protocol, warns, and dials the next address later. A peer that has added a
    /// key since it was pinned has a new node ID. It still proves the pinned one while it
    /// signs with the keys that ID was made from, so the pin keeps working, and Zakura
    /// warns once and asks for the new ID. A pin needs
    /// `p2p_stack = "dual"`, and Zakura refuses to start with one otherwise. Zakura warns
    /// about each DNS name without a pin when it runs both stacks.
    ///
    /// Each dialed address adds one outbound and one inbound connection slot on top of the
    /// connection limits. Zakura dials each address on an outbound slot of its own, so a
    /// full outbound peer set never blocks the dial. Its other dials leave the address the
    /// room it needs under `max_connections_per_ip`: the startup dials to seed and cached
    /// peers leave it out and count it against its IP's limit, and the crawler never
    /// dials its IP. The inbound slots are a pool that only dialed addresses
    /// can use, so a node whose other inbound slots are full still accepts a listed peer
    /// that dials it, unless connections from listed peers already fill the pool. One IP
    /// holds at most `max_connections_per_ip` of the pool's slots. A connection in the
    /// pool also skips the wait that Zakura imposes between inbound connections from one
    /// IP, so a listed peer can reconnect at once. A peer that is only in a range of
    /// several addresses gets none of this, and nor does an entry that Zakura cannot
    /// dial, such as its own listener.
    /// Zakura still applies the per-IP connection limit to these peers, and still
    /// disconnects them on protocol errors or inbound overload.
    ///
    /// Entries match legacy peer IP addresses, and only the legacy P2P stack dials them.
    /// `tx-relay` also matches them against each v2 session's address, and never
    /// charges a matching session for the transactions it supplies.
    /// An IPv4 entry also matches the IPv4-mapped IPv6 form of the same address. The
    /// default is empty.
    ///
    /// # Security
    ///
    /// Zakura never bans a listed peer, even if it sends invalid blocks or transactions.
    /// Only list peers you trust. Whoever controls a listed DNS name, or the answers this
    /// node gets for it, chooses an address that Zakura trusts in the same way, unless the
    /// name is pinned to a node ID.
    pub unconditional_peers: UnconditionalPeers,
    /// The initial peer count for full-sized or unknown-sized legacy blocks. At least 1.
    ///
    /// The count grows linearly to `advert_window_small_block` as block size falls to
    /// `advert_window_small_size_bytes`. Sidecars receive inventory immediately outside
    /// this group. All remaining peers receive inventory after the configured delay.
    ///
    /// The previous name `advert_window_min` still loads.
    ///
    /// Experimental.
    pub advert_window_full_block: usize,

    /// The initial peer count for blocks at or below `advert_window_small_size_bytes`.
    /// Must be at least `advert_window_full_block`.
    ///
    /// The previous name `advert_window_max` still loads.
    ///
    /// Experimental.
    pub advert_window_small_block: usize,

    /// The size at or below which broadcasts use the largest initial group and shortest delay.
    /// Must be below `advert_window_full_size_bytes`.
    ///
    /// Experimental.
    pub advert_window_small_size_bytes: u64,

    /// The size at or above which broadcasts use the smallest initial group and longest delay.
    /// Must exceed `advert_window_small_size_bytes`.
    ///
    /// Experimental.
    pub advert_window_full_size_bytes: u64,

    /// The delay before announcing a block to peers outside the initial group.
    ///
    /// The block size sets the initial group's size, not this delay. Each broadcast measures the
    /// delay once from its start, independently of peer requests and uploads. Zero announces to
    /// every peer immediately. Defaults to 500 ms.
    ///
    /// Delaying inventory can reduce redundant requests but does not bound concurrent body
    /// writes. The delay shares the daemon's [`crate::constants::BLOCK_GOSSIP_TIMEOUT`] budget
    /// with peer discovery and delivery tracking. A delay that exhausts that budget can prevent
    /// announcements to the remaining peers.
    ///
    /// The previous name `advert_delay_max` still loads, and applies only when `advert_delay`
    /// is unset. The previous `advert_delay_min` is ignored.
    ///
    /// Experimental.
    #[serde(with = "zakura_chain::serialization::serde_adapters::duration")]
    pub advert_delay: Duration,

    /// Whether to push relayed blocks to peers, as this node always pushes blocks it mines.
    ///
    /// A push writes the block before its `inv` to the initial group's peers that advertise
    /// [`PeerServices::NODE_BLOCK_PUSH`](crate::types::PeerServices::NODE_BLOCK_PUSH), which saves
    /// each of them the `getdata` round trip. A peer that already has the block but has not
    /// announced it still receives a full copy, so every connected node that enables this
    /// multiplies block upload bandwidth. Defaults to false.
    ///
    /// Experimental.
    pub push_relayed_blocks: bool,

    /// Settings for warming new legacy TCP connections with padded pings.
    pub tcp_warmup: TcpWarmupConfig,

    /// Settings for choosing which legacy peer to ask for an announced block.
    pub block_download_score_and_hedge: BlockDownloadScoreAndHedgeConfig,
}

impl Config {
    /// The maximum number of outbound connections that Zakura will open at the same time.
    /// When this limit is reached, Zakura stops opening outbound connections.
    ///
    /// # Security
    ///
    /// See the note at [`INBOUND_PEER_LIMIT_MULTIPLIER`].
    ///
    /// # Performance
    ///
    /// Zakura's peer set should be limited to a reasonable size,
    /// to avoid queueing too many in-flight block downloads.
    /// A large queue of in-flight block downloads can choke a
    /// constrained local network connection.
    ///
    /// We assume that Zakura nodes have at least 10 Mbps bandwidth.
    /// Therefore, a maximum-sized block can take up to 2 seconds to
    /// download. So the initial outbound peer set adds up to 100 seconds worth
    /// of blocks to the queue. If Zakura has reached its outbound peer limit,
    /// that adds an extra 100 seconds of queued blocks.
    ///
    /// But the peer set for slow nodes is typically much smaller, due to
    /// the handshake RTT timeout. And Zakura responds to inbound request
    /// overloads by dropping peer connections.
    pub fn peerset_outbound_connection_limit(&self) -> usize {
        self.peerset_initial_target_size * OUTBOUND_PEER_LIMIT_MULTIPLIER
            / OUTBOUND_PEER_LIMIT_DIVISOR
    }

    /// The maximum number of inbound connections that Zakura will accept at the same time,
    /// besides the slots of dialed unconditional peers, see
    /// [`unconditional_peer_connection_limit`](Self::unconditional_peer_connection_limit).
    /// When this limit is reached, Zakura drops new inbound connections,
    /// without handshaking on them.
    ///
    /// # Security
    ///
    /// See the note at [`INBOUND_PEER_LIMIT_MULTIPLIER`].
    pub fn peerset_inbound_connection_limit(&self) -> usize {
        self.peerset_initial_target_size * INBOUND_PEER_LIMIT_MULTIPLIER
    }

    /// The maximum number of connections that Zakura opens to stay connected to its
    /// [`unconditional_peers`](Self::unconditional_peers): one for each dialed address
    /// or DNS name.
    ///
    /// These connections are counted separately from
    /// [`peerset_outbound_connection_limit`](Self::peerset_outbound_connection_limit), so
    /// a full outbound peer set never blocks them. The inbound listener adds as many
    /// slots outside
    /// [`peerset_inbound_connection_limit`](Self::peerset_inbound_connection_limit), as a
    /// pool that only these peers can use.
    pub fn unconditional_peer_connection_limit(&self) -> usize {
        self.unconditional_peers.dial_limit()
    }

    /// The maximum number of inbound and outbound connections that Zakura will have
    /// at the same time.
    ///
    /// Each dialed unconditional peer has two slots here, one outbound and one inbound,
    /// although with the default `max_connections_per_ip` it uses one at a time.
    pub fn peerset_total_connection_limit(&self) -> usize {
        self.peerset_outbound_connection_limit()
            + self.peerset_inbound_connection_limit()
            + 2 * self.unconditional_peer_connection_limit()
    }

    /// The most bytes that TCP decoders can hold for incomplete messages across every
    /// allowed connection.
    ///
    /// This partition follows from the connection limit, because each connection's
    /// decoder holds at most one incomplete message. The decoder cannot wait for
    /// shared capacity, so the connection limit is the enforced bound. Handshaking
    /// connections have a smaller body limit, so this also covers them.
    pub fn tcp_ingress_bound_bytes(&self) -> u64 {
        // Widening usize to u64 is lossless on supported targets.
        (self.peerset_total_connection_limit() as u64)
            .saturating_mul(crate::zakura::TCP_INGRESS_BUDGET.receive_total())
    }

    /// Returns the initial seed peer hostnames for the configured network.
    pub fn initial_peer_hostnames(&self) -> IndexSet<String> {
        match &self.network {
            Network::Mainnet => self.initial_mainnet_peers.clone(),
            Network::Testnet(_params) => self.initial_testnet_peers.clone(),
        }
    }

    /// Resolve initial seed peer IP addresses, based on the configured network,
    /// and load cached peers from disk, if available.
    /// Alternates cached peers in saved RTT order with shuffled seed peers,
    /// starting with a cached peer unless the startup budget is one, in which case
    /// a seed gets the sole slot when available, even if it is also cached.
    /// With larger budgets, shared addresses keep their cache position.
    /// An exhausted list yields the rest of the other list.
    ///
    /// Loads the cache while seeds resolve. When the cache has valid peers, a
    /// restart dials them after one round of seed lookups, even if every seed
    /// lookup fails. Seed lookups only retry until they succeed when there are
    /// no valid cached peers.
    ///
    /// # Panics
    ///
    /// If a configured address is an invalid [`SocketAddr`] or DNS name.
    pub async fn initial_peers(&self) -> IndexSet<PeerSocketAddr> {
        let hostnames: HashSet<String> = self.initial_peer_hostnames().iter().cloned().collect();
        let (dns_peers, disk_peers) = futures::future::join(
            Config::resolve_peers_once(&hostnames, self.expose_peer_addresses),
            self.load_valid_peer_cache(),
        )
        .await;
        let dns_peers = if dns_peers.is_empty() && disk_peers.is_empty() {
            Config::resolve_peers(&hostnames, self.expose_peer_addresses).await
        } else {
            dns_peers
        };

        // Validate seeds before shuffling, without preferring any listening port.
        let mut valid_seeds = Vec::new();
        for addr in dns_peers {
            match address_is_valid_for_outbound_connections(addr, self.network.clone()) {
                Ok(()) => valid_seeds.push(addr),
                Err(error) => info!(
                    peer = %addr.addr_label(self.expose_peer_addresses),
                    ?error,
                    "invalid initial peer from DNS seeder or configured IP address",
                ),
            }
        }
        let mut dns_peers = valid_seeds;
        dns_peers.shuffle(&mut rand_10::rng());

        if self.network.is_regtest() {
            // Only return local peer addresses. Regtest never loads the peer cache.
            dns_peers
                .into_iter()
                .filter(PeerSocketAddr::is_localhost)
                .collect()
        } else {
            // With one slot, seed membership must survive even if a seed is cached.
            // Otherwise remove overlap so a duplicate cannot consume a seed turn.
            if self.peerset_initial_target_size != 1 {
                dns_peers.retain(|addr| !disk_peers.contains(addr));
            }
            let mut cached = disk_peers.into_iter();
            let mut seeds = dns_peers.into_iter();
            let mut initial_peers = IndexSet::new();
            loop {
                match (cached.next(), seeds.next()) {
                    (None, None) => break,
                    (cached, seed) => {
                        // A cached peer must not permanently own the only outbound slot.
                        if self.peerset_initial_target_size == 1 {
                            initial_peers.extend(seed);
                            initial_peers.extend(cached);
                        } else {
                            initial_peers.extend(cached);
                            initial_peers.extend(seed);
                        }
                    }
                }
            }
            initial_peers
        }
    }

    /// Concurrently resolves `peers` into zero or more IP addresses, with a
    /// timeout of a few seconds on each DNS request.
    ///
    /// If DNS resolution fails or times out for all peers, continues retrying
    /// until at least one peer is found.
    async fn resolve_peers(
        peers: &HashSet<String>,
        expose_peer_addresses: bool,
    ) -> HashSet<PeerSocketAddr> {
        if peers.is_empty() {
            warn!(
                "no initial peers in the network config. \
                 Hint: you must configure at least one peer IP or DNS seeder to run Zakura, \
                 give it some previously cached peer IP addresses on disk, \
                 or make sure Zakura's listener port gets inbound connections."
            );
            return HashSet::new();
        }

        loop {
            // We retry each peer individually, as well as retrying if there are
            // no peers in the combined list. DNS failures are correlated, so all
            // peers can fail DNS, leaving Zakura with a small list of custom IP
            // address peers. Individual retries avoid this issue.
            let peer_addresses = Config::resolve_peers_once(peers, expose_peer_addresses).await;

            if peer_addresses.is_empty() {
                tracing::info!(
                    ?peers,
                    ?peer_addresses,
                    "empty peer list after DNS resolution, retrying after {} seconds",
                    DNS_LOOKUP_TIMEOUT.as_secs(),
                );
                tokio::time::sleep(DNS_LOOKUP_TIMEOUT).await;
            } else {
                return peer_addresses;
            }
        }
    }

    /// Concurrently resolves `peers` into zero or more IP addresses, making one
    /// round of lookups with a timeout of a few seconds on each DNS request.
    ///
    /// Returns an empty set if every lookup fails or times out.
    async fn resolve_peers_once(
        peers: &HashSet<String>,
        expose_peer_addresses: bool,
    ) -> HashSet<PeerSocketAddr> {
        use futures::stream::StreamExt;

        peers
            .iter()
            .map(|s| {
                Config::resolve_host(s, MAX_SINGLE_SEED_PEER_DNS_RETRIES, expose_peer_addresses)
            })
            .collect::<futures::stream::FuturesUnordered<_>>()
            .concat()
            .await
    }

    /// Loads cached peers from disk, keeping only addresses valid for outbound
    /// connections on the configured network.
    ///
    /// Returns an empty set on Regtest, when the cache is disabled or missing,
    /// or when it can't be read. Read errors are logged by
    /// [`load_peer_cache`](Self::load_peer_cache).
    async fn load_valid_peer_cache(&self) -> IndexSet<PeerSocketAddr> {
        if self.network.is_regtest() {
            return IndexSet::new();
        }

        let mut disk_peers = self.load_peer_cache().await.unwrap_or_default();
        disk_peers.retain(|addr| {
            match address_is_valid_for_outbound_connections(*addr, self.network.clone()) {
                Ok(_) => true,
                Err(error) => {
                    info!(
                        peer = %addr.addr_label(self.expose_peer_addresses),
                        ?error,
                        "invalid initial peer from disk cache",
                    );
                    false
                }
            }
        });
        disk_peers
    }

    /// Resolves `host` into zero or more IP addresses, retrying up to
    /// `max_retries` times.
    ///
    /// If DNS continues to fail, returns an empty list of addresses.
    ///
    /// # Panics
    ///
    /// If a configured address is an invalid [`SocketAddr`] or DNS name.
    async fn resolve_host(
        host: &str,
        max_retries: usize,
        expose_peer_addresses: bool,
    ) -> HashSet<PeerSocketAddr> {
        for retries in 0..=max_retries {
            if let Ok(addresses) = Config::resolve_host_once(host, expose_peer_addresses).await {
                return addresses;
            }

            if retries < max_retries {
                tracing::info!(
                    ?host,
                    previous_attempts = ?(retries + 1),
                    "Waiting {DNS_LOOKUP_TIMEOUT:?} to retry seed peer DNS resolution",
                );
                tokio::time::sleep(DNS_LOOKUP_TIMEOUT).await;
            } else {
                tracing::info!(
                    ?host,
                    attempts = ?(retries + 1),
                    "Seed peer DNS resolution failed, checking for addresses from other seed peers",
                );
            }
        }

        HashSet::new()
    }

    /// Resolves `host` into zero or more IP addresses.
    ///
    /// If `host` is a DNS name, performs DNS resolution with a timeout of a few seconds.
    /// If DNS resolution fails or times out, returns an error.
    ///
    /// # Panics
    ///
    /// If a configured address is an invalid [`SocketAddr`] or DNS name.
    async fn resolve_host_once(
        host: &str,
        expose_peer_addresses: bool,
    ) -> Result<HashSet<PeerSocketAddr>, BoxError> {
        let fut = tokio::net::lookup_host(host);
        let fut = tokio::time::timeout(DNS_LOOKUP_TIMEOUT, fut);

        match fut.await {
            Ok(Ok(ip_addrs)) => {
                let ip_addrs: Vec<PeerSocketAddr> = ip_addrs.map(canonical_peer_addr).collect();

                info!(seed = ?host, remote_ip_count = ?ip_addrs.len(), "resolved seed peer IP addresses");

                for ip in &ip_addrs {
                    // Count each initial peer, recording the seed config and resolved IP address.
                    //
                    // If an IP is returned by multiple seeds,
                    // each duplicate adds 1 to the initial peer count.
                    // (But we only make one initial connection attempt to each IP.)
                    metrics::counter!(
                        "zcash.net.peers.initial",
                        "seed" => host.to_string(),
                        "remote_ip" => ip.addr_label(expose_peer_addresses)
                    )
                    .increment(1);
                }

                Ok(ip_addrs.into_iter().collect())
            }
            Ok(Err(e)) if e.kind() == ErrorKind::InvalidInput => {
                // TODO: add testnet/mainnet ports, like we do with the listener address
                panic!(
                    "Invalid peer IP address in Zakura config: addresses must have ports:\n\
                     resolving {host:?} returned {e:?}"
                );
            }
            Ok(Err(e)) => {
                tracing::info!(?host, ?e, "DNS error resolving peer IP addresses");
                Err(e.into())
            }
            Err(e) => {
                tracing::info!(?host, ?e, "DNS timeout resolving peer IP addresses");
                Err(e.into())
            }
        }
    }

    /// Returns the addresses in cache line order, keeping the first occurrence of duplicates.
    pub async fn load_peer_cache(&self) -> io::Result<IndexSet<PeerSocketAddr>> {
        let Some(peer_cache_file) = self.cache_dir.peer_cache_file_path(&self.network) else {
            return Ok(IndexSet::new());
        };

        let peer_list = match fs::read_to_string(&peer_cache_file).await {
            Ok(peer_list) => peer_list,
            Err(peer_list_error) => {
                // We expect that the cache will be missing for new Zakura installs
                if peer_list_error.kind() == ErrorKind::NotFound {
                    return Ok(IndexSet::new());
                } else {
                    info!(
                        ?peer_list_error,
                        "could not load cached peer list, using default seed peers"
                    );
                    return Err(peer_list_error);
                }
            }
        };

        // Skip and log addresses that don't parse, and automatically deduplicate using the IndexSet.
        // (These issues shouldn't happen unless users modify the file.)
        let peer_list: IndexSet<PeerSocketAddr> = peer_list
            .lines()
            .filter_map(|peer| {
                peer.parse()
                    .map_err(|peer_parse_error| {
                        info!(
                            ?peer_parse_error,
                            "invalid peer address in cached peer list, skipping"
                        );
                        peer_parse_error
                    })
                    .ok()
            })
            .collect();

        info!(
            cached_ip_count = ?peer_list.len(),
            ?peer_cache_file,
            "loaded cached peer IP addresses"
        );

        for ip in &peer_list {
            // Count each initial peer, recording the cache file and loaded IP address.
            //
            // If an IP is returned by DNS seeders and the cache,
            // each duplicate adds 1 to the initial peer count.
            // (But we only make one initial connection attempt to each IP.)
            metrics::counter!(
                "zcash.net.peers.initial",
                "cache" => peer_cache_file.display().to_string(),
                "remote_ip" => ip.addr_label(self.expose_peer_addresses)
            )
            .increment(1);
        }

        Ok(peer_list)
    }

    /// Atomically writes a new `peer_list` to the peer list cache file, if configured.
    /// Retains insertion order within the per-IP connection limit, then truncates
    /// the least-preferred tail at the cache limit.
    /// If the list is empty, keeps the previous cache file.
    ///
    /// Also creates the peer cache directory, if it doesn't already exist.
    ///
    /// Atomic writes avoid corrupting the cache if Zakura panics or crashes, or if multiple Zakura
    /// instances try to read and write the same cache file.
    #[cfg(test)]
    pub async fn update_peer_cache(&self, peer_list: IndexSet<PeerSocketAddr>) -> io::Result<()> {
        let Some(peer_cache_file) = self.cache_dir.peer_cache_file_path(&self.network) else {
            return Ok(());
        };

        if peer_list.is_empty() {
            info!(
                ?peer_cache_file,
                "cacheable peer list was empty, keeping previous cache"
            );
            return Ok(());
        }

        self.write_peer_cache(peer_list).await
    }

    /// Replaces the peer cache, including when all previous peers have been banned.
    pub(crate) async fn write_peer_cache(
        &self,
        peer_list: IndexSet<PeerSocketAddr>,
    ) -> io::Result<()> {
        let Some(peer_cache_file) = self.cache_dir.peer_cache_file_path(&self.network) else {
            return Ok(());
        };

        let mut selected_per_ip = HashMap::new();
        let selected_peers: Vec<PeerSocketAddr> = peer_list
            .iter()
            .filter(|peer| {
                let count = selected_per_ip.entry(peer.ip()).or_insert(0);
                if *count >= self.max_connections_per_ip {
                    return false;
                }
                *count += 1;
                true
            })
            .take(MAX_PEER_DISK_CACHE_SIZE)
            .copied()
            .collect();

        // Turn IP addresses into unredacted strings so they remain reconnectable.
        let peer_list: Vec<String> = selected_peers
            .iter()
            .map(|peer| peer.remove_socket_addr_privacy().to_string())
            .collect();
        // Preserve RTT preference in line order so startup dials faster peers first.
        // Make a newline-separated list
        let peer_data = peer_list.join("\n");

        // Write the peer cache file atomically so the cache is not corrupted if Zakura shuts down
        // or crashes.
        let span = Span::current();
        let write_result = tokio::task::spawn_blocking(move || {
            span.in_scope(move || atomic_write(peer_cache_file, peer_data.as_bytes()))
        })
        .await
        .expect("could not write the peer cache file")?;

        match write_result {
            Ok(peer_cache_file) => {
                info!(
                    cached_ip_count = ?peer_list.len(),
                    ?peer_cache_file,
                    "updated cached peer IP addresses"
                );

                // Count the cached peers per cache file. A per-address label would add a series
                // for every peer ever cached, and the exporter never removes them.
                metrics::counter!(
                    "zcash.net.peers.cache",
                    "cache" => peer_cache_file.display().to_string(),
                )
                .increment(
                    u64::try_from(selected_peers.len()).expect("a peer address count fits in u64"),
                );

                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Resolves the Zakura native [`NodeSecretKey`] for this node, persisting a
    /// freshly generated key on first use so the node keeps a stable
    /// [`NodeId`](zakura_quic::NodeId) across restarts.
    ///
    /// Resolution order:
    /// 1. If [`zakura_node_secret_key`](Self::zakura_node_secret_key) is configured,
    ///    it is parsed and used verbatim. An unparsable value is a hard error.
    /// 2. Otherwise, the persisted key file under
    ///    [`identity_dir`](Self::identity_dir) is loaded; when it is missing or
    ///    unreadable a fresh key is generated and written atomically with
    ///    owner-only (`0o600`) permissions, so every later startup reuses the
    ///    same identity.
    /// 3. If the key cannot be persisted, the freshly generated identity is used
    ///    ephemerally for this run.
    ///
    /// # Security
    ///
    /// The persisted key file is the node's long-term private identity. It is
    /// written outside the cache and state directories and restricted to owner
    /// read/write on Unix.
    pub fn zakura_secret_key(&self) -> Result<NodeSecretKey, ZakuraSecretKeyError> {
        if let Some(secret) = &self.zakura_node_secret_key {
            return NodeSecretKey::from_str(secret.expose_secret())
                .map_err(|_| ZakuraSecretKeyError::InvalidConfigured);
        }

        let key_file = zakura_secret_key_file_path(&self.identity_dir, &self.network);

        Ok(load_or_generate_zakura_secret_key(&key_file))
    }

    /// Pins the configured or persisted identity in this endpoint's runtime config.
    ///
    /// A gateway calls this before startup so endpoint construction uses the same key
    /// even if the identity file later becomes unavailable. A missing key is created
    /// once. An invalid configured key or an unreadable, invalid or unsavable file
    /// stops startup without replacing an existing identity.
    pub fn pin_stable_zakura_identity(&mut self) -> Result<(), UnstableZakuraIdentityError> {
        if self.zakura_node_secret_key.is_some() {
            self.zakura_secret_key()?;
            return Ok(());
        }

        let key_file = zakura_secret_key_file_path(&self.identity_dir, &self.network);
        let key = load_or_create_zakura_secret_key(&key_file, FirstKeyWrite::NoReplace)?;
        self.zakura_node_secret_key = Some(ZakuraNodeSecretKey(key.to_hex()));
        Ok(())
    }

    /// The file that holds the last discovery self-record sequence that
    /// `node_id` authored, under [`identity_dir`](Self::identity_dir).
    pub(crate) fn zakura_discovery_sequence_file(&self, node_id: &zakura_quic::NodeId) -> PathBuf {
        zakura_discovery_sequence_file_path(&self.identity_dir, &self.network, node_id)
    }

    /// Moves the sequence file an older release wrote under the node's
    /// Ed25519 `key` to [`Self::zakura_discovery_sequence_file`]'s name for
    /// `node_id`, once. A failure is logged and the node starts its sequence
    /// from the clock, as it does with no file.
    pub(crate) fn move_legacy_zakura_discovery_sequence_file(
        &self,
        key: &zakura_quic::NodeKey,
        node_id: &zakura_quic::NodeId,
    ) {
        match move_legacy_zakura_discovery_sequence_file(
            &self.identity_dir,
            &self.network,
            key,
            node_id,
        ) {
            Ok(true) => info!(
                %node_id,
                "moved the Zakura discovery sequence file to this node's new node ID"
            ),
            Ok(false) => {}
            Err(error) => warn!(
                %node_id,
                %error,
                "could not move the Zakura discovery sequence file to this node's new node ID"
            ),
        }
    }

    /// Returns `true` if Zakura should run the legacy TCP Zcash P2P listener, initial peer
    /// dialing, and peer crawler on the configured network.
    pub fn legacy_p2p(&self) -> bool {
        self.p2p_stack.resolve(&self.network).runs_legacy()
    }

    /// Returns `true` if Zakura should run the native Zakura P2P v2 endpoint on the configured
    /// network, advertise the P2P v2 service bit during the legacy Zcash handshake, and route
    /// mutually capable peers to the Zakura upgrade hook.
    pub fn v2_p2p(&self) -> bool {
        self.p2p_stack.resolve(&self.network).runs_zakura()
    }

    /// Returns the services sent in the legacy handshake for the node's own `services`: those
    /// services with [`PeerServices::NODE_P2P_V2`] set exactly when [`v2_p2p`](Self::v2_p2p) is.
    pub fn handshake_services(&self, mut services: PeerServices) -> PeerServices {
        services.remove(PeerServices::NODE_P2P_V2);
        if self.v2_p2p() {
            services |= PeerServices::NODE_P2P_V2;
        }
        services
    }

    /// Builds a network config for tests with [`p2p_stack`](Self::p2p_stack) pinned to
    /// `p2p_stack`, so the stack is never re-derived from the network's binary defaults.
    ///
    /// [`identity_dir`](Self::identity_dir) is a fresh [`test_identity_dir`], so a test
    /// endpoint never reads or overwrites a real node's identity files. Its peer
    /// cache is also isolated from other tests and the user's cache.
    ///
    /// Override other fields with struct-update syntax, e.g.
    /// `Config { network, ..Config::for_test(P2pStack::Dual) }`.
    ///
    /// # Panics
    ///
    /// If `p2p_stack` is [`P2pStack::Default`]: a test that doesn't pin its stack silently
    /// changes behaviour when the per-network defaults change.
    #[cfg(any(test, feature = "proptest-impl"))]
    pub fn for_test(p2p_stack: P2pStack) -> Config {
        assert_ne!(
            p2p_stack,
            P2pStack::Default,
            "tests must pin an explicit P2P stack",
        );

        let identity_dir = test_identity_dir();
        Config {
            p2p_stack,
            cache_dir: CacheDir::custom_path(identity_dir.join("cache")),
            identity_dir,
            zakura: ZakuraConfig {
                listen_addr: Some("127.0.0.1:0".parse().expect("valid test bind address")),
                ..ZakuraConfig::default()
            },
            ..Config::default()
        }
    }
}

/// Returns a new directory path under [`std::env::temp_dir`] for a test node's
/// identity files. The default `~/.zakura` holds a real node's identity key and
/// discovery sequence, which a test endpoint would otherwise read and overwrite.
///
/// The path is not created: the first write creates it, and it outlives the test.
#[cfg(any(test, feature = "proptest-impl"))]
pub(crate) fn test_identity_dir() -> PathBuf {
    std::env::temp_dir().join(format!(
        "zakura-test-identity-{:016x}",
        rand_10::random::<u64>()
    ))
}

/// Loads a persisted Zakura secret key from `key_file`, or generates, persists, and
/// returns a fresh key when the file is absent or cannot be parsed.
///
/// I/O failures are logged and downgraded to an ephemeral key for this run, so a
/// read-only or full cache directory never prevents the node from starting.
fn load_or_generate_zakura_secret_key(key_file: &Path) -> NodeSecretKey {
    match load_or_create_zakura_secret_key(key_file, FirstKeyWrite::AllowRenameFallback) {
        Ok(key) => return key,
        Err(error @ UnstableZakuraIdentityError::NotSaved { .. }) => {
            warn!(%error, ?key_file, "using an ephemeral Zakura identity this run");
            return NodeSecretKey::generate();
        }
        Err(UnstableZakuraIdentityError::Unparsable { .. }) => warn!(
            ?key_file,
            "ignoring unparsable Zakura node secret key file; regenerating a new identity"
        ),
        Err(UnstableZakuraIdentityError::Unreadable { source, .. }) => warn!(
            error = ?source,
            ?key_file,
            "could not read Zakura node secret key file; regenerating a new identity"
        ),
        Err(error) => warn!(
            %error,
            ?key_file,
            "could not use Zakura node secret key file; regenerating a new identity"
        ),
    }

    let secret_key = NodeSecretKey::generate();
    if let Err(error) = save_zakura_secret_key(key_file, &secret_key) {
        warn!(
            ?error,
            ?key_file,
            "could not persist Zakura node secret key; using an ephemeral identity this run"
        );
    }
    secret_key
}

/// Reads the secret key in `key_file`, or returns `None` when there is no such
/// file yet.
fn read_zakura_secret_key(
    key_file: &Path,
) -> Result<Option<NodeSecretKey>, UnstableZakuraIdentityError> {
    let contents = match std::fs::read_to_string(key_file) {
        Ok(contents) => contents,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(UnstableZakuraIdentityError::Unreadable {
                path: key_file.to_path_buf(),
                source,
            })
        }
    };

    NodeSecretKey::from_str(contents.trim())
        .map(Some)
        .map_err(|_| UnstableZakuraIdentityError::Unparsable {
            path: key_file.to_path_buf(),
        })
}

#[derive(Clone, Copy)]
enum FirstKeyWrite {
    NoReplace,
    AllowRenameFallback,
}

fn load_or_create_zakura_secret_key(
    key_file: &Path,
    first_write: FirstKeyWrite,
) -> Result<NodeSecretKey, UnstableZakuraIdentityError> {
    match read_zakura_secret_key(key_file)? {
        Some(key) => Ok(key),
        None => create_zakura_secret_key(key_file, first_write),
    }
}

/// Installs a complete owner-only key file, or loads the key another startup installed.
fn create_zakura_secret_key(
    key_file: &Path,
    first_write: FirstKeyWrite,
) -> Result<NodeSecretKey, UnstableZakuraIdentityError> {
    let key = NodeSecretKey::generate();
    if install_new_zakura_secret_key(key_file, &key, first_write).map_err(|source| {
        UnstableZakuraIdentityError::NotSaved {
            path: key_file.to_path_buf(),
            source,
        }
    })? {
        return Ok(key);
    }
    // Another startup won, or the path is a dangling link. Never replace either.
    read_zakura_secret_key(key_file)?.ok_or_else(|| UnstableZakuraIdentityError::Unreadable {
        path: key_file.to_path_buf(),
        source: io::Error::new(ErrorKind::NotFound, "the existing key file has no target"),
    })
}

/// Publishes a fully written key. Returns false if the destination already exists.
fn install_new_zakura_secret_key(
    key_file: &Path,
    key: &NodeSecretKey,
    first_write: FirstKeyWrite,
) -> io::Result<bool> {
    let dir = key_file
        .parent()
        .expect("the identity file has a parent directory");
    std::fs::create_dir_all(dir)?;
    let mut temp = TempFile::new_in(dir, ".tmp.zakura-key.")?;
    temp.as_file_mut().write_all(key.to_hex().as_bytes())?;
    temp.as_file().sync_all()?;
    let installed = match std::fs::hard_link(temp.path(), key_file) {
        Ok(()) => true,
        Err(error) if error.kind() == ErrorKind::AlreadyExists => false,
        // Ordinary nodes can still persist their key on volumes without hard links.
        Err(error)
            if matches!(first_write, FirstKeyWrite::AllowRenameFallback)
                && matches!(
                    error.kind(),
                    ErrorKind::Unsupported | ErrorKind::PermissionDenied
                ) =>
        {
            temp.persist(key_file)?;
            true
        }
        Err(error) => return Err(error),
    };
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(installed)
}

/// Atomically writes `secret_key` to `key_file` as lowercase hex and restricts
/// the file to owner-only access.
///
/// A file that was written but could not be restricted still counts as saved.
fn save_zakura_secret_key(key_file: &Path, secret_key: &NodeSecretKey) -> io::Result<()> {
    let encoded = secret_key.to_hex();
    let path = atomic_write(key_file.to_path_buf(), encoded.as_bytes())??;

    if let Err(error) = restrict_secret_key_file_permissions(&path) {
        warn!(
            ?error,
            ?path,
            "persisted Zakura node secret key but could not restrict its permissions"
        );
    } else {
        info!(?path, "persisted a new Zakura node secret key");
    }
    Ok(())
}

/// Restricts the persisted secret key file to owner read/write (`0o600`) on Unix.
#[cfg(unix)]
fn restrict_secret_key_file_permissions(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

/// File permissions are not restricted on non-Unix platforms.
#[cfg(not(unix))]
fn restrict_secret_key_file_permissions(_path: &Path) -> io::Result<()> {
    Ok(())
}

impl Default for Config {
    fn default() -> Config {
        let mainnet_peers = [
            "dnsseed.str4d.xyz:8233",
            "dnsseed.z.cash:8233",
            "mainnet.seeder.shieldedinfra.net:8233",
            "mainnet.seeder.zfnd.org:8233",
        ]
        .iter()
        .map(|&s| String::from(s))
        .collect();

        let testnet_peers = [
            "dnsseed.testnet.z.cash:18233",
            "testnet.seeder.zfnd.org:18233",
        ]
        .iter()
        .map(|&s| String::from(s))
        .collect();

        Config {
            listen_addr: "[::]:8233"
                .parse()
                .expect("Hardcoded address should be parseable"),
            external_addr: None,
            network: Network::Mainnet,
            initial_mainnet_peers: mainnet_peers,
            initial_testnet_peers: testnet_peers,
            cache_dir: CacheDir::default(),
            identity_dir: default_network_identity_dir(),
            zakura_node_secret_key: None,
            p2p_stack: P2pStack::Default,
            zakura: ZakuraConfig::default(),
            crawl_new_peer_interval: DEFAULT_CRAWL_NEW_PEER_INTERVAL,

            // # Security
            //
            // The default peerset target size should be large enough to ensure
            // nodes have a reliable set of peers.
            //
            // But Zakura should only make a small number of initial outbound connections,
            // so that idle peers don't use too many connection slots.
            peerset_initial_target_size: DEFAULT_PEERSET_INITIAL_TARGET_SIZE,
            max_connections_per_ip: DEFAULT_MAX_CONNS_PER_IP,
            expose_peer_addresses: false,
            unconditional_peers: UnconditionalPeers::default(),
            advert_window_full_block: DEFAULT_ADVERT_WINDOW_FULL_BLOCK,
            advert_window_small_block: DEFAULT_ADVERT_WINDOW_SMALL_BLOCK,
            advert_window_small_size_bytes: DEFAULT_ADVERT_WINDOW_SMALL_SIZE_BYTES,
            advert_window_full_size_bytes: DEFAULT_ADVERT_WINDOW_FULL_SIZE_BYTES,
            advert_delay: DEFAULT_ADVERT_DELAY,
            push_relayed_blocks: false,
            tcp_warmup: TcpWarmupConfig::default(),
            block_download_score_and_hedge: BlockDownloadScoreAndHedgeConfig::default(),
        }
    }
}

/// Maps the deprecated `legacy_p2p` and `v2_p2p` booleans onto a [`P2pStack`], so configs
/// written before `p2p_stack` keep loading.
///
/// Setting `p2p_stack` alongside either deprecated field is rejected rather than resolved by
/// precedence, because the settings can contradict each other.
fn p2p_stack_from_config<'de, D>(
    p2p_stack: Option<P2pStack>,
    legacy_p2p: Option<bool>,
    v2_p2p: Option<bool>,
) -> Result<P2pStack, D::Error>
where
    D: Deserializer<'de>,
{
    match (p2p_stack, legacy_p2p, v2_p2p) {
        (Some(_), Some(_), _) | (Some(_), _, Some(_)) => Err(de::Error::custom(
            "network.p2p_stack can't be combined with the deprecated network.legacy_p2p or \
             network.v2_p2p settings; use network.p2p_stack on its own",
        )),

        (Some(p2p_stack), None, None) => Ok(p2p_stack),

        (None, None, None) => Ok(P2pStack::Default),

        (None, legacy_p2p, v2_p2p) => match (legacy_p2p.unwrap_or(true), v2_p2p.unwrap_or(true)) {
            (true, true) => Ok(P2pStack::Dual),
            (true, false) => Ok(P2pStack::Legacy),
            (false, true) => Ok(P2pStack::Zakura),
            (false, false) => Err(de::Error::custom(
                "network.legacy_p2p and network.v2_p2p are both false, which disables all \
                 peer-to-peer networking; set network.p2p_stack instead",
            )),
        },
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DTestnetParameters {
    /// The removed post-quantum activation height. Post-quantum inputs and outputs activate
    /// at the NU8 activation height, so reading this key fails in every table of this type,
    /// including one next to `params`, whose other keys are ignored.
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "refuse_pq_activation_height"
    )]
    #[expect(dead_code, reason = "the field exists only to fail deserialization")]
    pq_activation_height: (),
    network_name: Option<String>,
    network_magic: Option<[u8; 4]>,
    slow_start_interval: Option<u32>,
    target_difficulty_limit: Option<String>,
    disable_pow: Option<bool>,
    /// Height at which the MTP-plus-90-minutes rule activates.
    max_block_time_start_height: Option<u32>,
    genesis_hash: Option<String>,
    activation_heights: Option<ConfiguredActivationHeights>,
    /// If `true`, `activation_heights` overlays the public Testnet activation heights
    /// instead of replacing them, so a configured Testnet sets only the upgrades it changes.
    ///
    /// Off by default: configured activation heights replace every default height above
    /// genesis. Only configured Testnets accept it.
    inherit_activation_heights: Option<bool>,
    pre_nu6_funding_streams: Option<ConfiguredFundingStreams>,
    post_nu6_funding_streams: Option<ConfiguredFundingStreams>,
    funding_streams: Option<Vec<ConfiguredFundingStreams>>,
    pre_blossom_halving_interval: Option<u32>,
    lockbox_disbursements: Option<Vec<ConfiguredLockboxDisbursement>>,
    #[serde(default)]
    checkpoints: ConfiguredCheckpoints,
    /// If `true`, automatically repeats configured funding stream addresses to fill
    /// all required periods.
    extend_funding_stream_addresses_as_required: Option<bool>,
    /// Height at which the soft fork that temporarily disables Orchard actions activates.
    ///
    /// If unset, the default activation height for the network is used; the soft fork
    /// cannot be disabled via configuration.
    temporary_orchard_disabling_soft_fork_height: Option<u32>,
    /// The NSM value balance in zatoshi immediately before NU7 activates.
    ///
    /// If unset on a configured network, state derives the balance from its historical
    /// scheduled issuance and monetary pools. The cumulative schedule through the block
    /// before NU7 must then fit in `MAX_MONEY`. An explicit value overrides that derivation.
    initial_nsm_value_balance: Option<u64>,
    /// The height at which post-quantum recovery activates.
    ///
    /// From this height on, no transaction can have Orchard Actions. Once NU9 is active too, that
    /// also holds for ordinary Sapling and Ironwood data, so a miner address needs a transparent
    /// receiver. No transaction can then spend a coinbase output to a shielded output.
    ///
    /// A Testnet that sets this height must also set an NU9 activation height, because only the
    /// payments NU9 admits can move Orchard notes afterwards, and
    /// `allow_unshielded_coinbase_spends = true`. Regtest always allows those spends.
    ///
    /// Available on Regtest and Testnets with their own network magic. The height must not
    /// change on an existing chain, because the node does not check its stored blocks against a new
    /// height. Blocks up to the last checkpoint are not checked either.
    recovery_activation_height: Option<u32>,
    /// If `true`, a transaction may spend coinbase outputs to transparent and post-quantum
    /// outputs, as on Regtest, instead of only to shielded outputs.
    ///
    /// Only a configured Testnet with its own `network_magic` accepts it, so a private fork
    /// can fund transparent outputs straight from its own mining rewards.
    allow_unshielded_coinbase_spends: Option<bool>,
    /// The Regtest form's `params` table. Read here so `network` needs no buffering, and
    /// rejected anywhere other than directly inside `network`.
    #[serde(default, skip_serializing)]
    params: Option<Box<DTestnetParameters>>,
    /// The Regtest form's `regtest` flag, accepted alongside `params`.
    #[serde(default, skip_serializing)]
    regtest: Option<bool>,
}

impl DTestnetParameters {
    /// Rejects the Regtest form's `params` and `regtest` keys where they don't belong.
    fn reject_regtest_form_keys<E: de::Error>(&self) -> Result<(), E> {
        match (&self.params, &self.regtest) {
            (Some(_), _) => Err(E::custom(
                "unknown field `params`: it is only valid directly inside `network`",
            )),
            (None, Some(_)) => Err(E::custom(
                "unknown field `regtest`: it is only valid next to `network.params`",
            )),
            (None, None) => Ok(()),
        }
    }
}

/// Refuses the removed `pq_activation_height` key.
///
/// Post-quantum inputs and outputs activate at the network's NU8 activation height. A
/// separate height let two nodes on one network disagree about a block without any error,
/// so the node refuses an old configuration rather than ignore the key.
fn refuse_pq_activation_height<'de, D: Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(de::Error::custom(
        "`pq_activation_height` was removed: post-quantum inputs and outputs activate at \
         the NU8 activation height, so set `activation_heights.NU8` instead",
    ))
}

/// Network configuration used during deserialization.
#[derive(Serialize)]
#[serde(untagged)]
enum DNetwork {
    DefaultForKind(NetworkKind),
    ConfiguredRegtest {
        params: Box<DTestnetParameters>,

        #[serde(default, skip_serializing)]
        regtest: Option<bool>,
    },
    ConfiguredTestnet(Box<DTestnetParameters>),
}

impl<'de> Deserialize<'de> for DNetwork {
    /// Dispatches on the value's shape instead of buffering it like `#[serde(untagged)]`, so the
    /// network parameter types are only instantiated for the config's own deserializer.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DNetworkVisitor;

        impl<'de> Visitor<'de> for DNetworkVisitor {
            type Value = DNetwork;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a network kind or a table of network parameters")
            }

            fn visit_str<E: de::Error>(self, kind: &str) -> Result<DNetwork, E> {
                NetworkKind::deserialize(kind.into_deserializer()).map(DNetwork::DefaultForKind)
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<DNetwork, A::Error> {
                let mut table = DTestnetParameters::deserialize(MapAccessDeserializer::new(map))?;
                match table.params.take() {
                    // Like the former untagged variant, other parameters next to `params` are
                    // ignored.
                    Some(params) => {
                        params.reject_regtest_form_keys()?;
                        Ok(DNetwork::ConfiguredRegtest {
                            params,
                            regtest: table.regtest,
                        })
                    }
                    None => {
                        table.reject_regtest_form_keys()?;
                        Ok(DNetwork::ConfiguredTestnet(Box::new(table)))
                    }
                }
            }
        }

        deserializer.deserialize_any(DNetworkVisitor)
    }
}

impl Default for DNetwork {
    fn default() -> Self {
        DNetwork::DefaultForKind(NetworkKind::Mainnet)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
struct DConfig {
    listen_addr: String,
    external_addr: Option<String>,
    network: DNetwork,

    /// Legacy Regtest parameters, kept for backwards compatibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    testnet_parameters: Option<DTestnetParameters>,

    initial_mainnet_peers: IndexSet<String>,
    initial_testnet_peers: IndexSet<String>,
    cache_dir: CacheDir,
    identity_dir: PathBuf,
    #[serde(default, skip_serializing)]
    zakura_node_secret_key: Option<ZakuraNodeSecretKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    p2p_stack: Option<P2pStack>,
    /// Deprecated, superseded by `p2p_stack`. Accepted so configs written for older releases
    /// keep loading, and never written back out.
    #[serde(default, skip_serializing)]
    legacy_p2p: Option<bool>,
    /// Deprecated, superseded by `p2p_stack`. See `legacy_p2p`.
    #[serde(default, alias = "enable_p2p_v2", skip_serializing)]
    v2_p2p: Option<bool>,
    zakura: ZakuraConfig,
    peerset_initial_target_size: usize,
    #[serde(
        alias = "new_peer_interval",
        with = "zakura_chain::serialization::serde_adapters::duration"
    )]
    crawl_new_peer_interval: Duration,
    max_connections_per_ip: Option<usize>,
    expose_peer_addresses: bool,
    unconditional_peers: UnconditionalPeers,
    /// `None` if the config does not set it, so [`resolve_advert_windows`] can derive it from
    /// the other bound.
    #[serde(alias = "advert_window_min")]
    advert_window_full_block: Option<usize>,
    /// `None` if the config does not set it. See `advert_window_full_block`.
    #[serde(alias = "advert_window_max")]
    advert_window_small_block: Option<usize>,
    advert_window_small_size_bytes: u64,
    advert_window_full_size_bytes: u64,
    /// `None` if the config does not set it, so the delay falls back to `advert_delay_max`.
    #[serde(
        skip_serializing_if = "Option::is_none",
        with = "zakura_chain::serialization::serde_adapters::optional_duration"
    )]
    advert_delay: Option<Duration>,
    /// The previous name of `advert_delay`, used only when `advert_delay` is unset.
    ///
    /// Not a serde alias: the node loader merges sources by key name, so an old file key plus
    /// an `advert_delay` environment override would otherwise fail as a duplicate field.
    #[serde(
        skip_serializing,
        with = "zakura_chain::serialization::serde_adapters::optional_duration"
    )]
    advert_delay_max: Option<Duration>,
    /// Ignored. Versions before the single `advert_delay` interpolated the delay from this value
    /// for small blocks.
    #[serde(skip_serializing)]
    advert_delay_min: Option<de::IgnoredAny>,
    push_relayed_blocks: bool,
    tcp_warmup: TcpWarmupConfig,
    block_download_score_and_hedge: BlockDownloadScoreAndHedgeConfig,
}

impl Default for DConfig {
    fn default() -> Self {
        let config = Config::default();
        Self {
            listen_addr: "[::]".to_string(),
            external_addr: None,
            network: Default::default(),
            testnet_parameters: None,
            initial_mainnet_peers: config.initial_mainnet_peers,
            initial_testnet_peers: config.initial_testnet_peers,
            cache_dir: config.cache_dir,
            identity_dir: config.identity_dir,
            zakura_node_secret_key: config.zakura_node_secret_key,
            p2p_stack: Some(config.p2p_stack),
            legacy_p2p: None,
            v2_p2p: None,
            zakura: config.zakura,
            peerset_initial_target_size: config.peerset_initial_target_size,
            crawl_new_peer_interval: config.crawl_new_peer_interval,
            max_connections_per_ip: Some(config.max_connections_per_ip),
            expose_peer_addresses: config.expose_peer_addresses,
            unconditional_peers: config.unconditional_peers,
            advert_window_full_block: None,
            advert_window_small_block: None,
            advert_window_small_size_bytes: config.advert_window_small_size_bytes,
            advert_window_full_size_bytes: config.advert_window_full_size_bytes,
            advert_delay: None,
            advert_delay_max: None,
            advert_delay_min: None,
            push_relayed_blocks: config.push_relayed_blocks,
            tcp_warmup: config.tcp_warmup,
            block_download_score_and_hedge: config.block_download_score_and_hedge,
        }
    }
}

impl From<Arc<testnet::Parameters>> for DTestnetParameters {
    fn from(params: Arc<testnet::Parameters>) -> Self {
        Self {
            pq_activation_height: (),
            network_name: Some(params.network_name().to_string()),
            network_magic: Some(params.network_magic().0),
            slow_start_interval: Some(params.slow_start_interval().0),
            target_difficulty_limit: Some(params.target_difficulty_limit().to_string()),
            disable_pow: Some(params.disable_pow()),
            max_block_time_start_height: Some(params.max_block_time_start_height().0),
            genesis_hash: Some(params.genesis_hash().to_string()),
            activation_heights: Some(params.activation_heights().into()),
            inherit_activation_heights: None,
            pre_nu6_funding_streams: None,
            post_nu6_funding_streams: None,
            funding_streams: Some(params.funding_streams().iter().map(Into::into).collect()),
            pre_blossom_halving_interval: Some(
                params
                    .pre_blossom_halving_interval()
                    .try_into()
                    .expect("should convert"),
            ),
            lockbox_disbursements: Some(
                params
                    .lockbox_disbursements()
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            ),
            checkpoints: if params.checkpoints() == testnet::Parameters::default().checkpoints() {
                ConfiguredCheckpoints::Default(true)
            } else {
                params.checkpoints().into()
            },
            extend_funding_stream_addresses_as_required: None,
            temporary_orchard_disabling_soft_fork_height: params
                .temporary_orchard_disabling_soft_fork_height()
                .map(|height| height.0),
            initial_nsm_value_balance: params.configured_initial_nsm_value_balance().map(
                |balance| {
                    u64::try_from(i64::from(balance)).expect("configured seeds are nonnegative")
                },
            ),
            recovery_activation_height: params.recovery_activation_height().map(|height| height.0),
            allow_unshielded_coinbase_spends: (!params.is_regtest()
                && params.should_allow_unshielded_coinbase_spends())
            .then_some(true),
            params: None,
            regtest: None,
        }
    }
}

impl From<Config> for DConfig {
    fn from(
        Config {
            listen_addr,
            external_addr,
            network,
            initial_mainnet_peers,
            initial_testnet_peers,
            cache_dir,
            identity_dir,
            zakura_node_secret_key,
            p2p_stack,
            zakura,
            peerset_initial_target_size,
            crawl_new_peer_interval,
            max_connections_per_ip,
            expose_peer_addresses,
            unconditional_peers,
            advert_window_full_block,
            advert_window_small_block,
            advert_window_small_size_bytes,
            advert_window_full_size_bytes,
            advert_delay,
            push_relayed_blocks,
            tcp_warmup,
            block_download_score_and_hedge,
        }: Config,
    ) -> Self {
        let dnetwork = match network.kind() {
            NetworkKind::Testnet => match network
                .parameters()
                .filter(|params| !params.is_default_testnet())
                .map(Into::into)
            {
                Some(params) => DNetwork::ConfiguredTestnet(Box::new(params)),
                None => DNetwork::DefaultForKind(NetworkKind::Testnet),
            },

            NetworkKind::Regtest => match network.parameters().map(Into::into) {
                Some(params) => DNetwork::ConfiguredRegtest {
                    params: Box::new(params),
                    regtest: Some(true),
                },
                None => DNetwork::DefaultForKind(NetworkKind::Regtest),
            },

            other_kind => DNetwork::DefaultForKind(other_kind),
        };

        DConfig {
            listen_addr: listen_addr.to_string(),
            external_addr: external_addr.map(|addr| addr.to_string()),
            network: dnetwork,
            testnet_parameters: None,
            initial_mainnet_peers,
            initial_testnet_peers,
            cache_dir,
            identity_dir,
            zakura_node_secret_key,
            p2p_stack: Some(p2p_stack),
            legacy_p2p: None,
            v2_p2p: None,
            zakura,
            peerset_initial_target_size,
            crawl_new_peer_interval,
            max_connections_per_ip: Some(max_connections_per_ip),
            expose_peer_addresses,
            unconditional_peers,
            advert_window_full_block: Some(advert_window_full_block),
            advert_window_small_block: Some(advert_window_small_block),
            advert_window_small_size_bytes,
            advert_window_full_size_bytes,
            advert_delay: Some(advert_delay),
            advert_delay_max: None,
            advert_delay_min: None,
            push_relayed_blocks,
            tcp_warmup,
            block_download_score_and_hedge,
        }
    }
}

impl<'de> Deserialize<'de> for Config {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let DConfig {
            listen_addr,
            external_addr,
            network: dnetwork,
            testnet_parameters,
            initial_mainnet_peers,
            initial_testnet_peers,
            cache_dir,
            identity_dir,
            zakura_node_secret_key,
            p2p_stack,
            legacy_p2p,
            v2_p2p,
            zakura,
            peerset_initial_target_size,
            crawl_new_peer_interval,
            max_connections_per_ip,
            expose_peer_addresses,
            unconditional_peers,
            advert_window_full_block,
            advert_window_small_block,
            advert_window_small_size_bytes,
            advert_window_full_size_bytes,
            advert_delay,
            advert_delay_max,
            advert_delay_min: _,
            push_relayed_blocks,
            tcp_warmup,
            block_download_score_and_hedge,
        } = DConfig::deserialize(deserializer)?;

        let p2p_stack = p2p_stack_from_config::<D>(p2p_stack, legacy_p2p, v2_p2p)?;
        let advert_delay = advert_delay
            .or(advert_delay_max)
            .unwrap_or(DEFAULT_ADVERT_DELAY);
        let (advert_window_full_block, advert_window_small_block) =
            resolve_advert_windows(advert_window_full_block, advert_window_small_block);
        validate_advert_fanout(
            advert_window_full_block,
            advert_window_small_block,
            advert_window_small_size_bytes,
            advert_window_full_size_bytes,
            advert_delay,
        )
        .map_err(de::Error::custom)?;
        zakura.tx_relay.validate().map_err(de::Error::custom)?;
        tcp_warmup.validate().map_err(de::Error::custom)?;

        let network = match (dnetwork, testnet_parameters) {
            (DNetwork::ConfiguredTestnet(params), None) => {
                build_configured_testnet::<D>(*params, &initial_testnet_peers)?
            }
            (DNetwork::ConfiguredRegtest { params, .. }, None) => {
                build_configured_regtest::<D>(*params)?
            }
            (DNetwork::DefaultForKind(NetworkKind::Mainnet), None) => Network::Mainnet,
            (DNetwork::DefaultForKind(NetworkKind::Testnet), None) => {
                Network::new_default_testnet()
            }
            (DNetwork::DefaultForKind(NetworkKind::Regtest), Some(params)) => {
                params.reject_regtest_form_keys::<D::Error>()?;
                build_configured_regtest::<D>(params)?
            }
            (DNetwork::DefaultForKind(NetworkKind::Regtest), None) => {
                Network::new_regtest(Default::default())
            }
            (_, Some(_)) => {
                return Err(de::Error::custom(
                    "testnet_parameters can only be used with `network = \"Regtest\"`; \
                     Mainnet and public Testnet parameters are fixed, and custom Testnet \
                     parameters must use the explicit `network = { ... }` form",
                ));
            }
        };

        let listen_addr = match listen_addr.parse::<SocketAddr>().or_else(|_| format!("{listen_addr}:{}", network.default_port()).parse()) {
            Ok(socket) => Ok(socket),
            Err(_) => match listen_addr.parse::<IpAddr>() {
                Ok(ip) => Ok(SocketAddr::new(ip, network.default_port())),
                Err(err) => Err(de::Error::custom(format!(
                    "{err}; Hint: addresses can be a IPv4, IPv6 (with brackets), or a DNS name, the port is optional"
                ))),
            },
        }?;

        let external_socket_addr = if let Some(address) = &external_addr {
            match address.parse::<SocketAddr>().or_else(|_| format!("{address}:{}", network.default_port()).parse()) {
                Ok(socket) => Ok(Some(socket)),
                Err(_) => match address.parse::<IpAddr>() {
                    Ok(ip) => Ok(Some(SocketAddr::new(ip, network.default_port()))),
                    Err(err) => Err(de::Error::custom(format!(
                        "{err}; Hint: addresses can be a IPv4, IPv6 (with brackets), or a DNS name, the port is optional"
                    ))),
                },
            }?
        } else {
            None
        };

        let [max_connections_per_ip, peerset_initial_target_size] = [
            ("max_connections_per_ip", max_connections_per_ip, DEFAULT_MAX_CONNS_PER_IP),
            // If we want Zakura to operate with no network,
            // we should implement a `zakurad` command that doesn't use `zakura-network`.
            ("peerset_initial_target_size", Some(peerset_initial_target_size), DEFAULT_PEERSET_INITIAL_TARGET_SIZE)
        ].map(|(field_name, non_zero_config_field, default_config_value)| {
            if non_zero_config_field == Some(0) {
                warn!(
                    ?field_name,
                    ?non_zero_config_field,
                    "{field_name} should be greater than 0, using default value of {default_config_value} instead"
                );
            }

            non_zero_config_field.filter(|config_value| config_value > &0).unwrap_or(default_config_value)
        });

        // Clamp too-small budgets rather than rejecting existing configurations.
        let mut zakura = zakura;
        zakura.apply_network_defaults(&network);
        let default_zakura_bootstrap_peers =
            ZakuraConfig::default_bootstrap_peers_for_network(&network);
        if zakura.bootstrap_peers.is_empty() {
            warn!(
                ?network,
                "no Zakura bootstrap peers configured; configure zakura.bootstrap_peers or make sure this node receives inbound Zakura connections"
            );
        } else if network.kind() != NetworkKind::Regtest
            && zakura.bootstrap_peers != default_zakura_bootstrap_peers
        {
            warn!(
                ?network,
                configured_zakura_bootstrap_peers = ?zakura.bootstrap_peers,
                ?default_zakura_bootstrap_peers,
                "configured Zakura bootstrap peers differ from the default peers for this network"
            );
        }
        if zakura_listens_on_loopback_with_non_loopback_bootstrap_peers(&zakura) {
            warn!(
                ?network,
                listen_addr = ?zakura.listen_addr,
                bootstrap_peers = ?zakura.bootstrap_peers,
                "configured Zakura listen_addr is loopback-only, but bootstrap peers use \
                 non-loopback addresses; native Zakura dials may fail with \
                 `Can't assign requested address`. Use 0.0.0.0:<port> or another routable \
                 interface address for public Zakura peers"
            );
        }
        zakura
            .block_sync
            .clamp_inflight_block_bytes_to_request_floor();
        zakura.block_sync.clamp_reorder_lookahead_to_floor();
        zakura.block_sync.validate().map_err(|error| {
            de::Error::custom(format!("invalid zakura.block_sync config: {error}"))
        })?;
        if zakura.nat_traversal {
            return Err(de::Error::custom(
                crate::zakura::ZAKURA_NAT_TRAVERSAL_REMOVED,
            ));
        }
        zakura.quic.validate().map_err(de::Error::custom)?;
        zakura
            .validate_unsent_low_watermark()
            .map_err(de::Error::custom)?;
        if p2p_stack.resolve(&network).runs_zakura() {
            zakura
                .validate_stream_receive_window()
                .map_err(de::Error::custom)?;
        }
        // Unconditional peers are dialed on the legacy stack, and only a P2P v2
        // connection proves a node ID, so a pin needs both stacks.
        let runs_both_stacks = {
            let p2p_stack = p2p_stack.resolve(&network);
            p2p_stack.runs_legacy() && p2p_stack.runs_zakura()
        };
        if unconditional_peers.has_pinned_names() && !runs_both_stacks {
            return Err(de::Error::custom(
                "network.unconditional_peers pins a node ID, which needs both P2P stacks: \
                 set network.p2p_stack = \"dual\"",
            ));
        }

        Ok(Config {
            listen_addr: canonical_socket_addr(listen_addr),
            external_addr: external_socket_addr,
            network,
            initial_mainnet_peers,
            initial_testnet_peers,
            cache_dir,
            identity_dir,
            zakura_node_secret_key,
            p2p_stack,
            zakura,
            peerset_initial_target_size,
            crawl_new_peer_interval,
            max_connections_per_ip,
            expose_peer_addresses,
            unconditional_peers,
            advert_window_full_block,
            advert_window_small_block,
            advert_window_small_size_bytes,
            advert_window_full_size_bytes,
            advert_delay,
            push_relayed_blocks,
            tcp_warmup,
            block_download_score_and_hedge,
        })
    }
}

/// Resolves omitted initial-group windows without changing explicitly configured values.
fn resolve_advert_windows(full_block: Option<usize>, small_block: Option<usize>) -> (usize, usize) {
    match (full_block, small_block) {
        (Some(full_block), Some(small_block)) => (full_block, small_block),
        (Some(full_block), None) => (
            full_block,
            DEFAULT_ADVERT_WINDOW_SMALL_BLOCK.max(full_block),
        ),
        (None, Some(small_block)) => (
            DEFAULT_ADVERT_WINDOW_FULL_BLOCK.min(small_block),
            small_block,
        ),
        (None, None) => (
            DEFAULT_ADVERT_WINDOW_FULL_BLOCK,
            DEFAULT_ADVERT_WINDOW_SMALL_BLOCK,
        ),
    }
}

/// Checks the block advert fan-out settings.
fn validate_advert_fanout(
    advert_window_full_block: usize,
    advert_window_small_block: usize,
    advert_window_small_size_bytes: u64,
    advert_window_full_size_bytes: u64,
    advert_delay: Duration,
) -> Result<(), String> {
    if advert_window_full_block == 0 || advert_window_full_block > advert_window_small_block {
        return Err(format!(
            "advert_window_full_block and advert_window_small_block must satisfy \
             1 <= advert_window_full_block <= advert_window_small_block, \
             got {advert_window_full_block} and {advert_window_small_block}"
        ));
    }
    if advert_window_small_size_bytes >= advert_window_full_size_bytes {
        return Err(format!(
            "advert_window_small_size_bytes must be below advert_window_full_size_bytes, \
             got {advert_window_small_size_bytes} and {advert_window_full_size_bytes}"
        ));
    }
    if std::time::Instant::now()
        .checked_add(advert_delay)
        .is_none()
    {
        return Err("advert_delay exceeds the monotonic clock range".to_owned());
    }
    Ok(())
}

fn zakura_listens_on_loopback_with_non_loopback_bootstrap_peers(zakura: &ZakuraConfig) -> bool {
    let Some(listen_addr) = zakura.listen_addr else {
        return false;
    };

    listen_addr.ip().is_loopback()
        && zakura
            .bootstrap_peers
            .iter()
            .filter_map(|peer| peer.rsplit_once('@'))
            .filter_map(|(_node_id, addr)| addr.parse::<SocketAddr>().ok())
            .any(|addr| !addr.ip().is_loopback())
}

/// Accepts an [`IndexSet`] of initial peers,
///
/// Returns true if any of them are the default Testnet or Mainnet initial peers.
fn contains_default_initial_peers(initial_peers: &IndexSet<String>) -> bool {
    let Config {
        initial_mainnet_peers: mut default_initial_peers,
        initial_testnet_peers: default_initial_testnet_peers,
        ..
    } = Config::default();
    default_initial_peers.extend(default_initial_testnet_peers);

    initial_peers
        .intersection(&default_initial_peers)
        .next()
        .is_some()
}

fn build_configured_testnet<'de, D>(
    params: DTestnetParameters,
    initial_testnet_peers: &IndexSet<String>,
) -> Result<Network, D::Error>
where
    D: Deserializer<'de>,
{
    let DTestnetParameters {
        pq_activation_height: _,
        network_name,
        network_magic,
        slow_start_interval,
        target_difficulty_limit,
        disable_pow,
        max_block_time_start_height,
        genesis_hash,
        activation_heights,
        inherit_activation_heights,
        pre_nu6_funding_streams,
        post_nu6_funding_streams,
        funding_streams,
        pre_blossom_halving_interval,
        lockbox_disbursements,
        checkpoints,
        extend_funding_stream_addresses_as_required,
        temporary_orchard_disabling_soft_fork_height,
        initial_nsm_value_balance,
        recovery_activation_height,
        allow_unshielded_coinbase_spends,
        // Deserialization only builds a configured Testnet from a table without these.
        params: _,
        regtest: _,
    } = params;

    let mut params_builder = testnet::Parameters::build();

    if let Some(network_name) = network_name.clone() {
        params_builder = params_builder
            .with_network_name(network_name)
            .map_err(de::Error::custom)?
    }

    if let Some(network_magic) = network_magic {
        params_builder = params_builder
            .with_network_magic(Magic(network_magic))
            .map_err(de::Error::custom)?;
    }

    if let Some(genesis_hash) = genesis_hash {
        params_builder = params_builder
            .with_genesis_hash(genesis_hash)
            .map_err(de::Error::custom)?;
    }

    if let Some(slow_start_interval) = slow_start_interval {
        params_builder = params_builder
            .with_slow_start_interval(slow_start_interval.try_into().map_err(de::Error::custom)?);
    }

    if let Some(target_difficulty_limit) = target_difficulty_limit.clone() {
        params_builder = params_builder
            .with_target_difficulty_limit(
                target_difficulty_limit
                    .parse::<U256>()
                    .map_err(de::Error::custom)?,
            )
            .map_err(de::Error::custom)?;
    }

    if let Some(disable_pow) = disable_pow {
        params_builder = params_builder.with_disable_pow(disable_pow);
    }

    if let Some(height) = max_block_time_start_height {
        params_builder = params_builder
            .with_max_block_time_start_height(height.try_into().map_err(de::Error::custom)?);
    }

    // Retain default Testnet activation heights unless an activation-height map is
    // configured. A configured map replaces them, or overlays them when requested.
    if let Some(activation_heights) = activation_heights {
        params_builder = if inherit_activation_heights == Some(true) {
            params_builder.with_activation_height_overlay(activation_heights)
        } else {
            params_builder.with_activation_heights(activation_heights)
        }
        .map_err(de::Error::custom)?
    }

    if let Some(halving_interval) = pre_blossom_halving_interval {
        params_builder = params_builder
            .with_halving_interval(halving_interval.into())
            .map_err(de::Error::custom)?
    }

    // Set configured funding streams after setting any parameters that affect the funding stream address period.
    // An explicit empty `funding_streams` list clears the built-in Testnet streams.
    let are_funding_streams_configured = funding_streams.is_some()
        || pre_nu6_funding_streams.is_some()
        || post_nu6_funding_streams.is_some();
    let mut funding_streams_vec = funding_streams.unwrap_or_default();

    if let Some(funding_streams) = post_nu6_funding_streams {
        funding_streams_vec.insert(0, funding_streams);
    }

    if let Some(funding_streams) = pre_nu6_funding_streams {
        funding_streams_vec.insert(0, funding_streams);
    }

    if are_funding_streams_configured {
        params_builder = params_builder.with_funding_streams(funding_streams_vec);
    }

    if let Some(lockbox_disbursements) = lockbox_disbursements {
        params_builder = params_builder.with_lockbox_disbursements(lockbox_disbursements);
    }

    params_builder = params_builder
        .with_checkpoints(checkpoints)
        .map_err(de::Error::custom)?;

    if let Some(true) = extend_funding_stream_addresses_as_required {
        params_builder = params_builder.extend_funding_streams();
    }

    // Retain the default soft-fork activation height unless one is configured.
    if let Some(height) = temporary_orchard_disabling_soft_fork_height {
        params_builder = params_builder.with_temporary_orchard_disabling_soft_fork_height(
            height.try_into().map_err(de::Error::custom)?,
        );
    }

    if let Some(balance) = initial_nsm_value_balance {
        let balance = i64::try_from(balance)
            .map_err(de::Error::custom)
            .and_then(|balance| Amount::try_from(balance).map_err(de::Error::custom))?;

        params_builder = params_builder.with_initial_nsm_value_balance(balance);
    }

    if let Some(allow) = allow_unshielded_coinbase_spends {
        if allow && network_magic.is_none_or(|magic| Magic(magic) == magics::TESTNET) {
            return Err(de::Error::custom(
                "allow_unshielded_coinbase_spends needs a network_magic of its own: \
                 public Testnet spends coinbase only to shielded outputs",
            ));
        }
        params_builder = params_builder.with_unshielded_coinbase_spends(allow);
    }

    // An omitted seed and otherwise default parameters select public Testnet.
    // An explicit zero seed must remain zero on the configured network.
    if network_name.is_none()
        && initial_nsm_value_balance.is_none()
        && recovery_activation_height.is_none()
        && params_builder == testnet::Parameters::build()
    {
        return Ok(Network::new_default_testnet());
    }

    // Return an error if the initial testnet peers includes any of the default initial Mainnet or Testnet
    // peers and the configured network parameters are incompatible with the default public Testnet.
    if !params_builder.is_compatible_with_default_parameters()
        && contains_default_initial_peers(initial_testnet_peers)
    {
        return Err(de::Error::custom(
            "cannot use default initials peers with incompatible testnet",
        ));
    };

    let network = params_builder.to_network().map_err(de::Error::custom)?;
    let Some(height) = recovery_activation_height else {
        return Ok(network);
    };
    let Network::Testnet(params) = network else {
        unreachable!("the Testnet builder always returns Testnet parameters")
    };
    let params = Arc::unwrap_or_clone(params)
        .with_recovery_activation_height(height.try_into().map_err(de::Error::custom)?)
        .ok_or_else(|| {
            de::Error::custom("recovery_activation_height needs a network_magic of its own")
        })?;
    let network = Network::new_configured_testnet(params);
    // The height alone closes Orchard. Only a recovery payment can move Orchard notes after
    // that, and those need NU9.
    if !network.recovery_can_activate() {
        return Err(de::Error::custom(
            "recovery_activation_height needs an NU9 activation height: without NU9 the \
             height closes Orchard, and no recovery payment could ever spend its notes",
        ));
    }
    // Recovery under NU9 ends every ordinary shielded transaction, and a recovery payment has
    // no transparent inputs. A coinbase output that can only be spent to shielded outputs
    // could then never be spent.
    if !network.should_allow_unshielded_coinbase_spends() {
        return Err(de::Error::custom(
            "recovery_activation_height on a network that activates NU9 needs \
             allow_unshielded_coinbase_spends = true: once recovery is active, no transaction \
             can spend a coinbase output to a shielded output",
        ));
    }
    Ok(network)
}

/// Builds Regtest parameters while reporting invalid settings as configuration errors.
fn build_configured_regtest<'de, D>(params: DTestnetParameters) -> Result<Network, D::Error>
where
    D: Deserializer<'de>,
{
    let DTestnetParameters {
        activation_heights,
        inherit_activation_heights,
        pre_nu6_funding_streams,
        post_nu6_funding_streams,
        funding_streams,
        lockbox_disbursements,
        checkpoints,
        extend_funding_stream_addresses_as_required,
        max_block_time_start_height,
        initial_nsm_value_balance,
        recovery_activation_height,
        ..
    } = params;

    if inherit_activation_heights.is_some() {
        return Err(de::Error::custom(
            "inherit_activation_heights only applies to configured Testnets; \
             Regtest activation heights have their own defaults",
        ));
    }

    let mut funding_streams_vec = funding_streams.unwrap_or_default();

    if let Some(funding_streams) = post_nu6_funding_streams {
        funding_streams_vec.insert(0, funding_streams);
    }

    if let Some(funding_streams) = pre_nu6_funding_streams {
        funding_streams_vec.insert(0, funding_streams);
    }

    let initial_nsm_value_balance = initial_nsm_value_balance
        .map(|balance| {
            i64::try_from(balance)
                .map_err(de::Error::custom)
                .and_then(|balance| Amount::try_from(balance).map_err(de::Error::custom))
        })
        .transpose()?;

    // The chain crate can have test-only fields enabled by another workspace crate.
    #[allow(
        clippy::needless_update,
        reason = "test-only fields depend on feature unification"
    )]
    let params = RegtestParameters {
        activation_heights: activation_heights.unwrap_or_default(),
        funding_streams: Some(funding_streams_vec),
        lockbox_disbursements,
        checkpoints: Some(checkpoints),
        max_block_time_start_height: max_block_time_start_height.map(zakura_chain::block::Height),
        extend_funding_stream_addresses_as_required,
        initial_nsm_value_balance,
        ..Default::default()
    };

    let mut params = testnet::Parameters::new_regtest(params).map_err(de::Error::custom)?;

    if let Some(height) = recovery_activation_height {
        params = params
            .with_recovery_activation_height(height.try_into().map_err(de::Error::custom)?)
            .expect("new_regtest returns Regtest parameters");
    }

    Ok(Network::new_configured_testnet(params))
}

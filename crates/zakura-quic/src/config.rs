//! Transport configuration (SPEC §9) and its mapping to quinn-proto.
//!
//! Only this module calls quinn-proto config setters (CTRL-0).

use std::{net::SocketAddr, sync::Arc, time::Duration};

use quinn_proto::{
    congestion::{ControllerFactory, NewRenoConfig},
    AckFrequencyConfig, IdleTimeout, MtuDiscoveryConfig, ValidationTokenConfig, VarInt,
};
use serde::{Deserialize, Serialize};

use crate::{cubic::CubicConfig, driver::SOCKET_QUEUE_BYTES};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;

pub(crate) fn private_reordering() -> bool {
    !cfg!(zakura_sim)
        && option_env!("ZAKURA_PRIVATE_BLOCK_MB") == Some("256")
        && std::env::var_os("WAVE_QUIC_REORDER").as_deref() == Some(std::ffi::OsStr::new("1"))
}

/// The private 20-packet send requires the matching reordering settings.
pub(crate) fn private_gso20() -> bool {
    private_reordering()
        && std::env::var_os("WAVE_GSO20").as_deref() == Some(std::ffi::OsStr::new("1"))
        && std::env::var_os("WAVE_COLD_GSO").as_deref() != Some(std::ffi::OsStr::new("1"))
}

/// Default initial congestion window in bytes (CTRL-4).
pub const DEFAULT_INITIAL_WINDOW_BYTES: u64 = 512 * KIB;

/// `quinn-proto`'s default initial window, RFC 9002's
/// `min(10 × 1200, max(2 × 1200, 14,720))`, which CUBIC keeps when
/// `initial_window_bytes` is unset (CTRL-4).
const QUINN_DEFAULT_INITIAL_WINDOW_BYTES: u64 = 12_000;
/// Default handshake deadline in seconds (CTRL-17).
pub const DEFAULT_HANDSHAKE_TIMEOUT_SECS: u32 = 10;
/// Default pending handshakes above which unvalidated sources get a Retry (CTRL-22).
pub const DEFAULT_RETRY_THRESHOLD: u32 = 8;

/// Payload bytes one connection's flow-control credit can make this node hold,
/// whether or not the application reads (CTRL-26).
///
/// That is unread data up to the receive window and our unacknowledged data up
/// to the send window. Per-stream receive windows sit inside the connection
/// window, so they add nothing. Queued datagrams are bounded per socket instead
/// (see [`SOCKET_DATAGRAM_QUEUE_BYTES`]). Reassembly bookkeeping, allocator
/// overhead and our writes still waiting for send credit come on top, so this
/// is not a resident-memory ceiling.
pub const fn connection_memory_bytes(receive_window_bytes: u32, send_window_bytes: u64) -> u64 {
    // Widening u32 to u64 is lossless. Saturating keeps an unvalidated window
    // from wrapping to a small cost.
    (receive_window_bytes as u64).saturating_add(send_window_bytes)
}

/// Datagram bytes one bound socket can queue for its connection tasks, however
/// many connections it serves (DRV-3, CTRL-26).
///
/// Connection tasks drain this queue whether or not the application reads, so
/// it doesn't grow with unread data.
// Widening the driver's usize constant to u64 is lossless on every supported
// target.
pub const SOCKET_DATAGRAM_QUEUE_BYTES: u64 = SOCKET_QUEUE_BYTES as u64;

/// The connection receive window used when `receive_window_bytes` is unset.
// MIB is 2^20, so 32 MiB fits u32.
pub const DEFAULT_RECEIVE_WINDOW_BYTES: u32 = 32 * MIB as u32;

/// The largest `stream_receive_window_bytes` the QUIC config accepts.
pub const MAX_STREAM_RECEIVE_WINDOW_BYTES: u64 = match option_env!("ZAKURA_PRIVATE_BLOCK_MB") {
    // Sync needs credit for a complete response and the next congestion window.
    Some(size) if matches!(size.as_bytes(), b"256") => 512 * MIB,
    _ => 256 * MIB,
};

/// Congestion controller choice (CTRL-3).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CongestionController {
    /// CUBIC per RFC 9438, implemented in this crate, and the default.
    #[default]
    Cubic,
    /// NewReno.
    NewReno,
}

/// `[network.zakura.quic]`: every QUIC setting Zakura controls (SPEC §9.1).
///
/// Defaults reproduce the Iroh backend's behavior, except the initial
/// congestion window (CTRL-4), the handshake deadline (CTRL-17), and the Retry
/// threshold (CTRL-22) (CTRL-0).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct QuicConfig {
    /// Requested `SO_RCVBUF` in bytes (CTRL-1).
    pub recv_buffer_bytes: u32,
    /// Requested `SO_SNDBUF` in bytes (CTRL-2).
    pub send_buffer_bytes: u32,
    /// Congestion controller (CTRL-3).
    pub congestion_controller: CongestionController,
    /// Initial congestion window in bytes, 512 KiB by default; unset keeps the
    /// controller's default (CTRL-4).
    pub initial_window_bytes: Option<u64>,
    /// Floor for loss reductions, in bytes. Loss below the floor keeps the current window. Unset keeps
    /// RFC 9002's two datagrams. CUBIC only (CTRL-41).
    pub min_window_bytes: Option<u64>,
    /// Per-stream receive window in bytes (CTRL-5).
    pub stream_receive_window_bytes: u32,
    /// Connection receive window in bytes; unset uses
    /// [`DEFAULT_RECEIVE_WINDOW_BYTES`], and lets an application choose a
    /// smaller window before it admits a peer (CTRL-6).
    ///
    /// A value equal to [`DEFAULT_RECEIVE_WINDOW_BYTES`] reads as unset, see
    /// [`deserialize_receive_window`].
    #[serde(deserialize_with = "deserialize_receive_window")]
    pub receive_window_bytes: Option<u32>,
    /// Connection send window in bytes (CTRL-7).
    pub send_window_bytes: u64,
    /// Most stream bytes quinn-proto may hold beyond the congestion window,
    /// in bytes; unset keeps the static `send_window_bytes` (CTRL-42).
    pub unsent_low_watermark_bytes: Option<u64>,
    /// Negotiate the ACK-frequency extension (CTRL-9, WIRE-9).
    pub ack_frequency: bool,
    /// Connection idle timeout in seconds (CTRL-10).
    pub idle_timeout_secs: u32,
    /// Connection keepalive interval in seconds (CTRL-11).
    pub keep_alive_interval_secs: u32,
    /// Generic segmentation and receive offload (CTRL-12).
    pub gso: bool,
    /// Initial MTU in bytes (CTRL-13).
    pub initial_mtu: u16,
    /// Path MTU discovery (CTRL-14).
    pub mtu_discovery: bool,
    /// Deadline for a QUIC handshake in seconds, 10 by default; unset means
    /// only the idle timeout bounds it (CTRL-17).
    pub handshake_timeout_secs: Option<u32>,
    /// Maximum connection attempts waiting for a decision (CTRL-18).
    pub max_incoming: u32,
    /// Bytes buffered per connection attempt before a decision (CTRL-19).
    pub incoming_buffer_bytes: u64,
    /// Bytes buffered across all connection attempts (CTRL-20).
    pub incoming_buffer_total_bytes: u64,
    /// Handshakes in progress allowed per source IP; unset means no limit (CTRL-21).
    pub max_pending_per_ip: Option<u32>,
    /// Pending handshakes at which unvalidated sources get a Retry, 8 by
    /// default; unset means never (CTRL-22).
    pub retry_threshold: Option<u32>,
    /// Delay between dial attempts to a node's addresses (CTRL-23).
    pub dial_stagger_ms: u32,
    /// Kernel drop counter poll interval in seconds, Linux only (CTRL-24).
    pub kernel_drop_poll_secs: u32,
}

/// Reads `receive_window_bytes`, treating [`DEFAULT_RECEIVE_WINDOW_BYTES`]
/// as unset.
///
/// Generated configs up to v1.9.0-rc2 wrote `receive_window_bytes =
/// 33554432`. Read as set, that value keeps a 32 MiB window on every pending
/// handshake. An operator who chose exactly 32 MiB on purpose looks the same
/// in an old file and also gets the unset behavior.
fn deserialize_receive_window<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u32>, D::Error> {
    let window = Option::<u32>::deserialize(deserializer)?;
    Ok(window.filter(|&bytes| bytes != DEFAULT_RECEIVE_WINDOW_BYTES))
}

impl Default for QuicConfig {
    fn default() -> Self {
        Self {
            recv_buffer_bytes: 7 * MIB as u32,
            send_buffer_bytes: 7 * MIB as u32,
            congestion_controller: CongestionController::Cubic,
            initial_window_bytes: Some(DEFAULT_INITIAL_WINDOW_BYTES),
            min_window_bytes: None,
            stream_receive_window_bytes: 16 * MIB as u32,
            receive_window_bytes: None,
            send_window_bytes: 32 * MIB,
            unsent_low_watermark_bytes: None,
            ack_frequency: false,
            idle_timeout_secs: 150,
            keep_alive_interval_secs: 10,
            gso: true,
            initial_mtu: 1200,
            mtu_discovery: true,
            handshake_timeout_secs: Some(DEFAULT_HANDSHAKE_TIMEOUT_SECS),
            max_incoming: 65_536,
            incoming_buffer_bytes: 10 * MIB,
            incoming_buffer_total_bytes: 100 * MIB,
            max_pending_per_ip: None,
            retry_threshold: Some(DEFAULT_RETRY_THRESHOLD),
            dial_stagger_ms: 250,
            kernel_drop_poll_secs: 10,
        }
    }
}

/// A configuration value is out of range (CTRL-0).
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid [network.zakura.quic] {key}: {reason}")]
pub struct ConfigError {
    /// The failing key.
    pub key: &'static str,
    /// Why the value is invalid.
    pub reason: String,
}

fn check<T: PartialOrd + std::fmt::Display + Copy>(
    key: &'static str,
    value: T,
    min: T,
    max: T,
) -> Result<(), ConfigError> {
    if value < min || value > max {
        return Err(ConfigError {
            key,
            reason: format!("{value} is outside {min}..={max}"),
        });
    }
    Ok(())
}

impl QuicConfig {
    /// Checks every range in SPEC §9.1.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let buffer = (64 * KIB as u32, GIB as u32);
        check(
            "recv_buffer_bytes",
            self.recv_buffer_bytes,
            buffer.0,
            buffer.1,
        )?;
        check(
            "send_buffer_bytes",
            self.send_buffer_bytes,
            buffer.0,
            buffer.1,
        )?;
        if let Some(window) = self.initial_window_bytes {
            check("initial_window_bytes", window, 14_720, 16 * MIB)?;
        }
        if let Some(window) = self.min_window_bytes {
            check("min_window_bytes", window, 14_720, 16 * MIB)?;
            if self.congestion_controller != CongestionController::Cubic {
                return Err(ConfigError {
                    key: "min_window_bytes",
                    reason: "applies only to congestion_controller = \"cubic\"".into(),
                });
            }
        }
        check(
            "stream_receive_window_bytes",
            u64::from(self.stream_receive_window_bytes),
            64 * KIB,
            MAX_STREAM_RECEIVE_WINDOW_BYTES,
        )?;
        if let Some(window) = self.receive_window_bytes {
            check("receive_window_bytes", u64::from(window), 64 * KIB, GIB)?;
        }
        check("send_window_bytes", self.send_window_bytes, 64 * KIB, GIB)?;
        // `set_limits` can raise a connection's send window above
        // `send_window_bytes` (API-9), and the gate stays within the
        // connection's current send window. So the largest send window bounds
        // the watermark, and an application that raises windows bounds it by
        // the window it raises them to.
        if let Some(lowat) = self.unsent_low_watermark_bytes {
            check("unsent_low_watermark_bytes", lowat, 16 * KIB, GIB)?;
        }
        check("idle_timeout_secs", self.idle_timeout_secs, 30, 600)?;
        check(
            "keep_alive_interval_secs",
            self.keep_alive_interval_secs,
            1,
            60,
        )?;
        if self.idle_timeout_secs <= self.keep_alive_interval_secs.saturating_mul(3) {
            return Err(ConfigError {
                key: "idle_timeout_secs",
                reason: "must exceed keep_alive_interval_secs × 3".into(),
            });
        }
        check("initial_mtu", self.initial_mtu, 1200, 1500)?;
        if let Some(timeout) = self.handshake_timeout_secs {
            check("handshake_timeout_secs", timeout, 2, 60)?;
        }
        check("max_incoming", self.max_incoming, 16, 65_536)?;
        check(
            "incoming_buffer_bytes",
            self.incoming_buffer_bytes,
            4096,
            10 * MIB,
        )?;
        check(
            "incoming_buffer_total_bytes",
            self.incoming_buffer_total_bytes,
            self.incoming_buffer_bytes,
            100 * MIB,
        )?;
        if let Some(limit) = self.max_pending_per_ip {
            check("max_pending_per_ip", limit, 1, 64)?;
        }
        if let Some(threshold) = self.retry_threshold {
            check("retry_threshold", threshold, 0, self.max_incoming)?;
        }
        check("dial_stagger_ms", self.dial_stagger_ms, 0, 5000)?;
        check("kernel_drop_poll_secs", self.kernel_drop_poll_secs, 1, 300)?;
        Ok(())
    }

    /// [`connection_memory_bytes`] for this config's windows (CTRL-26).
    pub fn connection_memory_bytes(&self) -> u64 {
        connection_memory_bytes(self.receive_window(), self.send_window_bytes)
    }

    /// The connection receive window in bytes (CTRL-6).
    pub fn receive_window(&self) -> u32 {
        self.receive_window_bytes
            .unwrap_or(DEFAULT_RECEIVE_WINDOW_BYTES)
    }

    /// The connection idle timeout (CTRL-10).
    pub fn idle_timeout(&self) -> Duration {
        Duration::from_secs(u64::from(self.idle_timeout_secs))
    }

    /// The connection keepalive interval (CTRL-11).
    pub fn keep_alive_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.keep_alive_interval_secs))
    }

    /// The handshake deadline, if set (ADM-6, DIAL-4).
    pub fn handshake_timeout(&self) -> Option<Duration> {
        self.handshake_timeout_secs
            .map(|secs| Duration::from_secs(u64::from(secs)))
    }

    /// Delay between dial attempts (DIAL-3).
    pub fn dial_stagger(&self) -> Duration {
        Duration::from_millis(u64::from(self.dial_stagger_ms))
    }

    /// Kernel drop counter poll interval (SOCK-7).
    pub fn kernel_drop_poll_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.kernel_drop_poll_secs))
    }

    /// Builds the quinn-proto transport config for both directions.
    ///
    /// `max_bidi_streams` is the handshake config's `max_open_streams` (WIRE-8).
    /// `gso` says whether the socket can send segmented batches (SOCK-13).
    pub(crate) fn transport_config(
        &self,
        max_bidi_streams: u32,
        gso: bool,
    ) -> quinn_proto::TransportConfig {
        let mut config = quinn_proto::TransportConfig::default();

        // Wire profile (§5).
        config
            .max_concurrent_bidi_streams(VarInt::from_u32(max_bidi_streams))
            .max_concurrent_uni_streams(VarInt::from_u32(0))
            .datagram_receive_buffer_size(None)
            .datagram_send_buffer_size(0);

        // Windows and timers.
        config
            .stream_receive_window(VarInt::from_u32(self.stream_receive_window_bytes))
            .receive_window(VarInt::from_u32(self.receive_window()))
            .send_window(self.send_window_bytes)
            .max_idle_timeout(Some(IdleTimeout::try_from(self.idle_timeout()).expect(
                "validate() bounds idle_timeout_secs to 600, a valid QUIC VarInt",
            )))
            .keep_alive_interval(Some(self.keep_alive_interval()));

        // Congestion control: always set explicitly (CTRL-3). The driver wraps
        // this factory per connection to observe the controller (OBS-12).
        config.congestion_controller_factory(self.congestion_factory());

        if self.ack_frequency {
            let mut frequency = AckFrequencyConfig::default();
            if private_reordering() {
                // Cold 21 declared nearly half the local seed packets lost
                // despite receiving over 99% of the UDP bytes. Allow six
                // full GSO batches to pass before declaring a gap.
                // Keep a time limit for genuine holes near the end of a send.
                let packets = if private_gso20() { 128 } else { 64 };
                config.packet_threshold(packets).time_threshold(1.5);
                frequency.reordering_threshold(VarInt::from_u32(packets - 1));
            }
            config.ack_frequency_config(Some(frequency));
        }
        config
            .enable_segmentation_offload(self.gso && gso)
            .initial_mtu(self.initial_mtu)
            .mtu_discovery_config(self.mtu_discovery.then(MtuDiscoveryConfig::default));
        config
    }

    /// The configured congestion controller's factory (CTRL-3).
    pub(crate) fn congestion_factory(&self) -> Arc<dyn ControllerFactory + Send + Sync> {
        let initial_window = self.initial_window_bytes;
        match self.congestion_controller {
            CongestionController::Cubic => Arc::new(CubicConfig {
                initial_window: initial_window.unwrap_or(QUINN_DEFAULT_INITIAL_WINDOW_BYTES),
                min_window: self.min_window_bytes,
            }),
            CongestionController::NewReno => {
                let mut cc = NewRenoConfig::default();
                if let Some(window) = initial_window {
                    cc.initial_window(window);
                }
                Arc::new(cc)
            }
        }
    }

    /// Applies the incoming-attempt limits to a server config (ADM-5).
    pub(crate) fn apply_server_limits(&self, server: &mut quinn_proto::ServerConfig) {
        let mut tokens = ValidationTokenConfig::default();
        // WIRE-14: send no NEW_TOKEN frames. Without the `bloom` feature,
        // quinn-proto can't detect token reuse, so it ignores tokens anyway.
        tokens.sent(0);
        server
            .max_incoming(self.max_incoming as usize)
            .incoming_buffer_size(self.incoming_buffer_bytes)
            .incoming_buffer_size_total(self.incoming_buffer_total_bytes)
            .validation_token_config(tokens)
            // WIRE-11: allow migration; PATH-3 re-checks every new address.
            .migration(true);
    }

    /// Builds the endpoint config shared by every socket.
    pub(crate) fn endpoint_config(&self) -> quinn_proto::EndpointConfig {
        // ADM-10: quinn-proto's default is a random ring HMAC reset key per startup.
        let mut config = quinn_proto::EndpointConfig::default();
        // WIRE-5.
        config.grease_quic_bit(false);
        config
    }
}

/// Where and how to bind the endpoint's sockets (API-2).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuicBindConfig {
    /// Socket addresses to bind, one endpoint task each (SOCK-1).
    pub addrs: Vec<SocketAddr>,
    /// Concurrent bidirectional streams per connection (WIRE-8).
    pub max_bidi_streams: u32,
    /// Live QUIC connections the endpoint holds across all its sockets:
    /// handshakes, dial attempts and established connections (ADM-12).
    pub max_connections: usize,
    /// Slots of `max_connections` that only dials may take, so inbound
    /// attempts can't block this node's own dials (ADM-12).
    pub dial_reserve: usize,
    /// Live inbound connections the endpoint holds, counted from accept until
    /// each one closes (ADM-12). `None` leaves inbound attempts limited only
    /// by the dial reserve.
    pub max_inbound_connections: Option<usize>,
    /// Closed connections the endpoint keeps, with their stream buffers
    /// released, until `quinn-proto` drains them (ADM-13).
    pub max_closing_connections: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The transport profile, field by field (WIRE-5 to WIRE-10, WIRE-14,
    /// ADM-5). A `quinn-proto` release that changes a default changes this
    /// snapshot, and COMPAT-4 then decides whether the ALPN must move.
    #[test]
    fn transport_profile_snapshot() {
        let config = QuicConfig::default();
        assert_eq!(
            format!("{:?}", config.transport_config(64, true)),
            "TransportConfig { max_concurrent_bidi_streams: 64, \
             max_concurrent_uni_streams: 0, max_idle_timeout: Some(150000), \
             stream_receive_window: 16777216, receive_window: 33554432, \
             send_window: 33554432, send_fairness: true, packet_threshold: 3, \
             time_threshold: 1.125, initial_rtt: 333ms, initial_mtu: 1200, min_mtu: 1200, \
             mtu_discovery_config: Some(MtuDiscoveryConfig { interval: 600s, \
             upper_bound: 1452, minimum_change: 20, black_hole_cooldown: 60s }), \
             pad_to_mtu: false, ack_frequency_config: None, \
             persistent_congestion_threshold: 3, keep_alive_interval: Some(10s), \
             crypto_buffer_size: 16384, allow_spin: true, \
             datagram_receive_buffer_size: None, datagram_send_buffer_size: 0, \
             enable_segmentation_offload: true, .. }"
        );
        assert_eq!(
            format!("{:?}", config.endpoint_config()),
            "EndpointConfig { max_udp_payload_size: 1472, supported_versions: [1, \
             4278190109, 4278190110, 4278190111, 4278190112, 4278190113, 4278190114], \
             grease_quic_bit: false, rng_seed: None, .. }"
        );

        let tls = crate::tls::TlsConfig::new(&crate::NodeSecretKey::generate());
        let mut server = quinn_proto::ServerConfig::with_crypto(Arc::new(
            tls.server_config(vec![b"p2p-v2/3".to_vec()]).unwrap(),
        ));
        config.apply_server_limits(&mut server);
        let server = format!("{server:?}");
        for field in [
            "sent: 0",
            "migration: true",
            "max_incoming: 65536",
            "incoming_buffer_size: 10485760",
            "incoming_buffer_size_total: 104857600",
        ] {
            assert!(server.contains(field), "{field} missing from {server}");
        }
    }

    /// CTRL-3: Cubic unless the config names NewReno.
    #[test]
    fn congestion_controller_follows_the_config() {
        let build = |config: &QuicConfig| {
            config
                .congestion_factory()
                .build(std::time::Instant::now(), 1200)
                .into_any()
        };
        assert!(build(&QuicConfig::default())
            .downcast::<crate::cubic::Cubic>()
            .is_ok());
        let new_reno = QuicConfig {
            congestion_controller: CongestionController::NewReno,
            ..QuicConfig::default()
        };
        assert!(build(&new_reno)
            .downcast::<quinn_proto::congestion::NewReno>()
            .is_ok());
    }

    /// CTRL-4: default initial window is 512 KiB for every controller; an
    /// explicit setting overrides it and `None` keeps `quinn-proto`'s default.
    #[test]
    fn initial_window_follows_the_config() {
        let now = std::time::Instant::now();
        let initial_window = |config: &QuicConfig| {
            config
                .congestion_factory()
                .build(now, 1200)
                .initial_window()
        };

        assert_eq!(initial_window(&QuicConfig::default()), 512 * KIB);

        let new_reno_default = QuicConfig {
            congestion_controller: CongestionController::NewReno,
            ..QuicConfig::default()
        };
        assert_eq!(initial_window(&new_reno_default), 512 * KIB);

        let custom = QuicConfig {
            initial_window_bytes: Some(64 * KIB),
            ..QuicConfig::default()
        };
        assert_eq!(initial_window(&custom), 64 * KIB);

        let unset_cubic = QuicConfig {
            initial_window_bytes: None,
            ..QuicConfig::default()
        };
        let quinn_cubic_default = Arc::new(quinn_proto::congestion::CubicConfig::default())
            .build(now, 1200)
            .initial_window();
        assert_eq!(initial_window(&unset_cubic), quinn_cubic_default);
        assert!(quinn_cubic_default < 512 * KIB);

        let unset_new_reno = QuicConfig {
            congestion_controller: CongestionController::NewReno,
            initial_window_bytes: None,
            ..QuicConfig::default()
        };
        let quinn_new_reno_default = Arc::new(NewRenoConfig::default())
            .build(now, 1200)
            .initial_window();
        assert_eq!(initial_window(&unset_new_reno), quinn_new_reno_default);
    }

    #[test]
    fn defaults_are_valid_and_match_today() {
        let config = QuicConfig::default();
        config.validate().unwrap();
        assert_eq!(config.recv_buffer_bytes, 7_340_032);
        assert_eq!(config.initial_window_bytes, Some(512 * KIB));
        assert_eq!(config.max_incoming, 65_536);
        assert_eq!(config.incoming_buffer_bytes, 10 * MIB);
        assert_eq!(config.incoming_buffer_total_bytes, 100 * MIB);
        assert_eq!(config.handshake_timeout_secs, Some(10));
        assert_eq!(config.retry_threshold, Some(8));
        assert_eq!(config.congestion_controller, CongestionController::Cubic);
    }

    #[test]
    fn connection_memory_counts_both_windows() {
        // 32 MiB received and 32 MiB sent.
        assert_eq!(QuicConfig::default().connection_memory_bytes(), 64 * MIB);
        let config = QuicConfig {
            receive_window_bytes: Some(1 << 30),
            send_window_bytes: GIB,
            ..QuicConfig::default()
        };
        assert_eq!(config.connection_memory_bytes(), 2 * GIB);
        assert_eq!(SOCKET_DATAGRAM_QUEUE_BYTES, 256 * MIB);
    }

    #[test]
    fn out_of_range_values_name_the_key() {
        let config = QuicConfig {
            recv_buffer_bytes: 10,
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "recv_buffer_bytes");

        let config = QuicConfig {
            idle_timeout_secs: 30,
            keep_alive_interval_secs: 10,
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "idle_timeout_secs");

        let config = QuicConfig {
            receive_window_bytes: Some(32 * 1024),
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "receive_window_bytes");

        // A handshake window below the stream window is valid (CTRL-6).
        let config = QuicConfig {
            receive_window_bytes: Some(1024 * 1024),
            ..QuicConfig::default()
        };
        assert!(config.validate().is_ok());

        let config = QuicConfig {
            retry_threshold: Some(70_000),
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "retry_threshold");

        let config = QuicConfig {
            initial_window_bytes: Some(14_719),
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "initial_window_bytes");

        let config = QuicConfig {
            initial_window_bytes: Some(16 * MIB + 1),
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "initial_window_bytes");

        for bound in [14_720, 16 * MIB] {
            let config = QuicConfig {
                initial_window_bytes: Some(bound),
                ..QuicConfig::default()
            };
            assert!(config.validate().is_ok());
        }

        for (min_window, valid) in [(14_719, false), (14_720, true), (16 * MIB, true)] {
            let config = QuicConfig {
                min_window_bytes: Some(min_window),
                ..QuicConfig::default()
            };
            assert_eq!(config.validate().is_ok(), valid, "{min_window}");
        }
        // NewReno is `quinn-proto`'s and has no floor (CTRL-41).
        let config = QuicConfig {
            congestion_controller: CongestionController::NewReno,
            min_window_bytes: Some(256 * KIB),
            ..QuicConfig::default()
        };
        assert_eq!(config.validate().unwrap_err().key, "min_window_bytes");

        // CTRL-42: at least 16 KiB and at most the largest send window.
        for (lowat, valid) in [
            (16 * KIB - 1, false),
            (16 * KIB, true),
            (32 * MIB + 1, true),
            (GIB, true),
            (GIB + 1, false),
        ] {
            let config = QuicConfig {
                unsent_low_watermark_bytes: Some(lowat),
                ..QuicConfig::default()
            };
            assert_eq!(config.validate().is_ok(), valid, "{lowat}");
        }
        // An endpoint that starts connections at a small send window and
        // raises it once it admits a peer (API-9) binds with a watermark
        // above that first window.
        let config = QuicConfig {
            send_window_bytes: 64 * KIB,
            unsent_low_watermark_bytes: Some(192 * KIB),
            ..QuicConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn toml_parses_and_refuses_unknown_keys() {
        let config: QuicConfig =
            toml::from_str("congestion_controller = \"new_reno\"\nretry_threshold = 0\n").unwrap();
        assert_eq!(config.congestion_controller, CongestionController::NewReno);
        assert_eq!(config.initial_window_bytes, Some(512 * KIB));
        assert_eq!(config.retry_threshold, Some(0));
        config.validate().unwrap();

        let custom_iw: QuicConfig = toml::from_str("initial_window_bytes = 65536\n").unwrap();
        assert_eq!(custom_iw.initial_window_bytes, Some(65_536));
        custom_iw.validate().unwrap();

        let floor: QuicConfig = toml::from_str("min_window_bytes = 262144\n").unwrap();
        assert_eq!(floor.min_window_bytes, Some(256 * KIB));
        floor.validate().unwrap();
        assert_eq!(QuicConfig::default().min_window_bytes, None);

        let gate: QuicConfig = toml::from_str("unsent_low_watermark_bytes = 196608\n").unwrap();
        assert_eq!(gate.unsent_low_watermark_bytes, Some(192 * KIB));
        gate.validate().unwrap();
        assert_eq!(QuicConfig::default().unsent_low_watermark_bytes, None);

        assert!(toml::from_str::<QuicConfig>("transport = \"iroh\"\n").is_err());
        // Keys removed with multipath and BBR refuse to parse (SPEC §17d).
        assert!(toml::from_str::<QuicConfig>("congestion_controller = \"bbr3\"\n").is_err());
        assert!(toml::from_str::<QuicConfig>("path_idle_timeout_secs = 15\n").is_err());
        // qlog output was removed in SPEC version 0.7 (§17e).
        assert!(toml::from_str::<QuicConfig>("qlog_dir = \"/tmp\"\n").is_err());
    }

    #[test]
    fn generated_default_receive_window_reads_as_unset() {
        let old: QuicConfig = toml::from_str("receive_window_bytes = 33554432\n").unwrap();
        assert_eq!(old.receive_window_bytes, None);

        let set: QuicConfig = toml::from_str("receive_window_bytes = 1048576\n").unwrap();
        assert_eq!(set.receive_window_bytes, Some(1_048_576));
    }
}

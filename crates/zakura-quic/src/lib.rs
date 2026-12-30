//! Direct QUIC transport for Zakura's native P2P stack.
//!
//! `zakura-quic` runs Zakura's `p2p-v2/*` protocols over [`quinn_proto`], the
//! sans-I/O QUIC state machine, with its own socket layer and async driver.
//! `docs/specs/zakura-quic.md` is authoritative for its behavior; code
//! comments cite requirement IDs such as `ADM-3`.
//!
//! The crate provides:
//! - node identity types ([`NodeId`], [`NodeKey`], [`NodeSecretKey`], [`NodeAddr`]);
//! - the TLS raw-public-key profile Iroh 1.1 uses;
//! - [`QuicEndpoint`], which binds UDP sockets, admits connection attempts
//!   before the handshake, dials, and shuts down in order;
//! - [`Conn`], an authenticated connection, and its stream handles.
//!
//! One endpoint task owns each socket's `quinn_proto::Endpoint`. One
//! connection task owns each `quinn_proto::Connection`. Handles reach them only
//! through ordered message channels, so no lock guards a QUIC state machine.

mod composite;
mod credential;
#[cfg(any(test, feature = "p2p-fuzz"))]
pub mod fuzz;
mod key;
mod key_list;
mod tls;

pub use composite::{
    COMPOSITE_SIGNATURE_BYTES, MAX_EARLIER_NODE_IDS, ML_DSA_65_KEY_BYTES, ML_DSA_65_KEY_TAG,
    ML_DSA_65_SIGNATURE_BYTES,
};
pub use credential::{
    verify_record_ml_dsa_65, CredentialError, CredentialKey, NodeCredential, MAX_CREDENTIAL_BYTES,
    MAX_CREDENTIAL_KEY_BYTES,
};
pub use key::{
    ForeignKeyList, KeyParsingError, NodeAddr, NodeId, NodeKey, NodeSecretKey, SignatureError,
    KEY_LENGTH,
};
pub use key_list::{
    KeyListError, NodeKeyList, ED25519_KEY_TAG, MAX_NODE_KEYS, MAX_NODE_KEY_LIST_BYTES,
    MIN_NODE_KEY_LIST_BYTES, NODE_KEY_ENTRY_BYTES,
};
pub use tls::TlsConfigError;

mod boundary;
mod config;
mod congestion;
mod conn;
mod cubic;
mod driver;
mod endpoint;
mod error;
mod gaps;
mod inputs;
mod pacing;
#[cfg(zakura_sim)]
mod probe;
#[cfg(any(test, zakura_sim))]
pub mod sim;
mod socket;
mod stream;
pub mod sys;

pub use boundary::{FrameArrival, FrameTag};
pub use config::{
    connection_memory_bytes, ConfigError, CongestionController, QuicBindConfig, QuicConfig,
    DEFAULT_RECEIVE_WINDOW_BYTES, MAX_STREAM_RECEIVE_WINDOW_BYTES, SOCKET_DATAGRAM_QUEUE_BYTES,
};
pub use conn::{
    BanCheck, CongestionStats, Conn, ConnLimits, ConnLoad, ConnObserver, ConnSample, ConnStats,
    DriverStats, RttReader, LOAD_INTERVAL,
};
pub use endpoint::{Acceptor, Admit, IncomingInfo, QuicEndpoint, SocketStats};
#[cfg(zakura_sim)]
pub use endpoint::{AdmissionProbe, AdmissionSample, HandshakeEvent};
pub use error::{
    BindError, ClosedStream, ConnectError, ReadError, ReadExactError, ReadToEndError, WriteError,
};
pub use inputs::{CidGeneratorFactory, EndpointInputs, InitialCidProvider};
pub use pacing::PrivateSeedPacing;
#[cfg(zakura_sim)]
pub use probe::{LoadProbe, SlotProbe};
pub use socket::{BoundSocket, RecvMeta, SocketBuffers, SocketFactory, UdpIo};
pub use stream::{CreditHold, RecvStream, SendStream, MAX_WRITE_AHEAD_BYTES, WRITE_AHEAD_BYTES};

// API-2, API-5: quinn-proto types that appear in this crate's API.
pub use quinn_proto::{
    crypto::{HandshakeTokenKey, HmacKey},
    ConnectionError, ConnectionId, ConnectionIdGenerator, ConnectionStats, FrameStats, PathStats,
    Transmit, UdpStats, VarInt,
};
// rustls traits that `EndpointInputs` takes (TLS-9).
pub use rustls::crypto::{SecureRandom, SupportedKxGroup};

#[cfg(test)]
mod tests;

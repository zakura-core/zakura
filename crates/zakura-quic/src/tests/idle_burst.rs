//! How a block's first message crosses a connection that was almost idle.
//!
//! Every link delays each datagram by a fixed time on the paused clock, so a
//! delivery time holds only what the transport adds to that delay.

use bytes::Bytes;

use super::*;

/// One-way delay of the emulated path: a 100 ms round trip.
const DELAY: Duration = Duration::from_millis(50);
/// The header message of a 128 MB block.
const HEADER_BYTES: usize = 274 * 1024;
/// Gap between two gossip frames in one direction.
const GOSSIP_INTERVAL: Duration = Duration::from_millis(50);
const GOSSIP_BYTES: usize = 600;
/// How long a reader keeps a frame's credit after it read the frame.
const PROCESSING: Duration = Duration::from_millis(2);

/// Two connected endpoints on a network with a fixed delay.
struct Pair {
    _endpoints: (QuicEndpoint, QuicEndpoint),
    dialer: Conn,
    listener: Conn,
    pump: tokio::task::JoinHandle<()>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

fn delayed_net() -> SimNet {
    let net = SimNet::new(LinkModel {
        min_delay: DELAY,
        max_delay: DELAY + Duration::from_millis(1),
        reorder: false,
        loss_budget: 0,
    });
    net.set_payload_digests(false);
    net
}

async fn pair(config: &QuicConfig) -> Pair {
    let net = delayed_net();
    let pump = tokio::spawn(pump(net.clone()));
    let bind = |addr| {
        let bind = QuicBindConfig {
            addrs: vec![addr],
            ..loopback()
        };
        QuicEndpoint::bind_with(
            NodeSecretKey::generate(),
            &bind,
            config,
            net.clone(),
            crate::EndpointInputs::default(),
        )
        .unwrap()
    };
    let server = bind(sim_addr(1));
    let (handled, mut inbound) = mpsc::unbounded_channel();
    server.serve(HoldAcceptor { handled }).unwrap();
    let client = bind(sim_addr(2));
    let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());
    let dialer = client.connect(addr, &[ALPN]).await.unwrap();
    let listener = inbound.recv().await.unwrap();
    Pair {
        _endpoints: (server, client),
        dialer,
        listener,
        pump,
    }
}

fn frame(len: usize) -> Bytes {
    let mut frame = u32::try_from(len).unwrap().to_be_bytes().to_vec();
    frame.resize(4 + len, 7);
    frame.into()
}

/// Reads frames as the node does: it holds each frame's credit from its
/// length prefix until it has processed the frame. Reports each frame's
/// length and arrival time.
async fn read_frames(
    mut recv: crate::RecvStream,
    arrivals: mpsc::UnboundedSender<(usize, tokio::time::Instant)>,
) {
    let mut len = [0; 4];
    while recv.read_exact(&mut len).await.is_ok() {
        let len = u32::from_be_bytes(len) as usize;
        let hold = recv.hold_credit(len as u64);
        let mut payload = vec![0; len];
        if recv.read_exact(&mut payload).await.is_err() {
            return;
        }
        let _ = arrivals.send((len, tokio::time::Instant::now()));
        tokio::spawn(async move {
            tokio::time::sleep(PROCESSING).await;
            drop(hold);
        });
    }
}

/// Sends a gossip frame every [`GOSSIP_INTERVAL`] from `from` to `to`.
async fn gossip(from: &Conn, to: &Conn) {
    let (mut send, _recv) = from.open_bi().await.unwrap();
    send.write_chunk(frame(GOSSIP_BYTES)).await.unwrap();
    let (_send, recv) = to.accept_bi().await.unwrap();
    let (arrivals, mut arrived) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let _keep = (_recv, _send);
        read_frames(recv, arrivals).await;
    });
    tokio::spawn(async move { while arrived.recv().await.is_some() {} });
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(GOSSIP_INTERVAL).await;
            if send.write_chunk(frame(GOSSIP_BYTES)).await.is_err() {
                return;
            }
        }
    });
}

/// A stream that carries block messages from the dialer to the listener.
struct Blocks {
    send: crate::SendStream,
    arrived: mpsc::UnboundedReceiver<(usize, tokio::time::Instant)>,
    _halves: (crate::RecvStream, crate::SendStream),
}

impl Blocks {
    async fn open(pair: &Pair) -> Self {
        let (mut send, back) = pair.dialer.open_bi().await.unwrap();
        send.write_chunk(frame(1)).await.unwrap();
        let (forth, recv) = pair.listener.accept_bi().await.unwrap();
        let (arrivals, mut arrived) = mpsc::unbounded_channel();
        tokio::spawn(read_frames(recv, arrivals));
        arrived.recv().await.unwrap();
        Self {
            send,
            arrived,
            _halves: (back, forth),
        }
    }

    /// Sends one message and returns the time until the listener read it all.
    async fn deliver(&mut self, len: usize) -> Duration {
        let sent = tokio::time::Instant::now();
        self.send.write_chunk(frame(len)).await.unwrap();
        let (read, at) = self.arrived.recv().await.unwrap();
        assert_eq!(read, len);
        at - sent
    }
}

/// The first message after a quiet period arrives after the path's delay plus
/// the time the pacer needs to send it. The bucket holds the first 14.5 KB,
/// and 1.25 initial windows per round trip carry the rest in 42 ms. A sender
/// that wakes only when the bucket is full needs 45 ms or more, because the
/// millisecond timer fires late (`PACING_LEAD`).
#[tokio::test(start_paused = true)]
async fn a_header_message_after_a_quiet_period_needs_no_extra_round_trip() {
    let pair = pair(&test_config()).await;
    gossip(&pair.dialer, &pair.listener).await;
    gossip(&pair.listener, &pair.dialer).await;
    let mut blocks = Blocks::open(&pair).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let took = blocks.deliver(HEADER_BYTES).await;
    assert!(took < DELAY + Duration::from_millis(44), "{took:?}");
}

/// API-10: an almost idle connection whose reader holds each frame's credit
/// for a while spends no packets on giving that credit back.
#[tokio::test(start_paused = true)]
async fn quiet_connections_send_no_credit() {
    let pair = pair(&test_config()).await;
    gossip(&pair.dialer, &pair.listener).await;
    gossip(&pair.listener, &pair.dialer).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = pair.listener.stats().await.unwrap().connection.frame_tx;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = pair.listener.stats().await.unwrap().connection.frame_tx;
    assert!(after.stream >= before.stream + 30);
    assert_eq!(after.max_data, before.max_data);
}

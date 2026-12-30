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

fn delayed_net(delay: Duration) -> SimNet {
    let net = SimNet::new(LinkModel {
        min_delay: delay,
        max_delay: delay + Duration::from_millis(1),
        reorder: false,
        loss_budget: 0,
    });
    net.set_payload_digests(false);
    net
}

async fn pair(config: &QuicConfig) -> Pair {
    delayed_pair(config, DELAY).await
}

async fn delayed_pair(config: &QuicConfig, delay: Duration) -> Pair {
    let net = delayed_net(delay);
    let pump = tokio::spawn(pump(net.clone()));
    pair_with_pump(config, net, pump).await
}

async fn pair_with_pump(
    config: &QuicConfig,
    net: SimNet,
    pump: tokio::task::JoinHandle<()>,
) -> Pair {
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

/// Compare the private 256 MB metadata frame across the same emulated paths.
#[tokio::test(start_paused = true)]
#[ignore]
async fn private_header_pacing() {
    for ms in [5, 50, 85, 120] {
        let delay = Duration::from_millis(ms);
        for mib in [1, 2, 3] {
            let config = QuicConfig {
                initial_window_bytes: Some(mib << 20),
                unsent_low_watermark_bytes: Some(2 << 20),
                ..test_config()
            };
            let pair = delayed_pair(&config, delay).await;
            gossip(&pair.dialer, &pair.listener).await;
            gossip(&pair.listener, &pair.dialer).await;
            let mut blocks = Blocks::open(&pair).await;
            blocks.send.set_priority(20).unwrap();
            blocks.send.set_write_ahead(1 << 20);
            for rep in 0..3 {
                tokio::time::sleep(Duration::from_secs(2)).await;
                let cwnd = pair.dialer.stats().await.unwrap().connection.path.cwnd;
                let elapsed = blocks.deliver(558_000 - 4).await;
                assert!(elapsed >= delay);
                println!("PACING {ms} {mib} {rep} {cwnd} {}", elapsed.as_micros());
            }
        }
    }
}

/// Replay an ordered metadata frame and a holder's 50 parts on one connection.
#[tokio::test(start_paused = true)]
#[ignore = "private delivery experiment"]
async fn delivery15_ordered_frames() {
    for ms in [5, 128] {
        for floor in [14_720, 1 << 20] {
            for ahead in [256 << 10, 1 << 20] {
                for meta in [557_840, 557_840 - (1 + 32_039 * 12 + 62 * 86 * 32)] {
                    let config = QuicConfig {
                        initial_window_bytes: Some(2 << 20),
                        min_window_bytes: Some(floor),
                        unsent_low_watermark_bytes: Some(2 << 20),
                        ..test_config()
                    };
                    let pair = delayed_pair(&config, Duration::from_millis(ms)).await;
                    let mut stream = Blocks::open(&pair).await;
                    stream.send.set_write_ahead(ahead);
                    stream.send.set_priority(20).unwrap();
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let start = tokio::time::Instant::now();
                    stream.send.write_chunk(frame(meta - 4)).await.unwrap();
                    for _ in 0..50 {
                        stream.send.write_chunk(frame(65_986 - 4)).await.unwrap();
                    }
                    let queued = start.elapsed().as_micros();
                    let mut times = Vec::new();
                    for index in 0..=50 {
                        let (len, at) = stream.arrived.recv().await.unwrap();
                        assert_eq!(len + 4, if index == 0 { meta } else { 65_986 });
                        times.push((at - start).as_micros());
                    }
                    assert!(times.windows(2).all(|t| t[0] <= t[1]));
                    let path = pair.dialer.stats().await.unwrap().connection.path;
                    println!(
                        "DELIVERY {ms} {floor} {ahead} {meta} {queued} {} {} {} {} {}",
                        times[0], times[1], times[50], path.cwnd, path.lost_packets
                    );
                }
            }
        }
    }
}

/// SimNet disables segmentation. Use the loopback driver to measure actual batches.
#[tokio::test]
#[ignore = "private loopback transport experiment"]
async fn delivery15_loopback_segments() {
    let payload = vec![0x15; 50 * 65_986 + 2747];
    for floor in [14_720, 1 << 20] {
        let config = QuicConfig {
            initial_window_bytes: Some(2 << 20),
            min_window_bytes: Some(floor),
            ..test_config()
        };
        let server = server_with(&config, &loopback(), &[ALPN], |_| Admit::Accept);
        let client = QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &config).unwrap();
        let conn = client.connect(server.addr(), &[ALPN]).await.unwrap();
        for rep in 0..3 {
            let before = conn.stats().await.unwrap();
            let start = std::time::Instant::now();
            let received = tokio::time::timeout(TEST_TIMEOUT, echo(&conn, &payload))
                .await
                .unwrap();
            let elapsed = start.elapsed().as_micros();
            assert_eq!(received, payload);
            let after = conn.stats().await.unwrap();
            let packets = after.driver.datagrams_sent - before.driver.datagrams_sent;
            let sends = after.driver.transmits - before.driver.transmits;
            let lost = after.connection.path.lost_packets - before.connection.path.lost_packets;
            assert!(sends > 0 && packets >= sends);
            println!("LOOP {floor} {rep} {packets} {sends} {lost} {elapsed}");
        }
    }
}

/// Send 4,416 equal frames over one UDP socket to 23 or 15 holders.
/// Each receiver verifies the bytes before reporting completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 10)]
#[ignore = "private two-tier socket pacing experiment"]
async fn private_tree_fanout() {
    const FRAMES: usize = 4416;
    const SIZE: usize = 65_986;
    let config = QuicConfig {
        initial_window_bytes: Some(2 << 20),
        min_window_bytes: Some(1 << 20),
        send_buffer_bytes: 32 << 20,
        recv_buffer_bytes: 32 << 20,
        unsent_low_watermark_bytes: Some(2 << 20),
        ack_frequency: true,
        ..test_config()
    };
    for fanout in [15, 23] {
        let client = QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &config).unwrap();
        let mut peers = vec![];
        for _ in 0..fanout {
            let server =
                QuicEndpoint::bind(NodeSecretKey::generate(), &loopback(), &config).unwrap();
            let (handled, mut inbound) = mpsc::unbounded_channel();
            server.serve(HoldAcceptor { handled }).unwrap();
            let addr = NodeAddr::with_addrs(server.local_id(), server.local_addrs());
            let dialer = client.connect(addr, &[ALPN]).await.unwrap();
            let listener = inbound.recv().await.unwrap();
            peers.push((server, dialer, listener));
        }
        for repeat in 0..2 {
            let start = std::time::Instant::now();
            let mut jobs = tokio::task::JoinSet::new();
            for (i, (_, dialer, listener)) in peers.iter().enumerate() {
                let (dialer, listener) = (dialer.clone(), listener.clone());
                jobs.spawn(async move {
                    let before = dialer.stats().await.unwrap();
                    let expected = Bytes::from(vec![i as u8; SIZE]);
                    let n = FRAMES / fanout + usize::from(i < FRAMES % fanout);
                    let writer = async {
                        let (mut send, _back) = dialer.open_bi().await.unwrap();
                        send.set_write_ahead(1 << 20);
                        for _ in 0..n {
                            send.write_chunk(expected.clone()).await.unwrap();
                        }
                    };
                    let reader = async {
                        let (_back, mut recv) = listener.accept_bi().await.unwrap();
                        let mut buf = vec![0; SIZE];
                        for _ in 0..n {
                            recv.read_exact(&mut buf).await.unwrap();
                            assert_eq!(buf, expected);
                        }
                        start.elapsed().as_micros()
                    };
                    let (_, elapsed) = tokio::join!(writer, reader);
                    let after = dialer.stats().await.unwrap();
                    (
                        elapsed,
                        after.connection.path.lost_packets - before.connection.path.lost_packets,
                        after.driver.datagrams_sent - before.driver.datagrams_sent,
                    )
                });
            }
            let mut times = vec![];
            let mut lost = 0;
            let mut sent = 0;
            while let Some(job) = tokio::time::timeout(TEST_TIMEOUT, jobs.join_next())
                .await
                .unwrap()
            {
                let (elapsed, l, n) = job.unwrap();
                times.push(elapsed);
                lost += l;
                sent += n;
            }
            times.sort_unstable();
            assert_eq!(times.len(), fanout);
            let last = times[fanout - 1];
            let mbps = (FRAMES * SIZE * 8) as u128 / last;
            println!(
                "TREE {fanout} {repeat} {mbps} {sent} {lost} {} {} {last}",
                times[0],
                times[fanout / 2]
            );
        }
    }
}

/// Compare bursts with identical link delays and a known number of missing
/// datagrams. SimNet sends packets individually. Rotate groups of ten to
/// approximate a late GSO batch at the receiver. The 240 ms sender often
/// emits fewer than 20 packets per tick, so use five behind five there.
#[tokio::test(start_paused = true)]
#[ignore = "private loss and reordering experiment"]
async fn private_reorder() {
    let config = QuicConfig {
        initial_window_bytes: Some(2 << 20),
        min_window_bytes: Some(1 << 20),
        unsent_low_watermark_bytes: Some(2 << 20),
        ack_frequency: true,
        ..test_config()
    };
    for rtt_ms in [2, 38, 60, 240] {
        let delay = Duration::from_millis(rtt_ms / 2);
        let frames = if rtt_ms == 240 { 20 } else { 120 };
        for (mode, reorder, early, tail) in [
            ("clean", false, false, false),
            ("reorder", true, false, false),
            ("loss", false, true, false),
            ("both", true, true, false),
            ("tail", false, false, true),
        ] {
            let net = SimNet::new(LinkModel {
                min_delay: delay,
                max_delay: delay + Duration::from_millis(1),
                reorder: true,
                loss_budget: 1,
            });
            net.set_payload_digests(false);
            let drop_next = Arc::new(AtomicBool::new(false));
            let rotated = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicUsize::new(0));
            let pump = tokio::spawn({
                let net = net.clone();
                let drop_next = drop_next.clone();
                let dropped = dropped.clone();
                let rotated = rotated.clone();
                async move {
                    loop {
                        let mut ready = net.deliverable();
                        let first = ready.partition_point(|id| id.link.src != sim_addr(2));
                        if reorder {
                            let (group_size, late) = if rtt_ms == 240 { (10, 5) } else { (40, 10) };
                            for group in ready[first..].chunks_exact_mut(group_size) {
                                group.rotate_left(late);
                                rotated.fetch_add(late, Ordering::Relaxed);
                            }
                        }
                        for id in ready {
                            if id.link.src == sim_addr(2)
                                && ((early && id.seq == 90)
                                    || drop_next.swap(false, Ordering::Relaxed))
                            {
                                net.drop_datagram(id).unwrap();
                                dropped.fetch_add(1, Ordering::Relaxed);
                            } else {
                                net.deliver(id).unwrap();
                            }
                        }
                        assert!(net.can_advance());
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
            });
            let pair = pair_with_pump(&config, net, pump).await;
            let mut stream = Blocks::open(&pair).await;
            stream.send.set_write_ahead(1 << 20);
            tokio::time::sleep(Duration::from_secs(2)).await;
            let before = pair.dialer.stats().await.unwrap().connection;
            let start = tokio::time::Instant::now();
            let burst = tokio::time::timeout(TEST_TIMEOUT, async {
                for _ in 0..frames {
                    stream.send.write_chunk(frame(65_986 - 4)).await.unwrap();
                }
                let mut took = Duration::ZERO;
                for _ in 0..frames {
                    let (len, at) = stream.arrived.recv().await.unwrap();
                    assert_eq!(len + 4, 65_986);
                    took = at - start;
                }
                took
            })
            .await
            .unwrap();
            tokio::time::sleep(delay * 2 + Duration::from_millis(60)).await;
            // Leave fewer than 64 later packets to exercise time-based recovery.
            drop_next.store(tail, Ordering::Relaxed);
            let last = tokio::time::timeout(TEST_TIMEOUT, stream.deliver(24_000))
                .await
                .unwrap();
            tokio::time::sleep(delay * 2 + Duration::from_millis(60)).await;
            let after = pair.dialer.stats().await.unwrap().connection;
            let lost = after.path.lost_packets - before.path.lost_packets;
            let bytes = after.udp_tx.bytes - before.udp_tx.bytes;
            let rotated = rotated.load(Ordering::Relaxed);
            let dropped = dropped.load(Ordering::Relaxed);
            assert_eq!(dropped, usize::from(early || tail));
            println!(
                "REORDER {rtt_ms} {mode} {frames} {rotated} {dropped} {lost} {bytes} {} {} {}",
                burst.as_micros(),
                last.as_micros(),
                after.path.cwnd
            );
        }
    }
}

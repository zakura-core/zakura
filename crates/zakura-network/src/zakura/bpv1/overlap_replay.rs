//! Replays partly overlapping blocks between real nodes over real QUIC.
//!
//! Every node runs in this process, so one clock times all of them. The
//! caller shapes loopback, for example with `tc netem` in a network
//! namespace. The verifier port answers at once: the replay measures delivery
//! up to the assembled body, not consensus verification. The CPU is shared,
//! so compare arms only with each other.
//!
//! `REPLAY_NODES`, `REPLAY_MB`, `REPLAY_HIT`, `REPLAY_MISS`, `REPLAY_LOAD`,
//! `REPLAY_LEAD_MS` and `REPLAY_BLOCKS` choose the case.

use std::{
    collections::HashMap,
    str::FromStr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use zakura_chain::{
    block::{self, Block, Height},
    serialization::ZcashSerialize,
    transaction::{self, Transaction, VerifiedUnminedTx},
    transparent,
};
use zakura_node_services::{
    block_memory::OwnedBlock,
    body_claims::SharedBodyClaims,
    mempool::port::{pool_port, ChainTip, PoolInbox, PoolSnapshot},
};
use zakura_rt::sync::CancellationToken;

use super::commitment::versioned_commitment;
use super::{
    blocks::WorkId,
    bpv1_service_id,
    fuzz::chain::{block_of, committed_coinbase, v6_tx},
    hint_schedule::{HintOrder, HintSchedule},
    miner_mesh::trial::tests::after_a_stale_acknowledgement,
    overlap::{overlap, Overlap},
    ports::PortFuture,
    repair_bytes::RepairBytes,
    slices::SliceUse,
    split::HintMode,
    test_support::{ports, propagation_pool, regtest_nu7, wait_until},
    tree::TreeUse,
    BlockVerifierPort, Bpv1Handle, Bpv1Service, Bpv1Startup, HavePacing, Profile, VerifierVerdict,
    ZakuraBpv1Config,
};
use crate::zakura::{
    testkit::{LocalEndpointFactory, ZakuraTestNode},
    CustomService, ZakuraLocalLimits,
};

/// One transaction's serialized size, near the fleet's spends.
const TX_BYTES: usize = 7_990;

fn setting<T: FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(text) => text
            .parse()
            .unwrap_or_else(|_| panic!("{name} must parse, got {text}")),
        Err(_) => default,
    }
}

/// Answers every block at once and keeps when it came.
#[derive(Clone, Default)]
struct TimedVerifier(Arc<Mutex<HashMap<block::Hash, Instant>>>);

impl BlockVerifierPort for TimedVerifier {
    fn submit(&self, block: OwnedBlock, _work_id: WorkId) -> PortFuture<'_, VerifierVerdict> {
        self.0
            .lock()
            .unwrap()
            .entry(block.hash())
            .or_insert_with(Instant::now);
        Box::pin(async { VerifierVerdict::Valid })
    }
}

struct Node {
    node: ZakuraTestNode,
    handle: Bpv1Handle,
    verifier: TimedVerifier,
    pool: PoolInbox,
}

async fn node(seed: u64, height: Height, shutdown: &CancellationToken, overlap: &Overlap) -> Node {
    let (pool, inbox) = pool_port();
    let verifier = TimedVerifier::default();
    let mut ports = ports(height.0, verifier.clone(), SharedBodyClaims::new());
    ports.pool = Some(pool.reader());
    let config = ZakuraBpv1Config {
        compact_proposals: true,
        compact_reuse: true,
        ..ZakuraBpv1Config::default()
    };
    let memory = propagation_pool(&config, Profile::W2);
    let startup = Bpv1Startup {
        config,
        have_pacing: HavePacing::default(),
        profile: Profile::W2,
        network: regtest_nu7(),
        local_node: LocalEndpointFactory::secret_key(seed).public(),
        ports,
        shutdown: shutdown.clone(),
    };
    let (service, handle) = Bpv1Service::start_with(startup, memory, overlap, None);
    let service = CustomService {
        service,
        provides: vec![bpv1_service_id()],
        seeks: vec![bpv1_service_id()],
        tx_relay_sessions: None,
    };
    let limits = ZakuraLocalLimits::from_config(&crate::Config::default());
    // The fleet's transport settings. The kernel can clamp the socket buffers.
    let mut quic = limits.quic.clone();
    quic.initial_window_bytes = Some(2 << 20);
    quic.stream_receive_window_bytes = 256 << 20;
    quic.send_window_bytes = 352 << 20;
    quic.unsent_low_watermark_bytes = Some(2 << 20);
    quic.recv_buffer_bytes = 32 << 20;
    let node = ZakuraTestNode::builder(seed)
        .limits(limits)
        .max_connections_per_ip(64)
        .quic_config(quic)
        .supported_capabilities(
            overlap
                .streams()
                .iter()
                .fold(0, |bits, stream| bits | stream.capability),
        )
        .custom_service(service)
        .spawn()
        .await
        .unwrap();
    Node {
        node,
        handle,
        verifier,
        pool: inbox,
    }
}

/// Connects every pair of `nodes` and waits for their sessions.
async fn connect_all(nodes: &[Node]) {
    for (at, dialer) in nodes.iter().enumerate() {
        for peer in &nodes[at + 1..] {
            dialer
                .node
                .connect_native(&peer.node, Duration::from_secs(20))
                .await
                .unwrap();
        }
    }
    let ready = async {
        while nodes
            .iter()
            .any(|node| node.handle.live_sessions() + 1 < nodes.len())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), ready)
        .await
        .expect("every pair opens a session");
}

/// `count` distinct transactions of about [`TX_BYTES`] each.
fn transactions(height: Height, round: u32, count: u32) -> Vec<Arc<Transaction>> {
    (0..count)
        .map(|index| {
            let mut script = vec![0x6a, 0x4d];
            let data = TX_BYTES - 100;
            script.extend(u16::try_from(data).unwrap().to_le_bytes());
            script.resize(script.len() + data, 0x5a);
            script[4..8].copy_from_slice(&round.to_le_bytes());
            script[8..12].copy_from_slice(&index.to_le_bytes());
            let mut tx = v6_tx(height, 1, 1_000, &script);
            if let Transaction::V6 { inputs, .. } = &mut tx {
                // The parser rejects an input that spends the zero hash.
                let mut hash = [1; 32];
                hash[..4].copy_from_slice(&round.to_le_bytes());
                hash[4..8].copy_from_slice(&index.to_le_bytes());
                if let transparent::Input::PrevOut { outpoint, .. } = &mut inputs[0] {
                    outpoint.hash = transaction::Hash(hash);
                }
            }
            Arc::new(tx)
        })
        .collect()
}

/// Which of `count` transactions receiver `at` holds. Receivers miss different
/// transactions, unless the caller gives them all the same `at`.
fn held(count: usize, percent: usize, clustered: bool, at: usize) -> impl Fn(usize) -> bool {
    move |index| {
        if clustered {
            // The misses are one run, a quarter of the block apart per receiver.
            let missing = count * (100 - percent) / 100;
            let start = at * count / 4;
            (index + count - start % count) % count >= missing
        } else {
            // SplitMix64's finalizer spreads the misses.
            let mut z = (index as u64) << 8 | at as u64;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % 100 < percent as u64
        }
    }
}

fn block(proposer: &Bpv1Handle, height: Height, txs: &[Arc<Transaction>]) -> Block {
    let mut body = Vec::new();
    let mut lengths = Vec::new();
    for tx in txs {
        let start = body.len();
        tx.zcash_serialize(&mut body).unwrap();
        lengths.push(u32::try_from(body.len() - start).unwrap());
    }
    let ids: Vec<_> = txs.iter().map(|tx| tx.unmined_id()).collect();
    let root = [0x99; 32];
    let commitment = proposer
        .prepare_commitment(root, height, &ids, &body, &lengths)
        .unwrap();
    let mut all = vec![Arc::new(committed_coinbase(height, &commitment.script))];
    all.extend(txs.iter().cloned());
    block_of(root, all)
}

fn fill(node: &Node, txs: &[Arc<Transaction>], holds: impl Fn(usize) -> bool) {
    let pool = txs
        .iter()
        .enumerate()
        .filter(|(index, _)| holds(*index))
        .map(|(_, tx)| {
            VerifiedUnminedTx::new(
                Arc::clone(tx).into(),
                10_000_000i64.try_into().unwrap(),
                0,
                0,
                Arc::default(),
            )
            .unwrap()
        })
        .collect();
    let tip = ChainTip {
        height: Height(0),
        hash: block::Hash([0; 32]),
    };
    node.pool.publish([], |seq| {
        PoolSnapshot::new(tip, seq, pool, Default::default())
    });
}

/// The megabytes on the loopback device and this process's CPU milliseconds so
/// far, for all nodes together.
fn costs() -> (f64, f64) {
    let devices = std::fs::read_to_string("/proc/self/net/dev").unwrap_or_default();
    let bytes = devices
        .lines()
        .filter_map(|line| line.trim().strip_prefix("lo:"))
        .filter_map(|line| line.split_whitespace().next()?.parse::<f64>().ok())
        .sum::<f64>();
    // The 14th and 15th fields count user and system time in 10 ms ticks. The
    // second field is the name in parentheses.
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields = stat.rsplit(')').next().unwrap_or_default();
    let ticks: f64 = fields
        .split_whitespace()
        .skip(11)
        .take(2)
        .filter_map(|field| field.parse::<f64>().ok())
        .sum();
    (bytes / 1e6, ticks * 10.0)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "timing replay: shape loopback first, one case per process"]
// `replay.sh` reads one line per block and receiver.
#[allow(clippy::print_stdout)]
async fn overlap_replay() {
    if let Ok(filter) = std::env::var("REPLAY_LOG") {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_ansi(false)
            .with_writer(std::io::stderr)
            .init();
    }
    let nodes: u64 = setting("REPLAY_NODES", 2);
    let megabytes: usize = setting("REPLAY_MB", 32);
    let hit: usize = setting("REPLAY_HIT", 90);
    // `scattered`, `clustered`, or `shared`: scattered, and the same for all.
    let miss = setting("REPLAY_MISS", "scattered".to_owned());
    let load = setting("REPLAY_LOAD", "idle".to_owned());
    let lead = Duration::from_millis(setting("REPLAY_LEAD_MS", 50));
    let rounds: u32 = setting("REPLAY_BLOCKS", 3);
    let height = Height(20);
    let count = u32::try_from(megabytes * 1_000_000 / (TX_BYTES + 10)).unwrap();

    let shutdown = CancellationToken::new();
    let mut all = Vec::new();
    for seed in 1..=nodes {
        let node = node(seed, height, &shutdown, overlap()).await;
        all.push((node.node.node_addr().await.direct, node));
    }
    // `replay.sh` places the nodes by their ports.
    all.sort_by(|a, b| a.0.cmp(&b.0));
    let all: Vec<_> = all.into_iter().map(|(_, node)| node).collect();
    connect_all(&all).await;
    // The modes that this process runs, not those that its caller meant.
    println!("REPLAY {{\"modes\":\"{:?}\"}}", overlap());
    let (proposer, receivers) = all.split_first().unwrap();
    // Let the path estimates settle.
    tokio::time::sleep(Duration::from_millis(500)).await;

    for round in 0..rounds {
        let txs = transactions(height, round, count);
        let solved = block(&proposer.handle, height, &txs);
        if overlap().parity {
            assert_eq!(format(&solved), 4);
        }
        // The competing block leaves every receiver without its transactions,
        // so its parts are in transit when the measured block comes.
        let other = (load != "idle").then(|| {
            let txs = transactions(height, round + 1_000, count);
            (block(&proposer.handle, height, &txs), txs)
        });
        for (at, receiver) in receivers.iter().enumerate() {
            let mut mempool = txs.clone();
            let mine = held(
                txs.len(),
                hit,
                miss == "clustered",
                if miss == "shared" { 0 } else { at },
            );
            let measured = txs.len();
            if load == "repair" {
                // Half of the competing block is here, so the receiver asks
                // for the rest.
                mempool.extend(other.iter().flat_map(|(_, txs)| txs.iter().cloned()));
            }
            fill(receiver, &mempool, |index| {
                if index < measured {
                    mine(index)
                } else {
                    index % 100 < 50
                }
            });
        }
        if let Some((other, _)) = &other {
            assert!(proposer.handle.publish_solved_block(other, height.0));
            tokio::time::sleep(lead).await;
        }
        let id = solved.hash();
        let before = costs();
        let mut dones = Vec::new();
        let start = Instant::now();
        assert!(proposer.handle.publish_solved_block(&solved, height.0));
        let returned = start.elapsed();
        for (at, receiver) in receivers.iter().enumerate() {
            let done = loop {
                let seen = receiver.verifier.0.lock().unwrap().get(&id).copied();
                if let Some(seen) = seen {
                    break seen;
                }
                assert!(
                    start.elapsed() < Duration::from_secs(60),
                    "receiver {at} never assembled the block"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            dones.push(done);
        }
        let (wire_mb, cpu_ms) = costs();
        println!(
            "REPLAY {{\"round\":{round},\"wire_mb\":{:.3},\"cpu_ms\":{:.0}}}",
            wire_mb - before.0,
            cpu_ms - before.1
        );
        // Let the rest of the traffic drain, so the repair counts include it.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let layout = proposer.handle.block_layout(&id);
        for (at, (receiver, done)) in receivers.iter().zip(dones).enumerate() {
            let stages: Vec<String> = receiver
                .handle
                .block_stages(&id)
                .into_iter()
                .map(|(name, when)| {
                    let ms = when.map_or("null".to_owned(), |when| {
                        let since = when.into_std().saturating_duration_since(start);
                        format!("{:.3}", since.as_secs_f64() * 1e3)
                    });
                    format!("\"{name}\":{ms}")
                })
                .collect();
            let mine = held(
                txs.len(),
                hit,
                miss == "clustered",
                if miss == "shared" { 0 } else { at },
            );
            let repair = receiver.handle.block_repair(&id);
            let repair = layout
                .as_ref()
                .zip(repair)
                .map(|(layout, repair)| RepairBytes::count(layout, &repair, mine));
            // A run without `WAVE_REPAIR_TRACE` times the nodes alone.
            if let Some(repair) = repair.as_ref().filter(|_| hit == 100) {
                assert!(repair.is_empty(), "a full hit asked for data: {repair:?}");
            }
            let repair = repair.map_or(String::new(), |repair| repair.json(start));
            println!(
                "REPLAY {{\"round\":{round},\"receiver\":{at},\"publish\":{:.3},\"done\":{:.3},\
                 \"stages\":{{{}}}{repair}}}",
                returned.as_secs_f64() * 1e3,
                (done - start).as_secs_f64() * 1e3,
                stages.join(",")
            );
        }
    }
    shutdown.cancel();
    for node in &all {
        node.node.shutdown().await;
    }
}

/// Which commitment format `block`'s coinbase carries.
fn format(block: &Block) -> u8 {
    versioned_commitment(&block.transactions[0]).unwrap().0
}

/// Two nodes that read split announcements use them between each other. A
/// session with an older node keeps the released layout in both directions, and
/// no template then commits to a manifest that the older node can't check.
#[tokio::test(flavor = "multi_thread")]
async fn split_and_older_nodes_exchange_blocks_in_both_directions() {
    let height = Height(20);
    let split = Overlap {
        split_entries: 8,
        ..Overlap::default()
    };
    let released = Overlap::default();
    // Which nodes read split announcements, and the format each proposer uses.
    for (case, (kinds, expected)) in [([true, true], 3), ([true, false], 2), ([false, true], 2)]
        .into_iter()
        .enumerate()
    {
        let shutdown = CancellationToken::new();
        let mut nodes = Vec::new();
        for (at, reads) in (0u64..).zip(kinds) {
            // The case and the position give every node its own seed.
            let seed = 100 + 10 * case as u64 + at;
            let overlap = if reads { &split } else { &released };
            nodes.push(node(seed, height, &shutdown, overlap).await);
        }
        connect_all(&nodes).await;
        let mut round = 0;
        // The receiver's pool holds all, some, or none of the block.
        for (from, to) in [(0, 1), (1, 0)] {
            for percent in [100, 50, 0] {
                round += 1;
                let txs = transactions(height, round, 40);
                let solved = block(&nodes[from].handle, height, &txs);
                assert_eq!(format(&solved), expected, "{kinds:?}");
                fill(&nodes[to], &txs, held(txs.len(), percent, false, 0));
                assert!(nodes[from].handle.publish_solved_block(&solved, height.0));
                let id = solved.hash();
                wait_until("the receiver assembles the block", || {
                    nodes[to].verifier.0.lock().unwrap().contains_key(&id)
                })
                .await;
                assert_eq!(nodes[to].handle.live_sessions(), 1);
            }
        }
        shutdown.cancel();
        for node in &nodes {
            node.node.shutdown().await;
        }
    }
}

/// A v5 session can carry the same W2 block as a v3 or v4 session. The
/// proposer chooses its commitment before mining and keeps both sessions.
#[tokio::test(flavor = "multi_thread")]
async fn parity_peers_share_one_fallback_block_with_an_older_peer() {
    let height = Height(20);
    let split = Overlap {
        split_entries: 8,
        ..Overlap::default()
    };
    let parity = Overlap {
        parity: true,
        ..split
    };
    for (older, expected) in [(Overlap::default(), 2), (split, 3)] {
        let shutdown = CancellationToken::new();
        let mut nodes = Vec::new();
        for (seed, trial) in (800..).zip([&parity, &parity, &older]) {
            nodes.push(node(seed, height, &shutdown, trial).await);
        }
        connect_all(&nodes).await;
        let txs = transactions(height, 0, 40);
        let solved = block(&nodes[0].handle, height, &txs);
        assert_eq!(format(&solved), expected);
        for receiver in &nodes[1..] {
            fill(receiver, &txs, held(txs.len(), 50, false, 0));
        }
        assert!(nodes[0].handle.publish_solved_block(&solved, height.0));
        let id = solved.hash();
        wait_until("both peers assemble the same fallback block", || {
            nodes[1..]
                .iter()
                .all(|n| n.verifier.0.lock().unwrap().contains_key(&id))
        })
        .await;
        assert!(nodes.iter().all(|n| n.handle.live_sessions() == 2));
        shutdown.cancel();
        for n in &nodes {
            n.node.shutdown().await;
        }
    }
}

/// Nodes that pull slices rebuild a block from peers that hold its parts, and
/// one that only serves them takes part too. Peers that lack the same
/// transactions ask the proposer. A pool with every transaction asks for
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn nodes_pull_only_the_transactions_that_they_lack() {
    pull_slices(170, false).await;
}

/// The same with peers that also answer from their pools.
#[tokio::test(flavor = "multi_thread")]
async fn peers_fill_gaps_from_their_pools() {
    pull_slices(180, true).await;
}

async fn pull_slices(seed: u64, pool_slices: bool) {
    let height = Height(20);
    let serves = Overlap {
        split_entries: 8,
        traced: 256,
        trace_repair: true,
        ..Overlap::default()
    };
    let slices = Overlap {
        hint_mode: HintMode::Forward,
        two_suppliers: true,
        late_suppliers: true,
        tree_use: TreeUse::Pull,
        slices: SliceUse::Always,
        pool_slices,
        ..serves
    };
    let shutdown = CancellationToken::new();
    let nodes = [
        node(seed, height, &shutdown, &serves).await,
        node(seed + 1, height, &shutdown, &slices).await,
        node(seed + 2, height, &shutdown, &slices).await,
    ];
    connect_all(&nodes).await;
    let mut asked = 0;
    for (round, percent, clustered, shared) in [
        (1, 90, false, false),
        (2, 50, false, true),
        (3, 80, true, true),
        (4, 100, false, false),
    ] {
        let txs = transactions(height, round, 200);
        let solved = block(&nodes[0].handle, height, &txs);
        let holds = |at| held(txs.len(), percent, clustered, if shared { 0 } else { at });
        for (at, receiver) in nodes[1..].iter().enumerate() {
            fill(receiver, &txs, holds(at));
        }
        assert!(nodes[0].handle.publish_solved_block(&solved, height.0));
        let id = solved.hash();
        for (at, receiver) in nodes[1..].iter().enumerate() {
            wait_until("the receiver assembles the block", || {
                receiver.verifier.0.lock().unwrap().contains_key(&id)
            })
            .await;
            let layout = nodes[0].handle.block_layout(&id).unwrap();
            let repair = receiver.handle.block_repair(&id).unwrap();
            let repair = RepairBytes::count(&layout, &repair, holds(at));
            assert_eq!(repair.is_empty(), percent == 100, "{repair:?}");
            assert_eq!(repair.missing, repair.useful, "round {round}: {repair:?}");
            let sorted =
                repair.useful + repair.duplicate + repair.excess + repair.proofs + repair.framing;
            assert_eq!(repair.wire, sorted, "{repair:?}");
            let stages = receiver.handle.block_stages(&id);
            let count = |wanted: &str| {
                let reached = |(name, at): &&(&str, Option<_>)| *name == wanted && at.is_some();
                stages.iter().filter(reached).count()
            };
            asked += count("demanded") + count("requested_slices");
            if percent == 100 {
                for request in ["requested", "subscribed", "demanded", "requested_slices"] {
                    assert_eq!(count(request), 0, "{stages:?}");
                }
            }
        }
    }
    assert!(asked > 0, "no round asked for slices or the proposer");
    assert!(nodes.iter().all(|node| node.handle.live_sessions() == 2));
    shutdown.cancel();
    for node in &nodes {
        node.node.shutdown().await;
    }
}

/// With two of three receivers stalled, at least one of the two nearby relays
/// stalls. The third receiver still gets every piece and the block.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_relay_does_not_stop_delivery() {
    let height = Height(20);
    let relays = Overlap {
        split_entries: 8,
        hint_mode: HintMode::Forward,
        schedule: HintSchedule {
            order: HintOrder::RelaysFirst,
            spread: Duration::from_millis(50),
            relay_fanout: Some(1),
        },
        traced: 256,
        trace_repair: true,
        ..Overlap::default()
    };
    let shutdown = CancellationToken::new();
    let stalled = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut nodes = vec![
        node(180, height, &shutdown, &relays).await,
        node(181, height, &shutdown, &relays).await,
    ];
    for seed in [182, 183] {
        let (shutdown, relays) = (shutdown.clone(), relays);
        let node = stalled.spawn(async move { node(seed, height, &shutdown, &relays).await });
        nodes.push(node.await.unwrap());
    }
    connect_all(&nodes).await;
    let txs = transactions(height, 1, 60);
    let solved = block(&nodes[0].handle, height, &txs);
    let id = solved.hash();
    for receiver in &nodes[1..] {
        fill(receiver, &txs, |_| true);
    }
    // The runtime's only worker waits here, so nothing on it runs.
    let (resume, wait) = std::sync::mpsc::channel::<()>();
    let (stopped, stops) = tokio::sync::oneshot::channel();
    stalled.spawn(async move {
        stopped.send(()).unwrap();
        let _ = wait.recv();
    });
    stops.await.unwrap();

    assert!(nodes[0].handle.publish_solved_block(&solved, height.0));
    let done = |node: &Node| node.verifier.0.lock().unwrap().contains_key(&id);
    wait_until("the live receiver assembles the block", || done(&nodes[1])).await;
    assert!(!done(&nodes[2]) && !done(&nodes[3]));
    let stages = nodes[1].handle.block_stages(&id);
    assert!(stages
        .iter()
        .any(|(name, at)| *name == "hints" && at.is_some()));
    resume.send(()).unwrap();
    wait_until("the stalled receivers catch up", || {
        nodes.iter().skip(1).all(done)
    })
    .await;
    shutdown.cancel();
    for node in &nodes {
        node.node.shutdown().await;
    }
    stalled.shutdown_background();
}

/// Every switch at once, with receivers that pull slices beside one that pulls
/// proven parts, while two more receivers stall. A stale Miner Mesh
/// acknowledgement leaves the announcement as it is.
#[tokio::test(flavor = "multi_thread")]
async fn all_switches_together_deliver_past_stalled_relays() {
    let height = Height(20);
    let proposes = Overlap {
        split_entries: 8,
        schedule: HintSchedule {
            order: HintOrder::RelaysFirst,
            spread: Duration::from_millis(50),
            relay_fanout: Some(1),
        },
        traced: 256,
        trace_repair: true,
        ..Overlap::default()
    };
    let slices = Overlap {
        hint_mode: HintMode::Forward,
        two_suppliers: true,
        late_suppliers: true,
        tree_use: TreeUse::Pull,
        slices: SliceUse::Always,
        slice_proposer: true,
        pool_slices: true,
        ..proposes
    };
    let shutdown = CancellationToken::new();
    let stalled = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let mut nodes = vec![
        node(190, height, &shutdown, &proposes).await,
        node(191, height, &shutdown, &slices).await,
        node(192, height, &shutdown, &proposes).await,
    ];
    let live = nodes.len();
    for (seed, overlap) in [(193, slices), (194, proposes)] {
        let shutdown = shutdown.clone();
        let node = stalled.spawn(async move { node(seed, height, &shutdown, &overlap).await });
        nodes.push(node.await.unwrap());
    }
    connect_all(&nodes).await;
    for (round, percent) in [(1, 90), (2, 80), (3, 50), (4, 100), (5, 0)] {
        let txs = transactions(height, round, 100);
        let solved = block(&nodes[0].handle, height, &txs);
        assert_eq!(format(&solved), 3);
        let id = solved.hash();
        for (at, receiver) in nodes[1..].iter().enumerate() {
            fill(receiver, &txs, held(txs.len(), percent, false, at));
        }
        // The runtime's only worker waits here, so nothing on it runs.
        let (resume, wait) = std::sync::mpsc::channel::<()>();
        let (stopped, stops) = tokio::sync::oneshot::channel();
        stalled.spawn(async move {
            stopped.send(()).unwrap();
            let _ = wait.recv();
        });
        stops.await.unwrap();

        assert!(nodes[0].handle.publish_solved_block(&solved, height.0));
        let done = |node: &Node| node.verifier.0.lock().unwrap().contains_key(&id);
        wait_until("the live receivers assemble the block", || {
            nodes[1..live].iter().all(done)
        })
        .await;
        assert!(!nodes[live..].iter().any(done));
        let sent = nodes[0].handle.block_envelope(&id).unwrap();
        let parent = solved.header.previous_block_hash;
        assert_eq!(after_a_stale_acknowledgement(parent, height, &sent), sent);
        for receiver in &nodes[1..live] {
            assert_eq!(receiver.handle.block_envelope(&id).unwrap(), sent);
        }
        resume.send(()).unwrap();
        wait_until("the stalled receivers catch up", || {
            nodes[live..].iter().all(done)
        })
        .await;
    }
    assert!(nodes.iter().all(|node| node.handle.live_sessions() == 4));
    shutdown.cancel();
    for node in &nodes {
        node.node.shutdown().await;
    }
    stalled.shutdown_background();
}

/// A template that committed to a manifest can be solved after an older node
/// connects. That node keeps its session and gets no message it can't read.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_node_that_joins_late_keeps_its_session() {
    let height = Height(20);
    let split = Overlap {
        split_entries: 8,
        ..Overlap::default()
    };
    let shutdown = CancellationToken::new();
    let mut nodes = vec![
        node(150, height, &shutdown, &split).await,
        node(151, height, &shutdown, &split).await,
    ];
    connect_all(&nodes).await;
    let txs = transactions(height, 1, 40);
    let solved = block(&nodes[0].handle, height, &txs);
    assert_eq!(format(&solved), 3);

    let older = node(152, height, &shutdown, &Overlap::default()).await;
    for peer in &nodes {
        older
            .node
            .connect_native(&peer.node, Duration::from_secs(20))
            .await
            .unwrap();
    }
    nodes.push(older);
    wait_until("the older node joins", || {
        nodes.iter().all(|node| node.handle.live_sessions() == 2)
    })
    .await;
    assert!(nodes[0].handle.publish_solved_block(&solved, height.0));
    let id = solved.hash();
    wait_until("the split peer assembles the block", || {
        nodes[1].verifier.0.lock().unwrap().contains_key(&id)
    })
    .await;
    // The next template speaks the older format again, and reaches everybody.
    let txs = transactions(height, 2, 40);
    let next = block(&nodes[0].handle, height, &txs);
    assert_eq!(format(&next), 2);
    assert!(nodes[0].handle.publish_solved_block(&next, height.0));
    for receiver in &nodes[1..] {
        wait_until("every receiver assembles the next block", || {
            receiver
                .verifier
                .0
                .lock()
                .unwrap()
                .contains_key(&next.hash())
        })
        .await;
    }
    assert!(!nodes[2].verifier.0.lock().unwrap().contains_key(&id));
    assert!(nodes.iter().all(|node| node.handle.live_sessions() == 2));
    shutdown.cancel();
    for node in &nodes {
        node.node.shutdown().await;
    }
}

mod parity;

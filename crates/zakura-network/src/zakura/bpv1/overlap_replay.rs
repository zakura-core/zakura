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

use super::{
    blocks::WorkId,
    fuzz::chain::{block_of, committed_coinbase, v6_tx},
    ports::PortFuture,
    test_support::{ports, propagation_pool, regtest_nu7},
    BlockVerifierPort, Bpv1Handle, Bpv1Startup, HavePacing, Profile, VerifierVerdict,
    ZakuraBpv1Config,
};
use crate::zakura::{
    testkit::{LocalEndpointFactory, ZakuraTestNode},
    ZakuraLocalLimits, ZAKURA_CAP_BPV1,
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

async fn node(seed: u64, height: Height, shutdown: &CancellationToken) -> Node {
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
    let (service, handle) = Bpv1Startup {
        config,
        have_pacing: HavePacing::default(),
        profile: Profile::W2,
        network: regtest_nu7(),
        local_node: LocalEndpointFactory::secret_key(seed).public(),
        ports,
        shutdown: shutdown.clone(),
    }
    .start(memory);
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
        .supported_capabilities(ZAKURA_CAP_BPV1)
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
                let mut hash = [0; 32];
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

/// Which of `count` transactions a receiver holds.
fn held(count: usize, percent: usize, clustered: bool) -> impl Fn(usize) -> bool {
    move |index| {
        if clustered {
            // The misses are one run in the middle of the block.
            let missing = count * (100 - percent) / 100;
            let start = (count - missing) / 2;
            !(start..start + missing).contains(&index)
        } else {
            // A fixed permutation of each hundred spreads the misses.
            (index % 100) * 37 % 100 < percent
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

#[tokio::test(flavor = "multi_thread")]
#[ignore = "timing replay: shape loopback first, one case per process"]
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
    let clustered = setting("REPLAY_MISS", "scattered".to_owned()) == "clustered";
    let load = setting("REPLAY_LOAD", "idle".to_owned());
    let lead = Duration::from_millis(setting("REPLAY_LEAD_MS", 50));
    let rounds: u32 = setting("REPLAY_BLOCKS", 3);
    let height = Height(20);
    let count = u32::try_from(megabytes * 1_000_000 / (TX_BYTES + 10)).unwrap();

    let shutdown = CancellationToken::new();
    let mut all = Vec::new();
    for seed in 1..=nodes {
        all.push(node(seed, height, &shutdown).await);
    }
    for (at, dialer) in all.iter().enumerate() {
        for peer in &all[at + 1..] {
            dialer
                .node
                .connect_native(&peer.node, Duration::from_secs(20))
                .await
                .unwrap();
        }
    }
    let (proposer, receivers) = all.split_first().unwrap();
    let sessions = usize::try_from(nodes - 1).unwrap();
    while all
        .iter()
        .any(|node| node.handle.live_sessions() < sessions)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Let the path estimates settle.
    tokio::time::sleep(Duration::from_millis(500)).await;

    for round in 0..rounds {
        let txs = transactions(height, round, count);
        let solved = block(&proposer.handle, height, &txs);
        // The competing block leaves every receiver without its transactions,
        // so its parts are in transit when the measured block comes.
        let other = (load != "idle").then(|| {
            let txs = transactions(height, round + 1_000, count);
            (block(&proposer.handle, height, &txs), txs)
        });
        for receiver in receivers {
            let mut mempool = txs.clone();
            let mine = held(txs.len(), hit, clustered);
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
            println!(
                "REPLAY {{\"round\":{round},\"receiver\":{at},\"publish\":{:.3},\"done\":{:.3},\"stages\":{{{}}}}}",
                returned.as_secs_f64() * 1e3,
                (done - start).as_secs_f64() * 1e3,
                stages.join(",")
            );
        }
        // Let the rest of the traffic drain before the next round.
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    shutdown.cancel();
    for node in &all {
        node.node.shutdown().await;
    }
}

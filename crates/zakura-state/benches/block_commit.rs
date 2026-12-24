//! Release-mode benchmark for committing blocks of post-quantum (PQ) spends at the tip.
//!
//! Commits a chain of blocks through the real state service: the service queue, the block
//! writer, the header chain and tip publication. Every transaction spends one PQ coin of the
//! parent block and creates one PQ coin with its own lock.
//!
//! Reports the time from the commit request to the visible tip and to the response, every
//! `state.*` duration histogram the commit records, and the heap one retained block adds.
//!
//! Limit the CPU set and `RAYON_NUM_THREADS` to compare with a smaller host.

#![allow(clippy::print_stdout)]
#![allow(unsafe_code)]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::{BTreeMap, HashMap},
    env,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use metrics::{Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, SharedString, Unit};
use tower::{Service, ServiceExt};

use zakura_chain::{
    amount::Amount,
    block::{Block, ChainHistoryBlockTxAuthCommitmentHash, Header, Height},
    chain_tip::ChainTip,
    parameters::{
        testnet::{ConfiguredActivationHeights, RegtestParameters},
        Network, NetworkUpgrade,
    },
    serialization::BytesInDisplayOrder,
    transaction::{
        v7::{CoinbaseBundle, V7Fields},
        LockTime, Transaction,
    },
    transparent,
    work::equihash::Solution,
};
use zakura_state::{
    CheckpointVerifiedBlock, Config, InitializedState, ParentInputs, ReadRequest, ReadResponse,
    Request, SemanticallyVerifiedBlock,
};

struct CountingAllocator;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);

// SAFETY: This wrapper delegates every allocation operation to `System` without
// changing its pointer or layout contract.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        // SAFETY: The caller provides the layout required by `GlobalAlloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: The pointer and layout came from the delegated allocator.
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        LIVE_BYTES.fetch_add(size, Ordering::Relaxed);
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: The pointer and layout came from the delegated allocator.
        unsafe { System.realloc(pointer, layout, size) }
    }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: CountingAllocator = CountingAllocator;

/// The sum and count of one duration histogram.
#[derive(Default)]
struct Duration64 {
    nanos: AtomicU64,
    count: AtomicU64,
}

impl HistogramFn for Duration64 {
    fn record(&self, seconds: f64) {
        // The cast saturates, and no benchmarked stage takes `u64::MAX` nanoseconds.
        self.nanos
            .fetch_add((seconds * 1e9) as u64, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }
}

/// Keeps every duration histogram, and drops the other metrics.
#[derive(Clone, Default)]
struct DurationRecorder(Arc<Mutex<BTreeMap<String, Arc<Duration64>>>>);

impl DurationRecorder {
    /// Returns the total nanoseconds and the count of each histogram.
    fn snapshot(&self) -> BTreeMap<String, (u64, u64)> {
        self.0
            .lock()
            .expect("no recorder call panics")
            .iter()
            .map(|(name, histogram)| {
                let nanos = histogram.nanos.load(Ordering::Relaxed);
                (
                    name.clone(),
                    (nanos, histogram.count.load(Ordering::Relaxed)),
                )
            })
            .collect()
    }
}

impl metrics::Recorder for DurationRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
        Counter::noop()
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        let name = key.name();
        if !name.starts_with("state.") || !name.contains("duration") {
            return Histogram::noop();
        }
        let mut histograms = self.0.lock().expect("no recorder call panics");
        Histogram::from_arc(histograms.entry(name.to_owned()).or_default().clone())
    }
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .map(|value| {
            value
                .parse()
                .expect("benchmark settings are non-negative integers")
        })
        .unwrap_or(default)
}

fn transaction(height: Height, v7_fields: V7Fields) -> Arc<Transaction> {
    Arc::new(Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: height,
        inputs: Vec::new(),
        outputs: Vec::new(),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        v7_fields: Box::new(v7_fields),
    })
}

/// A zero-value coin with a lock that no other coin in the benchmark has.
///
/// Contextual validation compares values, so zero-value coins need no funding.
fn coin(height: Height, index: usize) -> transparent::PqOutput {
    let mut commitment = [0; 32];
    commitment[..4].copy_from_slice(&height.0.to_le_bytes());
    commitment[4..12].copy_from_slice(&index.to_le_bytes());
    transparent::PqOutput {
        value: Amount::zero(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment,
        },
    }
}

/// The transactions of the block at `height`: a coinbase, then one spend of each coin.
fn transactions(
    height: Height,
    coins: &[transparent::OutPoint],
    spends: usize,
    script_bytes: usize,
) -> Vec<Arc<Transaction>> {
    let coinbase = CoinbaseBundle::new(height, Amount::zero(), Vec::new(), Vec::new(), None)
        .expect("the coinbase bundle fields are in range");
    let mut transactions = vec![transaction(
        height,
        V7Fields {
            coinbase: Some(coinbase),
            ..V7Fields::default()
        },
    )];
    if coins.is_empty() {
        transactions.push(transaction(
            height,
            V7Fields {
                pq_outputs: (0..spends).map(|index| coin(height, index)).collect(),
                ..V7Fields::default()
            },
        ));
    }
    transactions.extend(coins.iter().enumerate().map(|(index, outpoint)| {
        // The state doesn't verify scripts, but it retains them.
        let script = vec![index.to_le_bytes()[0]; script_bytes];
        transaction(
            height,
            V7Fields {
                pq_inputs: vec![transparent::PqInput {
                    outpoint: *outpoint,
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&script),
                }],
                pq_outputs: vec![coin(height, index)],
                ..V7Fields::default()
            },
        )
    }));
    transactions
}

fn mean_millis(nanos: u64, count: u64) -> f64 {
    // Rounding nanosecond totals to `f64` is harmless for timings.
    nanos as f64 / count.max(1) as f64 / 1e6
}

fn median_millis(timings: &mut [Duration]) -> f64 {
    timings.sort_unstable();
    timings
        .get(timings.len() / 2)
        .map_or(0.0, |timing| timing.as_secs_f64() * 1e3)
}

#[tokio::main]
async fn main() {
    let spends = env_usize("ZAKURA_BLOCK_COMMIT_BENCH_SPENDS", 4_004);
    let script_bytes = env_usize("ZAKURA_BLOCK_COMMIT_BENCH_SCRIPT_BYTES", 7_840);
    // Blocks retained below the measured ones, because index costs can grow with the chain.
    let depth = env_usize("ZAKURA_BLOCK_COMMIT_BENCH_DEPTH", 10);
    let samples = env_usize("ZAKURA_BLOCK_COMMIT_BENCH_SAMPLES", 10);
    // Written between blocks, because the time between blocks empties a node's CPU caches.
    let eviction_bytes = env_usize("ZAKURA_BLOCK_COMMIT_BENCH_EVICTION_BYTES", 128 << 20);

    let recorder = DurationRecorder::default();
    metrics::set_global_recorder(recorder.clone()).expect("this is the only recorder");

    let network = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu5: Some(1),
            nu8: Some(2),
            ..Default::default()
        },
        ..Default::default()
    });
    let InitializedState {
        state,
        read_state,
        latest_chain_tip,
        ..
    } = zakura_state::init(
        Config {
            enable_zakura_header_seed_from_committed_blocks: true,
            should_backup_non_finalized_state: false,
            ..Config::ephemeral()
        },
        &network,
        Height(0),
        0,
    )
    .await
    .expect("an ephemeral state opens");
    let mut state = tower::buffer::Buffer::new(state, 16);

    let genesis = zakura_chain::block::genesis::regtest_genesis_block();
    state
        .ready()
        .await
        .expect("the state is running")
        .call(Request::CommitCheckpointVerifiedBlock(
            CheckpointVerifiedBlock::from(genesis),
        ))
        .await
        .expect("the genesis block commits");

    // Records when each tip becomes visible to a waiting reader.
    let (tip_sender, mut tips) = tokio::sync::mpsc::unbounded_channel();
    let mut watched_tip = latest_chain_tip.clone();
    tokio::spawn(async move {
        while watched_tip.best_tip_changed().await.is_ok() {
            let seen = Instant::now();
            if tip_sender
                .send((watched_tip.best_tip_hash(), seen))
                .is_err()
            {
                break;
            }
        }
    });

    let mut coins: Vec<transparent::OutPoint> = Vec::new();
    let mut eviction = vec![0u8; eviction_bytes];
    let (mut to_tip, mut to_response) = (Vec::new(), Vec::new());
    let mut retained = Vec::new();
    let mut before = recorder.snapshot();
    // The first block funds the chain.
    for index in 0..=depth + samples {
        if index == depth + 1 {
            before = recorder.snapshot();
        }
        let ReadResponse::ChainInfo(info) = read_state
            .clone()
            .oneshot(ReadRequest::ChainInfo)
            .await
            .expect("the chain has a tip")
        else {
            unreachable!("the response matches the request");
        };
        let live_before = LIVE_BYTES.load(Ordering::Relaxed);
        let height = info.tip_height.next().expect("the chain is short");
        let mut block = Block {
            header: Arc::new(Header {
                version: 4,
                previous_block_hash: info.tip_hash,
                merkle_root: [0; 32].into(),
                commitment_bytes: [0; 32].into(),
                time: info.cur_time.into(),
                difficulty_threshold: info.expected_difficulty,
                nonce: [0; 32].into(),
                solution: Solution::for_proposal_for_network(&network),
            }),
            transactions: transactions(height, &coins, spends, script_bytes),
        };
        let auth_data_root = block.auth_data_root();
        let commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &info.chain_history_root.unwrap_or([0; 32].into()),
            &auth_data_root,
        );
        let merkle_root = block.transactions.iter().collect();
        let header = Arc::make_mut(&mut block.header);
        header.merkle_root = merkle_root;
        header.commitment_bytes = commitment.bytes_in_serialized_order().into();

        let block_bytes = block.attributed_memory_size_bytes();
        let mut prepared = SemanticallyVerifiedBlock::from(Arc::new(block));
        prepared.auth_data_root = Some(auth_data_root);
        if !coins.is_empty() {
            let ReadResponse::ParentInputs(ParentInputs::Unspent(utxos)) = read_state
                .clone()
                .oneshot(ReadRequest::CheckParentInputs {
                    parent: info.tip_hash,
                    outpoints: coins.iter().copied().collect(),
                })
                .await
                .expect("the parent is in the state")
            else {
                unreachable!("the parent created every coin the block spends");
            };
            prepared.parent_utxos = utxos;
        }
        let hash = prepared.hash;
        let mut created: HashMap<usize, transparent::OutPoint> = HashMap::new();
        for (outpoint, utxo) in prepared.new_outputs.iter() {
            let position = if coins.is_empty() {
                usize::try_from(outpoint.index).expect("an output index fits in usize")
            } else {
                utxo.tx_index_in_block - 1
            };
            created.insert(position, *outpoint);
        }
        coins = (0..spends).map(|index| created[&index]).collect();
        drop(created);

        for byte in eviction.iter_mut().step_by(64) {
            *byte = byte.wrapping_add(1);
        }
        std::hint::black_box(&eviction);
        while tips.try_recv().is_ok() {}

        let service = state.ready().await.expect("the state is running");
        let start = Instant::now();
        let response = service.call(Request::CommitSemanticallyVerifiedBlock(prepared));
        response.await.expect("the block commits");
        let responded = start.elapsed();
        let (tip, seen) = tips.recv().await.expect("the state publishes a tip");
        assert_eq!(tip, Some(hash), "the committed block is the new tip");

        // Work after the response, such as dropping replaced chains, belongs to this block.
        tokio::time::sleep(Duration::from_millis(100)).await;
        if index > depth {
            to_tip.push(seen.duration_since(start));
            to_response.push(responded);
            let live = LIVE_BYTES
                .load(Ordering::Relaxed)
                .saturating_sub(live_before);
            retained.push((live, block_bytes));
        }
    }

    println!(
        "{spends} spends, {script_bytes} script bytes, {depth} blocks below, {samples} samples"
    );
    println!(
        "{:9.3} ms median  request to visible tip",
        median_millis(&mut to_tip)
    );
    println!(
        "{:9.3} ms median  request to response",
        median_millis(&mut to_response)
    );
    println!("mean per block:");
    for (name, (nanos, count)) in recorder.snapshot() {
        let (nanos_before, count_before) = before.get(&name).copied().unwrap_or_default();
        if count > count_before {
            println!(
                "{:9.3} ms x{:<3} {name}",
                mean_millis(nanos - nanos_before, count - count_before),
                count - count_before,
            );
        }
    }
    retained.sort_unstable();
    if let Some((live, block_bytes)) = retained.get(retained.len() / 2) {
        println!("{live} heap bytes retained per block (median), {block_bytes} in the block body");
    }
}

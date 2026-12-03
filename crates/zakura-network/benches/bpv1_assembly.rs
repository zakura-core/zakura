//! BPv1 receiver block assembly benchmarks (Plan 15 Fix 4.6).
//!
//! Measures `assemble_for_verifier`, which parses the canonical block from
//! the admitted header bytes, the committed coinbase and the decoded source
//! parts, on the B6 receiver fixtures:
//! - `8mb`: a 7,902,865-byte post-coinbase body of 16 large transparent
//!   outputs and 14 v6 transactions with a two-action Ironwood bundle, as
//!   B6-2 height 303 (`stripes = 2, k = 61, n = 82, S = 65,536`);
//! - `2mb`: a 1,950,000-byte body of four large outputs and four two-action
//!   transactions;
//! - `2mb_dense`: a 1,950,000-byte body of 9,750 small transactions.
//!
//! A case larger than `MAX_BLOCK_BYTES` is skipped, so the default 2 MB cap
//! skips `8mb`.
#![allow(missing_docs)]
// The bench reports its fixture geometry and skipped cases on stderr.
#![allow(clippy::print_stderr)]

use std::sync::Arc;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use zakura_chain::{
    amount::Amount,
    block::{genesis::regtest_genesis_block, Block, Height, MAX_BLOCK_BYTES},
    parameters::NetworkUpgrade,
    serialization::ZcashSerialize,
    transaction::{LockTime, Transaction},
    transparent::{Output, Script},
};
use zakura_network::zakura::bpv1::{assemble::assemble_for_verifier, encode_body, Profile};

/// A v6 transaction with `outputs` and an optional Ironwood bundle.
fn v6(outputs: Vec<Output>, ironwood: Option<zakura_chain::orchard::ShieldedData>) -> Vec<u8> {
    Transaction::V6 {
        network_upgrade: NetworkUpgrade::Nu7,
        lock_time: LockTime::unlocked(),
        expiry_height: Height(303),
        inputs: Vec::new(),
        outputs,
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: ironwood,
    }
    .zcash_serialize_to_vec()
    .expect("a v6 transaction serializes")
}

/// A transaction with one `OP_RETURN` output of `size` script bytes.
fn filler(size: usize) -> Vec<u8> {
    v6(
        vec![Output::new(
            Amount::try_from(0).expect("zero is a valid amount"),
            Script::new(&vec![0x6a; size]),
        )],
        None,
    )
}

/// The first two-action Orchard bundle in the NU5 Mainnet vectors.
fn two_action_bundle() -> zakura_chain::orchard::ShieldedData {
    zakura_test::vectors::MAINNET_BLOCKS
        .range(1_687_106..)
        .find_map(|(_, bytes)| {
            let block = Block::zcash_deserialize_bounded(&mut &bytes[..]).ok()?;
            block
                .transactions
                .iter()
                .filter_map(|tx| tx.orchard_shielded_data())
                .find(|bundle| bundle.actions.len() == 2)
                .cloned()
        })
        .expect("the NU5 vectors hold a two-action Orchard bundle")
}

/// A post-coinbase body of exactly `len` bytes and its transaction count,
/// coinbase included.
fn body(len: usize, dense: bool) -> (Vec<u8>, u32) {
    let (fillers, shielded) = match (dense, len > 2_000_000) {
        (true, _) => (len / 200, 0),
        (false, true) => (16, 14),
        (false, false) => (4, 4),
    };
    let mut body = if shielded > 0 {
        v6(Vec::new(), Some(two_action_bundle())).repeat(shielded)
    } else {
        Vec::new()
    };
    let reference = if dense { 100 } else { 100_000 };
    let overhead = filler(reference).len() - reference;
    for i in 0..fillers {
        let data = (len - body.len()) / (fillers - i) - overhead;
        body.extend(filler(data));
    }
    assert_eq!(body.len(), len, "the fillers fill the body exactly");
    let count = u32::try_from(1 + fillers + shielded).expect("the count fits");
    (body, count)
}

fn bench_assembly(c: &mut Criterion, name: &str, len: usize, dense: bool) {
    let total = len + 2_000;
    // Widening usize to u64 is lossless on supported targets.
    if total as u64 > MAX_BLOCK_BYTES {
        eprintln!("skipping bpv1_assembly/{name}: larger than MAX_BLOCK_BYTES");
        return;
    }
    let profile = Profile {
        max_block_bytes: 8_000_000,
        ..Profile::W2
    };
    let (body, count) = body(len, dense);
    let genesis = regtest_genesis_block();
    let header = genesis.header.clone();
    let header_bytes = header
        .zcash_serialize_to_vec()
        .expect("the header serializes");
    let coinbase = genesis.transactions[0]
        .zcash_serialize_to_vec()
        .expect("the coinbase serializes");
    let encoded = encode_body(&profile, &body, count).expect("the body encodes");
    let coding = encoded.coding;
    let (k, n) = (coding.k as usize, coding.n as usize);
    let stripes: Vec<Vec<Arc<[u8]>>> = encoded
        .parts
        .chunks_exact(n)
        .map(|parts| parts[..k].iter().map(|part| part.payload_arc()).collect())
        .collect();
    let assemble = || {
        assemble_for_verifier(&profile, &header_bytes, &coding, &coinbase, &stripes)
            .expect("the block assembles")
    };
    let block = assemble();
    let raw = block
        .zcash_serialize_to_vec()
        .expect("the block serializes");
    assert!(raw.ends_with(&body), "the block carries the body");
    eprintln!(
        "bpv1_assembly/{name}: body={len} txs={count} stripes={} k={k} n={n} S={}",
        coding.stripes, coding.part_bytes
    );

    let mut group = c.benchmark_group("bpv1_assembly");
    group.sample_size(50);
    // Widening usize to u64 is lossless on supported targets.
    group.throughput(Throughput::Bytes(raw.len() as u64));
    group.bench_function(name, |b| b.iter(assemble));
    group.finish();
}

fn bench_assembly_8mb(c: &mut Criterion) {
    bench_assembly(c, "8mb", 7_902_865, false);
}

fn bench_assembly_2mb(c: &mut Criterion) {
    bench_assembly(c, "2mb", 1_950_000, false);
}

fn bench_assembly_2mb_dense(c: &mut Criterion) {
    bench_assembly(c, "2mb_dense", 1_950_000, true);
}

criterion_group!(
    benches,
    bench_assembly_8mb,
    bench_assembly_2mb,
    bench_assembly_2mb_dense
);
criterion_main!(benches);

//! W2 Reed–Solomon + Merkle part-tree codec benchmarks.
//!
//! Measures encode and decode for:
//! - The 2 MB consensus activation target (`1_990_000` bytes under `Profile::W2`), and
//! - One full W2 stripe (`k = 64, n = 86, S = 65,536`, 4 MiB of source bytes).
//!   Larger bodies cost one full stripe per 4 MiB.
//!
//! The `bpv1_stripe_check_*` groups measure the receiver's parity-assisted
//! stripe check at the B6 experiment geometries. Each stripe misses its first
//! 14 source parts and holds its first 14 parity parts:
//! - 2 MB: a 1,950,000-byte body under `Profile::W2` (`k = 64, n = 86, S = 30,528`).
//! - 8 MB: a 7,902,865-byte body under an 8,000,000-byte cap
//!   (`stripes = 2, k = 61, n = 82, S = 65,536`). One case checks stripe 0
//!   alone. The other checks both stripes at once on two threads, as the
//!   service's stripe jobs do.
//!
//! `RAYON_NUM_THREADS` bounds the threads the stripe check may use.
#![allow(missing_docs)]

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use zakura_network::zakura::bpv1::{
    decode_and_check_stripe, encode_body, EncodedBody, Profile, VerifiedPart,
};

/// Deterministic body bytes.
fn body(len: usize) -> Vec<u8> {
    // Masking to 0xff makes the narrowing cast to u8 lossless.
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 8)) & 0xff) as u8)
        .collect()
}

fn bench_body(c: &mut Criterion, group: &str, len: usize) {
    let body = body(len);
    let mut group = c.benchmark_group(group);
    group.sample_size(10);
    // Widening usize to u64 is lossless on supported targets.
    group.throughput(Throughput::Bytes(len as u64));

    group.bench_function("encode_and_tree", |b| {
        b.iter(|| encode_body(&Profile::W2, &body, 512).expect("encode"));
    });

    let encoded = encode_body(&Profile::W2, &body, 512).expect("encode");
    let coding = encoded.coding;
    // Source slot 0 is missing, so decode needs parity and the re-encode check.
    let mut held: Vec<Option<VerifiedPart>> = vec![None; coding.n as usize];
    for (slot, entry) in held
        .iter_mut()
        .enumerate()
        .take(coding.k as usize + 1)
        .skip(1)
    {
        *entry = Some(encoded.parts[slot].clone());
    }
    group.bench_function("decode_and_reencode_check", |b| {
        b.iter(|| {
            decode_and_check_stripe(&coding, &encoded.encoding_id, 0, &held)
                .expect("decode and re-encode check")
        });
    });
    group.finish();
}

fn bench_w2_activation_2mb(c: &mut Criterion) {
    bench_body(c, "bpv1_w2_activation_2mb", 1_990_000);
}

fn bench_w2_full_stripe(c: &mut Criterion) {
    bench_body(c, "bpv1_w2_full_stripe_4mib", 64 * 65_536);
}

/// Source parts each stripe misses, as in the B6 receiver measurements.
const ERASED: usize = 14;

/// The parts of `stripe` a receiver holds: every source part after the first
/// [`ERASED`], then the first [`ERASED`] parity parts.
fn held_parts(encoded: &EncodedBody, stripe: u32) -> Vec<Option<VerifiedPart>> {
    let k = encoded.coding.k as usize;
    let n = encoded.coding.n as usize;
    // Widening u32 to usize is lossless on supported targets.
    let base = stripe as usize * n;
    (0..n)
        .map(|slot| {
            let held = if slot < k {
                slot >= ERASED
            } else {
                slot - k < ERASED
            };
            held.then(|| encoded.parts[base + slot].clone())
        })
        .collect()
}

fn bench_stripe_check(c: &mut Criterion, group: &str, profile: &Profile, len: usize) {
    let encoded = encode_body(profile, &body(len), 31).expect("encode");
    let coding = encoded.coding;
    let enc_id = encoded.encoding_id;
    let mut group = c.benchmark_group(group);
    group.sample_size(20);
    // Widening u32 to u64 is lossless.
    let stripe_bytes = u64::from(coding.k) * u64::from(coding.part_bytes);
    group.throughput(Throughput::Bytes(stripe_bytes));

    let held: Vec<_> = (0..coding.stripes)
        .map(|stripe| held_parts(&encoded, stripe))
        .collect();
    group.bench_function("stripe0", |b| {
        b.iter(|| decode_and_check_stripe(&coding, &enc_id, 0, &held[0]).expect("stripe check"));
    });
    if coding.stripes == 2 {
        group.throughput(Throughput::Bytes(2 * stripe_bytes));
        group.bench_function("two_stripes_two_threads", |b| {
            b.iter(|| {
                std::thread::scope(|scope| {
                    let jobs: Vec<_> = (0..2u32)
                        .zip(&held)
                        .map(|(stripe, held)| {
                            scope.spawn(move || {
                                decode_and_check_stripe(&coding, &enc_id, stripe, held)
                                    .expect("stripe check")
                            })
                        })
                        .collect();
                    for job in jobs {
                        job.join().expect("the stripe job does not panic");
                    }
                });
            });
        });
    }
    group.finish();
}

fn bench_stripe_check_2mb(c: &mut Criterion) {
    bench_stripe_check(c, "bpv1_stripe_check_2mb", &Profile::W2, 1_950_000);
}

fn bench_stripe_check_8mb(c: &mut Criterion) {
    let profile = Profile {
        max_block_bytes: 8_000_000,
        ..Profile::W2
    };
    bench_stripe_check(c, "bpv1_stripe_check_8mb", &profile, 7_902_865);
}

criterion_group!(
    benches,
    bench_w2_activation_2mb,
    bench_w2_full_stripe,
    bench_stripe_check_2mb,
    bench_stripe_check_8mb
);
criterion_main!(benches);

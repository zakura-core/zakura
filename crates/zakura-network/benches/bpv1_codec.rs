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
//! The `bpv1_stripe_jobs_8mb` group measures stripe job admission at the
//! 8 MB geometry (Plan 15 Fix 4.4). Re-encode checks of systematic blocks
//! queue first: two (`checks_2`, one block) or four (`checks_4`, two
//! blocks). Then the two decodes of the next block queue. Each case reports
//! the time until both decodes finish (`decodes_done`) or until every job
//! finishes (`all_done`):
//! - `fifo_2` and `fifo_4`: the former shared FIFO semaphore with two or
//!   four permits;
//! - `gate_2` and `gate_4`: [`StripeJobGate`] with two or four permits.
//!
//! Each job codes `COLUMNS = 4` columns on rayon, so four jobs at once run 16
//! column tasks. Run under `taskset -c 0-7` to compare on 8 vCPUs.
//!
//! `RAYON_NUM_THREADS` bounds the threads the stripe check may use.
#![allow(missing_docs)]

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use zakura_network::zakura::bpv1::{
    coding_threads, decode_and_check_stripe, encode_body, stripe_gate::StripeJobGate, CoderPool,
    Coding, EncodedBody, Profile, StripeJob, VerifiedPart,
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
    let coders = CoderPool::new(1, coding_threads());
    group.bench_function("decode_and_reencode_check", |b| {
        b.iter(|| {
            decode_and_check_stripe(&coding, &encoded.encoding_id, 0, &held, &coders)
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
    // Two checks at once, as the default `decode_concurrency` runs.
    let coders = CoderPool::new(2, coding_threads());
    group.bench_function("stripe0", |b| {
        b.iter(|| {
            decode_and_check_stripe(&coding, &enc_id, 0, &held[0], &coders).expect("stripe check")
        });
    });
    if coding.stripes == 2 {
        group.throughput(Throughput::Bytes(2 * stripe_bytes));
        group.bench_function("two_stripes_two_threads", |b| {
            b.iter(|| {
                std::thread::scope(|scope| {
                    let jobs: Vec<_> = (0..2u32)
                        .zip(&held)
                        .map(|(stripe, held)| {
                            let coders = &coders;
                            scope.spawn(move || {
                                decode_and_check_stripe(&coding, &enc_id, stripe, held, coders)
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

/// How the stripe jobs wait for a worker permit.
#[derive(Clone)]
enum Admission {
    Fifo(Arc<tokio::sync::Semaphore>),
    Gate(Arc<StripeJobGate>),
}

/// One admission case: its permits and the coders its jobs share.
struct Case {
    name: &'static str,
    admission: Admission,
    coders: Arc<CoderPool>,
}

/// One queued stripe job: its kind, stripe and held parts.
struct Job {
    kind: StripeJob,
    stripe: u32,
    held: Arc<Vec<Option<VerifiedPart>>>,
}

/// Runs `jobs` in order through `admission`, as the service does, and
/// returns when the last decode and the last job finished.
fn run_stripe_jobs(
    runtime: &tokio::runtime::Runtime,
    case: &Case,
    coding: Coding,
    enc_id: [u8; 32],
    jobs: &[Job],
) -> (Duration, Duration) {
    runtime.block_on(async {
        let started = Instant::now();
        let tasks: Vec<_> = jobs
            .iter()
            .map(|job| {
                let admission = case.admission.clone();
                let coders = Arc::clone(&case.coders);
                let (kind, stripe, held) = (job.kind, job.stripe, Arc::clone(&job.held));
                tokio::spawn(async move {
                    let _permit = match &admission {
                        Admission::Fifo(sem) => (
                            Some(Arc::clone(sem).acquire_owned().await.expect("never closed")),
                            None,
                        ),
                        Admission::Gate(gate) => (None, Some(gate.acquire(kind).await)),
                    };
                    tokio::task::spawn_blocking(move || {
                        decode_and_check_stripe(&coding, &enc_id, stripe, &held, &coders)
                            .expect("stripe check")
                    })
                    .await
                    .expect("the stripe job does not panic");
                    (kind, started.elapsed())
                })
            })
            .collect();
        let mut decodes_done = Duration::ZERO;
        let mut all_done = Duration::ZERO;
        for task in tasks {
            let (kind, done) = task.await.expect("the job task does not panic");
            if kind == StripeJob::Decode {
                decodes_done = decodes_done.max(done);
            }
            all_done = all_done.max(done);
        }
        (decodes_done, all_done)
    })
}

fn bench_stripe_jobs_8mb(c: &mut Criterion) {
    let profile = Profile {
        max_block_bytes: 8_000_000,
        ..Profile::W2
    };
    let encoded = encode_body(&profile, &body(7_902_865), 31).expect("encode");
    let coding = encoded.coding;
    let enc_id = encoded.encoding_id;
    let k = coding.k as usize;
    let n = coding.n as usize;
    // A systematic block holds every source part: its stripes only check.
    let systematic = |stripe: u32| {
        // Widening u32 to usize is lossless on supported targets.
        let base = stripe as usize * n;
        (0..n)
            .map(|slot| (slot < k).then(|| encoded.parts[base + slot].clone()))
            .collect::<Vec<_>>()
    };
    let decodes = (0..coding.stripes).map(|stripe| Job {
        kind: StripeJob::Decode,
        stripe,
        held: Arc::new(held_parts(&encoded, stripe)),
    });
    let checks = (0..coding.stripes).map(|stripe| Job {
        kind: StripeJob::Check,
        stripe,
        held: Arc::new(systematic(stripe)),
    });
    let checks: Vec<Job> = checks.collect();
    let workload = |blocks: usize| -> Vec<Job> {
        let mut jobs: Vec<Job> = (0..blocks)
            .flat_map(|_| &checks)
            .map(|job| Job {
                kind: job.kind,
                stripe: job.stripe,
                held: Arc::clone(&job.held),
            })
            .collect();
        jobs.extend(decodes.clone());
        jobs
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let fifo = |permits| Admission::Fifo(Arc::new(tokio::sync::Semaphore::new(permits)));
    let case = |name, permits, admission| Case {
        name,
        admission,
        coders: Arc::new(CoderPool::new(permits, coding_threads())),
    };
    let cases = [
        case("fifo_2", 2, fifo(2)),
        case("fifo_4", 4, fifo(4)),
        case("gate_2", 2, Admission::Gate(StripeJobGate::new(2))),
        case("gate_4", 4, Admission::Gate(StripeJobGate::new(4))),
    ];
    let mut group = c.benchmark_group("bpv1_stripe_jobs_8mb");
    group.sample_size(20);
    for (workload_name, jobs) in [("checks_2", workload(1)), ("checks_4", workload(2))] {
        for case in &cases {
            let name = case.name;
            for (metric, pick) in [("decodes_done", 0), ("all_done", 1)] {
                group.bench_function(format!("{workload_name}/{name}/{metric}"), |b| {
                    b.iter_custom(|iters| {
                        (0..iters)
                            .map(|_| {
                                let done = run_stripe_jobs(&runtime, case, coding, enc_id, &jobs);
                                if pick == 0 {
                                    done.0
                                } else {
                                    done.1
                                }
                            })
                            .sum()
                    });
                });
            }
        }
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_w2_activation_2mb,
    bench_w2_full_stripe,
    bench_stripe_check_2mb,
    bench_stripe_check_8mb,
    bench_stripe_jobs_8mb
);
criterion_main!(benches);

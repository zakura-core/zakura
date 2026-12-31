//! Compact BPv1 conformance, reconstruction and admission races.

use std::{sync::Arc, time::Duration};

use zakura_chain::{
    block::{self, Height},
    serialization::ZcashSerialize,
    transaction::UnminedTx,
};
use zakura_rt::time::Instant;

use super::{
    assemble::assemble_from_pool,
    compact::{Compact, PoolBody},
    fuzz::chain::{compact_meta, name_pool},
    service::{data_input, decode_meta_envelope, verify_envelope_commitment},
    test_support::{
        admit_meta, build_large_v6_tx, build_v6_tx, make_envelope, node_id, regtest_nu7,
    },
    *,
};
use crate::zakura::wire_codec::{decode_frame, encode_frame};

pub(super) fn prepare(profile: Profile, txs: &[UnminedTx]) -> (EncodedBody, Compact) {
    let mut bytes = Vec::new();
    let mut lengths = Vec::new();
    let mut ids = Vec::new();
    for tx in txs {
        tx.transaction().zcash_serialize(&mut bytes).unwrap();
        lengths.push(u32::try_from(tx.size()).unwrap());
        ids.push(tx.id());
    }
    let encoded = encode_body(&profile, &bytes, u32::try_from(txs.len() + 1).unwrap()).unwrap();
    let compact = Compact::prepare(&encoded, &ids, &lengths).unwrap();
    (encoded, compact)
}

fn rebuild(encoded: &EncodedBody, compact: &Compact, pool: &[UnminedTx]) -> Vec<VerifiedPart> {
    let matches = compact.lookup(&encoded.coding, name_pool(pool));
    compact.rebuild(&encoded.coding, &encoded.part_root, None, matches)
}

#[test]
fn c01_c02_c05_c08_compact_wire_vector_and_binding() {
    let meta = compact_meta();
    let mut frame = encode_frame(&meta).unwrap();
    let end = frame.payload.len();
    let start = end - 77;
    assert_eq!(
        hex::encode(&frame.payload[start..]),
        concat!(
            "0250000000b046f513fc28cfd9",
            "69257cec7d8b63afe4a09f7fe4bf840d4d71136c1a2c8a6f9be364b0acbf28db",
            "450e79496c3cf27c26652a594c0b8b41db3a3c2eaccd0b6e9733e981ac09c7b0"
        )
    );
    let envelope =
        decode_meta_envelope(block::Hash([0; 32]), decode_frame(&frame).unwrap()).unwrap();
    let network = regtest_nu7();
    let verify = |env: &MetaEnvelope| {
        verify_envelope_commitment(&network, Height(1), network.genesis_hash().0, env).is_some()
    };
    assert!(verify(&envelope));
    let coinbase = commitment::decode_coinbase(&envelope.binding.coinbase).unwrap();
    assert_eq!(
        hex::encode(extract_single_commitment(&coinbase).unwrap()),
        "0db0801a1d787a5f4764e87d0108cbedec7f6a1c2575ac30bf60c92eed123cfc"
    );
    for i in 1..77 {
        let mut changed = envelope.clone();
        Arc::make_mut(&mut changed.compact.as_mut().unwrap().0)[i] ^= 1;
        assert!(!verify(&changed));
    }
    let mut stripped = envelope.clone();
    stripped.compact = None;
    assert!(!verify(&stripped));
    assert_eq!(
        encode_frame(stripped.header_meta().as_ref())
            .unwrap()
            .payload
            .last(),
        Some(&0)
    );
    for i in start..end {
        let mut short = frame.clone();
        short.payload.truncate(i);
        assert!(matches!(data_input(short), Err(Bpv1CloseRow::Row2Decode)));
    }
    frame.payload.push(0);
    assert!(data_input(frame.clone()).is_err());
    frame.payload.pop();
    for mode in [0, 1, 255] {
        frame.payload[start] = mode;
        assert!(matches!(
            data_input(frame.clone()),
            Err(Bpv1CloseRow::Row2Decode)
        ));
    }
}

#[test]
fn c04_c06_c07_bounded_layout_and_proof_tree() {
    let coding = Profile::W2.derive_coding(2_000_000, 5232).unwrap();
    assert_eq!(Compact::size(&coding), Some(65_525));
    let last = 5232 + u32::try_from((super::compact::MAX_BYTES - 65_525) / 12).unwrap();
    assert!(Compact::size(&Coding {
        tx_count: last,
        ..coding
    })
    .is_some());
    assert!(Compact::size(&Coding {
        tx_count: last + 1,
        ..coding
    })
    .is_none());
    for count in [0, 1, u32::MAX] {
        assert!(Compact::size(&Coding {
            tx_count: count,
            ..coding
        })
        .is_none());
    }
    assert!(Compact::size(&Coding {
        stripes: u32::MAX,
        ..coding
    })
    .is_none());
    let (encoded, compact) = prepare(Profile::W2, &[build_v6_tx(Height(1), 9).into()]);
    for len in [0u32, 1, 79, 81, u32::MAX] {
        let mut changed = compact.clone();
        Arc::make_mut(&mut changed.0)[1..5].copy_from_slice(&len.to_le_bytes());
        assert!(!changed.valid_layout(&encoded.coding));
    }
    for length in [
        zakura_chain::transaction::MIN_TRANSPARENT_TX_SIZE,
        zakura_chain::transaction::MAX_TRANSACTION_BYTES,
    ] {
        let mut boundary = compact.clone();
        let mut coding = encoded.coding;
        for len in [length - 1, length, length + 1] {
            Arc::make_mut(&mut boundary.0)[1..5]
                .copy_from_slice(&u32::try_from(len).unwrap().to_le_bytes());
            coding.body_bytes = len;
            assert_eq!(
                boundary.valid_layout(&coding),
                (zakura_chain::transaction::MIN_TRANSPARENT_TX_SIZE
                    ..=zakura_chain::transaction::MAX_TRANSACTION_BYTES)
                    .contains(&len)
            );
        }
    }
    let mut swapped = compact.clone();
    Arc::make_mut(&mut swapped.0)[13..].rotate_left(32);
    assert_ne!(
        swapped.tree(&encoded.coding).unwrap().root(),
        encoded.part_root
    );
}

#[test]
fn c11_c13_ambiguous_or_wrong_candidates_never_win() {
    let tx = UnminedTx::from(build_v6_tx(Height(1), 1));
    let other = UnminedTx::from(build_v6_tx(Height(1), 2));
    let (encoded, compact) = prepare(Profile::W2, std::slice::from_ref(&tx));
    assert!(rebuild(&encoded, &compact, &[tx.clone(), tx.clone()]).is_empty());
    let wrong = Compact::prepare(&encoded, &[other.id()], &[80]).unwrap();
    assert!(rebuild(&encoded, &wrong, &[other]).is_empty());
    let mut id = tx.id();
    id.auth_digest_mut().unwrap().0[0] ^= 1;
    assert_eq!(id.mined_id(), tx.id().mined_id());
    let changed = Compact::prepare(&encoded, &[id], &[80]).unwrap();
    assert_ne!(changed, compact);
    let (encoded, repeated) = prepare(Profile::TINY, &[tx.clone(), tx.clone()]);
    assert!(repeated.valid_layout(&encoded.coding));
    assert!(rebuild(&encoded, &repeated, &[tx]).is_empty());
}

#[test]
fn c12_all_hit_masks_cover_exactly_the_complete_source_ranges() {
    for profile in [Profile::TINY, Profile::W2] {
        let pool: Vec<_> = [0, 1, 26, 70, 100, 143, 21]
            .into_iter()
            .zip(0..)
            .map(|(len, tag)| UnminedTx::from(build_large_v6_tx(Height(1), tag, len)))
            .collect();
        let (encoded, compact) = prepare(profile, &pool);
        let coding = encoded.coding;
        for mask in 0..1usize << pool.len() {
            let mut known = Vec::new();
            let mut snapshot = Vec::new();
            for (i, tx) in pool.iter().enumerate() {
                let hit = mask & (1 << i) != 0;
                known.resize(known.len() + tx.size(), hit);
                if hit {
                    snapshot.push(tx.clone());
                }
            }
            snapshot.reverse();
            let mut expected = Vec::new();
            for (i, chunk) in known
                .chunks(usize::try_from(coding.part_bytes).unwrap())
                .enumerate()
            {
                if chunk.iter().all(|hit| *hit) {
                    let g = u32::try_from(i).unwrap();
                    let index = (g / coding.k) * coding.n + g % coding.k;
                    expected.push(encoded.parts[usize::try_from(index).unwrap()].clone());
                }
            }
            assert_eq!(
                rebuild(&encoded, &compact, &snapshot),
                expected,
                "mask {mask}"
            );
        }
    }
}

#[test]
fn c12_missing_middle_leaves_two_provable_parts_and_a_trimmed_tail() {
    let pool: Vec<_> = [3000, 2000, 8000]
        .into_iter()
        .zip(1..)
        .map(|(len, tag)| {
            let overhead = build_large_v6_tx(Height(1), tag, 1000).zcash_serialized_size() - 1000;
            UnminedTx::from(build_large_v6_tx(Height(1), tag, len - overhead))
        })
        .collect();
    let (encoded, compact) = prepare(Profile::W2, &pool);
    let parts = rebuild(&encoded, &compact, &[pool[2].clone(), pool[0].clone()]);
    assert_eq!(parts, encoded.parts[2..4]);
    assert_eq!(parts[1].wire_payload().len(), 712);
    assert_eq!(parts[1].payload()[712..], [0; 3384]);
}

#[test]
fn c14_c17_concurrent_jobs_race_network_and_retirement() {
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    let mut jobs = Vec::new();
    for tag in 1..=3 {
        let id = block::Hash([tag; 32]);
        let pool = [UnminedTx::from(build_large_v6_tx(Height(1), tag, 300_000))];
        let (encoded, compact) = prepare(Profile::W2, &pool);
        let parts = rebuild(&encoded, &compact, &pool);
        let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
        env.compact = Some(compact);
        let step = admit_meta(&mut table, now, env.clone(), 1, &[]);
        let mut published = false;
        for output in step.outputs {
            match output {
                BlockOutput::PublishAdmitted { .. } => published = true,
                BlockOutput::StartCompact { work_id, .. } => {
                    assert!(published);
                    jobs.push((work_id, id, parts.clone()));
                }
                _ => {}
            }
        }
        let duplicate = table.step(
            now,
            BlockInput::MetaReceived {
                envelope: env,
                from_peer: node_id(2),
                session_gen: 2,
            },
        );
        assert!(duplicate.outputs.is_empty());
    }
    assert_eq!(jobs.len(), 3);
    let finish = |table: &mut BlockTable, i: usize| {
        table.step(
            now,
            BlockInput::CompactDone {
                work_id: jobs[i].0,
                parts: jobs[i].2.clone(),
                peer_states: vec![],
            },
        )
    };
    let mut checks = Vec::new();
    for i in [1, 0] {
        let (_, id, parts) = &jobs[i];
        let peer = node_id(3);
        table.charge_part(now, id, 0, peer, 1, 4096).unwrap();
        let network = BlockInput::InsertPart {
            block_id: *id,
            part: parts[0].clone(),
            from_peer: peer,
            session_gen: 1,
            auth: PartAuth::Seed,
            peer_states: vec![],
        };
        if i == 1 {
            let first = table.step(now, network.clone());
            assert!(first
                .events
                .iter()
                .any(|event| matches!(event, BlockEvent::FirstPartStored { .. })));
        }
        table.step(
            now,
            BlockInput::PushFlagged {
                peer: node_id(1),
                session_gen: 1,
                block_id: *id,
                indices: vec![1],
                relay: true,
                live: true,
            },
        );
        let step = finish(&mut table, i);
        assert!(!step
            .events
            .iter()
            .any(|event| matches!(event, BlockEvent::FirstPartStored { .. })));
        // Each new part keeps its installation order and its own relay flag.
        let mut expected = parts[i..].iter();
        for output in &step.outputs {
            if let BlockOutput::PartReady { indices, push, .. } = output {
                assert!(!indices.is_empty());
                for &index in indices {
                    assert_eq!(
                        index,
                        expected
                            .next()
                            .expect("unexpected part notification")
                            .index()
                    );
                    assert_eq!(*push, index == 1);
                }
            }
        }
        assert!(expected.next().is_none());
        assert!(step.outputs.iter().any(|output| matches!(output,
            BlockOutput::PartReady { indices, .. } if indices.len() > 1)));
        for output in &step.outputs {
            if let BlockOutput::StartStripeJob {
                work_id,
                block_id,
                stripe,
                ..
            } = output
            {
                checks.push((*work_id, *block_id, *stripe));
            }
        }
        assert_eq!(
            step.events
                .iter()
                .filter(|e| matches!(e, BlockEvent::CompactInstalled))
                .count(),
            parts.len() - i
        );
        assert!(step
            .outputs
            .iter()
            .any(|o| matches!(o, BlockOutput::SubmitVerifier { .. })));
        if i == 0 {
            table.step(now, network);
        }
        assert!(finish(&mut table, i).events.is_empty());
        for part in parts {
            assert_eq!(table.get_part(id, part.index()), Some(part));
        }
        table.assert_invariants();
    }
    table.step(
        now,
        BlockInput::TipHeight {
            height: 100,
            hash: block::Hash([5; 32]),
        },
    );
    let late = finish(&mut table, 2);
    assert!(late.outputs.is_empty() && late.events.is_empty());
    // Retired blocks still charge the parts that their stripe checks hold.
    assert_eq!(checks.len(), 2);
    assert!(table.part_buffer_bytes() > 0);
    for (work_id, block_id, stripe) in checks {
        table.step(
            now,
            BlockInput::StripeJobDone {
                work_id,
                block_id,
                stripe,
                result: Err(()),
            },
        );
    }
    assert_eq!(table.retained_bytes(), 0);
    assert_eq!(table.part_buffer_bytes(), 0);
    table.assert_invariants();
}

/// Run with the ci-tests profile and --ignored --nocapture. The mesh uses
/// virtual link time and completes CPU work inline, so report CPU separately.
#[test]
#[ignore = "matched W2 timing experiment"]
#[allow(
    clippy::print_stdout,
    reason = "Report measurements to the benchmark caller"
)]
fn compact_comparisons() {
    use super::paths::PathEstimate;
    use super::test_support::{LinkProfile, MachineMesh};

    use zakura_chain::{
        parameters::NetworkUpgrade,
        transaction::{arbitrary::fake_v6_with_orchard_and_ironwood_actions, Transaction},
    };
    // The fixture has one synthetic Ironwood action. We measure serialization only.
    let ironwood = fake_v6_with_orchard_and_ironwood_actions(NetworkUpgrade::Nu7, 0, 1);
    let ironwood_size = ironwood.zcash_serialized_size();
    for (kind, count, size) in [
        ("large", 64usize, 31_250usize),
        ("dense", 5000, 400),
        ("ironwood", 2_000_000 / ironwood_size, ironwood_size),
    ] {
        let overhead = build_large_v6_tx(Height(1), 1, 1000).zcash_serialized_size() - 1000;
        let txs: Vec<_> = (0..count)
            .map(|i| {
                let height = Height(u32::try_from(i + 1).unwrap());
                if kind == "ironwood" {
                    let mut tx = (*ironwood).clone();
                    let Transaction::V6 { expiry_height, .. } = &mut tx else {
                        unreachable!()
                    };
                    *expiry_height = height;
                    return UnminedTx::from(tx);
                }
                UnminedTx::from(build_large_v6_tx(height, 1, size - overhead))
            })
            .collect();
        let (encoded, compact) = prepare(Profile::W2, &txs);
        let c = &encoded.coding;
        assert_eq!(c.body_bytes as usize, size * count);
        let ids: Vec<_> = txs.iter().map(UnminedTx::id).collect();
        let lengths = vec![u32::try_from(size).unwrap(); count];
        let mut samples = [Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for _ in 0..21 {
            let start = Instant::now();
            let hints = Compact::prepare(&encoded, &ids, &lengths).unwrap();
            let prepared = Instant::now();
            let root = hints.tree(c).unwrap().root();
            let checked = Instant::now();
            assert_eq!(root, encoded.part_root);
            let matches = hints.lookup(c, name_pool(&txs));
            let matched = Instant::now();
            let parts = hints.rebuild(c, &encoded.part_root, None, matches);
            let end = Instant::now();
            assert_eq!(parts.len(), 64);
            for (sample, elapsed) in samples.iter_mut().zip([
                prepared - start,
                checked - prepared,
                matched - checked,
                end - matched,
                end - checked,
            ]) {
                sample.push(elapsed);
            }
        }
        for sample in &mut samples {
            sample.sort();
        }
        println!(
            "kind={kind} txs={count} body={} extension={} median(prepare,tree,lookup,rebuild,total)={:?} p90_total={:?}",
            c.body_bytes, compact.0.len(), samples.each_ref().map(|sample| sample[10]), samples[4][18]
        );
        if count == 64 {
            for missing in 1..=22 {
                let held: Vec<_> = encoded
                    .parts
                    .iter()
                    .enumerate()
                    .map(|(i, p)| (missing..64 + missing).contains(&i).then(|| p.clone()))
                    .collect();
                let mut times = Vec::new();
                for _ in 0..9 {
                    let start = Instant::now();
                    let decoded = decode_and_check_stripe(
                        c,
                        &encoded.encoding_id,
                        0,
                        &held,
                        &super::codec::CoderPool::new(1, 1),
                    )
                    .unwrap();
                    times.push(start.elapsed());
                    assert_eq!(decoded, encoded.parts);
                }
                times.sort();
                println!("missing={missing} decode_check={:?}", times[4]);
            }
        }

        // Leave space for a header and coinbase in the admitted block.
        let txs = &txs[..count - 1];
        let (encoded, compact) = prepare(Profile::W2, txs);
        let parts = rebuild(&encoded, &compact, txs);
        let mut times = Vec::new();
        for _ in 0..21 {
            let parts = parts.clone();
            let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
            let id = block::Hash([7; 32]);
            let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
            env.compact = Some(compact.clone());
            let step = admit_meta(&mut table, Instant::now(), env, 1, &[]);
            let work_id = step
                .outputs
                .iter()
                .find_map(|out| match out {
                    BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
                    _ => None,
                })
                .unwrap();
            let insert = Instant::now();
            let step = table.step(
                insert,
                BlockInput::CompactDone {
                    work_id,
                    parts,
                    peer_states: vec![],
                },
            );
            let installed = insert.elapsed();
            assert!(step
                .outputs
                .iter()
                .any(|out| matches!(out, BlockOutput::SubmitVerifier { .. })));
            times.push(installed);
        }
        times.sort();
        println!("install={:?} parts={}", times[10], parts.len());
        for (arm, overlap) in [
            ("ordinary", 0),
            ("cold", 0),
            ("reuse", 0),
            ("reuse", 50),
            ("reuse", 95),
            ("reuse", 100),
            ("parity", 95),
            ("early", 95),
            ("late", 95),
            ("scattered", 95),
        ] {
            let mut config = BlockConfig::for_profile(Profile::W2);
            if arm == "late" {
                config.have_pacing.full_block_window = 0;
                config.have_pacing.small_block_window = 0;
            }
            let mut mesh = MachineMesh::new(8, config);
            mesh.parity_first = arm == "parity";
            mesh.immediate_compact_have = arm == "early";
            let link = LinkProfile::new(Duration::from_millis(20), 1_250_000);
            let estimate = Some(PathEstimate {
                loss_ppm: None,
                min_rtt: Some(Duration::from_millis(40)),
                rate_in: Some(1_250_000),
                rate_out: Some(1_250_000),
            });
            for a in 0..8 {
                for b in a + 1..8 {
                    mesh.connect(
                        a,
                        b,
                        link,
                        link,
                        PeerConfig::for_profile(Profile::W2),
                        estimate,
                        estimate,
                    );
                }
                mesh.pools[a] = txs
                    .iter()
                    .cycle()
                    .skip(a * txs.len() / 8)
                    .take(txs.len())
                    .enumerate()
                    .filter_map(|(i, tx)| (arm != "scattered" || i % 20 != 0).then_some(tx))
                    .take(txs.len() * overlap / 100)
                    .cloned()
                    .collect();
            }
            let id = block::Hash([7; 32]);
            let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
            env.compact = (arm != "ordinary").then(|| compact.clone());
            let start = mesh.now;
            let local: Vec<_> = mesh.pools[1..]
                .iter()
                .map(|pool| rebuild(&encoded, &compact, pool).len())
                .collect();
            mesh.propose(0, env, encoded.parts.clone());
            mesh.run_until(start + Duration::from_secs(4));
            mesh.assert_honest_links_open();
            let mut times: Vec<_> = mesh.nodes[1..]
                .iter()
                .map(|node| node.verified[&id] - start)
                .collect();
            times.sort();
            let uplink = (1..8)
                .map(|peer| mesh.data_idle_at(0, peer) - start)
                .max()
                .unwrap();
            let bytes = mesh.bytes_sent.iter().sum::<u64>();
            println!("arm={arm} overlap={overlap} local={local:?} median={:?} t90={:?} bytes={bytes} origin_link={uplink:?}",times[3],times[6]);
        }
    }
}

/// Eight nodes on 40 ms round trips. The first proposes one 2 MB block of 64
/// equal transactions. Receiver `node` has each transaction that
/// `pooled(node, transaction)` says, and rebuilds its parts in 20 ms.
pub(super) struct PoolMesh {
    pub(super) mesh: super::test_support::MachineMesh,
    start: Instant,
    id: block::Hash,
}

impl PoolMesh {
    fn run(pooled: impl Fn(usize, usize) -> bool) -> Self {
        let config = BlockConfig::for_profile(Profile::W2);
        Self::run_split((0, config), Duration::from_millis(20), pooled)
    }

    /// [`Self::run`] with `entries` hints in each piece of a split
    /// announcement, or 0 for none, every node's `config`, and a control stream that takes
    /// `ctrl_delay` one way.
    pub(super) fn run_split(
        (entries, config): (u16, BlockConfig),
        ctrl_delay: Duration,
        pooled: impl Fn(usize, usize) -> bool,
    ) -> Self {
        use super::{
            paths::PathEstimate,
            split::Manifest,
            test_support::{LinkProfile, MachineMesh},
        };
        let txs: Vec<_> = (0..64)
            .map(|seed| UnminedTx::from(build_large_v6_tx(Height(seed + 1), 1, 31_000)))
            .collect();
        let (encoded, compact) = prepare(Profile::W2, &txs);
        let mut mesh = MachineMesh::new(8, config);
        mesh.rebuild_takes = Duration::from_millis(20);
        let mut link = LinkProfile::new(Duration::from_millis(20), 12_500_000);
        link.ctrl_delay = ctrl_delay;
        let estimate = Some(PathEstimate {
            loss_ppm: None,
            min_rtt: Some(Duration::from_millis(40)),
            rate_in: Some(12_500_000),
            rate_out: Some(12_500_000),
        });
        for a in 0..8 {
            for b in a + 1..8 {
                let config = PeerConfig {
                    split: entries > 0,
                    ..PeerConfig::for_profile(Profile::W2)
                };
                mesh.connect(a, b, link, link, config, estimate, estimate);
            }
            let held = txs.iter().enumerate().filter(|(at, _)| pooled(a, *at));
            mesh.pools[a] = held.map(|(_, tx)| tx.clone()).collect();
        }
        let id = block::Hash([7; 32]);
        let mut envelope = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
        envelope.manifest = Manifest::prepare(&encoded.coding, &compact, entries);
        assert_eq!(envelope.manifest.is_some(), entries > 0);
        envelope.compact = Some(compact);
        let start = mesh.now;
        mesh.propose(0, envelope, encoded.parts);
        mesh.run_until(start + Duration::from_secs(2));
        mesh.assert_honest_links_open();
        Self { mesh, start, id }
    }

    /// How long after the solve each receiver could verify the block.
    pub(super) fn times(&self) -> Vec<Duration> {
        let receivers = self.mesh.nodes[1..].iter();
        receivers
            .map(|node| node.verified[&self.id] - self.start)
            .collect()
    }

    /// How many parts all nodes sent.
    pub(super) fn parts(&self) -> usize {
        self.mesh.parts_sent
    }
}

/// A block that every pool holds costs its metadata and no part.
#[test]
fn a_block_that_every_pool_holds_sends_no_part() {
    let run = PoolMesh::run(|_, _| true);
    assert_eq!(run.parts(), 0);
    let slowest = run.times().into_iter().max().unwrap();
    assert!(slowest < Duration::from_millis(30), "{slowest:?}");
}

/// Receivers pull what their pools lack right after the lookup. They wait
/// neither for the rebuild nor for the proposer's seeds.
#[test]
fn receivers_pull_the_parts_their_pools_lack() {
    let run = PoolMesh::run(|_, tx| tx != 40);
    // The transaction spans two parts, and seven receivers lack it.
    assert_eq!(run.parts(), 14);
    let slowest = run.times().into_iter().max().unwrap();
    assert!(slowest < Duration::from_millis(100), "{slowest:?}");
}

/// A block that no pool holds still reaches everybody, from the seeds that the
/// proposer kept back.
#[test]
fn a_block_that_no_pool_holds_spreads_by_seeds() {
    let run = PoolMesh::run(|node, _| node == 0);
    // Seven receivers need 62 parts each.
    assert!(run.parts() < 2 * 7 * 62, "sent {} parts", run.parts());
    let slowest = run.times().into_iter().max().unwrap();
    assert!(slowest < Duration::from_millis(500), "{slowest:?}");
}

/// One node with an empty pool gets the block from the nodes that rebuilt it.
#[test]
fn a_node_with_an_empty_pool_pulls_from_its_peers() {
    let run = PoolMesh::run(|node, _| node != 5);
    // It needs 62 parts.
    assert!(run.parts() < 2 * 62, "sent {} parts", run.parts());
    let slowest = run.times().into_iter().max().unwrap();
    assert!(slowest < Duration::from_millis(250), "{slowest:?}");
}

/// A block whose body the pool holds whole, with its compact job started.
struct PoolCase {
    table: BlockTable,
    now: Instant,
    id: block::Hash,
    job: WorkId,
    parts: Vec<VerifiedPart>,
}

impl PoolCase {
    fn new() -> Self {
        Self::with_body(&[UnminedTx::from(build_v6_tx(Height(1), 7))])
    }

    fn with_body(pool: &[UnminedTx]) -> Self {
        let now = Instant::now();
        let id = block::Hash([9; 32]);
        let (encoded, compact) = prepare(Profile::W2, pool);
        let parts = rebuild(&encoded, &compact, pool);
        let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
        env.compact = Some(compact);
        let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
        let step = admit_meta(&mut table, now, env, 1, &[]);
        let job = step
            .outputs
            .iter()
            .find_map(|out| match out {
                BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
                _ => None,
            })
            .unwrap();
        Self {
            table,
            now,
            id,
            job,
            parts,
        }
    }

    fn step(&mut self, input: BlockInput) -> Vec<BlockOutput> {
        let step = self.table.step(self.now, input);
        self.table.assert_invariants();
        step.outputs
    }

    /// The job finds the whole body in the pool. Returns the submission it
    /// causes.
    fn found(&mut self) -> Option<WorkId> {
        self.found_without(vec![])
    }

    /// The job finds the body in the pool, except what `missing_parts` carry.
    fn found_without(&mut self, missing_parts: Vec<usize>) -> Option<WorkId> {
        let outputs = self.step(BlockInput::PoolBodyFound {
            work_id: self.job,
            body: PoolBody {
                transactions: Vec::new(),
                missing_parts,
                _lease: None,
                in_use: None,
                slices: None,
            },
            peer_states: vec![],
        });
        self.submitted_from_pool(&outputs)
    }

    /// The pool submission in `outputs`, if there is one.
    fn submitted_from_pool(&self, outputs: &[BlockOutput]) -> Option<WorkId> {
        outputs.iter().find_map(|out| match out {
            BlockOutput::VerifyPoolBody {
                work_id,
                block_id,
                body,
                parts,
                ..
            } => {
                assert_eq!(*block_id, self.id);
                assert_eq!(parts.len(), body.missing_parts.len());
                Some(*work_id)
            }
            _ => None,
        })
    }

    /// `peer` delivers the source part `part`.
    fn deliver(&mut self, part: VerifiedPart) -> Vec<BlockOutput> {
        let peer = node_id(1);
        self.table
            .charge_part(self.now, &self.id, part.index(), peer, 1, 80)
            .unwrap();
        self.step(BlockInput::InsertPart {
            block_id: self.id,
            part,
            from_peer: peer,
            session_gen: 1,
            auth: PartAuth::Seed,
            peer_states: vec![],
        })
    }

    /// The job delivers the rebuilt parts.
    fn rebuilt(&mut self) -> Vec<BlockOutput> {
        self.step(BlockInput::CompactDone {
            work_id: self.job,
            parts: self.parts.clone(),
            peer_states: vec![],
        })
    }

    fn verdict(&mut self, work_id: WorkId, verdict: VerifierVerdict) -> Vec<BlockOutput> {
        self.step(BlockInput::VerifierVerdict {
            work_id,
            block_id: self.id,
            verdict,
        })
    }

    fn phase(&self) -> Option<BlockPhase> {
        self.table.block_phase(&self.id)
    }
}

/// The submission from the parts in `outputs`, if there is one.
fn submitted(outputs: &[BlockOutput]) -> Option<WorkId> {
    outputs.iter().find_map(|out| match out {
        BlockOutput::SubmitVerifier { work_id, .. } => Some(*work_id),
        _ => None,
    })
}

fn block_done(outputs: &[BlockOutput]) -> usize {
    outputs
        .iter()
        .filter(|out| matches!(out, BlockOutput::NotifyBlockDone { .. }))
        .count()
}

/// Whether `outputs` announce single parts or stripes.
fn announces_parts(outputs: &[BlockOutput]) -> bool {
    outputs.iter().any(|out| {
        matches!(
            out,
            BlockOutput::PartReady { push: false, .. } | BlockOutput::NotifyStripeDone { .. }
        )
    })
}

/// Only a lookup that finds every transaction stops the peers' pushes.
#[test]
fn a_whole_pool_body_stops_the_pushes() {
    for (missing_parts, stops) in [(vec![], true), (vec![0], false)] {
        let mut case = PoolCase::new();
        let outputs = case.step(BlockInput::PoolBodyFound {
            work_id: case.job,
            body: PoolBody {
                transactions: Vec::new(),
                missing_parts,
                _lease: None,
                in_use: None,
                slices: None,
            },
            peer_states: vec![],
        });
        assert_eq!(
            outputs
                .iter()
                .any(|out| matches!(out, BlockOutput::NotifyNoPush { .. })),
            stops
        );
    }
}

#[test]
fn a_pool_block_is_verified_once_and_announced_when_its_parts_are_here() {
    // The verdict comes before the parts.
    let mut case = PoolCase::new();
    let work_id = case.found().unwrap();
    assert_eq!(case.phase(), Some(BlockPhase::Collecting));
    assert_eq!(
        block_done(&case.verdict(work_id, VerifierVerdict::Valid)),
        0
    );
    assert_eq!(case.phase(), Some(BlockPhase::Done));
    let outputs = case.rebuilt();
    assert_eq!(submitted(&outputs), None);
    assert_eq!(block_done(&outputs), 1);
    assert!(!announces_parts(&outputs), "`BlockDone` covers every part");
    assert!(case.table.get_part(&case.id, 0).is_some());

    // The parts come before the verdict.
    let mut case = PoolCase::new();
    let work_id = case.found().unwrap();
    let outputs = case.rebuilt();
    assert_eq!(
        submitted(&outputs),
        None,
        "the verifier already has the body"
    );
    assert_eq!(block_done(&outputs), 0);
    assert!(announces_parts(&outputs));
    assert_eq!(case.phase(), Some(BlockPhase::Verifying));
    assert_eq!(
        block_done(&case.verdict(work_id, VerifierVerdict::Valid)),
        1
    );
    assert_eq!(case.phase(), Some(BlockPhase::Done));
}

#[test]
fn a_failed_pool_block_leaves_the_decision_to_the_parts() {
    for failed in [
        VerifierVerdict::RootMismatch,
        VerifierVerdict::LocalCapacity,
    ] {
        // The verdict comes before the parts.
        let mut case = PoolCase::new();
        let work_id = case.found().unwrap();
        assert!(case.verdict(work_id, failed).is_empty());
        assert_eq!(case.phase(), Some(BlockPhase::Collecting));
        let from_parts = submitted(&case.rebuilt()).unwrap();
        case.verdict(from_parts, VerifierVerdict::Valid);
        assert_eq!(case.phase(), Some(BlockPhase::Done));

        // The parts come before the verdict.
        let mut case = PoolCase::new();
        let work_id = case.found().unwrap();
        case.rebuilt();
        let from_parts = submitted(&case.verdict(work_id, failed)).unwrap();
        assert_eq!(case.phase(), Some(BlockPhase::Verifying));
        case.verdict(from_parts, VerifierVerdict::Valid);
        assert_eq!(case.phase(), Some(BlockPhase::Done));
    }
}

#[test]
fn an_invalid_pool_block_retires() {
    let mut case = PoolCase::new();
    let work_id = case.found().unwrap();
    case.verdict(work_id, VerifierVerdict::Invalid);
    assert_eq!(case.phase(), Some(BlockPhase::Retired));
    assert!(submitted(&case.rebuilt()).is_none());
}

/// A body that the pool holds in part goes to the verifier with the parts that
/// carry the rest, before the block's other parts are here.
#[test]
fn a_pool_body_waits_only_for_the_parts_that_carry_missing_transactions() {
    let txs: Vec<_> = (0..5)
        .map(|seed| UnminedTx::from(build_large_v6_tx(Height(1), seed, 60_000)))
        .collect();
    let mut case = PoolCase::with_body(&txs);
    assert!(case.parts.len() > 3, "{} parts", case.parts.len());
    assert_eq!(case.found_without(vec![1, 2]), None);

    let (first, second) = (case.parts[1].clone(), case.parts[2].clone());
    let outputs = case.deliver(first);
    assert_eq!(case.submitted_from_pool(&outputs), None);
    let outputs = case.deliver(second);
    let work_id = case.submitted_from_pool(&outputs).unwrap();
    assert_eq!(case.phase(), Some(BlockPhase::Collecting));
    case.verdict(work_id, VerifierVerdict::Valid);
    assert_eq!(case.phase(), Some(BlockPhase::Done));

    // The missing parts can also be here before the lookup ends.
    let mut case = PoolCase::with_body(&txs);
    let part = case.parts[1].clone();
    case.deliver(part);
    assert!(case.found_without(vec![1]).is_some());
}

/// The parts give back exactly the transactions that the pool lacks.
#[test]
fn missing_transactions_come_from_the_parts_that_carry_them() {
    let mut txs = vec![UnminedTx::from(build_v6_tx(Height(1), 9))];
    txs.extend((1..6).map(|seed| UnminedTx::from(build_large_v6_tx(Height(1), seed, 60_000))));
    let (encoded, compact) = prepare(Profile::W2, &txs);
    let coding = &encoded.coding;
    let size = coding.part_bytes as usize;
    let source = rebuild(&encoded, &compact, &txs);
    let body_without = |missing: &[usize]| {
        let pool = txs.iter().enumerate();
        let pool = pool
            .filter(|(at, _)| !missing.contains(at))
            .map(|(_, tx)| tx);
        let matches = compact.lookup(coding, name_pool(pool));
        compact.body(coding, &matches, None)
    };
    for missing in [&[][..], &[0], &[2], &[5], &[1, 2], &[0, 3, 5]] {
        let body = body_without(missing).unwrap();
        let mut offset = 0;
        let mut carriers = std::collections::BTreeSet::new();
        for (at, tx) in txs.iter().enumerate() {
            let end = offset + tx.size();
            if missing.contains(&at) {
                carriers.extend(offset / size..=(end - 1) / size);
            }
            offset = end;
        }
        assert_eq!(body.missing_parts, carriers.into_iter().collect::<Vec<_>>());
        let parts: Vec<_> = body
            .missing_parts
            .iter()
            .map(|&part| source[part].payload_arc())
            .collect();
        let ids = |txs: &[UnminedTx]| txs.iter().map(UnminedTx::id).collect::<Vec<_>>();
        assert_eq!(ids(&body.complete(coding, &parts).unwrap()), ids(&txs));

        // A length that does not frame a transaction fails instead of a panic.
        if let Some(&at) = missing.iter().find(|&&at| at + 1 < txs.len()) {
            let mut shifted = body.clone();
            shifted.transactions[at].0 -= 1;
            shifted.transactions[at + 1].0 += 1;
            assert!(shifted.complete(coding, &parts).is_none());
        }
    }
    assert!(body_without(&[0, 1, 2, 3, 4, 5]).is_none());
}

#[test]
fn a_pool_block_needs_a_header_and_a_coinbase_that_parse() {
    let txs = [UnminedTx::from(build_v6_tx(Height(1), 7))];
    let (encoded, compact) = prepare(Profile::W2, &txs);
    let coding = &encoded.coding;
    let matches = compact.lookup(coding, name_pool(&txs));
    let body = compact.body(coding, &matches, None).unwrap();
    assert!(assemble_from_pool(&Profile::W2, &[0; 3], coding, &[], &body, &[]).is_none());
}

/// A slow lookup never delays a block whose parts arrive from peers.
#[test]
fn parts_that_arrive_before_the_pool_block_are_submitted_alone() {
    let mut case = PoolCase::new();
    let mut from_parts = None;
    for part in case.parts.clone() {
        from_parts = from_parts.or(submitted(&case.deliver(part)));
    }
    assert_eq!(case.phase(), Some(BlockPhase::Verifying));
    assert_eq!(case.found(), None, "the verifier already has the body");
    case.verdict(from_parts.unwrap(), VerifierVerdict::Valid);
    assert_eq!(case.phase(), Some(BlockPhase::Done));
}

#[test]
fn c09_c18_only_the_failed_compact_copy_closes() {
    use super::blocks_tests::{closed_sessions, commitment_ok, header_result};
    use super::test_support::{commit_work, TEST_TIP_HASH};

    let id = block::Hash([4; 32]);
    let good = decode_meta_envelope(id, compact_meta()).unwrap();
    let mut bad = good.clone();
    Arc::make_mut(&mut bad.compact.as_mut().unwrap().0)[5] ^= 1;
    let now = Instant::now();
    let mut table = BlockTable::new(BlockConfig::for_profile(Profile::W2));
    let receive = |table: &mut BlockTable, from, envelope| {
        table.step(
            now,
            BlockInput::MetaReceived {
                envelope,
                from_peer: node_id(from),
                session_gen: 1,
            },
        )
    };
    let first = receive(&mut table, 1, bad.clone());
    receive(&mut table, 2, good);
    receive(&mut table, 3, bad);
    let checked = header_result(
        &mut table,
        now,
        &first,
        HeaderAdmissionResult::Admitted {
            height: 1,
            parent_hash: TEST_TIP_HASH,
        },
    );
    let failed = table.step(
        now,
        BlockInput::CommitmentChecked {
            work_id: commit_work(&checked),
            ok: false,
            peers: vec![],
            rng_seed: 0,
            tree: None,
        },
    );
    assert_eq!(
        closed_sessions(&failed, Bpv1CloseRow::Row4BadMetaOrCommitment),
        [(node_id(1), 1), (node_id(3), 1)]
    );
    assert!(failed.outputs.iter().all(|output| !matches!(
        output,
        BlockOutput::StartCompact { .. } | BlockOutput::PublishAdmitted { .. }
    )));
    let valid = commitment_ok(&mut table, now, &failed);
    assert!(valid
        .outputs
        .iter()
        .any(|output| matches!(output, BlockOutput::StartCompact { .. })));
    table.assert_invariants();
}

#[test]
fn c15_c16_c17_paused_and_refused_jobs_leave_network_capacity_available() {
    let now = Instant::now();
    let (encoded, compact) = prepare(Profile::W2, &[build_v6_tx(Height(1), 7).into()]);
    let mut config = BlockConfig::for_profile(Profile::W2);
    // Each job needs a 4096-byte slot and one 32-byte hash. Allow one job.
    config.part_buffer_bytes = 8192;
    let mut table = BlockTable::new(config);
    let mut paused = None;
    for tag in [1, 2] {
        let id = block::Hash([tag; 32]);
        let mut env = make_envelope(id, encoded.coding, encoded.part_root, node_id(1));
        env.compact = Some(compact.clone());
        let step = admit_meta(&mut table, now, env, 1, &[]);
        let job = step.outputs.iter().find_map(|out| match out {
            BlockOutput::StartCompact { work_id, .. } => Some(*work_id),
            _ => None,
        });
        if tag == 1 {
            paused = Some(job.unwrap());
        } else {
            assert!(job.is_none());
        }

        let peer = node_id(1);
        let part = encoded.parts[0].clone();
        table.charge_part(now, &id, 0, peer, 1, 80).unwrap();
        let step = table.step(
            now,
            BlockInput::InsertPart {
                block_id: id,
                part,
                from_peer: peer,
                session_gen: 1,
                auth: PartAuth::Seed,
                peer_states: vec![],
            },
        );
        assert!(step.outputs.iter().any(|out| matches!(out,
            BlockOutput::SubmitVerifier { block_id, .. } if *block_id == id)));
        table.assert_invariants();
    }
    let step = table.step(
        now,
        BlockInput::CompactDone {
            work_id: paused.unwrap(),
            parts: vec![encoded.parts[0].clone()],
            peer_states: vec![],
        },
    );
    assert!(step.outputs.is_empty() && step.events.is_empty());
    assert_eq!(table.part_buffer_bytes(), 8192);
    table.assert_invariants();
}

#[test]
fn private_scale12_metadata_round_trip() {
    if !matches!(
        zakura_chain::block::MAX_BLOCK_BYTES,
        32_000_000 | 64_000_000 | 128_000_000 | 256_000_000
    ) {
        return;
    }
    for mb in [32u64, 64, 128, 256] {
        if mb * 1_000_000 > zakura_chain::block::MAX_BLOCK_BYTES {
            continue;
        }
        let count = u32::try_from(mb * 1_000_000 / 7990).unwrap();
        let coding = Profile::W2
            .derive_coding(u64::from(count) * 7990, count + 1)
            .unwrap();
        let mut bytes = vec![compact::MODE];
        for i in 0..count {
            bytes.extend_from_slice(&7990u32.to_le_bytes());
            bytes.extend_from_slice(&u64::from(i).to_le_bytes());
        }
        if mb == 256 {
            // A body without a header or coinbase fits one more hint.
            assert_eq!(Compact::size(&coding), Some(555_105));
            let full = Profile::W2.derive_coding(32_039 * 7990, 32_040).unwrap();
            assert_eq!(Compact::size(&full), Some(555_093));
        }
        bytes.resize(Compact::size(&coding).unwrap(), 0);
        let compact = Compact(bytes.into());
        assert!(compact.valid_layout(&coding));
        let frame = encode_frame(&compact_meta()).unwrap();
        let mut envelope =
            decode_meta_envelope(block::Hash([0; 32]), decode_frame(&frame).unwrap()).unwrap();
        envelope.coding = coding;
        envelope.compact = Some(compact.clone());
        let frame = encode_frame(envelope.header_meta().as_ref()).unwrap();
        let decoded =
            decode_meta_envelope(block::Hash([0; 32]), decode_frame(&frame).unwrap()).unwrap();
        assert_eq!(decoded.compact.as_ref(), Some(&compact));
        assert!(decoded.estimated_bytes() <= MetaEnvelope::MAX_ESTIMATED_BYTES);
    }
}

#[test]
fn private_scale12_rebuild_matches_all_source_parts() {
    let (count, expected) = match block::MAX_BLOCK_BYTES {
        32_000_000 => (4004, 489),
        64_000_000 => (8009, 977),
        128_000_000 => (16019, 1954),
        256_000_000 => (32039, 3907),
        _ => return,
    };
    let overhead = build_large_v6_tx(Height(1), 1, 1000).zcash_serialized_size() - 1000;
    let pool: Vec<_> = (1..=count)
        .map(|height| UnminedTx::from(build_large_v6_tx(Height(height), 1, 7990 - overhead)))
        .collect();
    let (encoded, compact) = prepare(Profile::W2, &pool);
    let parts = rebuild(&encoded, &compact, &pool);
    assert_eq!(parts.len(), expected);
    let coding = encoded.coding;
    for (g, part) in parts.iter().enumerate() {
        let g = u32::try_from(g).unwrap();
        let index = coding.wire_index(g / coding.k, g % coding.k).unwrap();
        assert_eq!(part, &encoded.parts[index as usize]);
    }
}

#[test]
fn cold_delivery_plain_changes_only_the_proposal() {
    let small = Profile::W2.derive_coding(2_000_000, 5232).unwrap();
    assert!(super::service::use_compact_template(&small));
    if block::MAX_BLOCK_BYTES != 256_000_000 {
        return;
    }
    let full = Profile::W2.derive_coding(255_991_610, 32_040).unwrap();
    let plain = super::compact::private_switch("WAVE_COLD_MESH")
        && super::compact::private_switch("WAVE_COLD_PLAIN");
    assert!(Compact::should_propose(&full));
    assert_eq!(super::service::use_compact_template(&full), !plain);
    assert_eq!(Compact::size(&full), Some(1 + 32_039 * 12 + 62 * 86 * 32));
}
